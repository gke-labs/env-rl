# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Fleet SDK snapshot and fork orchestration tests: FL-80 to FL-87 and FL-110."""

from __future__ import annotations

import asyncio
import concurrent.futures
import copy
import dataclasses
import gc
import hashlib
import json
import logging
import pickle
import re
import subprocess
import sys
import threading
import time
import typing
import warnings
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any, TypeVar

import grpc
import pytest

from ate_env_rl import (
    FLEET_OWNER_LABEL,
    FLEET_RUN_ID_LABEL,
    AsyncSandboxFleet,
    EgressPolicy,
    EgressRule,
    EnvironmentStatus,
    FailedPreconditionError,
    FleetConfig,
    FleetForkResult,
    HttpRule,
    HttpsRule,
    InfrastructureError,
    InvalidArgumentError,
    LookaheadWarmer,
    NotFoundError,
    PreflightError,
    ReapReport,
    RpcError,
    SandboxFleet,
    SandboxHandle,
    SandboxProtocolError,
    SandboxStartError,
    ServerInfo,
    SnapshotInfo,
    SnapshotOrigin,
    SnapshotPage,
    SnapshotPoolKey,
    SnapshotStatus,
    Task,
    TeardownReport,
    Template,
    reap_snapshots_by_label,
    reap_snapshots_by_label_async,
)
from ate_env_rl import async_fleet as async_fleet_mod
from ate_env_rl import fleet as fleet_mod
from ate_env_rl._gen.ateenv.v1alpha import env_pb2
from ate_env_rl._pool_limiter import PoolRunningLimiter
from ate_env_rl.backend import mock as mock_mod
from ate_env_rl.backend.base import BackendDriver
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.backend.substrate import SubstrateBackendDriver
from ate_env_rl.config import (
    MAX_TIME_TO_LIVE_S,
    MIN_SNAPSHOT_TIME_TO_LIVE_S,
    WARM_POOL_RUN_ID,
    ValidationError,
)
from ate_env_rl.errors import START_FAILURE_NO_CAPACITY
from ate_env_rl.loop_runner import LoopRunner
from ate_env_rl.runtime.mock import MockRuntimeHook
from ate_env_rl.runtime.substrate_env_client import SubstrateEnvClientRuntime
from ate_env_rl.types import EnvironmentSpec, RawSandboxInstance

IMG_A = "docker.io/library/python@sha256:" + "a" * 64
IMG_B = "docker.io/library/python@sha256:" + "b" * 64
PYPI = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
GITHUB = EgressPolicy(rules=(EgressRule(http=HttpRule(hostnames=("github.com",))),))
_T = TypeVar("_T")


async def _with_fleet(endpoint: str, fn: Callable[[SandboxFleet], _T], **cfg_kw: Any) -> _T:
    def _run() -> _T:
        fleet = SandboxFleet(FleetConfig(backend="substrate", endpoint=endpoint, **cfg_kw))
        try:
            return fn(fleet)
        finally:
            fleet.close()

    return await asyncio.to_thread(_run)


def _seed_snapshot(
    fakes: Any,
    snap_id: str,
    *,
    atespace: str = "ate-env",
    labels: dict[str, str] | None = None,
    status: int = env_pb2.SNAPSHOT_STATUS_READY,
    origin: int = env_pb2.SNAPSHOT_ORIGIN_USER,
    template_name: str = "default-template",
) -> env_pb2.Snapshot:
    snap = env_pb2.Snapshot(
        id=snap_id,
        atespace=atespace,
        source_environment_id="seed-env",
        template=env_pb2.Template(name=template_name, atespace=atespace),
        template_uid=f"uid-{template_name}",
        status=status,
        origin=origin,
    )
    snap.create_time.GetCurrentTime()
    if labels:
        snap.labels.update(labels)
    fakes.environments.snapshots[(atespace, snap_id)] = snap
    fakes.environments.snapshot_borrowers[(atespace, snap_id)] = set()
    return snap


class _ForbidRuntime(MockRuntimeHook):
    """Runtime hook that fails if snapshot accesses any guest attribute."""

    def __init__(self, sandbox_id: str) -> None:
        super().__init__(sandbox_id=sandbox_id)
        self.touched = False

    def __getattribute__(self, name: str) -> Any:
        if name in ("close", "touched", "__dict__", "__class__"):
            return super().__getattribute__(name)
        object.__setattr__(self, "touched", True)
        raise AssertionError(f"RuntimeGuestHook.{name} must not be called by snapshot")


class _LegacyDriver(BackendDriver):
    """Minimal BackendDriver subclass without snapshot methods or source_snapshot."""

    backend_name = "mock"

    def __init__(self) -> None:
        self.acquired: list[str] = []
        self.released: list[tuple[str, bool]] = []
        self.warmed: list[tuple[str, int]] = []

    def preflight(self) -> None:
        return None

    def ensure_template(self, env: EnvironmentSpec) -> str:
        return env.template_key()

    def warm_pool(
        self,
        template_id: str,
        replicas: int,
        wait: bool = True,
        run_id: str | None = None,
        rootfs_image: str | None = None,
    ) -> None:
        self.warmed.append((template_id, replicas))

    def unwarm_pool(self, template_id: str, rootfs_image: str | None = None) -> None:
        return None

    def pool_size(self, template_id: str, rootfs_image: str | None = None) -> int | None:
        return 0

    def acquire(
        self,
        template_id: str,
        run_id: str,
        timeout_s: float = 180.0,
        rootfs_image: str | None = None,
    ) -> RawSandboxInstance:
        iid = f"legacy-{len(self.acquired)}"
        self.acquired.append(iid)
        return RawSandboxInstance(
            instance_id=iid, endpoint="http://127.0.0.1:1", template_id=template_id, run_id=run_id
        )

    def release(self, instance_id: str, recycle: bool = False) -> None:
        self.released.append((instance_id, recycle))

    def reap(self, run_id: str) -> int:
        return 0

    def build_runtime(self, instance: RawSandboxInstance, data_plane: str = "ate_env"):
        return MockRuntimeHook(sandbox_id=instance.instance_id), None


class _DuckDriver:
    """Duck-typed driver that does not inherit from BackendDriver."""

    backend_name = "mock"

    def acquire(
        self,
        template_id: str,
        run_id: str,
        timeout_s: float = 180.0,
        rootfs_image: str | None = None,
    ) -> RawSandboxInstance:
        return RawSandboxInstance(
            instance_id="duck-0",
            endpoint="http://127.0.0.1:1",
            template_id=template_id,
            run_id=run_id,
        )

    def release(self, instance_id: str, recycle: bool = False) -> None:
        return None

    def reap(self, run_id: str) -> int:
        return 0

    def build_runtime(self, instance: RawSandboxInstance, data_plane: str = "ate_env"):
        return MockRuntimeHook(sandbox_id=instance.instance_id), None


# ---------------------------------------------------------------------------
# FL-80: SandboxHandle.snapshot and snapshot_async
# ---------------------------------------------------------------------------


async def test_fl80_handle_snapshot_sync_and_async(fake_stack, monkeypatch):
    """FL-80: snapshot uses BackendDriver and LoopRunner.run without asyncio.run or runtime."""
    client, fakes = fake_stack
    fakes.environments.environment_store = True

    loop_runner_calls = 0
    orig_run = LoopRunner.run

    def _spy_loop_run(self, coro, *args, **kwargs):
        nonlocal loop_runner_calls
        loop_runner_calls += 1
        return orig_run(self, coro, *args, **kwargs)

    def _forbid_asyncio_run(*args, **kwargs):
        raise AssertionError("SandboxHandle.snapshot must never call asyncio.run")

    monkeypatch.setattr(LoopRunner, "run", _spy_loop_run)
    monkeypatch.setattr(asyncio, "run", _forbid_asyncio_run)

    def _sync(fleet: SandboxFleet) -> tuple[SnapshotInfo, int, int]:
        handle = fleet.acquire(Task(id="t1", image=IMG_A))
        assert isinstance(handle, SandboxHandle)
        orig_rt = handle.runtime
        guard_rt = _ForbidRuntime(handle.sandbox_id)
        handle.runtime = guard_rt
        try:
            before = loop_runner_calls
            info = handle.snapshot("snap-sync", time_to_live=120, labels={"stage": "prep"})
            after = loop_runner_calls
            assert not guard_rt.touched
        finally:
            handle.runtime = orig_rt
        assert info.id == "snap-sync"
        assert info.source_environment_id == handle.sandbox_id
        assert info.status == SnapshotStatus.READY
        assert info.origin == SnapshotOrigin.USER
        assert info.expire_time is not None
        assert info.labels == {"stage": "prep"}
        fleet.release(handle)
        return info, before, after

    info, before, after = await _with_fleet(client.endpoint, _sync, run_id="run-80-sync")
    assert after == before + 1
    assert info.atespace == "ate-env"
    # Tracked and deleted on close() even with label_environments=False.
    assert ("ate-env", "snap-sync") not in fakes.environments.snapshots

    # Async path on AsyncSandboxFleet + SubstrateBackendDriver.
    afleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, run_id="run-80-async")
    )
    try:
        ah = await afleet.acquire(Task(id="t2", image=IMG_A))
        orig_rt = ah.runtime
        guard_rt = _ForbidRuntime(ah.sandbox_id)
        ah.runtime = guard_rt
        try:
            ainfo = await ah.snapshot_async(
                "snap-async", time_to_live=timedelta(seconds=60), labels={"k": "v"}
            )
            assert not guard_rt.touched
        finally:
            ah.runtime = orig_rt
        assert ainfo.id == "snap-async"
        assert ainfo.source_environment_id == ah.sandbox_id
        assert ainfo.expire_time is not None
        assert ainfo.labels == {"k": "v"}
        await afleet.release(ah)
        await afleet.teardown()
    finally:
        await afleet.close_async()
    assert ("ate-env", "snap-async") not in fakes.environments.snapshots


async def test_fl80_handle_snapshot_run_labels_and_shared_flag(fake_stack):
    """FL-80: run labels merge only when label_environments=True and shared=False."""
    client, fakes = fake_stack
    fakes.environments.environment_store = True

    def _run_labeled(fleet: SandboxFleet) -> None:
        h = fleet.acquire(Task(id="t1", image=IMG_A))
        assert isinstance(h, SandboxHandle)
        caller_labels = {"stage": "setup"}
        owned = h.snapshot("s-owned", labels=caller_labels)
        assert caller_labels == {"stage": "setup"}
        # FleetConfig.labels ("team": "rl") is intentionally omitted from snapshots.
        assert owned.labels == {
            "stage": "setup",
            FLEET_RUN_ID_LABEL: "run-80",
            FLEET_OWNER_LABEL: "owner-80",
        }

        # labels=None still sends the two run labels.
        owned_none = h.snapshot("s-none")
        assert owned_none.labels == {
            FLEET_RUN_ID_LABEL: "run-80",
            FLEET_OWNER_LABEL: "owner-80",
        }

        # 30 caller labels succeed (32 total); 31 and reserved keys fail before RPC.
        exact_30 = {f"k{i:02d}": "v" for i in range(30)}
        s30 = h.snapshot("s-30", labels=exact_30)
        assert len(s30.labels) == 32
        for bad in (
            {f"k{i:02d}": "v" for i in range(31)},
            {FLEET_RUN_ID_LABEL: "other"},
            {FLEET_OWNER_LABEL: "other"},
            {"bad\nkey": "v"},
        ):
            with pytest.raises(ValidationError):
                h.snapshot("s-bad", labels=bad)
        assert ("ate-env", "s-bad") not in fakes.environments.snapshots

        # shared=True carries only caller labels and is spared by teardown.
        shared = h.snapshot("s-shared", labels={"keep": "yes"}, shared=True)
        assert shared.labels == {"keep": "yes"}
        shared_empty = h.snapshot("s-shared-empty", shared=True)
        assert shared_empty.labels == {}

        # Recreating a previously tracked shared=False ID as shared=True clears tracking.
        h.snapshot("s-recreated", shared=False)
        del fakes.environments.snapshots[("ate-env", "s-recreated")]
        fakes.environments.snapshot_borrowers.pop(("ate-env", "s-recreated"), None)
        h.snapshot("s-recreated", shared=True)
        fleet.release(h)

    await _with_fleet(
        client.endpoint,
        _run_labeled,
        run_id="run-80",
        label_environments=True,
        owner="owner-80",
        labels={"team": "rl"},
    )
    remaining = {sid for (_ns, sid) in fakes.environments.snapshots}
    assert remaining == {"s-shared", "s-shared-empty", "s-recreated"}

    # With label_environments=False and the metadata store off, run labels are omitted.
    fakes.environments.environment_store = False

    def _run_unlabeled(fleet: SandboxFleet) -> None:
        h = fleet.acquire(Task(id="t2", image=IMG_A))
        assert isinstance(h, SandboxHandle)
        info = h.snapshot("s-off")
        assert info.labels == {}
        assert h.snapshot("s-off-shared", shared=True).labels == {}
        fleet.release(h)

    await _with_fleet(client.endpoint, _run_unlabeled, run_id="run-80-off")
    assert ("ate-env", "s-off") not in fakes.environments.snapshots
    assert ("ate-env", "s-off-shared") in fakes.environments.snapshots


async def test_fl80_handle_snapshot_edge_cases_and_custom_drivers(fake_stack):
    """FL-80: validation, released/standalone handles, failed RPC, sync-only/duck drivers."""
    client, fakes = fake_stack

    # Failed / cut-off RPC stays untracked even if a snapshot with that name exists later.
    def _run_failed(fleet: SandboxFleet) -> None:
        h = fleet.acquire(Task(id="t1", image=IMG_A))
        assert isinstance(h, SandboxHandle)
        fakes.environments.snapshot_fail = (grpc.StatusCode.UNAVAILABLE, "cut off")
        with pytest.raises(RpcError):
            h.snapshot("s-cutoff")
        fakes.environments.snapshot_fail = None
        _seed_snapshot(fakes, "s-cutoff")
        fleet.release(h)

    await _with_fleet(client.endpoint, _run_failed, run_id="run-80-fail")
    assert ("ate-env", "s-cutoff") in fakes.environments.snapshots

    # Validation and released handle on MockBackendDriver.
    with SandboxFleet(FleetConfig(backend="mock", tenancy="custom-ns")) as fleet:
        h = fleet.acquire(Task(id="t1", image="img"))
        assert isinstance(h, SandboxHandle)
        for bad_shared in (1, 0, "true", None):
            with pytest.raises(ValidationError):
                h.snapshot("s1", shared=bad_shared)  # type: ignore[arg-type]
        with pytest.raises(ValidationError):
            h.snapshot("s1", labels=[("a", "b")])  # type: ignore[arg-type]
        info = h.snapshot("s1")
        assert info.atespace == "custom-ns"
        fleet.release(h)
        with pytest.raises(RuntimeError, match="released"):
            h.snapshot("s2")
        with pytest.raises(RuntimeError, match="released"):
            await h.snapshot_async("s2")

    # Standalone handle without fleet callbacks delegates straight to backend.
    driver = MockBackendDriver()
    raw = driver.acquire("tmpl", "r1")
    standalone = SandboxHandle(
        sandbox_id=raw.instance_id,
        endpoint=raw.endpoint,
        task=Task(id="s", image="img"),
        run_id="r1",
        backend=driver,
        runtime=MockRuntimeHook(sandbox_id=raw.instance_id),
    )
    src_labels = {"a": "1"}
    sinfo = standalone.snapshot("solo", labels=src_labels)
    assert sinfo.labels == {"a": "1"} and src_labels == {"a": "1"}
    with pytest.raises(ValidationError):
        standalone.snapshot("solo-2", labels="bad")  # type: ignore[arg-type]

    # Sync-only driver runs snapshot_async off the event loop thread.
    loop_thread = threading.get_ident()
    seen_threads: list[int] = []

    class _ThreadSpyMock(MockBackendDriver):
        def create_snapshot(self, *args, **kwargs):
            seen_threads.append(threading.get_ident())
            return super().create_snapshot(*args, **kwargs)

    spy = _ThreadSpyMock()
    afleet = AsyncSandboxFleet(FleetConfig(backend="mock"), driver=spy)
    try:
        ah = await afleet.acquire(Task(id="t", image="img"))
        await ah.snapshot_async("s-thread")
        assert seen_threads and seen_threads[0] != loop_thread
        await afleet.teardown()
    finally:
        await afleet.close_async()
    assert "s-thread" not in spy.snapshots

    # Legacy BackendDriver subclass and duck-typed driver raise NotImplementedError.
    for drv in (_LegacyDriver(), _DuckDriver()):
        with SandboxFleet(FleetConfig(backend="mock"), driver=drv) as lf:  # type: ignore[arg-type]
            lh = lf.acquire(Task(id="t", image="img"))
            assert isinstance(lh, SandboxHandle)
            with pytest.raises(NotImplementedError):
                lh.snapshot("s")
            with pytest.raises(NotImplementedError):
                await lh.snapshot_async("s")
            with pytest.raises(NotImplementedError):
                lf.list_snapshots()
            with pytest.raises(NotImplementedError):
                lf.delete_snapshot("s")
            with pytest.raises(NotImplementedError):
                lf.fork(lh, 1)

    # Concurrent delete_snapshot does not drop tracking of a recreated snapshot.
    deleted_started = threading.Event()
    allow_delete_return = threading.Event()

    class _SlowDeleteMock(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.pause = True

        def delete_snapshot(self, name: str, *, force: bool = False) -> None:
            super().delete_snapshot(name, force=force)
            if self.pause:
                self.pause = False
                deleted_started.set()
                allow_delete_return.wait(timeout=5)

    slow = _SlowDeleteMock()
    with SandboxFleet(FleetConfig(backend="mock"), driver=slow) as sf:
        sh = sf.acquire(Task(id="t", image="img"))
        assert isinstance(sh, SandboxHandle)
        sh.snapshot("race")
        t = threading.Thread(target=sf.delete_snapshot, args=("race",))
        t.start()
        assert deleted_started.wait(timeout=5)
        sh.snapshot("race")
        allow_delete_return.set()
        t.join(timeout=5)
        assert "race" in slow.snapshots
    # Teardown on exit still deletes the recreated snapshot.
    assert "race" not in slow.snapshots

    # Recreating a cached snapshot ID (shared=True or shared=False) evicts stale cache.
    for shared_flag in (True, False):
        ev_calls = 0

        def _ev_hook(task: Task, handle: SandboxHandle) -> None:
            nonlocal ev_calls
            ev_calls += 1

        ev_drv = MockBackendDriver()
        with SandboxFleet(
            FleetConfig(backend="mock", task_setup_snapshot=_ev_hook), driver=ev_drv
        ) as ef:
            etask = Task(id="ev", image="img")
            first = ef.ensure_task_snapshot(etask, name="sc", labels={"v": "1"})
            assert first.labels == {"v": "1"} and ev_calls == 1
            ev_drv.delete_snapshot("sc")
            eh = ef.acquire(Task(id="other", image="img"))
            assert isinstance(eh, SandboxHandle)
            eh.snapshot("sc", labels={"v": "2"}, shared=shared_flag)
            ef.release(eh)
            fresh = ef.ensure_task_snapshot(etask, name="sc-new", labels={"v": "3"})
            assert fresh.id == "sc-new" and fresh.labels == {"v": "3"} and ev_calls == 2
        assert ("sc" in ev_drv.snapshots) is shared_flag

    # Re-entrant cache eviction and teardown() while holding _snapshot_lock (FL-6).
    re_drv = MockBackendDriver()
    rf = SandboxFleet(
        FleetConfig(backend="mock", task_setup_snapshot=lambda _t, _h: None), driver=re_drv
    )
    td_thread: threading.Thread | None = None
    try:
        s1 = rf.ensure_task_snapshot(Task(id="r1", image="img"), name="re-1")
        rf.ensure_task_snapshot(Task(id="r2", image="img"), name="re-2")

        class _ReentrantId(str):
            def __eq__(self, other: object) -> bool:
                rf._task_snapshot_cache.pop(("r2", "img", None), None)
                return super().__eq__(other)

        rf._task_snapshot_cache[("r1", "img", None)] = dataclasses.replace(
            s1, id=_ReentrantId("re-1")
        )
        rf._record_snapshot("re-1", shared=True)
        assert rf._task_snapshot_cache == {}

        rh = rf.acquire(Task(id="r3", image="img"))
        assert isinstance(rh, SandboxHandle)
        rh.snapshot("re-3")
        td_box: list[TeardownReport | None] = []

        def _teardown_under_lock() -> None:
            with rf._snapshot_lock:
                td_box.append(rf.teardown(verify=True))

        td_thread = threading.Thread(target=_teardown_under_lock, daemon=True)
        td_thread.start()
        td_thread.join(timeout=2.0)
        assert not td_thread.is_alive()
        assert td_box and td_box[0] is not None and td_box[0].clean
        assert "re-3" not in re_drv.snapshots and "re-1" in re_drv.snapshots
    finally:
        if td_thread is None or not td_thread.is_alive():
            rf.close()


# ---------------------------------------------------------------------------
# FL-81: acquire(..., source_snapshot=...) and recycle
# ---------------------------------------------------------------------------


async def test_fl81_fleet_acquire_from_source_snapshot(fake_stack):
    """FL-81: snapshot acquire skips template/image pools and applies policy, labels, TTL."""
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    _seed_snapshot(fakes, "base-snap", template_name="snap-tmpl")

    def _run(fleet: SandboxFleet) -> None:
        assert fakes.environments.server_info_calls == 0
        with fleet.observer.run("none", backend="substrate") as report:
            # First acquire triggers one shared lazy GetServerInfo for labels + TTL (FL-62/63).
            h1 = fleet.acquire(
                Task(id="t1", image=IMG_A, template="ignored-tmpl"),
                source_snapshot="base-snap",
            )
            assert isinstance(h1, SandboxHandle)
            assert fakes.environments.server_info_calls == 1
            assert "ensure_template" not in report.phases
            assert h1.claim_source == "cold_create"

            req1 = fakes.environments.last_create_request
            assert req1 is not None
            assert req1.source_snapshot == "base-snap"
            assert not req1.HasField("template")
            assert req1.rootfs_image == ""
            assert dict(req1.worker_selector) == {"ate-env/workerpool": "c4"}
            assert req1.time_to_live.ToTimedelta() == timedelta(seconds=120)
            assert dict(req1.labels) == {
                "team": "rl",
                FLEET_RUN_ID_LABEL: "run-81",
                FLEET_OWNER_LABEL: "owner-81",
            }
            assert list(req1.egress_policy.rules[0].https.hostnames) == ["pypi.org"]
            # TTL renewal tracks the snapshot-seeded environment.
            assert isinstance(fleet.backend, SubstrateBackendDriver)
            assert fleet.backend._sync(fleet.backend._ttl.is_tracked_async(h1.sandbox_id))
            # FL-91 initial probe ran.
            assert fakes.environments.probe_calls >= 1

            # Warm an image pool for IMG_A (default PYPI policy). h2 checks task
            # policy precedence; batch below checks matching-policy bypass.
            fleet.warm_image(IMG_A, replicas=1)
            assert fleet.pool_size(IMG_A) == 1
            h2 = fleet.acquire(
                Task(id="t2", image=IMG_A, egress_policy=GITHUB),
                source_snapshot="base-snap",
            )
            assert isinstance(h2, SandboxHandle)
            assert h2.claim_source == "cold_create"
            assert fleet.pool_size(IMG_A) == 1
            req2 = fakes.environments.last_create_request
            assert req2 is not None
            assert list(req2.egress_policy.rules[0].http.hostnames) == ["github.com"]

            # Image acquired_count stays 0; snapshot acquired_count tracks both policies.
            assert fleet.acquired_count(IMG_A) == 0
            assert fleet.acquired_count(SnapshotPoolKey("base-snap")) == 1
            assert fleet.acquired_count(SnapshotPoolKey("base-snap"), egress_policy=GITHUB) == 1

            # Sequence acquire and release_all.
            batch = fleet.acquire(
                [Task(id="b1", image=IMG_A), Task(id="b2", image=IMG_B)],
                source_snapshot="base-snap",
            )
            assert isinstance(batch, list) and len(batch) == 2
            assert all(h.claim_source == "cold_create" for h in batch)
            assert fleet.pool_size(IMG_A) == 1
            assert fleet.release_all() == 4
        assert report.claims == 4
        assert report.phases["acquire"][0] == 4
        assert report.phases["release"][0] == 4

    await _with_fleet(
        client.endpoint,
        _run,
        run_id="run-81",
        label_environments=True,
        owner="owner-81",
        labels={"team": "rl"},
        time_to_live_s=120.0,
        egress_policy=PYPI,
        node_selector={"ate-env/workerpool": "c4"},
        placement={IMG_A: {"ate-env/domain": "d0"}},
    )
    # Pre-existing snapshot is untouched by teardown.
    assert ("ate-env", "base-snap") in fakes.environments.snapshots


async def test_fl81_snapshot_handle_recycle_does_not_pollute_image_pool(fake_stack):
    """FL-81: cold snapshot recycle deletes; warm snapshot recycle respects pool and loss."""
    client, fakes = fake_stack
    _seed_snapshot(fakes, "snap-rec")

    def _run(fleet: SandboxFleet) -> None:
        fleet.warm_image(IMG_A, replicas=1)
        snap_key = SnapshotPoolKey("snap-rec")

        # Cold snapshot acquire: recycle deletes and records a release phase.
        with fleet.observer.run("none", backend="substrate") as report:
            cold = fleet.acquire(Task(id="c1", image=IMG_A), source_snapshot="snap-rec")
            assert isinstance(cold, SandboxHandle)
            assert cold.claim_source == "cold_create"
            fleet.recycle(cold)
        assert ("ate-env", cold.sandbox_id) not in fakes.environments.environments
        assert fleet.pool_size(IMG_A) == 1
        assert fleet.pool_size(snap_key) == 0
        assert report.phases["release"][0] == 1
        assert "recycle" not in report.phases

        # Direct driver.release(recycle=True) on a cold snapshot instance also deletes.
        raw_cold = fleet.backend.acquire("", fleet.run_id, source_snapshot="snap-rec")
        fleet.backend.release(raw_cold.instance_id, recycle=True)
        assert ("ate-env", raw_cold.instance_id) not in fakes.environments.environments
        assert fleet.pool_size(snap_key) == 0

        # Warm-claimed snapshot handle returns to its snapshot pool of the same policy.
        fleet.set_pool_replicas(snap_key, 2)
        fleet.set_pool_replicas(snap_key, 1, egress_policy=PYPI)
        with fleet.observer.run("none", backend="substrate") as wreport:
            warm = fleet.acquire(Task(id="w1", image=IMG_A), source_snapshot="snap-rec")
            assert isinstance(warm, SandboxHandle)
            assert warm.claim_source == "warm_pool"
            assert fleet.pool_size(snap_key) == 1
            fleet.recycle(warm)
        assert fleet.pool_size(snap_key) == 2
        assert fleet.pool_size(snap_key, egress_policy=PYPI) == 1
        assert fleet.pool_size(IMG_A) == 1
        assert wreport.phases["recycle"][0] == 1

        # Egress policy change (FL-28) deletes a warm-claimed snapshot handle on recycle.
        warm_eg = fleet.acquire(Task(id="w2", image=IMG_A), source_snapshot="snap-rec")
        assert isinstance(warm_eg, SandboxHandle)
        warm_eg.set_egress_policy(EgressPolicy())
        fleet.recycle(warm_eg)
        assert ("ate-env", warm_eg.sandbox_id) not in fakes.environments.environments
        assert fleet.pool_size(snap_key) == 1

        # is_alive() == False (FL-95) deletes a warm-claimed snapshot handle on recycle.
        warm_lost = fleet.acquire(Task(id="w3", image=IMG_A), source_snapshot="snap-rec")
        assert isinstance(warm_lost, SandboxHandle)
        fakes.environments.environments[("ate-env", warm_lost.sandbox_id)].status = (
            env_pb2.ENVIRONMENT_STATUS_CRASHED
        )
        assert warm_lost.is_alive() is False
        fleet.recycle(warm_lost)
        assert ("ate-env", warm_lost.sandbox_id) not in fakes.environments.environments
        assert fleet.pool_size(snap_key) == 0

    await _with_fleet(client.endpoint, _run, run_id="run-81-rec")

    # MockBackendDriver mirrors cold vs warm-claimed recycle and loss deletion.
    with SandboxFleet(FleetConfig(backend="mock")) as mf:
        assert isinstance(mf.backend, MockBackendDriver)
        seed = mf.acquire(Task(id="s", image="img"))
        assert isinstance(seed, SandboxHandle)
        seed.snapshot("msnap")
        mf.release(seed)
        mf.warm_image("img", replicas=1)

        cold = mf.acquire(Task(id="c", image="img"), source_snapshot="msnap")
        assert isinstance(cold, SandboxHandle)
        mf.recycle(cold)
        assert cold.sandbox_id not in mf.backend.instances
        assert mf.pool_size("img") == 1
        assert mf.pool_size(SnapshotPoolKey("msnap")) == 0

        mf.set_pool_replicas(SnapshotPoolKey("msnap"), 1)
        warm = mf.acquire(Task(id="w", image="img"), source_snapshot="msnap")
        assert isinstance(warm, SandboxHandle) and warm.claim_source == "warm_pool"
        assert mf.pool_size(SnapshotPoolKey("msnap")) == 0
        mf.recycle(warm)
        assert mf.pool_size(SnapshotPoolKey("msnap")) == 1
        assert mf.pool_size("img") == 1

        warm2 = mf.acquire(Task(id="w2", image="img"), source_snapshot="msnap")
        assert isinstance(warm2, SandboxHandle)
        mf.backend.lose(warm2.sandbox_id)
        assert warm2.is_alive() is False
        mf.recycle(warm2)
        assert warm2.sandbox_id not in mf.backend.instances
        assert mf.pool_size(SnapshotPoolKey("msnap")) == 0


async def test_fl81_fleet_acquire_snapshot_errors_and_pool_limits(fake_stack):
    """FL-81: validation, error mapping, sequence rollback, pool limits, legacy driver."""
    client, fakes = fake_stack
    _seed_snapshot(fakes, "ok-snap")
    _seed_snapshot(fakes, "del-snap", status=env_pb2.SNAPSHOT_STATUS_DELETING)

    def _run(fleet: SandboxFleet) -> None:
        for bad in ("", 123, ["s"]):
            with pytest.raises(ValidationError):
                fleet.acquire(Task(id="t", image=IMG_A), source_snapshot=bad)  # type: ignore[arg-type]
        assert fakes.environments.call_log == []

        with pytest.raises(SandboxStartError, match="Snapshot 'missing'") as nf:
            fleet.acquire(Task(id="t", image=IMG_A), source_snapshot="missing")
        assert isinstance(nf.value.__cause__, NotFoundError)

        with pytest.raises(SandboxStartError, match="Snapshot 'del-snap'") as fp:
            fleet.acquire(Task(id="t", image=IMG_A), source_snapshot="del-snap")
        assert isinstance(fp.value.__cause__, FailedPreconditionError)

        # InvalidArgumentError stops after one attempt.
        before = fakes.environments.call_log.count("create")
        with pytest.raises(SandboxStartError) as ia:
            fleet.acquire(Task(id="t", image=IMG_A), source_snapshot="BAD_NAME")
        assert isinstance(ia.value.__cause__, InvalidArgumentError)
        assert fakes.environments.call_log.count("create") - before == 1

        # Unmarked RESOURCE_EXHAUSTED stays non-retryable (FL-111).
        fakes.environments.create_fail = (grpc.StatusCode.RESOURCE_EXHAUSTED, "quota hit")
        before = fakes.environments.call_log.count("create")
        with pytest.raises(SandboxStartError, match="quota hit") as re_err:
            fleet.acquire(Task(id="t", image=IMG_A), source_snapshot="ok-snap")
        fakes.environments.create_fail = None
        assert re_err.value.retryable is False
        assert fakes.environments.call_log.count("create") - before == 1

        # Pool slot uses node_selector ("default" here), and sequence rollback frees slots.
        h = fleet.acquire(Task(id="p1", image=IMG_A), source_snapshot="ok-snap")
        assert isinstance(h, SandboxHandle)
        assert fleet.running_per_pool() == {"default": 1}
        with pytest.raises(SandboxStartError) as cap_err:
            fleet.acquire(Task(id="p2", image=IMG_A), timeout_s=0.05, source_snapshot="ok-snap")
        assert cap_err.value.reason == START_FAILURE_NO_CAPACITY
        fleet.release(h)
        assert fleet.running_per_pool() == {}

        before_envs = set(fakes.environments.environments)
        with pytest.raises(SandboxStartError) as seq_err:
            fleet.acquire(
                [Task(id="s1", image=IMG_A), Task(id="s2", image=IMG_A)],
                timeout_s=0.05,
                source_snapshot="ok-snap",
            )
        assert seq_err.value.reason == START_FAILURE_NO_CAPACITY
        assert fleet.running_per_pool() == {}
        assert fleet.release_all() == 0
        assert set(fakes.environments.environments) == before_envs

    await _with_fleet(
        client.endpoint,
        _run,
        run_id="run-81-err",
        max_running_per_pool={"default": 1, "d0": 5},
        placement={IMG_A: {"ate-env/domain": "d0"}},
    )

    # Legacy driver without source_snapshot works when omitted and raises when set.
    legacy = _LegacyDriver()
    with SandboxFleet(FleetConfig(backend="mock"), driver=legacy) as lf:
        lf.warm_image("img", replicas=1)
        h = lf.acquire(Task(id="t", image="img"))
        assert isinstance(h, SandboxHandle)
        lf.release(h)
        assert lf.pool_size(SnapshotPoolKey("s")) is None
        with pytest.raises(NotImplementedError):
            lf.acquire(Task(id="t2", image="img"), source_snapshot="s")
        with pytest.raises(NotImplementedError):
            lf.set_pool_replicas(SnapshotPoolKey("s"), 1)
        with pytest.raises(NotImplementedError):
            lf.unwarm_image(SnapshotPoolKey("s"))

    # Snapshot named "labels-1" keeps its Snapshot prefix; store-off keeps FL-60 wording.
    fakes.environments.environment_store = True
    _seed_snapshot(fakes, "labels-1", status=env_pb2.SNAPSHOT_STATUS_DELETING)
    _seed_snapshot(fakes, "labels")

    def _run_label_errors(fleet: SandboxFleet) -> None:
        fleet.preflight()
        with pytest.raises(SandboxStartError, match="Snapshot 'labels-1'"):
            fleet.acquire(Task(id="l1", image=IMG_A), source_snapshot="labels-1")
        with pytest.raises(SandboxStartError, match="Snapshot 'labels-1'"):
            fleet.set_pool_replicas(SnapshotPoolKey("labels-1"), 1)

        fakes.environments.environment_store = False
        try:
            for snap_name in ("ok-snap", "labels"):
                with pytest.raises(SandboxStartError) as store_err:
                    fleet.acquire(Task(id="l2", image=IMG_A), source_snapshot=snap_name)
                msg = str(store_err.value)
                assert store_err.value.retryable is True
                assert "environment store" in msg.lower() or "labels" in msg.lower()
                assert "Snapshot '" not in msg and "ActorTemplate" not in msg
        finally:
            fakes.environments.environment_store = True

    await _with_fleet(
        client.endpoint,
        _run_label_errors,
        run_id="run-81-lbl",
        label_environments=True,
        owner="owner-81",
    )

    # set_pool_replicas and unwarm_image check source_snapshot support before
    # _ensure_server_features and before mutating _warm_targets (sync and async).
    class _LegacyZeroPool(_LegacyDriver):
        def __init__(self) -> None:
            super().__init__()
            self.label_checks = 0

        def check_labels(self) -> None:
            self.label_checks += 1

        def configure_labels(self, run_id, owner, labels) -> None:
            return None

        def pool_size(self, template_id: str, rootfs_image: str | None = None, **kwargs):
            return 0

    class _LegacyRaisingResize(_LegacyZeroPool):
        def resize_pool(self, *args, **kwargs) -> None:
            raise NotImplementedError("no resize")

    class _WarmOnlySnapshotDriver(_LegacyZeroPool):
        def warm_pool(
            self,
            template_id: str,
            replicas: int,
            wait: bool = True,
            run_id: str | None = None,
            rootfs_image: str | None = None,
            source_snapshot: str | None = None,
        ) -> None:
            self.warmed.append((source_snapshot or template_id, replicas))

        def pool_size(self, template_id: str, rootfs_image: str | None = None, **kwargs):
            return 2

    skey = SnapshotPoolKey("s1")
    for cls, expect_zero_checks in ((_LegacyZeroPool, True), (_LegacyRaisingResize, False)):
        sdrv = cls()
        with SandboxFleet(
            FleetConfig(backend="mock", label_environments=True), driver=sdrv
        ) as sf:
            with pytest.raises(NotImplementedError):
                sf.set_pool_replicas(skey, 1)
            assert sf.wait_pools_ready(0.05) == {}
            if expect_zero_checks:
                assert sdrv.label_checks == 0

        adrv = cls()
        af = AsyncSandboxFleet(
            FleetConfig(backend="mock", label_environments=True), driver=adrv
        )
        try:
            with pytest.raises(NotImplementedError):
                await af.set_pool_replicas(skey, 1)
            assert await af.wait_pools_ready(0.05) == {}
            if expect_zero_checks:
                assert adrv.label_checks == 0
        finally:
            await af.close_async()

    with SandboxFleet(FleetConfig(backend="mock"), driver=_WarmOnlySnapshotDriver()) as wf:
        wf.set_pool_replicas(skey, 2)
        with pytest.raises(NotImplementedError):
            wf.unwarm_image(skey)
        assert wf.wait_pools_ready(0.05)[skey].target == 2

    awf = AsyncSandboxFleet(FleetConfig(backend="mock"), driver=_WarmOnlySnapshotDriver())
    try:
        await awf.set_pool_replicas(skey, 2)
        with pytest.raises(NotImplementedError):
            await awf.unwarm_image(skey)
        assert (await awf.wait_pools_ready(0.05))[skey].target == 2
    finally:
        await awf.close_async()


# ---------------------------------------------------------------------------
# FL-82: fork and fork_with_snapshot
# ---------------------------------------------------------------------------


async def test_fl82_fleet_fork_from_handle_and_snapshot(fake_stack):
    """FL-82: fork from live handle or snapshot, no copied labels/TTL, recycle deletes."""
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    hints = typing.get_type_hints(FleetForkResult)
    assert hints["handles"] == list[SandboxHandle] and hints["source_tag"] is str

    def _run(fleet: SandboxFleet) -> None:
        with fleet.observer.run("none", backend="substrate") as report:
            src = fleet.acquire(Task(id="src", image=IMG_A))
            assert isinstance(src, SandboxHandle)
            probes_before = fakes.environments.probe_calls
            copies = fleet.fork(
                src,
                2,
                id_prefix="cp",
                snapshot_id="kept-snap",
                snapshot_time_to_live=300,
                worker_selector={"ate-env/domain": "d1"},
            )
            assert [c.sandbox_id for c in copies] == ["cp-0", "cp-1"]
            # FL-91 probes each copy without waking it from SUSPENDED.
            assert fakes.environments.probe_calls == probes_before + 2
            assert isinstance(fleet.backend, SubstrateBackendDriver)
            for c in copies:
                env = fakes.environments.environments[("ate-env", c.sandbox_id)]
                assert env.status == env_pb2.ENVIRONMENT_STATUS_SUSPENDED
                assert dict(env.labels) == {}
                assert not env.HasField("expire_time")
                assert dict(env.worker_selector) == {"ate-env/domain": "d1"}
                assert "labels" not in fleet.backend._owned_actors[c.sandbox_id].metadata
                assert not fleet.backend._sync(fleet.backend._ttl.is_tracked_async(c.sandbox_id))
                assert c.task is src.task

            # Fork from snapshot string with count=0 inferred from ids.
            snap_copies = fleet.fork("kept-snap", ids=["sc-0", "sc-1"])
            assert [c.sandbox_id for c in snap_copies] == ["sc-0", "sc-1"]
            assert snap_copies[0].task == Task(id="sc-0", image="")

            # Recycle on a forked handle deletes it instead of pooling it.
            fleet.recycle(copies[0])
            assert ("ate-env", "cp-0") not in fakes.environments.environments
            assert fleet.pool_size(IMG_A) == 0
            assert fleet.pool_size(SnapshotPoolKey("kept-snap")) == 0

            # Remaining handles (src, cp-1, sc-0, sc-1) are tracked by release_all.
            assert fleet.release_all() == 4
        assert report.claims == 5
        assert report.phases["fork"][0] == 2
        assert report.phases["release"][0] == 5
        assert "recycle" not in report.phases

        # Validation: released handle, empty string, wrong types.
        with pytest.raises(RuntimeError, match="released"):
            fleet.fork(src, 1)
        for bad_src in ("", 123, None):
            with pytest.raises(ValidationError):
                fleet.fork(bad_src, 1)  # type: ignore[arg-type]
        for bad_count in (True, False, 1.5, "2"):
            with pytest.raises(ValidationError):
                fleet.fork("kept-snap", bad_count)  # type: ignore[arg-type]
        for bad_ids in ("ab", b"ab", bytearray(b"ab"), memoryview(b"a"), [123], [[]], range(1)):
            with pytest.raises(ValidationError):
                fleet.fork("kept-snap", ids=bad_ids)  # type: ignore[arg-type]
        with pytest.raises(ValidationError):
            fleet.fork("kept-snap", 1, worker_selector={1: "v"})  # type: ignore[dict-item]

    await _with_fleet(
        client.endpoint,
        _run,
        run_id="run-82",
        label_environments=True,
        owner="owner-82",
        time_to_live_s=120.0,
    )
    # snapshot_id created via fork is caller-managed and spared by teardown.
    kept = fakes.environments.snapshots[("ate-env", "kept-snap")]
    assert kept.HasField("expire_time")
    assert dict(kept.labels) == {}


async def test_fl82_fleet_fork_with_snapshot_registers_handles_and_cleans_on_error(fake_stack):
    """FL-82: fork_with_snapshot returns FleetForkResult and leaves zero handles on error."""
    client, fakes = fake_stack
    _seed_snapshot(fakes, "seed-82")

    def _run(fleet: SandboxFleet) -> None:
        with fleet.observer.run("none", backend="substrate") as report:
            res = fleet.fork_with_snapshot("seed-82", 2, id_prefix="ok")
            assert isinstance(res, FleetForkResult)
            assert res.source_tag == "seed-82"
            assert [h.sandbox_id for h in res.handles] == ["ok-0", "ok-1"]
            assert fleet.running_per_pool() == {"default": 2}
            fleet.release(res.handles)
            assert fleet.running_per_pool() == {}

            # Server error leaves zero registered handles and frees pool slots.
            fakes.environments.fork_fail = (grpc.StatusCode.INTERNAL, "fork boom")
            with pytest.raises(RpcError, match="fork boom"):
                fleet.fork_with_snapshot("seed-82", 2, id_prefix="bad")
            fakes.environments.fork_fail = None
            assert fleet.release_all() == 0
            assert fleet.running_per_pool() == {}

            # Partial post-RPC failure closes built runtimes, deletes all copies, frees slots.
            orig_build = fleet._build_runtime
            calls = 0
            closed: list[str] = []

            def _fail_second(raw_inst):
                nonlocal calls
                calls += 1
                if calls == 2:
                    raise RuntimeError("runtime setup boom")
                rt, dp = orig_build(raw_inst)
                orig_close = rt.close

                def _track_close():
                    closed.append(raw_inst.instance_id)
                    orig_close()

                rt.close = _track_close  # type: ignore[method-assign]
                return rt, dp

            fleet._build_runtime = _fail_second  # type: ignore[method-assign]
            try:
                with pytest.raises(RuntimeError, match="runtime setup boom"):
                    fleet.fork_with_snapshot("seed-82", 3, id_prefix="part")
            finally:
                fleet._build_runtime = orig_build  # type: ignore[method-assign]

            assert closed == ["part-0"]
            for i in range(3):
                assert ("ate-env", f"part-{i}") not in fakes.environments.environments
            assert fleet.release_all() == 0
            assert fleet.running_per_pool() == {}
        assert report.phases["fork"][0] == 3

        # Teardown reaps forked handles left open, and snapshot_id clears stale tracking.
        src = fleet.acquire(Task(id="src", image=IMG_A))
        assert isinstance(src, SandboxHandle)
        src.snapshot("reused", shared=False)
        del fakes.environments.snapshots[("ate-env", "reused")]
        fakes.environments.snapshot_borrowers.pop(("ate-env", "reused"), None)
        forked = fleet.fork_with_snapshot(src, 1, ids=["left-0"], snapshot_id="reused")
        assert forked.source_tag == "reused"
        td = fleet.teardown(verify=True)
        assert td is not None and td.clean and td.checked == 2

    await _with_fleet(
        client.endpoint, _run, run_id="run-82-err", max_running_per_pool=4
    )
    assert ("ate-env", "left-0") not in fakes.environments.environments
    assert ("ate-env", "reused") in fakes.environments.snapshots


async def test_fl82_fleet_fork_pool_limits_and_overlapping_reap(fake_stack, monkeypatch):
    """FL-82: atomic multi-slot pool limits, selector resolution, and reap-overlap ownership."""
    cfg = FleetConfig(
        backend="mock",
        max_running_per_pool={"d0": 3, "d1": 2, "default": 3},
        placement={IMG_A: {"ate-env/domain": "d0"}},
        acquire_timeout_s=10.0,
    )
    with SandboxFleet(cfg) as fleet:
        src = fleet.acquire(Task(id="src", image=IMG_A))
        assert isinstance(src, SandboxHandle)
        src.snapshot("snap-p", shared=True)
        assert fleet.running_per_pool() == {"ate-env/domain=d0": 1}

        # Inherits source handle's d0 pool when worker_selector is omitted.
        d0_copies = fleet.fork(src, 2)
        assert fleet.running_per_pool() == {"ate-env/domain=d0": 3}

        # Explicit worker_selector picks d1; count=0 uses len(ids).
        d1_copies = fleet.fork(src, ids=["d1-a", "d1-b"], worker_selector={"ate-env/domain": "d1"})
        assert fleet.running_per_pool() == {"ate-env/domain=d0": 3, "ate-env/domain=d1": 2}

        # Snapshot source without worker_selector uses "default".
        def_copies = fleet.fork("snap-p", 2)
        assert fleet.running_per_pool()["default"] == 2

        # count > cap fails fast without waiting acquire_timeout_s (10 s).
        t0 = time.monotonic()
        with pytest.raises(SandboxStartError, match="cannot satisfy") as err:
            fleet.fork("snap-p", 4)
        assert time.monotonic() - t0 < 1.0
        assert err.value.reason == START_FAILURE_NO_CAPACITY
        assert isinstance(err.value.__cause__, TimeoutError)

        # Invalid count=100 reaches backend and raises InvalidArgumentError.
        with pytest.raises(InvalidArgumentError):
            fleet.fork("snap-p", 100)

        fleet.release([*d0_copies, *d1_copies, *def_copies, src])
        assert fleet.running_per_pool() == {}

        # Two concurrent fork(2) calls on cap 3 do not deadlock via hold-and-wait.
        def _fork_and_release(i: int) -> int:
            hs = fleet.fork("snap-p", 2, id_prefix=f"c{i}")
            time.sleep(0.02)
            fleet.release(hs)
            return len(hs)

        with ThreadPoolExecutor(max_workers=2) as ex:
            assert list(ex.map(_fork_and_release, (0, 1))) == [2, 2]
        assert fleet.running_per_pool() == {}

    # Cancelling a head count=2 waiter wakes a queued count=1 waiter immediately.
    limiter = PoolRunningLimiter()
    held, _ = await limiter.acquire_async("p", 2, 1.0)
    big = asyncio.create_task(limiter.acquire_many_async("p", 2, 2, 5.0))
    await asyncio.sleep(0)
    small = asyncio.create_task(limiter.acquire_async("p", 2, 5.0))
    await asyncio.sleep(0)
    assert not big.done() and not small.done()
    big.cancel()
    with pytest.raises(asyncio.CancelledError):
        await big
    small_lease, waited = await asyncio.wait_for(small, timeout=1.0)
    assert waited is True
    limiter.release(held)
    limiter.release(small_lease)
    assert limiter.running_counts() == {}

    # Multi-slot timeout reports the actual reserved count (sync and async).
    h_two, _ = limiter.acquire_many_sync("p", 3, 2, 1.0)
    with pytest.raises(SandboxStartError, match=r"\(2 of 3 reserved\)"):
        limiter.acquire_many_sync("p", 3, 2, 0.02)
    with pytest.raises(SandboxStartError, match=r"\(2 of 3 reserved\)"):
        await limiter.acquire_many_async("p", 3, 2, 0.02)
    for lid in h_two:
        limiter.release(lid)
    assert limiter.running_counts() == {}

    # Fork overlapping its own run's reap owns copies under WARM_POOL_RUN_ID (AC-15.10).
    client, fakes = fake_stack
    _seed_snapshot(fakes, "reap-snap")
    driver = SubstrateBackendDriver(client=client, atespace="ate-env")
    entered = asyncio.Event()
    proceed = asyncio.Event()
    orig_fork = client.fork_with_snapshot

    async def _paused_fork(*args, **kwargs):
        entered.set()
        await proceed.wait()
        return await orig_fork(*args, **kwargs)

    monkeypatch.setattr(client, "fork_with_snapshot", _paused_fork)
    try:
        fork_task = asyncio.create_task(
            driver.fork_async("run-a", 2, source_snapshot="reap-snap", id_prefix="ov")
        )
        await entered.wait()
        await driver.reap_async("run-a")
        proceed.set()
        insts, _tag = await fork_task
        for inst in insts:
            assert driver._owned_actors[inst.instance_id].run_id == WARM_POOL_RUN_ID
        # A later reap of a different run deletes them.
        assert await driver.reap_async("run-b") == 2
        assert ("ate-env", "ov-0") not in fakes.environments.environments
        assert ("ate-env", "ov-1") not in fakes.environments.environments

        # Finished close_async() mid-RPC owns copies under WARM_POOL_RUN_ID.
        entered.clear()
        proceed.clear()
        t_ca = asyncio.create_task(
            driver.fork_async("r1", 1, source_snapshot="reap-snap", id_prefix="ca")
        )
        await entered.wait()
        await driver.close_async()
        proceed.set()
        insts_ca, _ = await t_ca
        assert driver._owned_actors[insts_ca[0].instance_id].run_id == WARM_POOL_RUN_ID
        assert await driver.reap_async("r2") == 1
        assert ("ate-env", "ca-0") not in fakes.environments.environments

        # Active close_async() (both fork started before and fork started during close).
        quiesce_entered = asyncio.Event()
        quiesce_proceed = asyncio.Event()
        orig_quiesce = driver._quiesce

        async def _paused_quiesce(cancel_calls: bool) -> None:
            quiesce_entered.set()
            await quiesce_proceed.wait()
            await orig_quiesce(cancel_calls)

        with monkeypatch.context() as mp:
            mp.setattr(driver, "_quiesce", _paused_quiesce)
            entered.clear()
            proceed.clear()
            t_before = asyncio.create_task(
                driver.fork_async("r1", 1, source_snapshot="reap-snap", id_prefix="cb")
            )
            await entered.wait()
            close_task = asyncio.create_task(driver.close_async())
            await quiesce_entered.wait()
            assert driver._closing is True
            proceed.set()
            insts_before, _ = await t_before
            insts_during, _ = await driver.fork_async(
                "r1", 1, source_snapshot="reap-snap", id_prefix="cd"
            )
            quiesce_proceed.set()
            await close_task
        assert driver._owned_actors[insts_before[0].instance_id].run_id == WARM_POOL_RUN_ID
        assert driver._owned_actors[insts_during[0].instance_id].run_id == WARM_POOL_RUN_ID
        assert await driver.reap_async("r2") == 2

        # Finished close() on no-runner injected-client driver, and with a runner.
        for with_runner, prefix in ((False, "csn"), (True, "csr")):
            if with_runner:
                driver._get_loop_runner()
            else:
                assert driver._loop_runner is None
            entered.clear()
            proceed.clear()
            t_cs = asyncio.create_task(
                driver.fork_async("r1", 1, source_snapshot="reap-snap", id_prefix=prefix)
            )
            await entered.wait()
            await asyncio.to_thread(driver.close)
            proceed.set()
            insts_cs, _ = await t_cs
            assert driver._owned_actors[insts_cs[0].instance_id].run_id == WARM_POOL_RUN_ID
            assert await driver.reap_async("r2") == 1
            assert ("ate-env", f"{prefix}-0") not in fakes.environments.environments

        # Fork inside _ttl.close_async(), and fork starting during close_async()
        # and finishing after close_async() exits.
        ttl_a_entered = asyncio.Event()
        ttl_a_proceed = asyncio.Event()
        orig_ttl_close_async = driver._ttl.close_async

        async def _paused_ttl_close_async() -> None:
            ttl_a_entered.set()
            await ttl_a_proceed.wait()
            await orig_ttl_close_async()

        with monkeypatch.context() as mp:
            mp.setattr(driver._ttl, "close_async", _paused_ttl_close_async)
            close_a = asyncio.create_task(driver.close_async())
            try:
                await ttl_a_entered.wait()
                assert driver._closing is False and driver._active_closes == 1
                proceed.set()
                insts_ttl_a, _ = await driver.fork_async(
                    "r1", 1, source_snapshot="reap-snap", id_prefix="cta"
                )
                entered.clear()
                proceed.clear()
                t_straddle_a = asyncio.create_task(
                    driver.fork_async("r1", 1, source_snapshot="reap-snap", id_prefix="cxa")
                )
                await entered.wait()
            finally:
                ttl_a_proceed.set()
                await close_a
            assert driver._closing is False and driver._active_closes == 0
            proceed.set()
            insts_straddle_a, _ = await t_straddle_a
        assert driver._owned_actors[insts_ttl_a[0].instance_id].run_id == WARM_POOL_RUN_ID
        assert driver._owned_actors[insts_straddle_a[0].instance_id].run_id == WARM_POOL_RUN_ID
        assert await driver.reap_async("r2") == 2

        # Fork inside _ttl.close_sync(), and fork starting during close() and
        # finishing after close() exits.
        ttl_s_entered = threading.Event()
        ttl_s_proceed = threading.Event()
        orig_ttl_close_sync = driver._ttl.close_sync

        def _paused_ttl_close_sync() -> None:
            ttl_s_entered.set()
            ttl_s_proceed.wait(timeout=5.0)
            orig_ttl_close_sync()

        with monkeypatch.context() as mp:
            mp.setattr(driver._ttl, "close_sync", _paused_ttl_close_sync)
            close_s = asyncio.create_task(asyncio.to_thread(driver.close))
            try:
                assert await asyncio.to_thread(ttl_s_entered.wait, 2.0)
                assert driver._closing is False and driver._active_closes == 1
                proceed.set()
                insts_ttl_s, _ = await driver.fork_async(
                    "r1", 1, source_snapshot="reap-snap", id_prefix="cts"
                )
                entered.clear()
                proceed.clear()
                t_straddle_s = asyncio.create_task(
                    driver.fork_async("r1", 1, source_snapshot="reap-snap", id_prefix="cxs")
                )
                await entered.wait()
            finally:
                ttl_s_proceed.set()
                await close_s
            assert driver._closing is False and driver._active_closes == 0
            proceed.set()
            insts_straddle_s, _ = await t_straddle_s
        assert driver._owned_actors[insts_ttl_s[0].instance_id].run_id == WARM_POOL_RUN_ID
        assert driver._owned_actors[insts_straddle_s[0].instance_id].run_id == WARM_POOL_RUN_ID
        assert await driver.reap_async("r2") == 2

        # Fork during a second overlapping close_async() after the first exits.
        q_gates: list[tuple[asyncio.Event, asyncio.Event]] = [
            (asyncio.Event(), asyncio.Event()),
            (asyncio.Event(), asyncio.Event()),
        ]
        q_idx = 0

        async def _two_quiesce(cancel_calls: bool) -> None:
            nonlocal q_idx
            gate_in, gate_go = q_gates[q_idx]
            q_idx += 1
            gate_in.set()
            await gate_go.wait()
            await orig_quiesce(cancel_calls)

        with monkeypatch.context() as mp:
            mp.setattr(driver, "_quiesce", _two_quiesce)
            c1 = asyncio.create_task(driver.close_async())
            c2 = asyncio.create_task(driver.close_async())
            try:
                await q_gates[0][0].wait()
                await q_gates[1][0].wait()
                q_gates[0][1].set()
                await c1
                assert driver._closing is False and driver._active_closes == 1
                proceed.set()
                insts_overlap, _ = await driver.fork_async(
                    "r1", 1, source_snapshot="reap-snap", id_prefix="co2"
                )
            finally:
                q_gates[0][1].set()
                q_gates[1][1].set()
                await asyncio.gather(c1, c2, return_exceptions=True)
        assert driver._active_closes == 0
        assert driver._owned_actors[insts_overlap[0].instance_id].run_id == WARM_POOL_RUN_ID
        assert await driver.reap_async("r2") == 1

        # A failing begin_close() still decrements _active_closes.
        def _boom_begin_close() -> None:
            raise RuntimeError("begin_close boom")

        with monkeypatch.context() as mp:
            mp.setattr(driver._ttl, "begin_close", _boom_begin_close)
            with pytest.raises(RuntimeError, match="begin_close boom"):
                await driver.close_async()
            with pytest.raises(RuntimeError, match="begin_close boom"):
                driver.close()
        assert driver._active_closes == 0

        # Fork started after close() completed keeps its own run_id.
        insts_after, _ = await driver.fork_async(
            "r1", 1, source_snapshot="reap-snap", id_prefix="ok"
        )
        assert driver._owned_actors[insts_after[0].instance_id].run_id == "r1"
        assert await driver.reap_async("r1") == 1
    finally:
        await driver.close_async()


async def test_fl82_fleet_fork_lease_cleanup_and_ttl_ordering(fake_stack, monkeypatch):
    """FL-82: fork lease cleanup on bad returns, invalid-arg cap bypass, and TTL ordering."""

    class _WeirdForkMock(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.mode = "normal"

        def fork(self, run_id: str, count: int = 0, **kwargs: Any):
            if self.mode == "non_iter":
                return 123, "seed"
            if self.mode == "gen_raise":
                c0 = self.acquire("tmpl", run_id)

                def _gen():
                    yield c0
                    raise RuntimeError("gen boom")

                return _gen(), "seed"
            if self.mode == "more":
                return [self.acquire("tmpl", run_id) for _ in range(3)], "seed"
            if self.mode == "fewer":
                return [self.acquire("tmpl", run_id)], "seed"
            if self.mode == "diff_tag":
                return [self.acquire("tmpl", run_id)], "s-actual"
            return super().fork(run_id, count, **kwargs)

    # Sync lease cleanup, source_tag != snapshot_id, and count mismatch.
    sdrv = _WeirdForkMock()
    with SandboxFleet(FleetConfig(backend="mock", max_running_per_pool=2), driver=sdrv) as sf:
        seed = sf.acquire(Task(id="seed", image="img"))
        assert isinstance(seed, SandboxHandle)
        seed.snapshot("seed", shared=True)
        sf.release(seed)

        for bad_ids in (memoryview(b"a"), [123], [[]], range(1)):
            with pytest.raises(ValidationError):
                sf.fork("seed", ids=bad_ids)  # type: ignore[arg-type]

        sdrv.mode = "non_iter"
        with pytest.raises(TypeError):
            sf.fork_with_snapshot("seed", 2)
        assert sf.running_per_pool() == {}

        sdrv.mode = "gen_raise"
        with pytest.raises(RuntimeError, match="gen boom"):
            sf.fork_with_snapshot("seed", 2)
        assert sf.running_per_pool() == {} and sdrv.instances == {}

        sdrv.mode = "more"
        with pytest.raises(SandboxProtocolError, match="3 sandboxes with 2 reserved"):
            sf.fork_with_snapshot("seed", 2)
        assert sf.running_per_pool() == {} and sdrv.instances == {} and sf.release_all() == 0

        sdrv.mode = "fewer"
        fewer = sf.fork_with_snapshot("seed", 2)
        assert len(fewer.handles) == 1 and sf.running_per_pool() == {"default": 1}
        sf.release(fewer.handles)
        assert sf.running_per_pool() == {} and sdrv.instances == {}

        sdrv.mode = "normal"
        src = sf.acquire(Task(id="src", image="img"))
        assert isinstance(src, SandboxHandle)
        src.snapshot("s-req", shared=False)
        src.snapshot("s-actual", shared=False)
        with monkeypatch.context() as mp:
            def _interrupt(*_a, **_kw):
                raise KeyboardInterrupt

            mp.setattr(sf, "_record_snapshot", _interrupt)
            with pytest.raises(KeyboardInterrupt):
                sf.fork_with_snapshot(src, 1, ids=["ki-0"], snapshot_id="s-int")
        assert "ki-0" not in sdrv.instances and sf.running_per_pool() == {"default": 1}

        sdrv.mode = "diff_tag"
        diff = sf.fork_with_snapshot(src, 1, snapshot_id="s-req")
        assert diff.source_tag == "s-actual"
        sf.teardown()
        assert sf.running_per_pool() == {}
        assert "s-req" in sdrv.snapshots and "s-actual" in sdrv.snapshots

    # Async lease cleanup, source_tag != snapshot_id, and count mismatch.
    adrv = _WeirdForkMock()
    af = AsyncSandboxFleet(FleetConfig(backend="mock", max_running_per_pool=2), driver=adrv)
    try:
        aseed = await af.acquire(Task(id="seed", image="img"))
        await aseed.snapshot_async("seed", shared=True)
        await af.release(aseed)

        adrv.mode = "non_iter"
        with pytest.raises(TypeError):
            await af.fork_with_snapshot("seed", 2)
        assert af.running_per_pool() == {}

        adrv.mode = "gen_raise"
        with pytest.raises(RuntimeError, match="gen boom"):
            await af.fork_with_snapshot("seed", 2)
        assert af.running_per_pool() == {} and adrv.instances == {}

        adrv.mode = "more"
        with pytest.raises(SandboxProtocolError, match="3 sandboxes with 2 reserved"):
            await af.fork_with_snapshot("seed", 2)
        assert af.running_per_pool() == {} and adrv.instances == {}

        adrv.mode = "fewer"
        afewer = await af.fork_with_snapshot("seed", 2)
        assert len(afewer.handles) == 1 and af.running_per_pool() == {"default": 1}
        await af.release(afewer.handles[0])
        assert af.running_per_pool() == {} and adrv.instances == {}

        adrv.mode = "normal"
        asrc = await af.acquire(Task(id="src", image="img"))
        await asrc.snapshot_async("s-req", shared=False)
        await asrc.snapshot_async("s-actual", shared=False)
        with monkeypatch.context() as mp:
            def _interrupt_a(*_a, **_kw):
                raise KeyboardInterrupt

            mp.setattr(af._fleet, "_record_snapshot", _interrupt_a)
            with pytest.raises(KeyboardInterrupt):
                await af.fork_with_snapshot(asrc, 1, ids=["aki-0"], snapshot_id="s-int")
        assert "aki-0" not in adrv.instances and af.running_per_pool() == {"default": 1}

        adrv.mode = "diff_tag"
        await af.fork_with_snapshot(asrc, 1, snapshot_id="s-req")
        await af.teardown()
        assert af.running_per_pool() == {}
        assert "s-req" in adrv.snapshots and "s-actual" in adrv.snapshots
    finally:
        await af.close_async()

    # Invalid backend-checked combinations skip slot reservation when count > limit.
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    _seed_snapshot(fakes, "ttl-snap")
    invalid_calls: list[dict[str, Any]] = [
        {"count": 2, "ids": ["a", "a"]},
        {"count": 2, "ids": ["a", "b"], "id_prefix": "p"},
        {"count": 2, "snapshot_id": "s2"},
    ]
    with SandboxFleet(FleetConfig(backend="mock", max_running_per_pool=1), driver=sdrv) as mf:
        sdrv.mode = "normal"
        for kw in invalid_calls:
            with pytest.raises(InvalidArgumentError):
                mf.fork("seed", **kw)
            assert mf.running_per_pool() == {}

    asub_cap = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, max_running_per_pool=1),
        driver=SubstrateBackendDriver(client=client, atespace="ate-env"),
    )
    try:
        for kw in invalid_calls:
            with pytest.raises(InvalidArgumentError):
                await asub_cap.fork("ttl-snap", **kw)
            assert asub_cap.running_per_pool() == {}
    finally:
        await asub_cap.close_async()

    # fork before acquire without setup() on injected drivers with time_to_live_s=120.
    def _seed_mock() -> MockBackendDriver:
        d = MockBackendDriver()
        r = d.acquire("tmpl", "seed")
        d.create_snapshot("ms", r.instance_id)
        d.release(r.instance_id)
        return d

    md_sync = _seed_mock()
    with SandboxFleet(FleetConfig(backend="mock", time_to_live_s=120), driver=md_sync) as f_ms:
        fc = f_ms.fork("ms", 1)
        ac = f_ms.acquire(Task(id="a", image="img"))
        assert isinstance(ac, SandboxHandle)
        assert "time_to_live_s" not in md_sync.instances[fc[0].sandbox_id].metadata
        assert md_sync.instances[ac.sandbox_id].metadata["time_to_live_s"] == 120.0

    md_async = _seed_mock()
    f_ma = AsyncSandboxFleet(FleetConfig(backend="mock", time_to_live_s=120), driver=md_async)
    try:
        afc = await f_ma.fork("ms", 1)
        aac = await f_ma.acquire(Task(id="a", image="img"))
        assert "time_to_live_s" not in md_async.instances[afc[0].sandbox_id].metadata
        assert md_async.instances[aac.sandbox_id].metadata["time_to_live_s"] == 120.0
        await f_ma.teardown()
    finally:
        await f_ma.close_async()

    def _sync_sub_ttl() -> None:
        sub_d = SubstrateBackendDriver(api_endpoint=client.endpoint, atespace="ate-env")
        fl = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, time_to_live_s=120),
            driver=sub_d,
        )
        try:
            fc = fl.fork("ttl-snap", 1, id_prefix="st")
            ac = fl.acquire(Task(id="a", image=IMG_A))
            assert isinstance(ac, SandboxHandle)
            assert not sub_d._sync(sub_d._ttl.is_tracked_async(fc[0].sandbox_id))
            assert sub_d._sync(sub_d._ttl.is_tracked_async(ac.sandbox_id))
        finally:
            fl.close()

    await asyncio.to_thread(_sync_sub_ttl)

    asub_d = SubstrateBackendDriver(client=client, atespace="ate-env")
    f_as = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, time_to_live_s=120),
        driver=asub_d,
    )
    try:
        afc = await f_as.fork("ttl-snap", 1, id_prefix="at")
        aac = await f_as.acquire(Task(id="a", image=IMG_A))
        assert not await asub_d._ttl.is_tracked_async(afc[0].sandbox_id)
        assert await asub_d._ttl.is_tracked_async(aac.sandbox_id)
        await f_as.teardown()
    finally:
        await f_as.close_async()

    # Concurrent fork and acquire on an injected SubstrateBackendDriver with TTL.
    asub_c = SubstrateBackendDriver(client=client, atespace="ate-env")
    f_ac = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, time_to_live_s=120),
        driver=asub_c,
    )
    try:
        cfc, cac = await asyncio.gather(
            f_ac.fork("ttl-snap", 1, id_prefix="ct"),
            f_ac.acquire(Task(id="ca", image=IMG_A)),
        )
        assert len(cfc) == 1 and await asub_c._ttl.is_tracked_async(cac.sandbox_id)
        await f_ac.teardown()
    finally:
        await f_ac.close_async()

    # Exhausted feature-check budget raises SandboxStartError without reserving slots.
    class _SlowTtlMock(MockBackendDriver):
        def check_time_to_live(self) -> None:
            time.sleep(0.08)

    slow_s = _SlowTtlMock()
    with SandboxFleet(
        FleetConfig(
            backend="mock", time_to_live_s=120, acquire_timeout_s=0.03, max_running_per_pool=1
        ),
        driver=slow_s,
    ) as fs:
        with pytest.raises(SandboxStartError) as to_err:
            fs.fork("missing", 1)
        assert isinstance(to_err.value.__cause__, TimeoutError)
        assert fs.running_per_pool() == {}

    slow_a = _SlowTtlMock()
    fa = AsyncSandboxFleet(
        FleetConfig(
            backend="mock", time_to_live_s=120, acquire_timeout_s=0.03, max_running_per_pool=1
        ),
        driver=slow_a,
    )
    try:
        with pytest.raises(SandboxStartError) as ato_err:
            await fa.fork("missing", 1)
        assert isinstance(ato_err.value.__cause__, TimeoutError)
        assert fa.running_per_pool() == {}
    finally:
        await fa.close_async()


# ---------------------------------------------------------------------------
# FL-83: list_snapshots, delete_snapshot, and MockBackendDriver
# ---------------------------------------------------------------------------


async def test_fl83_fleet_list_and_delete_snapshots(fake_stack):
    """FL-83: list_snapshots and delete_snapshot delegate, propagate errors, and evict."""
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    setup_calls = 0

    def _setup(task: Task, handle: SandboxHandle) -> None:
        nonlocal setup_calls
        setup_calls += 1

    def _run(fleet: SandboxFleet) -> None:
        task = Task(id="t1", image=IMG_A)
        snap = fleet.ensure_task_snapshot(task, name="s-cached", labels={"kind": "a"})
        assert setup_calls == 1
        _seed_snapshot(fakes, "fork-0001", origin=env_pb2.SNAPSHOT_ORIGIN_FORK)
        _seed_snapshot(fakes, "s-other", labels={"kind": "b"})

        page = fleet.list_snapshots()
        assert isinstance(page, SnapshotPage)
        assert [s.id for s in page.snapshots] == ["s-cached", "s-other"]

        with_internal = fleet.list_snapshots(include_internal=True)
        assert [s.id for s in with_internal.snapshots] == ["fork-0001", "s-cached", "s-other"]

        filtered = fleet.list_snapshots(label_selector={"kind": "a"})
        assert [s.id for s in filtered.snapshots] == ["s-cached"]

        # Borrower blocks delete(force=False) with FailedPreconditionError.
        borrower = fleet.acquire(Task(id="b", image=IMG_A), source_snapshot=snap.id)
        assert isinstance(borrower, SandboxHandle)
        with pytest.raises(FailedPreconditionError):
            fleet.delete_snapshot("s-cached")
        # Still cached after failed delete.
        assert fleet.ensure_task_snapshot(task).id == "s-cached"
        assert setup_calls == 1

        # force=True deletes, drops tracking, and evicts cache.
        assert fleet.delete_snapshot("s-cached", force=True) is None
        fleet.release(borrower)
        snap2 = fleet.ensure_task_snapshot(task, name="s-cached-2")
        assert snap2.id == "s-cached-2" and setup_calls == 2

        # NotFoundError propagates and also drops tracking and evicts cache.
        del fakes.environments.snapshots[("ate-env", "s-cached-2")]
        with pytest.raises(NotFoundError):
            fleet.delete_snapshot("s-cached-2")
        fakes.environments.snapshot_deleted_call_ids.clear()
        fleet.teardown()
        assert fakes.environments.snapshot_deleted_call_ids == []

        snap3 = fleet.ensure_task_snapshot(task, name="s-cached-3")
        assert snap3.id == "s-cached-3" and setup_calls == 3

    await _with_fleet(
        client.endpoint, _run, run_id="run-83", task_setup_snapshot=_setup
    )

    # Unhashable snapshot name skips tracking lookup and reaches the backend.
    with SandboxFleet(FleetConfig(backend="mock")) as mf:
        with pytest.raises(InvalidArgumentError):
            mf.delete_snapshot([])  # type: ignore[arg-type]
    amf = AsyncSandboxFleet(FleetConfig(backend="mock"))
    try:
        with pytest.raises(InvalidArgumentError):
            await amf.delete_snapshot([])  # type: ignore[arg-type]
    finally:
        await amf.close_async()


async def test_fl83_fleet_list_snapshots_pagination(fake_stack):
    """FL-83: list_snapshots passes page_size and page_token through across pages."""
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    for i in range(5):
        _seed_snapshot(fakes, f"snap-{i}", labels={"grp": "even" if i % 2 == 0 else "odd"})

    def _run(fleet: SandboxFleet) -> None:
        seen: list[str] = []
        token = ""
        while True:
            page = fleet.list_snapshots(page_size=2, page_token=token)
            seen.extend(s.id for s in page.snapshots)
            token = page.next_page_token
            if not token:
                break
        assert seen == [f"snap-{i}" for i in range(5)]
        assert fakes.environments.snapshot_list_page_sizes == [2, 2, 2]

        fakes.environments.snapshot_list_page_sizes.clear()
        evens: list[str] = []
        token = ""
        while True:
            page = fleet.list_snapshots(
                label_selector={"grp": "even"}, page_size=2, page_token=token
            )
            evens.extend(s.id for s in page.snapshots)
            token = page.next_page_token
            if not token:
                break
        assert evens == ["snap-0", "snap-2", "snap-4"]
        assert fakes.environments.snapshot_list_page_sizes == [2, 2]

    await _with_fleet(client.endpoint, _run, run_id="run-83-page")


def test_fl83_mock_backend_snapshot_and_fork():
    """FL-83: MockBackendDriver implements snapshot/fork semantics and thread safety."""
    driver = MockBackendDriver(atespace="ns-1", time_to_live_s=120.0)
    driver.configure_labels("r1", "o1", {"env": "test"})
    src = driver.acquire("tmpl-a", "r1", egress_policy=PYPI)
    src.metadata["worker_selector"] = {"ate-env/domain": "d0"}

    # create_snapshot validation and duplicate error (RpcError ALREADY_EXISTS).
    with pytest.raises(InvalidArgumentError):
        driver.create_snapshot("BAD", src.instance_id)
    with pytest.raises(InvalidArgumentError):
        driver.create_snapshot("fork-reserved", src.instance_id)
    with pytest.raises(InvalidArgumentError):
        driver.create_snapshot("s1", "BAD_ENV")
    with pytest.raises(InvalidArgumentError):
        driver.create_snapshot("s1", src.instance_id, time_to_live=-1)
    with pytest.raises(InvalidArgumentError):
        driver.create_snapshot("s1", src.instance_id, time_to_live=timedelta(days=200_000))
    with pytest.raises(TypeError):
        driver.create_snapshot("s1", src.instance_id, time_to_live=True)
    with pytest.raises(ValueError):
        driver.create_snapshot("s1", src.instance_id, time_to_live=1e-9)
    with pytest.raises(InvalidArgumentError):
        driver.create_snapshot("s1", src.instance_id, labels={f"k{i}": "v" for i in range(33)})
    with pytest.raises(InvalidArgumentError):
        driver.create_snapshot("s1", src.instance_id, labels=[])  # type: ignore[arg-type]
    with pytest.raises(NotFoundError):
        driver.create_snapshot("s1", "missing-env")

    s1 = driver.create_snapshot("s1", src.instance_id, time_to_live=60, labels={"a": "1", "e": ""})
    assert s1.atespace == "ns-1" and s1.expire_time is not None
    assert s1.template == Template(name="tmpl-a", atespace="ns-1")
    # Returned labels are unaliased.
    assert isinstance(s1.labels, dict)
    s1.labels["mutated"] = "x"
    assert "mutated" not in driver.snapshots["s1"].labels

    s0 = driver.create_snapshot("s0", src.instance_id, time_to_live=0, labels={"a": "1"})
    assert s0.expire_time is None
    with pytest.raises(RpcError) as dup:
        driver.create_snapshot("s1", src.instance_id)
    assert dup.value.code == grpc.StatusCode.ALREADY_EXISTS

    # fork validation, snapshot_id, snapshot_time_to_live, worker_selector, and borrowers.
    for bad_kw in (
        {"count": 1},
        {"count": 1, "source_environment_id": src.instance_id, "source_snapshot": "s1"},
        {"count": 1, "source_snapshot": "s1", "snapshot_id": "x"},
        {"count": 1, "source_snapshot": "s1", "snapshot_time_to_live": 0},
        {"count": 1, "source_environment_id": src.instance_id, "snapshot_time_to_live": 0},
        {"count": 0, "source_snapshot": "s1"},
        {"count": 65, "source_snapshot": "s1"},
        {"count": 2, "source_snapshot": "s1", "ids": ["a", "a"]},
        {"count": 1, "source_snapshot": "s1", "ids": ["a"], "id_prefix": "p"},
        {"count": 1, "source_snapshot": "s1", "ids": ["BAD_ID"]},
        {"count": 1, "source_environment_id": src.instance_id, "snapshot_id": "fork-x"},
        {"count": 1, "source_environment_id": src.instance_id, "ids": ["BAD"], "snapshot_id": "s1"},
        {"count": 1, "source_environment_id": src.instance_id, "id_prefix": "BAD", "snapshot_id": "s1"},
        {"count": 1, "source_snapshot": "s1", "ids": [[]]},
        {"count": 1, "source_snapshot": "s1", "ids": memoryview(b"a")},
        {"count": 1, "source_snapshot": 123},
        {"count": 1, "source_environment_id": 123},
        {"count": 1, "source_environment_id": src.instance_id, "snapshot_id": 123},
        {"count": 1, "source_snapshot": "s1", "id_prefix": 123},
        {"count": 1, "source_snapshot": "s1", "worker_selector": "bad"},
        {"count": 1, "source_snapshot": "s1", "worker_selector": {1: "v"}},
        {"count": 1, "source_snapshot": "s1", "worker_selector": {"k": 1}},
    ):
        with pytest.raises(InvalidArgumentError):
            driver.fork("r1", **bad_kw)  # type: ignore[arg-type]

    with pytest.raises(NotFoundError):
        driver.fork("r1", 1, source_snapshot="nope")
    with pytest.raises(NotFoundError):
        driver.fork("r1", 1, source_environment_id="nope")

    copies, tag = driver.fork(
        "r1",
        source_environment_id=src.instance_id,
        ids=["f-0", "f-1"],
        snapshot_id="s2",
        snapshot_time_to_live=120,
    )
    assert tag == "s2" and driver.snapshots["s2"].expire_time is not None
    assert driver.snapshots["s2"].origin == SnapshotOrigin.USER
    for c in copies:
        assert c.metadata["worker_selector"] == {"ate-env/domain": "d0"}
        assert "labels" not in c.metadata and "time_to_live_s" not in c.metadata
        assert c.egress_policy == PYPI

    with pytest.raises(RpcError) as dup_copy:
        driver.fork("r1", 1, source_snapshot="s1", ids=["f-0"])
    assert dup_copy.value.code == grpc.StatusCode.ALREADY_EXISTS

    # Ephemeral fork-* tag + snapshot_time_to_live=0 with snapshot_id (no deadline).
    eph_copies, eph_tag = driver.fork("r1", 1, source_environment_id=src.instance_id, id_prefix="ep")
    assert eph_tag.startswith("fork-") and eph_copies[0].instance_id == "ep-0"
    assert driver.snapshots[eph_tag].origin == SnapshotOrigin.FORK
    zero_copies, _ = driver.fork(
        "r1",
        1,
        source_environment_id=src.instance_id,
        snapshot_id="s3",
        snapshot_time_to_live=0,
    )
    assert driver.snapshots["s3"].expire_time is None

    # Fork from snapshot with explicit selector and empty selector.
    sc, _ = driver.fork("r1", 1, source_snapshot="s1", worker_selector={"tier": "hot"})
    assert sc[0].metadata["worker_selector"] == {"tier": "hot"}
    assert sc[0].egress_policy is None
    sc2, _ = driver.fork("r1", 1, source_snapshot="s1")
    assert sc2[0].metadata["worker_selector"] == {}

    # Non-READY snapshot fails acquire and fork with FailedPreconditionError.
    driver.snapshots["s3"] = dataclasses.replace(
        driver.snapshots["s3"], status=SnapshotStatus.DELETING
    )
    with pytest.raises(FailedPreconditionError):
        driver.fork("r1", 1, source_snapshot="s3")
    with pytest.raises(SandboxStartError) as acq_err:
        driver.acquire("", "r1", source_snapshot="s3")
    assert isinstance(acq_err.value.__cause__, FailedPreconditionError)

    # list_snapshots: include_internal, exact "" vs absent label, paging, invalid tokens.
    assert [s.id for s in driver.list_snapshots().snapshots] == ["s0", "s1", "s2", "s3"]
    assert eph_tag in [s.id for s in driver.list_snapshots(include_internal=True).snapshots]
    assert [s.id for s in driver.list_snapshots(label_selector={"e": ""}).snapshots] == ["s1"]
    p1 = driver.list_snapshots(label_selector={"a": "1"}, page_size=1)
    assert [s.id for s in p1.snapshots] == ["s0"] and p1.next_page_token == "s0"
    p2 = driver.list_snapshots(label_selector={"a": "1"}, page_size=1, page_token=p1.next_page_token)
    assert [s.id for s in p2.snapshots] == ["s1"] and p2.next_page_token == ""
    # Unfiltered page_size=1 starts on fork-* (filtered out, empty page with token "1").
    up1 = driver.list_snapshots(page_size=1)
    assert up1.snapshots == () and up1.next_page_token == "1"
    with pytest.raises(InvalidArgumentError):
        driver.list_snapshots(page_size=-1)
    with pytest.raises(InvalidArgumentError):
        driver.list_snapshots(page_token="999")
    with pytest.raises(InvalidArgumentError):
        driver.list_snapshots(page_token="9" * 5000)
    with pytest.raises(InvalidArgumentError):
        driver.list_snapshots(label_selector={"a": "1"}, page_token="BAD_TOK")

    # delete_snapshot borrower tracking, force, and NotFoundError.
    with pytest.raises(FailedPreconditionError, match="f-0"):
        driver.delete_snapshot("s2")
    driver.release("f-0")
    driver.release("f-1")
    driver.delete_snapshot("s2")
    with pytest.raises(NotFoundError):
        driver.delete_snapshot("s2")
    with pytest.raises(FailedPreconditionError):
        driver.delete_snapshot("s1")
    driver.delete_snapshot("s1", force=True)
    assert "s1" not in driver.snapshots

    # Concurrent snapshot creation and fork are thread-safe.
    def _worker(i: int) -> str:
        driver.create_snapshot(f"th-{i}", src.instance_id)
        cs, _ = driver.fork("r1", 1, source_snapshot=f"th-{i}")
        driver.release(cs[0].instance_id)
        return f"th-{i}"

    with ThreadPoolExecutor(max_workers=8) as ex:
        created = list(ex.map(_worker, range(16)))
    assert all(name in driver.snapshots for name in created)
    for c in (*eph_copies, *zero_copies, *sc, *sc2):
        driver.release(c.instance_id)

    # Force-delete + recreate + warm claim does not attach a stale borrower to the new snapshot.
    driver.create_snapshot("s-re", src.instance_id)
    driver.warm_pool("", 1, source_snapshot="s-re")
    driver.delete_snapshot("s-re", force=True)
    driver.create_snapshot("s-re", src.instance_id)
    stale_claim = driver.acquire("", "r1", source_snapshot="s-re")
    assert stale_claim.metadata["claim_source"] == "warm_pool"
    driver.delete_snapshot("s-re")
    driver.release(stale_claim.instance_id)
    driver.reap("r1")

    # Deleting a recycled warm snapshot instance drops its idle slot and emits warm_remove.
    warm_events: list[tuple[str, Any]] = []

    class _ObsSpyMock(MockBackendDriver):
        def _observe(self, method: str, *args: Any) -> None:
            if method in ("warm_add", "warm_remove"):
                warm_events.append((method, args[0]))
            super()._observe(method, *args)

    spy = _ObsSpyMock()
    seed = spy.acquire("tmpl", "r1")
    spy.create_snapshot("s-rec", seed.instance_id)
    spy.release(seed.instance_id)
    spy.warm_pool("", 1, source_snapshot="s-rec")
    w = spy.acquire("", "r1", source_snapshot="s-rec")
    spy.release(w.instance_id, recycle=True)
    assert spy.pool_size("", source_snapshot="s-rec") == 1
    warm_events.clear()
    spy.release(w.instance_id, recycle=False)
    assert spy.pool_size("", source_snapshot="s-rec") == 0
    assert warm_events == [("warm_remove", 1)]
    assert w.instance_id not in spy._pooled_snapshot_instances

    # Once a recycled slot is claimed, releasing the old ID does not drop a newer slot.
    spy.warm_pool("", 1, source_snapshot="s-rec")
    w1 = spy.acquire("", "r1", source_snapshot="s-rec")
    spy.release(w1.instance_id, recycle=True)
    w2 = spy.acquire("", "r1", source_snapshot="s-rec")
    spy.warm_pool("", 1, source_snapshot="s-rec")
    warm_events.clear()
    spy.release(w1.instance_id, recycle=False)
    assert spy.pool_size("", source_snapshot="s-rec") == 1
    assert warm_events == []
    spy.release(w2.instance_id)

    # reap("r1") clears another run's recycled snapshot instance from _pooled_snapshot_instances.
    w_r2 = spy.acquire("", "r2", source_snapshot="s-rec")
    spy.release(w_r2.instance_id, recycle=True)
    assert w_r2.instance_id in spy._pooled_snapshot_instances
    spy.reap("r1")
    assert spy._pooled_snapshot_instances == set()
    assert spy.pool_size("", source_snapshot="s-rec") == 0


# ---------------------------------------------------------------------------
# FL-84: teardown and TeardownReport
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("label_environments", [False, True])
async def test_fl84_teardown_deletes_run_snapshots_and_spares_shared(
    fake_stack, label_environments
):
    """FL-84: teardown deletes run-owned snapshots after envs and warm pools, spares shared."""
    client, fakes = fake_stack
    fakes.environments.environment_store = label_environments

    def _run(fleet: SandboxFleet) -> None:
        h = fleet.acquire(Task(id="t1", image=IMG_A))
        assert isinstance(h, SandboxHandle)
        h.snapshot("owned-1")
        h.snapshot("shared-1", shared=True)
        # Keep an active borrower and a snapshot-keyed warm pool alive at teardown.
        _borrower = fleet.acquire(Task(id="b1", image=IMG_A), source_snapshot="owned-1")
        fleet.set_pool_replicas(SnapshotPoolKey("owned-1"), 2)
        fakes.environments.delete_order.clear()
        fakes.environments.snapshot_delete_forces.clear()
        # Simulate signal-handler teardown while _lock is held (FL-6).
        with fleet._lock:
            report = fleet.teardown(verify=True)
        assert report is not None and report.clean
        assert report.checked == 4
        assert report.snapshot_delete_failures == {}

    await _with_fleet(
        client.endpoint,
        _run,
        run_id="run-84",
        label_environments=label_environments,
    )
    kinds = [kind for kind, _ in fakes.environments.delete_order]
    assert kinds == ["env", "env", "env", "env", "snapshot"]
    assert fakes.environments.snapshot_delete_forces == [False]
    assert ("ate-env", "owned-1") not in fakes.environments.snapshots
    assert ("ate-env", "shared-1") in fakes.environments.snapshots

    # MockBackendDriver also drains borrowing snapshot warm pools before delete_snapshot.
    with SandboxFleet(FleetConfig(backend="mock", label_environments=label_environments)) as mf:
        assert isinstance(mf.backend, MockBackendDriver)
        mh = mf.acquire(Task(id="t", image="img"))
        assert isinstance(mh, SandboxHandle)
        mh.snapshot("m-owned")
        mh.snapshot("m-shared", shared=True)
        mf.set_pool_replicas(SnapshotPoolKey("m-owned"), 2)
        with pytest.raises(FailedPreconditionError):
            mf.delete_snapshot("m-owned")
        rep = mf.teardown(verify=True)
        assert rep is not None and rep.clean
        assert "m-owned" not in mf.backend.snapshots
        assert "m-shared" in mf.backend.snapshots


async def test_fl84_teardown_continues_past_snapshot_delete_error(fake_stack, monkeypatch):
    """FL-84: teardown treats NotFound as gone, continues past errors, and supports retry."""
    client, fakes = fake_stack

    def _run(fleet: SandboxFleet) -> None:
        h = fleet.acquire(Task(id="t1", image=IMG_A))
        assert isinstance(h, SandboxHandle)
        h.snapshot("s-gone")
        h.snapshot("s-fail")
        h.snapshot("s-ok")
        del fakes.environments.snapshots[("ate-env", "s-gone")]

        # When reap raises, snapshot deletion is skipped and snapshots stay tracked.
        fakes.environments.delete_fail.add(h.sandbox_id)
        with pytest.raises(InfrastructureError) as reap_err:
            fleet.teardown(verify=True)
        assert reap_err.value.teardown_report.surviving == (h.sandbox_id,)  # type: ignore[attr-defined]
        assert fakes.environments.snapshot_deleted_call_ids == []
        fakes.environments.delete_fail.clear()
        del fakes.environments.environments[("ate-env", h.sandbox_id)]

        # Next teardown skips s-gone (NotFound), records s-fail, and still deletes s-ok.
        fakes.environments.snapshot_delete_fail_codes["s-fail"] = (
            grpc.StatusCode.FAILED_PRECONDITION,
            "still borrowed",
        )
        rep1 = fleet.teardown(verify=True)
        assert rep1 is not None
        assert not rep1.clean
        assert rep1.surviving == ()
        assert set(rep1.snapshot_delete_failures) == {"s-fail"}
        assert "still borrowed" in rep1.snapshot_delete_failures["s-fail"]
        assert ("ate-env", "s-ok") not in fakes.environments.snapshots

        # Retry teardown deletes only s-fail (s-gone and s-ok were already dropped).
        fakes.environments.snapshot_delete_fail_codes.clear()
        fakes.environments.snapshot_deleted_call_ids.clear()
        rep2 = fleet.teardown(verify=True)
        assert rep2 is not None and rep2.clean
        assert fakes.environments.snapshot_deleted_call_ids == ["s-fail"]
        assert ("ate-env", "s-fail") not in fakes.environments.snapshots

    await _with_fleet(client.endpoint, _run, run_id="run-84-cont")

    # Teardown re-checks tracking generation and spares s-b recreated as shared=True (sync).
    sync_deleted: list[str] = []
    sf_ref: list[SandboxFleet] = []

    class _RecreateSyncMock(MockBackendDriver):
        def delete_snapshot(self, name: str, *, force: bool = False) -> None:
            sync_deleted.append(name)
            super().delete_snapshot(name, force=force)
            if name == "s-a":
                super().delete_snapshot("s-b", force=True)
                h2 = sf_ref[0].acquire(Task(id="h2", image="img"))
                assert isinstance(h2, SandboxHandle)
                h2.snapshot("s-b", shared=True)
                sf_ref[0].release(h2)

    rs_drv = _RecreateSyncMock()
    with SandboxFleet(FleetConfig(backend="mock"), driver=rs_drv) as sf:
        sf_ref.append(sf)
        sh = sf.acquire(Task(id="t", image="img"))
        assert isinstance(sh, SandboxHandle)
        sh.snapshot("s-a")
        sh.snapshot("s-b")
        rep = sf.teardown(verify=True)
        assert rep is not None and rep.clean
        assert sync_deleted == ["s-a"]
        assert "s-b" in rs_drv.snapshots

    # Same generation re-check on AsyncSandboxFleet.
    async_deleted: list[str] = []
    sa_started = asyncio.Event()
    sa_proceed = asyncio.Event()

    class _RecreateAsyncMock(MockBackendDriver):
        async def delete_snapshot_async(self, name: str, *, force: bool = False) -> None:
            async_deleted.append(name)
            if name == "s-a":
                sa_started.set()
                await sa_proceed.wait()
            super().delete_snapshot(name, force=force)

    ra_drv = _RecreateAsyncMock()
    af = AsyncSandboxFleet(FleetConfig(backend="mock"), driver=ra_drv)
    try:
        ah = await af.acquire(Task(id="t", image="img"))
        await ah.snapshot_async("s-a")
        await ah.snapshot_async("s-b")
        with monkeypatch.context() as mp:
            mp.setattr(async_fleet_mod, "_SNAPSHOT_OP_CONCURRENCY", 1)
            td_task = asyncio.create_task(af.teardown(verify=True))
            await sa_started.wait()
            ra_drv.delete_snapshot("s-b", force=True)
            ah2 = await af.acquire(Task(id="h2", image="img"))
            await ah2.snapshot_async("s-b", shared=True)
            await af.release(ah2)
            sa_proceed.set()
            arep = await td_task
        assert arep is not None and arep.clean
        assert async_deleted == ["s-a"]
        assert "s-b" in ra_drv.snapshots
    finally:
        await af.close_async()


def test_fl84_teardown_report_snapshot_delete_failures_and_clean():
    """FL-84: TeardownReport.snapshot_delete_failures is an unaliased dict and gates clean."""
    empty = TeardownReport(checked=0)
    assert empty.snapshot_delete_failures == {}
    assert type(empty.snapshot_delete_failures) is dict
    assert empty.clean is True
    assert dataclasses.asdict(empty) == {
        "checked": 0,
        "surviving": (),
        "by_status": {},
        "snapshot_delete_failures": {},
    }
    assert dataclasses.astuple(empty) == (0, (), {}, {})
    assert copy.deepcopy(empty) == empty
    assert pickle.loads(pickle.dumps(empty)) == empty
    assert json.dumps(empty.snapshot_delete_failures) == "{}"
    assert json.loads(json.dumps(dataclasses.asdict(empty)))["snapshot_delete_failures"] == {}
    empty_src: dict[str, str] = {}
    empty_from_src = TeardownReport(checked=0, snapshot_delete_failures=empty_src)
    empty_src["late"] = "err"
    assert empty_from_src.snapshot_delete_failures == {}

    src = {"s1": "FailedPreconditionError: borrowed"}
    with_fail = TeardownReport(checked=2, snapshot_delete_failures=src)
    src["s2"] = "other"
    assert type(with_fail.snapshot_delete_failures) is dict
    assert with_fail.snapshot_delete_failures == {"s1": "FailedPreconditionError: borrowed"}
    assert with_fail.clean is False
    as_d = dataclasses.asdict(with_fail)
    assert as_d["snapshot_delete_failures"] == {"s1": "FailedPreconditionError: borrowed"}
    as_d["snapshot_delete_failures"]["s3"] = "mut"
    assert with_fail.snapshot_delete_failures == {"s1": "FailedPreconditionError: borrowed"}
    assert dataclasses.astuple(with_fail) == (
        2,
        (),
        {},
        {"s1": "FailedPreconditionError: borrowed"},
    )
    copied = copy.deepcopy(with_fail)
    assert copied == with_fail
    assert copied.snapshot_delete_failures is not with_fail.snapshot_delete_failures
    assert pickle.loads(pickle.dumps(with_fail)) == with_fail
    assert json.loads(json.dumps(with_fail.snapshot_delete_failures)) == {
        "s1": "FailedPreconditionError: borrowed"
    }

    with_surv = TeardownReport(
        checked=1, surviving=("e1",), by_status={EnvironmentStatus.RUNNING: 1}
    )
    assert with_surv.clean is False
    both = dataclasses.replace(with_surv, snapshot_delete_failures={"s1": "err"})
    assert both.clean is False
    assert TeardownReport(checked=2, snapshot_delete_failures={"s1": "x"}) == TeardownReport(
        checked=2, snapshot_delete_failures={"s1": "x"}
    )


async def test_fl84_teardown_without_verify_logs_snapshot_delete_failure(fake_stack, caplog):
    """FL-84: teardown(verify=False) returns None and logs one warning per failed delete."""
    client, fakes = fake_stack

    def _run(fleet: SandboxFleet) -> None:
        h = fleet.acquire(Task(id="t1", image=IMG_A))
        assert isinstance(h, SandboxHandle)
        h.snapshot("s-bad-1")
        h.snapshot("s-bad-2")
        h.snapshot("s-good")
        fakes.environments.snapshot_delete_fail_codes["s-bad-1"] = (
            grpc.StatusCode.FAILED_PRECONDITION,
            "borrowed by ext-1",
        )
        fakes.environments.snapshot_delete_fail_codes["s-bad-2"] = (
            grpc.StatusCode.INTERNAL,
            "storage hiccup",
        )
        with caplog.at_level(logging.WARNING, logger="ate_env_rl.fleet"):
            caplog.clear()
            assert fleet.teardown() is None
            warns = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warns) == 2
        assert any("s-bad-1" in m and "borrowed by ext-1" in m for m in warns)
        assert any("s-bad-2" in m and "storage hiccup" in m for m in warns)
        assert ("ate-env", "s-good") not in fakes.environments.snapshots
        fakes.environments.snapshot_delete_fail_codes.clear()

    await _with_fleet(client.endpoint, _run, run_id="run-84-log")


# ---------------------------------------------------------------------------
# FL-85: reap_snapshots_by_label and reap_snapshots_by_label_async
# ---------------------------------------------------------------------------


async def test_fl85_reap_snapshots_by_label_sync_and_async(fake_stack):
    """FL-85: sync and async reap_snapshots_by_label page, filter, dry-run, and bound concurrency."""
    client, fakes = fake_stack
    fakes.environments.environment_store = True

    for i in range(105):
        _seed_snapshot(
            fakes,
            f"r1-a-{i:03d}",
            labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o1"},
        )
    _seed_snapshot(
        fakes, "r1-b-000", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o2"}
    )
    _seed_snapshot(fakes, "r2-000", labels={FLEET_RUN_ID_LABEL: "r2", FLEET_OWNER_LABEL: "o1"})
    _seed_snapshot(fakes, "shared-000", labels={"keep": "1"})
    _seed_snapshot(
        fakes,
        "fork-0000",
        labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o1"},
        origin=env_pb2.SNAPSHOT_ORIGIN_FORK,
    )

    # dry_run=True pages with page_size=100, include_internal=False, and deletes nothing.
    dry = await reap_snapshots_by_label_async(client, "r1", owner="o1", dry_run=True)
    assert dry.dry_run is True and dry.ok is True
    assert len(dry.matched) == 105 and dry.deleted == () and dry.already_gone == ()
    assert fakes.environments.snapshot_list_page_sizes == [100, 100]
    assert fakes.environments.last_list_snapshots_request is not None
    assert fakes.environments.last_list_snapshots_request.include_internal is False
    assert fakes.environments.snapshot_deleted_call_ids == []

    # Async reap with bounded concurrency=4 and wire delete_timeout_s.
    fakes.environments.snapshot_delete_delay_s = 0.005
    rep = await reap_snapshots_by_label_async(
        client, "r1", owner="o1", concurrency=4, delete_timeout_s=7.5
    )
    fakes.environments.snapshot_delete_delay_s = 0.0
    assert isinstance(rep, ReapReport) and rep.ok
    assert len(rep.deleted) == 105
    assert 1 <= fakes.environments.max_concurrent_snapshot_deletes <= 4
    assert all(f is False for f in fakes.environments.snapshot_delete_forces)
    assert len(fakes.environments.snapshot_delete_timeouts) == 105
    # Allow gRPC's small upward rounding on grpc-timeout (matches test_fleet_reap_by_label.py).
    assert all(
        t is not None and 0 < t <= 8.5 for t in fakes.environments.snapshot_delete_timeouts
    ), fakes.environments.snapshot_delete_timeouts[:5]
    assert ("ate-env", "r1-b-000") in fakes.environments.snapshots
    assert ("ate-env", "fork-0000") in fakes.environments.snapshots

    # Sync reap for the whole run_id deletes r1-b-000 and spares r2/shared/fork-*.
    sync_rep = await asyncio.to_thread(reap_snapshots_by_label, client.endpoint, "r1")
    assert sync_rep == ReapReport(matched=("r1-b-000",), deleted=("r1-b-000",))
    assert {sid for (_ns, sid) in fakes.environments.snapshots} == {
        "r2-000",
        "shared-000",
        "fork-0000",
    }


async def test_fl85_reap_snapshots_requires_feature_and_continues_on_error(fake_stack):
    """FL-85: validates before RPC, requires snapshot_policy, continues without retry."""
    client, fakes = fake_stack

    bad_cases: list[dict[str, Any]] = [
        {"run_id": ""},
        {"run_id": "   "},
        {"run_id": "r1", "owner": ""},
        {"run_id": "r1", "owner": "x" * 257},
        {"run_id": "r1", "atespace": ""},
        {"run_id": "r1", "dry_run": 1},
        {"run_id": "r1", "concurrency": 0},
        {"run_id": "r1", "concurrency": True},
        {"run_id": "r1", "delete_timeout_s": 0},
        {"run_id": "r1", "delete_timeout_s": float("nan")},
        {"run_id": "r1", "delete_timeout_s": float("inf")},
        {"run_id": "r1", "delete_timeout_s": True},
        {"run_id": "r1", "deadline_s": 0},
        {"run_id": "r1", "deadline_s": -1.0},
        {"run_id": "r1", "deadline_s": float("inf")},
    ]
    for kw in bad_cases:
        with pytest.raises(ValidationError):
            await reap_snapshots_by_label_async(client, **kw)
        with pytest.raises(ValidationError):
            await asyncio.to_thread(reap_snapshots_by_label, client.endpoint, **kw)
    with pytest.raises(ValidationError):
        await asyncio.to_thread(reap_snapshots_by_label, client, "r1")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        await reap_snapshots_by_label_async(client, "r1", auth_token="tok")
    with pytest.raises(ValidationError):
        await reap_snapshots_by_label_async(client, "r1", auth_token_file="/tmp/tok")
    assert fakes.environments.server_info_calls == 0
    assert fakes.environments.snapshot_list_page_sizes == []

    # Absent snapshot_policy and UNIMPLEMENTED both raise PreflightError naming the flag.
    fakes.environments.environment_store = False
    with pytest.raises(PreflightError, match="--environment-store=configmaps"):
        await reap_snapshots_by_label_async(client, "r1")
    fakes.environments.server_info_unimplemented = True
    with pytest.raises(PreflightError, match="--environment-store=configmaps"):
        await reap_snapshots_by_label_async(client, "r1")
    fakes.environments.server_info_unimplemented = False

    # NotFoundError -> already_gone; other errors -> failed with ok=False and no retry.
    fakes.environments.environment_store = True
    for sid in ("s-ok", "s-gone", "s-busy", "s-err"):
        _seed_snapshot(fakes, sid, labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o1"})
    fakes.environments.snapshot_delete_fail_codes = {
        "s-gone": (grpc.StatusCode.NOT_FOUND, "gone"),
        "s-busy": (grpc.StatusCode.FAILED_PRECONDITION, "borrowed"),
        "s-err": (grpc.StatusCode.UNAVAILABLE, "transient"),
    }
    rep = await reap_snapshots_by_label_async(client, "r1")
    assert rep.ok is False
    assert rep.matched == ("s-busy", "s-err", "s-gone", "s-ok")
    assert rep.deleted == ("s-ok",)
    assert rep.already_gone == ("s-gone",)
    assert set(rep.failed) == {"s-busy", "s-err"}
    assert "borrowed" in rep.failed["s-busy"]
    # Each matched snapshot is deleted exactly once (no implicit retry).
    assert sorted(fakes.environments.snapshot_deleted_call_ids) == [
        "s-busy",
        "s-err",
        "s-gone",
        "s-ok",
    ]


async def test_fl85_reap_snapshots_paging_guards_and_deadlines(fake_stack, monkeypatch):
    """FL-85: empty pages, duplicates, missing labels, repeated token, deadlines, loop guard."""
    client, fakes = fake_stack
    fakes.environments.environment_store = True

    # Running-loop guard raises RuntimeError without an unawaited-coroutine warning.
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with pytest.raises(RuntimeError, match="running event loop"):
            reap_snapshots_by_label(client.endpoint, "r1")
        gc.collect()
    assert not [w for w in caught if "was never awaited" in str(w.message)]

    # Server advertising "labels" without "snapshot_policy" is still rejected.
    async def _labels_only(*, timeout=None):
        return ServerInfo("s", "1", "1", ("labels",))

    with monkeypatch.context() as mp:
        mp.setattr(client, "server_info", _labels_only)
        with pytest.raises(PreflightError, match="--environment-store=configmaps"):
            await reap_snapshots_by_label_async(client, "r1")

    good = _seed_snapshot(fakes, "s-good", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o1"})
    wrong_owner = _seed_snapshot(
        fakes, "s-wrong", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o2"}
    )
    missing_lbl = _seed_snapshot(fakes, "s-missing", labels={FLEET_RUN_ID_LABEL: "r1"})
    flipped_1 = env_pb2.Snapshot(
        id="s-flip",
        atespace="ate-env",
        status=env_pb2.SNAPSHOT_STATUS_READY,
        origin=env_pb2.SNAPSHOT_ORIGIN_USER,
    )
    flipped_1.labels.update({FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o1"})
    flipped_2 = _seed_snapshot(fakes, "s-flip", labels={FLEET_RUN_ID_LABEL: "r2"})

    # Empty filtered page, duplicate s-good, mismatched labels, and flipped duplicate.
    fakes.environments.snapshot_list_override_pages = [
        env_pb2.ListSnapshotsResponse(snapshots=[], next_page_token="tok-1"),
        env_pb2.ListSnapshotsResponse(
            snapshots=[good, wrong_owner, flipped_1], next_page_token="tok-2"
        ),
        env_pb2.ListSnapshotsResponse(
            snapshots=[good, missing_lbl, flipped_2], next_page_token=""
        ),
    ]
    rep = await reap_snapshots_by_label_async(client, "r1", owner="o1", deadline_s=5.0)
    assert rep == ReapReport(matched=("s-good",), deleted=("s-good",))
    assert fakes.environments.snapshot_deleted_call_ids == ["s-good"]
    assert fakes.environments.snapshot_list_timeouts
    assert all(
        t is not None and 0 < t <= 6.0 for t in fakes.environments.snapshot_list_timeouts
    ), fakes.environments.snapshot_list_timeouts

    # Repeated next_page_token raises SandboxProtocolError before any delete.
    fakes.environments.snapshot_deleted_call_ids.clear()
    fakes.environments.snapshot_list_override_pages = [
        env_pb2.ListSnapshotsResponse(snapshots=[good], next_page_token="dup"),
        env_pb2.ListSnapshotsResponse(snapshots=[], next_page_token="dup"),
    ]
    with pytest.raises(SandboxProtocolError, match="repeated next_page_token"):
        await reap_snapshots_by_label_async(client, "r1", owner="o1")
    assert fakes.environments.snapshot_deleted_call_ids == []
    fakes.environments.snapshot_list_override_pages = None

    # deadline_s expiring before/during GetServerInfo and ListSnapshots raises TimeoutError.
    si_before = fakes.environments.server_info_calls
    ticks_si = iter([0.0, 2.0])
    with pytest.raises(TimeoutError, match="GetServerInfo"):
        await reap_snapshots_by_label_async(
            client, "r1", deadline_s=1.0, _clock=lambda: next(ticks_si)
        )
    assert fakes.environments.server_info_calls == si_before

    fakes.environments.server_info_delay_s = 0.3
    try:
        with pytest.raises(TimeoutError, match="GetServerInfo"):
            await reap_snapshots_by_label_async(client, "r1", deadline_s=0.05)
    finally:
        fakes.environments.server_info_delay_s = 0.0
    assert fakes.environments.server_info_timeouts[-1] is not None
    assert 0 < fakes.environments.server_info_timeouts[-1] <= 1.05

    fakes.environments.snapshot_list_fail = (grpc.StatusCode.DEADLINE_EXCEEDED, "slow list")
    with pytest.raises(TimeoutError, match="ListSnapshots"):
        await reap_snapshots_by_label_async(client, "r1", deadline_s=1.0)
    fakes.environments.snapshot_list_fail = None

    ticks = iter([0.0, 0.2, 2.0])
    with pytest.raises(TimeoutError, match="listing snapshots"):
        await reap_snapshots_by_label_async(
            client, "r1", deadline_s=1.0, _clock=lambda: next(ticks)
        )

    # deadline_s expiring before delete records TimeoutError in ReapReport.failed.
    _seed_snapshot(fakes, "s-late", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o1"})
    ticks2 = iter([0.0, 0.1, 0.2, 2.0])
    late = await reap_snapshots_by_label_async(
        client, "r1", owner="o1", deadline_s=1.0, _clock=lambda: next(ticks2)
    )
    assert late.ok is False and "TimeoutError" in late.failed["s-late"]
    assert fakes.environments.snapshot_deleted_call_ids == []


# ---------------------------------------------------------------------------
# FL-86: LookaheadWarmer snapshot pools
# ---------------------------------------------------------------------------


async def test_fl86_lookahead_warmer_snapshot_pool(fake_stack):
    """FL-86: LookaheadWarmer warms, isolates, resizes, and drains snapshot-keyed pools."""
    client, fakes = fake_stack
    _seed_snapshot(fakes, "same-name", template_name="snap-tmpl")

    for bad in ("", 123, None):
        with pytest.raises(ValueError):
            SnapshotPoolKey(bad)  # type: ignore[arg-type]

    def _run(fleet: SandboxFleet) -> None:
        key = SnapshotPoolKey("same-name")
        warmer = LookaheadWarmer(fleet)
        with pytest.raises(TypeError):
            warmer.add(99, {123: 1})  # type: ignore[dict-item]

        # Same string as both a mapped image key and a SnapshotPoolKey never collides.
        fakes.environments.recorded_create_requests.clear()
        rep = warmer.add(0, {"same-name": 2, key: 3}, wait=True)
        assert rep.ok
        assert rep.changes == {"same-name": (0, 2), key: (0, 3)}
        assert warmer.requested == {"same-name": 2, key: 3}
        assert fleet.pool_size("same-name") == 2
        assert fleet.pool_size(key) == 3

        snap_reqs = [r for r in fakes.environments.recorded_create_requests if r.source_snapshot]
        assert len(snap_reqs) == 3
        for r in snap_reqs:
            assert r.source_snapshot == "same-name"
            assert not r.HasField("template")
            assert r.rootfs_image == ""

        readiness = fleet.wait_pools_ready(timeout_s=2.0, poll_s=0.01)
        assert readiness["same-name"].met and readiness["same-name"].ready == 2
        assert readiness[key].met and readiness[key].ready == 3

        # Egress-policy isolation with a second warmer.
        pypi_warmer = LookaheadWarmer(fleet, egress_policy=PYPI)
        pypi_warmer.add(0, {key: 1}, wait=True)
        assert fleet.pool_size(key) == 3
        assert fleet.pool_size(key, egress_policy=PYPI) == 1

        # Matching acquire claims from the snapshot pool without touching the image pool.
        h1 = fleet.acquire(Task(id="t1", image="same-name"), source_snapshot="same-name")
        assert isinstance(h1, SandboxHandle) and h1.claim_source == "warm_pool"
        assert fleet.pool_size(key) == 2
        assert fleet.pool_size("same-name") == 2
        assert fleet.acquired_count(key) == 1
        assert fleet.acquired_count("same-name") == 0

        # Recycle returns to the snapshot pool; next warmer step shrinks surplus.
        fleet.recycle(h1)
        assert fleet.pool_size(key) == 3
        warmer.add(1, {key: 0}, wait=True)
        assert fleet.pool_size(key) == 2

        # Unwarming the image pool leaves the snapshot pool intact, and vice versa.
        fleet.unwarm_image("same-name")
        assert fleet.pool_size("same-name") == 0
        assert fleet.pool_size(key) == 2

        warmer.finish(0)
        assert fleet.pool_size(key) == 0
        assert fleet.pool_size(key, egress_policy=PYPI) == 1
        warmer.close()
        pypi_warmer.close()
        assert fleet.pool_size(key, egress_policy=PYPI) == 0

        # Missing snapshot reports SandboxStartError in WarmReport.errors.
        w_err = LookaheadWarmer(fleet)
        bad_rep = w_err.add(0, {SnapshotPoolKey("no-such-snap"): 2}, wait=True)
        assert not bad_rep.ok
        assert isinstance(bad_rep.errors[SnapshotPoolKey("no-such-snap")], SandboxStartError)
        w_err.close()

    await _with_fleet(
        client.endpoint,
        _run,
        run_id="run-86",
        image_templates={"same-name": "same-name"},
        max_warmpool_replicas=8,
    )


async def test_fl86_snapshot_pool_isolation_guards_and_wait_false(
    fake_stack, caplog, monkeypatch
):
    """FL-86: warm_images guard, unmapped key isolation, snapshot logs, and wait=False teardown."""
    client, fakes = fake_stack
    _seed_snapshot(fakes, "same-name", template_name="snap-tmpl")
    key = SnapshotPoolKey("same-name")

    # warm_image and warm_images reject SnapshotPoolKey before any RPC or target update.
    with SandboxFleet(FleetConfig(backend="mock")) as mf:
        with pytest.raises(ValidationError, match="set_pool_replicas"):
            mf.warm_image(key, 1)  # type: ignore[arg-type]
        with pytest.raises(ValidationError, match="set_pool_replicas"):
            mf.warm_images(["img", key], 1)  # type: ignore[list-item]
        assert mf.wait_pools_ready(0.05) == {}
        assert mf.pool_size(key) == 0

    def _run_unmapped(fleet: SandboxFleet) -> None:
        assert fakes.environments.call_log == []
        with pytest.raises(ValidationError, match="set_pool_replicas"):
            fleet.warm_image(key, 1)  # type: ignore[arg-type]
        with pytest.raises(ValidationError, match="set_pool_replicas"):
            fleet.warm_images([IMG_A, key], 1)  # type: ignore[list-item]
        assert fleet.wait_pools_ready(0.05) == {}
        assert fakes.environments.call_log == []
        assert fakes.environments.server_info_calls == 0

        # Unmapped "same-name" uses ("default-template", "same-name", None); it
        # and unwarm_pool("") must stay disjoint from SnapshotPoolKey("same-name").
        with caplog.at_level(logging.INFO, logger="ate_env_rl.backend.substrate"):
            caplog.clear()
            cold = fleet.acquire(Task(id="c", image="same-name"), source_snapshot="same-name")
            assert isinstance(cold, SandboxHandle)
            fleet.release(cold)
            fleet.warm_image(IMG_A, replicas=1)
            fleet.set_pool_replicas(key, 3)
            assert fleet.pool_size(IMG_A) == 1
            assert fleet.pool_size("same-name") == 0
            assert fleet.backend.pool_size("", rootfs_image="same-name") == 0
            assert fleet.pool_size(key) == 3
            fleet.backend.unwarm_pool("")
            fleet.backend.unwarm_pool("", rootfs_image="same-name")
            assert fleet.pool_size(key) == 3
            fleet.unwarm_image("same-name")
            assert fleet.pool_size(key) == 3
            fleet.backend.unwarm_pool("default-template")
            assert fleet.pool_size(IMG_A) == 0
            assert fleet.pool_size("same-name") == 0
            assert fleet.pool_size(key) == 3
            claimed = fleet.acquire(Task(id="w", image="same-name"), source_snapshot="same-name")
            assert isinstance(claimed, SandboxHandle) and claimed.claim_source == "warm_pool"
            fleet.release(claimed)
            fleet.set_pool_replicas(key, 1)
            assert fleet.pool_size(key) == 1
            fleet.unwarm_image(key)
            assert fleet.pool_size(key) == 0
            msgs = [r.getMessage() for r in caplog.records]
        assert any("snapshot=same-name" in m and "Creating environment" in m for m in msgs)
        assert any("Claimed warm paused actor" in m and "snapshot same-name" in m for m in msgs)
        assert any("Shrinking warm pool for snapshot same-name" in m for m in msgs)
        assert any("Unwarming pool for snapshot same-name" in m for m in msgs)
        assert not any("Shrinking warm pool for template " in m for m in msgs)

    await _with_fleet(client.endpoint, _run_unmapped, run_id="run-86-iso")

    # Async warm_image/warm_images guard and store-off wait=False teardown behavior.
    fakes.environments.environment_store = False
    driver = SubstrateBackendDriver(client=client, atespace="ate-env")
    af = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, run_id="run-86-wf"),
        driver=driver,
    )
    try:
        calls_before = len(fakes.environments.call_log)
        with pytest.raises(ValidationError, match="set_pool_replicas"):
            await af.warm_image(key, 1)  # type: ignore[arg-type]
        with pytest.raises(ValidationError, match="set_pool_replicas"):
            await af.warm_images([IMG_A, key], 1)  # type: ignore[list-item]
        assert await af.wait_pools_ready(0.05) == {}
        assert len(fakes.environments.call_log) == calls_before

        h = await af.acquire(Task(id="seed", image=IMG_A))
        await h.snapshot_async("s-wf")
        await af.release(h)

        suspend_entered = asyncio.Event()
        suspend_proceed = asyncio.Event()
        orig_suspend = client.suspend

        async def _paused_suspend(*args: Any, **kwargs: Any) -> Any:
            suspend_entered.set()
            await suspend_proceed.wait()
            return await orig_suspend(*args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(client, "suspend", _paused_suspend)
            await af.set_pool_replicas(SnapshotPoolKey("s-wf"), 1, wait=False)
            await suspend_entered.wait()
            rep1 = await af.teardown(verify=True)
            assert rep1 is not None and not rep1.clean
            assert set(rep1.snapshot_delete_failures) == {"s-wf"}
            assert "FailedPreconditionError" in rep1.snapshot_delete_failures["s-wf"]
            assert ("ate-env", "s-wf") in fakes.environments.snapshots

            suspend_proceed.set()
            bg = list(driver._background_tasks)
            if bg:
                await asyncio.gather(*bg, return_exceptions=True)
            rep2 = await af.teardown(verify=True)
            assert rep2 is not None and rep2.clean
            assert ("ate-env", "s-wf") not in fakes.environments.snapshots
    finally:
        await af.close_async()

    # Runtime NotImplementedError rollback skips concurrent teardown and ABA writes,
    # while nested async set_pool_replicas(k, 0) -> unwarm_image still rolls back.
    class _RacyTargetMock(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.unwarm_entered = threading.Event()
            self.unwarm_go = threading.Event()
            self.fail_unwarm = False
            self.block_first_resize = False
            self.resize_entered = threading.Event()
            self.resize_go = threading.Event()
            self.fail_all_resize = False

        def resize_pool(self, template_id: str, replicas: int, **kwargs: Any) -> None:
            if self.fail_all_resize:
                raise NotImplementedError("no resize")
            if self.block_first_resize:
                self.block_first_resize = False
                self.resize_entered.set()
                self.resize_go.wait(timeout=5.0)
                raise NotImplementedError("no resize")
            return super().resize_pool(template_id, replicas, **kwargs)

        def warm_pool(self, template_id: str, replicas: int, **kwargs: Any) -> None:
            if kwargs.get("source_snapshot") is not None and self.resize_entered.is_set():
                raise NotImplementedError("no warm")
            return super().warm_pool(template_id, replicas, **kwargs)

        def unwarm_pool(self, template_id: str, **kwargs: Any) -> None:
            if self.fail_unwarm:
                self.unwarm_entered.set()
                self.unwarm_go.wait(timeout=5.0)
                raise NotImplementedError("no unwarm")
            super().unwarm_pool(template_id, **kwargs)

    rdrv = _RacyTargetMock()
    seed_r = rdrv.acquire("tmpl", "seed")
    rdrv.create_snapshot("s-race", seed_r.instance_id)
    rdrv.release(seed_r.instance_id)
    rkey = SnapshotPoolKey("s-race")
    with SandboxFleet(FleetConfig(backend="mock"), driver=rdrv) as rsf:
        rsf.set_pool_replicas(rkey, 2)
        rdrv.fail_unwarm = True
        uw_errs: list[BaseException] = []

        def _do_unwarm() -> None:
            try:
                rsf.unwarm_image(rkey)
            except BaseException as exc:
                uw_errs.append(exc)

        uw_t = threading.Thread(target=_do_unwarm, daemon=True)
        uw_t.start()
        try:
            assert rdrv.unwarm_entered.wait(timeout=2.0)
            rsf.teardown()
        finally:
            rdrv.unwarm_go.set()
        uw_t.join(timeout=2.0)
        assert not uw_t.is_alive()
        assert len(uw_errs) == 1 and isinstance(uw_errs[0], NotImplementedError)
        assert rsf._warm_targets == {}

        # ABA: blocked set_pool_replicas(2) sees concurrent 0 -> 2 and keeps 2.
        rdrv.fail_unwarm = False
        rdrv.block_first_resize = True
        rz_errs: list[BaseException] = []

        def _do_resize() -> None:
            try:
                rsf.set_pool_replicas(rkey, 2)
            except BaseException as exc:
                rz_errs.append(exc)

        rz_t = threading.Thread(target=_do_resize, daemon=True)
        rz_t.start()
        try:
            assert rdrv.resize_entered.wait(timeout=2.0)
            rsf.set_pool_replicas(rkey, 0)
            rsf.set_pool_replicas(rkey, 2)
        finally:
            rdrv.resize_go.set()
        rz_t.join(timeout=2.0)
        assert not rz_t.is_alive()
        assert len(rz_errs) == 1 and isinstance(rz_errs[0], NotImplementedError)
        assert rsf._warm_targets == {(rkey, None): 2}

    ardrv = _RacyTargetMock()
    seed_ar = ardrv.acquire("tmpl", "seed")
    ardrv.create_snapshot("s-race", seed_ar.instance_id)
    ardrv.release(seed_ar.instance_id)
    raf = AsyncSandboxFleet(FleetConfig(backend="mock"), driver=ardrv)
    try:
        await raf.set_pool_replicas(rkey, 2)
        ardrv.fail_all_resize = True
        ardrv.fail_unwarm = True
        ardrv.unwarm_go.set()
        with pytest.raises(NotImplementedError):
            await raf.set_pool_replicas(rkey, 0)
        assert raf._fleet._warm_targets == {(rkey, None): 2}
        await raf.teardown()
    finally:
        await raf.close_async()


# ---------------------------------------------------------------------------
# FL-87: AsyncSandboxFleet parity and cancellation
# ---------------------------------------------------------------------------


async def test_fl87_async_fleet_acquire_from_snapshot(fake_stack):
    """FL-87: AsyncSandboxFleet acquire, acquire_batch, and recycle isolation from snapshot."""
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    _seed_snapshot(fakes, "async-snap")

    fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            endpoint=client.endpoint,
            run_id="run-87-acq",
            label_environments=True,
            owner="owner-87",
            time_to_live_s=120.0,
            egress_policy=PYPI,
        )
    )
    try:
        with pytest.raises(ValidationError):
            await fleet.acquire(Task(id="bad", image=IMG_A), source_snapshot="")
        with pytest.raises(ValidationError):
            await fleet.acquire_batch([Task(id="bad", image=IMG_A)], source_snapshot="")

        await fleet.warm_image(IMG_A, replicas=1)
        with fleet.observer.run("none", backend="substrate") as report:
            h = await fleet.acquire(Task(id="t1", image=IMG_A), source_snapshot="async-snap")
            assert h.claim_source == "cold_create"
            assert fleet.pool_size(IMG_A) == 1
            req = fakes.environments.last_create_request
            assert req is not None and not req.HasField("template") and req.rootfs_image == ""
            assert isinstance(fleet.backend, SubstrateBackendDriver)
            assert await fleet.backend._ttl.is_tracked_async(h.sandbox_id)
            await fleet.recycle(h)
            assert ("ate-env", h.sandbox_id) not in fakes.environments.environments
            assert fleet.pool_size(IMG_A) == 1

            batch = await fleet.acquire_batch(
                [Task(id="b1", image=IMG_A), Task(id="b2", image=IMG_B)],
                source_snapshot="async-snap",
            )
            assert len(batch) == 2
            assert await fleet.release_all() == 2
        assert report.claims == 3
        assert report.phases["release"][0] == 3
        assert "recycle" not in report.phases
        await fleet.teardown()
    finally:
        await fleet.close_async()


async def test_fl87_async_fleet_fork_from_handle_and_snapshot(fake_stack):
    """FL-87: AsyncSandboxFleet fork and fork_with_snapshot parity."""
    client, fakes = fake_stack
    fakes.environments.environment_store = True

    fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            endpoint=client.endpoint,
            run_id="run-87-fork",
            max_running_per_pool=4,
            acquire_timeout_s=10.0,
        )
    )
    try:
        with fleet.observer.run("none", backend="substrate") as report:
            src = await fleet.acquire(Task(id="src", image=IMG_A))
            res = await fleet.fork_with_snapshot(
                src, 2, id_prefix="af", snapshot_id="af-snap", snapshot_time_to_live=180
            )
            assert isinstance(res, FleetForkResult) and res.source_tag == "af-snap"
            assert [h.sandbox_id for h in res.handles] == ["af-0", "af-1"]
            assert fleet.running_per_pool() == {"default": 3}

            # count > cap fails fast.
            t0 = time.monotonic()
            with pytest.raises(SandboxStartError) as cap_err:
                await fleet.fork("af-snap", 5)
            assert time.monotonic() - t0 < 1.0
            assert cap_err.value.reason == START_FAILURE_NO_CAPACITY

            await fleet.recycle(res.handles[0])
            assert ("ate-env", "af-0") not in fakes.environments.environments
            more = await fleet.fork("af-snap", ids=["af-2", "af-3"])
            assert [h.sandbox_id for h in more] == ["af-2", "af-3"]
            assert await fleet.release_all() == 4
            assert fleet.running_per_pool() == {}

            fakes.environments.fork_fail = (grpc.StatusCode.UNAVAILABLE, "down")
            with pytest.raises(RpcError):
                await fleet.fork("af-snap", 2)
            fakes.environments.fork_fail = None
            assert await fleet.release_all() == 0
            assert fleet.running_per_pool() == {}
        assert report.phases["fork"][0] == 4

        # snapshot_id clears stale shared=False tracking on AsyncSandboxFleet.
        src2 = await fleet.acquire(Task(id="src2", image=IMG_A))
        await src2.snapshot_async("af-reused", shared=False)
        del fakes.environments.snapshots[("ate-env", "af-reused")]
        fakes.environments.snapshot_borrowers.pop(("ate-env", "af-reused"), None)
        await fleet.fork_with_snapshot(src2, 1, ids=["af-r0"], snapshot_id="af-reused")
        await fleet.teardown()
    finally:
        await fleet.close_async()
    assert ("ate-env", "af-snap") in fakes.environments.snapshots
    assert ("ate-env", "af-reused") in fakes.environments.snapshots


async def test_fl87_async_fleet_fork_cancellation_and_cleanup(fake_stack, monkeypatch):
    """FL-87: AsyncSandboxFleet cleans up forked copies on probe cancel and to_thread cancel."""
    client, fakes = fake_stack
    _seed_snapshot(fakes, "cancel-snap")

    # Cancellation during post-RPC initial probe releases all copies and pool slots.
    fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            endpoint=client.endpoint,
            run_id="run-87-cancel",
            max_running_per_pool=4,
        )
    )
    probe_started = asyncio.Event()

    async def _hang_probe(self):
        probe_started.set()
        await asyncio.sleep(60)

    with monkeypatch.context() as mp:
        mp.setattr(SubstrateEnvClientRuntime, "_probe_initial_async", _hang_probe)
        try:
            task = asyncio.create_task(fleet.fork("cancel-snap", 2, id_prefix="pc"))
            await probe_started.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert ("ate-env", "pc-0") not in fakes.environments.environments
            assert ("ate-env", "pc-1") not in fakes.environments.environments
            assert fleet.running_per_pool() == {}
            assert await fleet.release_all() == 0
            await fleet.teardown()
        finally:
            await fleet.close_async()

    # Sync-only driver to_thread cancellation: before dispatch and while in flight.
    entered = threading.Event()
    release_thread = threading.Event()
    fork_calls = 0

    class _BlockingForkMock(MockBackendDriver):
        def fork(self, *args, **kwargs):
            nonlocal fork_calls
            fork_calls += 1
            entered.set()
            release_thread.wait(timeout=5)
            return super().fork(*args, **kwargs)

    drv = _BlockingForkMock()
    seed = drv.acquire("tmpl", "seed")
    drv.create_snapshot("ms", seed.instance_id)
    drv.release(seed.instance_id)

    af = AsyncSandboxFleet(FleetConfig(backend="mock", max_running_per_pool=3), driver=drv)
    try:
        # Same-tick cancellation aborts before calling backend.fork.
        t_early = asyncio.create_task(af.fork("ms", 2, id_prefix="early"))
        await asyncio.sleep(0)
        t_early.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t_early
        assert fork_calls == 0
        assert af.running_per_pool() == {}

        # In-flight cancellation holds pool slots until the worker finishes and releases orphans.
        t_late = asyncio.create_task(af.fork("ms", 2, id_prefix="late"))
        await asyncio.to_thread(entered.wait, 5)
        t_late.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t_late
        assert af.running_per_pool() == {"default": 2}
        release_thread.set()
        await af.teardown()
        assert af.running_per_pool() == {}
        assert "late-0" not in drv.instances and "late-1" not in drv.instances
    finally:
        release_thread.set()
        await af.close_async()


async def test_fl87_async_fleet_list_delete_and_teardown_snapshots(fake_stack, caplog):
    """FL-87: AsyncSandboxFleet list_snapshots, delete_snapshot, and teardown parity."""
    client, fakes = fake_stack
    fakes.environments.environment_store = True

    fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            endpoint=client.endpoint,
            run_id="run-87-td",
            label_environments=True,
            owner="owner-87",
        )
    )
    try:
        h = await fleet.acquire(Task(id="t1", image=IMG_A))
        await h.snapshot_async("a-1", labels={"g": "1"})
        await h.snapshot_async("a-2", labels={"g": "1"})
        await h.snapshot_async("a-3", labels={"g": "1"})
        await h.snapshot_async("a-shared", shared=True)

        p1 = await fleet.list_snapshots(label_selector={"g": "1"}, page_size=2)
        assert [s.id for s in p1.snapshots] == ["a-1", "a-2"]
        p2 = await fleet.list_snapshots(
            label_selector={"g": "1"}, page_size=2, page_token=p1.next_page_token
        )
        assert [s.id for s in p2.snapshots] == ["a-3"] and p2.next_page_token == ""

        await fleet.delete_snapshot("a-1")
        with pytest.raises(NotFoundError):
            await fleet.delete_snapshot("a-1")

        # Fail a-2 and remove a-gone out of band before first teardown (verify=False),
        # then verify=True (a-gone and a-3 must stay forgotten), then retry clean.
        await h.snapshot_async("a-gone")
        del fakes.environments.snapshots[("ate-env", "a-gone")]
        fakes.environments.snapshot_delete_fail_codes["a-2"] = (
            grpc.StatusCode.FAILED_PRECONDITION,
            "busy-a2",
        )
        fakes.environments.delete_order.clear()
        fakes.environments.snapshot_delete_forces.clear()
        fakes.environments.snapshot_deleted_call_ids.clear()
        with caplog.at_level(logging.WARNING, logger="sandbox_sdk.async_fleet"):
            caplog.clear()
            assert await fleet.teardown() is None
            warns = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warns) == 1 and "a-2" in warns[0] and "busy-a2" in warns[0]
        assert fakes.environments.delete_order[0][0] == "env"
        assert sorted(fakes.environments.snapshot_deleted_call_ids) == ["a-2", "a-3", "a-gone"]
        assert fakes.environments.snapshot_delete_forces == [False, False, False]
        assert ("ate-env", "a-3") not in fakes.environments.snapshots

        fakes.environments.snapshot_delete_forces.clear()
        fakes.environments.snapshot_deleted_call_ids.clear()
        rep1 = await fleet.teardown(verify=True)
        assert rep1 is not None and not rep1.clean
        assert set(rep1.snapshot_delete_failures) == {"a-2"}
        assert fakes.environments.snapshot_deleted_call_ids == ["a-2"]
        assert fakes.environments.snapshot_delete_forces == [False]

        fakes.environments.snapshot_delete_fail_codes.clear()
        fakes.environments.snapshot_delete_forces.clear()
        fakes.environments.snapshot_deleted_call_ids.clear()
        rep2 = await fleet.teardown(verify=True)
        assert rep2 is not None and rep2.clean
        assert fakes.environments.snapshot_deleted_call_ids == ["a-2"]
        assert fakes.environments.snapshot_delete_forces == [False]
        assert ("ate-env", "a-2") not in fakes.environments.snapshots
        assert ("ate-env", "a-shared") in fakes.environments.snapshots
    finally:
        await fleet.close_async()


async def test_fl87_async_fleet_lookahead_and_task_setup_snapshot(fake_stack):
    """FL-87: AsyncSandboxFleet LookaheadWarmer (same loop) and async ensure_task_snapshot."""
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    calls = 0

    async def _async_setup(task: Task, handle: SandboxHandle) -> None:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.02)

    # Inject client bound to the caller's loop to verify LookaheadWarmer stays on-loop.
    driver = SubstrateBackendDriver(client=client, atespace="ate-env")
    fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            endpoint=client.endpoint,
            run_id="run-87-lw",
            label_environments=True,
            owner="owner-87",
            max_warmpool_replicas=8,
            task_setup_snapshot=_async_setup,
            task_setup_snapshot_ttl_s=600.0,
        ),
        driver=driver,
    )
    try:
        task = Task(id="t1", image=IMG_A)
        r1, r2, r3 = await asyncio.gather(
            fleet.ensure_task_snapshot(task),
            fleet.ensure_task_snapshot(task),
            fleet.ensure_task_snapshot(task),
        )
        assert calls == 1
        assert r1.id == r2.id == r3.id
        assert r1.expire_time is not None
        assert r1.labels == {FLEET_RUN_ID_LABEL: "run-87-lw", FLEET_OWNER_LABEL: "owner-87"}
        assert await fleet.release_all() == 0

        key = SnapshotPoolKey(r1.id)
        warmer = LookaheadWarmer(fleet)
        wrep = await warmer.add_async(0, {key: 2}, wait=True)
        assert wrep.ok and fleet.pool_size(key) == 2
        readiness = await fleet.wait_pools_ready(timeout_s=2.0, poll_s=0.01)
        assert readiness[key].met

        h = await fleet.acquire(task, source_snapshot=r1.id)
        assert h.claim_source == "warm_pool" and fleet.pool_size(key) == 1
        await fleet.recycle(h)
        assert fleet.pool_size(key) == 2

        await warmer.finish_async(0)
        assert fleet.pool_size(key) == 0
        await warmer.close_async()

        td = await fleet.teardown(verify=True)
        assert td is not None and td.clean
        assert ("ate-env", r1.id) not in fakes.environments.snapshots
    finally:
        await fleet.close_async()


async def test_fl87_async_fleet_ensure_task_snapshot_cancellation():
    """FL-87: waiter cancellation keeps siblings alive; last cancel releases setup handle."""
    started = asyncio.Event()
    proceed = asyncio.Event()
    calls = 0

    async def _gated_hook(task: Task, handle: SandboxHandle) -> None:
        nonlocal calls
        calls += 1
        started.set()
        await proceed.wait()

    drv = MockBackendDriver()
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="mock", task_setup_snapshot=_gated_hook), driver=drv
    )
    try:
        t1 = Task(id="t1", image="img")
        w1 = asyncio.create_task(fleet.ensure_task_snapshot(t1, name="snap-t1"))
        w2 = asyncio.create_task(fleet.ensure_task_snapshot(t1, name="snap-t1"))
        await started.wait()
        # Cancelling w1 leaves w2 running and succeeding.
        w1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await w1
        proceed.set()
        info = await w2
        assert info.id == "snap-t1" and calls == 1
        assert drv.instances == {}

        # Cancelling all waiters cancels setup, releases handle, caches nothing, allows retry.
        started.clear()
        proceed.clear()
        t2 = Task(id="t2", image="img")
        a1 = asyncio.create_task(fleet.ensure_task_snapshot(t2, name="snap-t2"))
        a2 = asyncio.create_task(fleet.ensure_task_snapshot(t2, name="snap-t2"))
        await started.wait()
        a1.cancel()
        a2.cancel()
        res = await asyncio.gather(a1, a2, return_exceptions=True)
        assert all(isinstance(r, asyncio.CancelledError) for r in res)
        assert drv.instances == {}
        assert "snap-t2" not in drv.snapshots

        proceed.set()
        retry = await fleet.ensure_task_snapshot(t2, name="snap-t2")
        assert retry.id == "snap-t2" and calls == 3
        await fleet.teardown()
    finally:
        await fleet.close_async()

    # Sync hook runs off the event loop thread; sync hook returning a coroutine is awaited.
    loop_thread = threading.get_ident()
    hook_threads: list[int] = []

    def _sync_hook(task: Task, handle: SandboxHandle) -> None:
        hook_threads.append(threading.get_ident())

    af_sync = AsyncSandboxFleet(FleetConfig(backend="mock", task_setup_snapshot=_sync_hook))
    try:
        await af_sync.ensure_task_snapshot(Task(id="s", image="img"))
        assert hook_threads and hook_threads[0] != loop_thread
        await af_sync.teardown()
    finally:
        await af_sync.close_async()

    awaited = False

    def _coro_factory(task: Task, handle: SandboxHandle):
        async def _inner():
            nonlocal awaited
            awaited = True

        return _inner()

    af_coro = AsyncSandboxFleet(FleetConfig(backend="mock", task_setup_snapshot=_coro_factory))
    try:
        await af_coro.ensure_task_snapshot(Task(id="c", image="img"))
        assert awaited is True
        await af_coro.teardown()
    finally:
        await af_coro.close_async()


async def test_fl87_async_fleet_sync_setup_hook_on_substrate(fake_stack, monkeypatch):
    """FL-87: sync task_setup_snapshot bridges handle calls onto caller loop on Substrate."""
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    loop_thread = threading.get_ident()

    for mode in ("owned", "injected"):
        loop_runner_calls = 0
        orig_run = LoopRunner.run

        def _spy_run(self, coro, *args, **kwargs):
            nonlocal loop_runner_calls
            loop_runner_calls += 1
            return orig_run(self, coro, *args, **kwargs)

        def _forbid_asyncio_run(*args, **kwargs):
            raise AssertionError("bridged setup hook must never call asyncio.run")

        seen_thread: list[int] = []

        def _sync_setup(task: Task, handle: SandboxHandle, _mode: str = mode) -> None:
            seen_thread.append(threading.get_ident())
            res = handle.exec("echo ready", check=True)
            assert res.exit_code == 0
            handle.write_file("/tmp/setup.txt", b"hello")
            assert handle.read_file_bytes("/tmp/setup.txt") == b"hello"
            assert handle.is_alive() is True
            handle.set_egress_policy(PYPI)
            before = loop_runner_calls
            inner = handle.snapshot(f"inner-{_mode}", labels={"step": "1"})
            assert loop_runner_calls == before + 1
            assert inner.labels == {"step": "1"}
            handle.snapshot(f"inner-sh-{_mode}", shared=True)

        drv = (
            SubstrateBackendDriver(client=client, atespace="ate-env")
            if mode == "injected"
            else None
        )
        af = AsyncSandboxFleet(
            FleetConfig(
                backend="substrate",
                endpoint=client.endpoint,
                run_id=f"run-87-sync-{mode}",
                task_setup_snapshot=_sync_setup,
                max_running_per_pool=2,
            ),
            driver=drv,
        )
        with monkeypatch.context() as mp:
            mp.setattr(LoopRunner, "run", _spy_run)
            mp.setattr(asyncio, "run", _forbid_asyncio_run)
            try:
                snap = await af.ensure_task_snapshot(
                    Task(id="t1", image=IMG_A), name=f"final-{mode}"
                )
                assert snap.id == f"final-{mode}"
                assert seen_thread and seen_thread[0] != loop_thread
                assert af.running_per_pool() == {}
                td = await af.teardown(verify=True)
                assert td is not None and td.clean
            finally:
                await af.close_async()
        assert ("ate-env", f"final-{mode}") not in fakes.environments.snapshots
        assert ("ate-env", f"inner-{mode}") not in fakes.environments.snapshots
        assert ("ate-env", f"inner-sh-{mode}") in fakes.environments.snapshots

    # Lambda returning an awaitable works on SubstrateBackendDriver.
    af_lam = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            endpoint=client.endpoint,
            run_id="run-87-lam",
            task_setup_snapshot=lambda _t, h: h.exec_async("echo lam", check=True),
        ),
        driver=SubstrateBackendDriver(client=client, atespace="ate-env"),
    )
    try:
        lam_snap = await af_lam.ensure_task_snapshot(Task(id="lam", image=IMG_A), name="s-lam")
        assert lam_snap.id == "s-lam"
        await af_lam.teardown()
    finally:
        await af_lam.close_async()

    # Sync hook calling handle.release() or handle.recycle() bridges cleanly and frees slots.
    for action in ("release", "recycle"):
        af_rel = AsyncSandboxFleet(
            FleetConfig(
                backend="substrate",
                endpoint=client.endpoint,
                run_id=f"run-87-{action}",
                max_running_per_pool=1,
                task_setup_snapshot=(
                    (lambda _t, h: h.release())
                    if action == "release"
                    else (lambda _t, h: h.recycle())
                ),
            ),
            driver=SubstrateBackendDriver(client=client, atespace="ate-env"),
        )
        try:
            with pytest.raises(RuntimeError, match="released"):
                await af_rel.ensure_task_snapshot(Task(id="r", image=IMG_A), name=f"s-{action}")
            assert af_rel.running_per_pool() == {}
            await af_rel.teardown()
        finally:
            await af_rel.close_async()

    # Cancellation while blocked in sync handle.exec unblocks the worker thread,
    # releases the setup handle, and emits no unawaited-coroutine warnings.
    exec_entered = asyncio.Event()
    worker_done = threading.Event()
    worker_errors: list[BaseException] = []

    async def _hang_exec(self, *args: Any, **kwargs: Any) -> Any:
        exec_entered.set()
        await asyncio.sleep(60)

    def _blocking_exec_hook(task: Task, handle: SandboxHandle) -> None:
        try:
            handle.exec("sleep 60")
        except BaseException as exc:
            worker_errors.append(exc)
            # A follow-up sync call after cancel must also fail cleanly without leaking a coro.
            try:
                handle.exec("echo late")
            except BaseException as late_exc:
                worker_errors.append(late_exc)
        finally:
            worker_done.set()

    af_cancel = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            endpoint=client.endpoint,
            run_id="run-87-sync-cancel",
            max_running_per_pool=1,
            task_setup_snapshot=_blocking_exec_hook,
        ),
        driver=SubstrateBackendDriver(client=client, atespace="ate-env"),
    )
    with warnings.catch_warnings(record=True) as caught, monkeypatch.context() as mp:
        warnings.simplefilter("always")
        mp.setattr(SubstrateEnvClientRuntime, "exec_async", _hang_exec)
        try:
            ctask = asyncio.create_task(
                af_cancel.ensure_task_snapshot(Task(id="c", image=IMG_A), name="s-cancel")
            )
            await exec_entered.wait()
            ctask.cancel()
            with pytest.raises(asyncio.CancelledError):
                await ctask
            assert await asyncio.to_thread(worker_done.wait, 2.0)
            assert len(worker_errors) == 2
            assert all(
                isinstance(e, concurrent.futures.CancelledError) for e in worker_errors
            )
            assert af_cancel.running_per_pool() == {}
            assert fakes.environments.environments == {}
            assert ("ate-env", "s-cancel") not in fakes.environments.snapshots
            await af_cancel.teardown()
        finally:
            await af_cancel.close_async()
        gc.collect()
    assert not [w for w in caught if "was never awaited" in str(w.message)]

    # Cancellation while blocked in sync handle.release retries after _releasing clears.
    rel_entered = asyncio.Event()
    close_entered = threading.Event()
    close_gate = threading.Event()
    rel_worker_done = threading.Event()
    rel_drv = SubstrateBackendDriver(client=client, atespace="ate-env")
    orig_release_async = rel_drv.release_async
    pause_first = True

    async def _hang_first_release(instance_id: str, recycle: bool = False) -> None:
        nonlocal pause_first
        if pause_first:
            pause_first = False
            rel_entered.set()
            await asyncio.sleep(60)
        await orig_release_async(instance_id, recycle=recycle)

    def _blocking_release_hook(task: Task, handle: SandboxHandle) -> None:
        orig_rt_close = handle.runtime.close

        def _gated_close() -> None:
            close_entered.set()
            close_gate.wait(timeout=5.0)
            orig_rt_close()

        handle.runtime.close = _gated_close  # type: ignore[method-assign]
        try:
            handle.release()
        except concurrent.futures.CancelledError:
            pass
        finally:
            rel_worker_done.set()

    af_rc = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            endpoint=client.endpoint,
            run_id="run-87-rel-cancel",
            max_running_per_pool=1,
            task_setup_snapshot=_blocking_release_hook,
        ),
        driver=rel_drv,
    )
    orig_fleet_release = af_rc.release
    saw_releasing: list[bool] = []

    async def _spy_fleet_release(h: Any) -> None:
        with h._release_lock:
            saw_releasing.append(h._releasing)
        try:
            await orig_fleet_release(h)
        finally:
            close_gate.set()

    with warnings.catch_warnings(record=True) as caught_rc, monkeypatch.context() as mp:
        warnings.simplefilter("always")
        mp.setattr(rel_drv, "release_async", _hang_first_release)
        mp.setattr(af_rc, "release", _spy_fleet_release)
        try:
            rtask = asyncio.create_task(
                af_rc.ensure_task_snapshot(Task(id="rc", image=IMG_A), name="s-rc")
            )
            await rel_entered.wait()
            rtask.cancel()
            with pytest.raises(asyncio.CancelledError):
                await rtask
            assert await asyncio.to_thread(rel_worker_done.wait, 2.0)
            await af_rc._drain_cleanup_tasks(timeout_s=2.0)
            assert saw_releasing == [True] and close_entered.is_set()
            assert af_rc.running_per_pool() == {}
            assert fakes.environments.environments == {}
            await af_rc.teardown()
        finally:
            close_gate.set()
            await af_rc.close_async()
        gc.collect()
    assert not [w for w in caught_rc if "was never awaited" in str(w.message)]

    # Cancelling stream_process() mid-stream and before _start unblocks the worker.
    mid_got_chunk = threading.Event()
    mid_worker_done = threading.Event()
    mid_chunks: list[str] = []
    mid_errors: list[BaseException] = []
    mid_threads: list[threading.Thread] = []

    def _stream_hook(task: Task, handle: SandboxHandle) -> None:
        rt = handle.runtime
        assert isinstance(rt, SubstrateEnvClientRuntime)

        async def _fake_stream(*_args: Any, **_kwargs: Any):
            yield "chunk-1"
            await asyncio.sleep(60)

        rt.stream_process_async = _fake_stream  # type: ignore[method-assign]

        def _consume() -> None:
            try:
                for chunk in rt.stream_process(["echo"]):
                    mid_chunks.append(chunk)
                    mid_got_chunk.set()
            except BaseException as exc:
                mid_errors.append(exc)

        t = threading.Thread(target=_consume, daemon=True)
        mid_threads.append(t)
        t.start()
        try:
            t.join(timeout=2.0)
        finally:
            mid_worker_done.set()

    af_sp = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            endpoint=client.endpoint,
            run_id="run-87-stream-cancel",
            task_setup_snapshot=_stream_hook,
        ),
        driver=SubstrateBackendDriver(client=client, atespace="ate-env"),
    )
    with warnings.catch_warnings(record=True) as caught_sp:
        warnings.simplefilter("always")
        try:
            stask = asyncio.create_task(
                af_sp.ensure_task_snapshot(Task(id="sp", image=IMG_A), name="s-sp")
            )
            assert await asyncio.to_thread(mid_got_chunk.wait, 2.0)
            stask.cancel()
            with pytest.raises(asyncio.CancelledError):
                await stask
            assert await asyncio.to_thread(mid_worker_done.wait, 3.0)
            await af_sp._drain_cleanup_tasks(timeout_s=2.0)
            assert len(mid_threads) == 1 and not mid_threads[0].is_alive()
            assert mid_chunks == ["chunk-1"]
            assert len(mid_errors) == 1 and isinstance(
                mid_errors[0], (asyncio.CancelledError, concurrent.futures.CancelledError)
            )
            assert fakes.environments.environments == {}
            await af_sp.teardown()
        finally:
            await af_sp.close_async()

        # Pre-start cancellation: close the bridge on the loop thread before _start runs.
        bridge = async_fleet_mod._CallerLoopRunner(
            asyncio.get_running_loop(), threading.current_thread()
        )
        pre_rt = SubstrateEnvClientRuntime(
            env_id="sp-pre",
            endpoint=client.endpoint,
            atespace="ate-env",
            client=client,
            loop_runner=bridge,
        )
        pump_started = threading.Event()
        pre_submitted = threading.Event()
        pre_errors: list[BaseException] = []

        async def _never_started(*_args: Any, **_kwargs: Any):
            pump_started.set()
            yield "unexpected"

        orig_submit = bridge.submit

        def _spy_submit(coro: Any) -> concurrent.futures.Future[Any]:
            fut = orig_submit(coro)
            pre_submitted.set()
            return fut

        pre_rt.stream_process_async = _never_started  # type: ignore[method-assign]
        bridge.submit = _spy_submit  # type: ignore[method-assign]

        def _consume_pre() -> None:
            try:
                list(pre_rt.stream_process(["echo"]))
            except BaseException as exc:
                pre_errors.append(exc)

        pre_thread = threading.Thread(target=_consume_pre, daemon=True)
        pre_thread.start()
        assert pre_submitted.wait(timeout=2.0)
        assert bridge.close() == []
        pre_thread.join(timeout=2.0)
        assert not pre_thread.is_alive()
        assert not pump_started.is_set()
        assert len(pre_errors) == 1 and isinstance(
            pre_errors[0], concurrent.futures.CancelledError
        )
        await asyncio.sleep(0)
        gc.collect()
    assert not [w for w in caught_sp if "was never awaited" in str(w.message)]


# ---------------------------------------------------------------------------
# FL-110: FleetConfig.task_setup_snapshot and ensure_task_snapshot
# ---------------------------------------------------------------------------


async def test_fl110_ensure_task_snapshot_runs_hook_once_and_reuses_snapshot(fake_stack):
    """FL-110: hook runs once on caller thread, deduplicates, and returns unaliased copies."""
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    calls = 0
    hook_thread: list[int] = []
    entered = threading.Event()
    gate = threading.Event()

    def _hook(task: Task, handle: SandboxHandle) -> None:
        nonlocal calls
        calls += 1
        hook_thread.append(threading.get_ident())
        # Calling handle.exec inside the hook would deadlock if run on LoopRunner's thread.
        res = handle.exec("echo ready")
        assert res.exit_code == 0
        entered.set()
        gate.wait(timeout=5)

    def _run(fleet: SandboxFleet) -> None:
        task = Task(id="t1", image=IMG_A)
        caller_threads: set[int] = set()

        def _call() -> SnapshotInfo:
            caller_threads.add(threading.get_ident())
            return fleet.ensure_task_snapshot(task, labels={"role": "base"})

        with ThreadPoolExecutor(max_workers=4) as ex:
            futs = [ex.submit(_call) for _ in range(4)]
            assert entered.wait(timeout=5)
            time.sleep(0.02)
            gate.set()
            infos = [f.result(timeout=5) for f in futs]

        assert calls == 1
        assert hook_thread[0] in caller_threads
        assert len({i.id for i in infos}) == 1
        assert fleet.release_all() == 0

        # Mutating returned labels does not corrupt the cached SnapshotInfo.
        assert isinstance(infos[0].labels, dict)
        infos[0].labels["dirty"] = "1"
        again = fleet.ensure_task_snapshot(task)
        assert again.id == infos[0].id and calls == 1
        assert "dirty" not in again.labels
        assert again.labels == {
            "role": "base",
            FLEET_RUN_ID_LABEL: "run-110",
            FLEET_OWNER_LABEL: "owner-110",
        }

        # Rollouts can acquire and fork from the cached snapshot without re-running hook.
        h = fleet.acquire(task, source_snapshot=again.id)
        assert isinstance(h, SandboxHandle)
        copies = fleet.fork(again.id, 2)
        assert calls == 1
        fleet.release([h, *copies])

    await _with_fleet(
        client.endpoint,
        _run,
        run_id="run-110",
        label_environments=True,
        owner="owner-110",
        task_setup_snapshot=_hook,
    )
    assert fakes.environments.snapshots == {}


def test_fl110_ensure_task_snapshot_releases_handle_on_hook_error(caplog):
    """FL-110: hook/snapshot errors release setup handle, cache nothing, and allow retry."""
    # Unconfigured hook fails before acquiring.
    drv0 = MockBackendDriver()
    with SandboxFleet(FleetConfig(backend="mock"), driver=drv0) as f0:
        with pytest.raises(ValidationError, match="task_setup_snapshot"):
            f0.ensure_task_snapshot(Task(id="t", image="img"))
        assert drv0.instances == {}

    # Hook failure wakes concurrent waiters with the error, does not mask on release error,
    # caches nothing, and allows retry.
    attempt = 0
    entered = threading.Event()
    gate = threading.Event()

    def _flaky(task: Task, handle: SandboxHandle) -> None:
        nonlocal attempt
        attempt += 1
        if attempt == 1:
            entered.set()
            gate.wait(timeout=5)
            raise RuntimeError("setup failed")

    class _FailFirstReleaseMock(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.fail_next_release = False

        def release(self, instance_id: str, recycle: bool = False) -> None:
            super().release(instance_id, recycle=recycle)
            if self.fail_next_release:
                self.fail_next_release = False
                raise RuntimeError("release boom")

    drv = _FailFirstReleaseMock()
    drv.fail_next_release = True
    with SandboxFleet(FleetConfig(backend="mock", task_setup_snapshot=_flaky), driver=drv) as fleet:
        task = Task(id="t1", image="img")
        retry_errs: list[BaseException] = []

        def _call_retry() -> None:
            try:
                fleet.ensure_task_snapshot(task, name="s-retry")
            except BaseException as exc:
                retry_errs.append(exc)

        t1 = threading.Thread(target=_call_retry, daemon=True)
        t2 = threading.Thread(target=_call_retry, daemon=True)
        t1.start()
        try:
            assert entered.wait(timeout=5)
            t2.start()
            time.sleep(0.02)
        finally:
            gate.set()
        for t in (t1, t2):
            t.join(timeout=2.0)
            assert not t.is_alive()
        assert len(retry_errs) == 2
        assert all(isinstance(e, RuntimeError) and "setup failed" in str(e) for e in retry_errs)
        assert drv.instances == {} and drv.snapshots == {}

        # Post-hook snapshot error (ALREADY_EXISTS) also releases handle and caches nothing.
        seed_raw = drv.acquire("tmpl", "seed")
        drv.create_snapshot("s-exists", seed_raw.instance_id)
        drv.release(seed_raw.instance_id)
        before_attempt = attempt
        with pytest.raises(RpcError) as dup_err:
            fleet.ensure_task_snapshot(task, name="s-exists")
        assert dup_err.value.code == grpc.StatusCode.ALREADY_EXISTS
        assert attempt == before_attempt + 1
        assert drv.instances == {} and set(drv.snapshots) == {"s-exists"}

        # Next caller succeeds and caches.
        ok = fleet.ensure_task_snapshot(task, name="s-retry")
        assert ok.id == "s-retry" and drv.instances == {}
    # Failed ALREADY_EXISTS snapshot was never tracked for teardown.
    assert "s-exists" in drv.snapshots

    # Sync fleet closes a returned coroutine and raises TypeError without warning.
    async def _async_hook(task: Task, handle: SandboxHandle) -> None:
        return None

    drv_async = MockBackendDriver()
    with SandboxFleet(
        FleetConfig(backend="mock", task_setup_snapshot=_async_hook), driver=drv_async
    ) as fa:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            with pytest.raises(TypeError, match="awaitable"):
                fa.ensure_task_snapshot(Task(id="t", image="img"))
            gc.collect()
        assert not [w for w in caught if "was never awaited" in str(w.message)]
        assert drv_async.instances == {} and drv_async.snapshots == {}

    # Awaitable whose .close() raises still raises TypeError and logs a warning.
    class _BadCloseAwaitable:
        def __await__(self):
            return iter(())

        def close(self) -> None:
            raise RuntimeError("close boom")

    drv_bc = MockBackendDriver()
    with SandboxFleet(
        FleetConfig(backend="mock", task_setup_snapshot=lambda _t, _h: _BadCloseAwaitable()),
        driver=drv_bc,
    ) as fbc:
        with caplog.at_level(logging.WARNING, logger="ate_env_rl.fleet"):
            caplog.clear()
            with pytest.raises(TypeError, match="awaitable"):
                fbc.ensure_task_snapshot(Task(id="bc", image="img"))
            assert any("Failed to close unawaited" in r.getMessage() for r in caplog.records)
        assert drv_bc.instances == {}

    # _copy_snapshot_info error (labels=None) wakes waiters, clears inflight, and allows retry.
    copy_entered = threading.Event()
    copy_gate = threading.Event()

    class _NoneLabelsMock(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.return_none_labels = True

        def create_snapshot(self, *args: Any, **kwargs: Any) -> SnapshotInfo:
            info = super().create_snapshot(*args, **kwargs)
            if self.return_none_labels:
                self.return_none_labels = False
                return dataclasses.replace(info, labels=None)  # type: ignore[arg-type]
            return info

    def _gated_copy_hook(task: Task, handle: SandboxHandle) -> None:
        copy_entered.set()
        copy_gate.wait(timeout=5)

    nl_drv = _NoneLabelsMock()
    with SandboxFleet(
        FleetConfig(backend="mock", task_setup_snapshot=_gated_copy_hook), driver=nl_drv
    ) as fnl:
        ctask = Task(id="nl", image="img")
        nl_errs: list[BaseException] = []

        def _call_nl() -> None:
            try:
                fnl.ensure_task_snapshot(ctask, name="s-nl-1")
            except BaseException as exc:
                nl_errs.append(exc)

        nt1 = threading.Thread(target=_call_nl, daemon=True)
        nt2 = threading.Thread(target=_call_nl, daemon=True)
        nt1.start()
        try:
            assert copy_entered.wait(timeout=5)
            nt2.start()
            time.sleep(0.02)
        finally:
            copy_gate.set()
        for t in (nt1, nt2):
            t.join(timeout=2.0)
            assert not t.is_alive()
        assert len(nl_errs) == 2 and all(isinstance(e, TypeError) for e in nl_errs)
        assert fnl._task_snapshot_inflight == {}
        assert nl_drv.instances == {}
        retried = fnl.ensure_task_snapshot(ctask, name="s-nl-2")
        assert retried.id == "s-nl-2"


def test_fl110_ensure_task_snapshot_key_default_name_and_ttl():
    """FL-110: config validation, round-trip, task key, default name, and TTL precedence."""
    default_cfg = FleetConfig()
    assert default_cfg.task_setup_snapshot is None
    assert default_cfg.task_setup_snapshot_ttl_s is None
    rt_json = FleetConfig.from_dict(json.loads(json.dumps(default_cfg.to_dict())))
    assert rt_json.task_setup_snapshot is None and rt_json.task_setup_snapshot_ttl_s is None

    def _noop(task: Task, handle: SandboxHandle) -> None:
        return None

    for bad_hook in ("fn", 123, True, []):
        with pytest.raises(ValidationError, match="task_setup_snapshot"):
            FleetConfig(task_setup_snapshot=bad_hook)  # type: ignore[arg-type]
    for bad_ttl in (
        True,
        False,
        0,
        -1,
        -0.5,
        1e-9,
        MAX_TIME_TO_LIVE_S + 1,
        1e12,
        1e300,
        float("nan"),
        float("inf"),
        float("-inf"),
        "10",
        10**4500,
    ):
        with pytest.raises(ValidationError, match="task_setup_snapshot_ttl_s"):
            FleetConfig(task_setup_snapshot_ttl_s=bad_ttl)  # type: ignore[arg-type]
    assert (
        FleetConfig(task_setup_snapshot_ttl_s=MIN_SNAPSHOT_TIME_TO_LIVE_S).task_setup_snapshot_ttl_s
        == MIN_SNAPSHOT_TIME_TO_LIVE_S
    )
    assert (
        FleetConfig(task_setup_snapshot_ttl_s=MAX_TIME_TO_LIVE_S).task_setup_snapshot_ttl_s
        == MAX_TIME_TO_LIVE_S
    )

    cfg = FleetConfig(backend="mock", task_setup_snapshot=_noop, task_setup_snapshot_ttl_s=300)
    assert type(cfg.task_setup_snapshot_ttl_s) is float and cfg.task_setup_snapshot_ttl_s == 300.0
    rt = FleetConfig.from_dict(cfg.to_dict())
    assert rt.task_setup_snapshot is _noop and rt.task_setup_snapshot_ttl_s == 300.0

    seen_ttls: list[Any] = []

    class _TtlSpyMock(MockBackendDriver):
        def create_snapshot(self, name, source_environment_id, *, time_to_live=None, labels=None):
            seen_ttls.append(time_to_live)
            return super().create_snapshot(
                name, source_environment_id, time_to_live=time_to_live, labels=labels
            )

    spy = _TtlSpyMock()
    with SandboxFleet(cfg, driver=spy) as fleet:
        with pytest.raises(ValidationError):
            fleet.ensure_task_snapshot("not-a-task")  # type: ignore[arg-type]
        with pytest.raises(ValidationError):
            fleet.ensure_task_snapshot(Task(id="t", image="img"), name="")
        assert spy.instances == {}

        t_a = Task(id="t1", image="img-a", template=None, metadata={"x": 1})
        t_a_same = Task(id="t1", image="img-a", template=None, metadata={"x": 2})
        t_id = Task(id="t2", image="img-a", template=None)
        t_img = Task(id="t1", image="img-b", template=None)
        t_tmpl = Task(id="t1", image="img-a", template="tmpl-2")

        s_a = fleet.ensure_task_snapshot(t_a)
        assert fleet.ensure_task_snapshot(t_a_same).id == s_a.id
        s_id = fleet.ensure_task_snapshot(t_id, time_to_live=45)
        s_img = fleet.ensure_task_snapshot(t_img, time_to_live=0)
        s_tmpl = fleet.ensure_task_snapshot(t_tmpl)

        assert len({s_a.id, s_id.id, s_img.id, s_tmpl.id}) == 4
        assert seen_ttls == [300.0, 45, 0, 300.0]
        assert s_a.expire_time is not None
        assert s_id.expire_time is not None
        assert s_img.expire_time is None

        for task, snap in ((t_a, s_a), (t_id, s_id), (t_img, s_img), (t_tmpl, s_tmpl)):
            digest = hashlib.sha256(
                f"{task.id}\0{task.image}\0{task.template or ''}".encode()
            ).hexdigest()[:12]
            assert re.fullmatch(rf"task-{digest}-[0-9a-f]{{8}}", snap.id)

    # Both None passes None (no deadline).
    spy2 = _TtlSpyMock()
    seen_ttls.clear()
    with SandboxFleet(
        FleetConfig(backend="mock", task_setup_snapshot=_noop), driver=spy2
    ) as fleet2:
        s_none = fleet2.ensure_task_snapshot(Task(id="t1", image="img-a"))
        assert seen_ttls == [None] and s_none.expire_time is None


async def test_fl110_ensure_task_snapshot_validation_and_cache_races():
    """FL-110: pre-acquire validation, get_type_hints, and delete-during-release race."""
    # typing.get_type_hints resolves FleetConfig and FleetForkResult without localns.
    cfg_hints = typing.get_type_hints(FleetConfig)
    assert "task_setup_snapshot" in cfg_hints
    assert typing.get_type_hints(FleetForkResult)["handles"] == list[SandboxHandle]
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import typing; "
                "from ate_env_rl.config import FleetConfig; "
                "from ate_env_rl.types import FleetForkResult; "
                "assert 'task_setup_snapshot' in typing.get_type_hints(FleetConfig); "
                "assert 'handles' in typing.get_type_hints(FleetForkResult)"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert proc.returncode == 0, proc.stderr

    # Invalid time_to_live, name, and labels fail with ValidationError before acquire/hook.
    acquires = 0
    hook_calls = 0

    class _CountMock(MockBackendDriver):
        def acquire(self, *args: Any, **kwargs: Any) -> RawSandboxInstance:
            nonlocal acquires
            acquires += 1
            return super().acquire(*args, **kwargs)

    def _hook(task: Task, handle: SandboxHandle) -> None:
        nonlocal hook_calls
        hook_calls += 1

    drv = _CountMock()
    task = Task(id="v", image="img")
    with SandboxFleet(FleetConfig(backend="mock", task_setup_snapshot=_hook), driver=drv) as fl:
        for bad_ttl in (
            True,
            False,
            -1,
            timedelta(seconds=-1),
            float("nan"),
            float("inf"),
            1e-9,
            MAX_TIME_TO_LIVE_S + 1,
            1e12,
            1e300,
            10**4500,
            "bad",
        ):
            with pytest.raises(ValidationError):
                fl.ensure_task_snapshot(task, time_to_live=bad_ttl)  # type: ignore[arg-type]
        for bad_name in ("BAD_NAME", "ok\n", "fork-x", 123):
            with pytest.raises(ValidationError):
                fl.ensure_task_snapshot(task, name=bad_name)  # type: ignore[arg-type]
        for bad_labels in (
            {1: 2},
            {"k": 1},
            {"": "v"},
            {"bad\nk": "v"},
            {"k" * 64: "v"},
            {"k": "x" * 257},
            {f"k{i}": "v" for i in range(33)},
            [("a", "b")],
        ):
            with pytest.raises(ValidationError):
                fl.ensure_task_snapshot(task, labels=bad_labels)  # type: ignore[arg-type]
        assert acquires == 0 and hook_calls == 0

        # Unlabeled fleet accepts 32 labels (including reserved key) and timedelta TTLs.
        lbl32 = {f"k{i}": "v" for i in range(31)} | {FLEET_RUN_ID_LABEL: "manual"}
        s32 = fl.ensure_task_snapshot(
            Task(id="v32", image="img"), labels=lbl32, time_to_live=timedelta(0)
        )
        assert len(s32.labels) == 32 and s32.expire_time is None
        s_td = fl.ensure_task_snapshot(
            Task(id="vtd", image="img"), time_to_live=timedelta(seconds=5)
        )
        assert s_td.expire_time is not None

        # labels is copied once before validation (a second read would return an invalid key).
        class _FlippingMapping(Mapping[Any, Any]):
            def __init__(self) -> None:
                self.reads = 0

            def __iter__(self):
                self.reads += 1
                return iter(("ok",) if self.reads == 1 else (1,))

            def __getitem__(self, key: Any) -> Any:
                return "1"

            def __len__(self) -> int:
                return 1

        flip = _FlippingMapping()
        s_flip = fl.ensure_task_snapshot(Task(id="vflip", image="img"), labels=flip)
        assert s_flip.labels == {"ok": "1"} and flip.reads == 1

    # Deleting the snapshot during setup-handle release prevents caching (sync).
    sync_runs = 0
    sf_box: list[SandboxFleet] = []

    class _DeleteOnReleaseSyncMock(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.drop_once = True

        def release(self, instance_id: str, recycle: bool = False) -> None:
            if self.drop_once:
                self.drop_once = False
                sf_box[0].delete_snapshot("s-drop-1")
            super().release(instance_id, recycle=recycle)

    def _s_hook(t: Task, h: SandboxHandle) -> None:
        nonlocal sync_runs
        sync_runs += 1

    with SandboxFleet(
        FleetConfig(backend="mock", task_setup_snapshot=_s_hook),
        driver=_DeleteOnReleaseSyncMock(),
    ) as sf:
        sf_box.append(sf)
        rtask = Task(id="drop", image="img")
        r1 = sf.ensure_task_snapshot(rtask, name="s-drop-1")
        assert r1.id == "s-drop-1" and sync_runs == 1
        r2 = sf.ensure_task_snapshot(rtask, name="s-drop-2")
        assert r2.id == "s-drop-2" and sync_runs == 2

    # Same delete-during-release race on AsyncSandboxFleet.
    async_runs = 0
    af_box: list[AsyncSandboxFleet] = []

    class _DeleteOnReleaseAsyncMock(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.drop_once = True

        async def release_async(self, instance_id: str, recycle: bool = False) -> None:
            if self.drop_once:
                self.drop_once = False
                await af_box[0].delete_snapshot("a-drop-1")
            super().release(instance_id, recycle=recycle)

    async def _a_hook(t: Task, h: SandboxHandle) -> None:
        nonlocal async_runs
        async_runs += 1

    af = AsyncSandboxFleet(
        FleetConfig(backend="mock", task_setup_snapshot=_a_hook),
        driver=_DeleteOnReleaseAsyncMock(),
    )
    af_box.append(af)
    try:
        rtask = Task(id="drop", image="img")
        ar1 = await af.ensure_task_snapshot(rtask, name="a-drop-1")
        assert ar1.id == "a-drop-1" and async_runs == 1
        ar2 = await af.ensure_task_snapshot(rtask, name="a-drop-2")
        assert ar2.id == "a-drop-2" and async_runs == 2
        await af.teardown()
    finally:
        await af.close_async()


def _make_fake_datetime(now_box: list[datetime]) -> type[datetime]:
    class _FakeDatetime(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:
            current = now_box[0]
            if tz is None:
                return current.replace(tzinfo=None)
            return current.astimezone(tz)

    return _FakeDatetime


def test_fl110_ensure_task_snapshot_evicts_expired_entry(monkeypatch):
    """FL-110: sync ensure_task_snapshot evicts expired entries and keeps teardown tracking."""
    # Real-clock TTL expiry followed by a simulated server sweep.
    repro_calls = 0

    def _repro_hook(task: Task, handle: SandboxHandle) -> None:
        nonlocal repro_calls
        repro_calls += 1

    def _wait_past(deadline: datetime) -> None:
        stop = time.monotonic() + 2.0
        while datetime.now(timezone.utc) < deadline and time.monotonic() < stop:
            time.sleep(0.001)
        assert datetime.now(timezone.utc) >= deadline

    repro_driver = MockBackendDriver()
    repro_task = Task(id="exp-repro", image="img")
    with SandboxFleet(
        FleetConfig(
            backend="mock",
            task_setup_snapshot=_repro_hook,
            task_setup_snapshot_ttl_s=1e-6,
        ),
        driver=repro_driver,
    ) as fleet:
        first = fleet.ensure_task_snapshot(repro_task)
        assert first.expire_time is not None and repro_calls == 1
        first_gen = fleet._owned_snapshots[first.id]
        _wait_past(first.expire_time)
        repro_driver.delete_snapshot(first.id, force=False)

        second = fleet.ensure_task_snapshot(repro_task)
        assert second.id != first.id and second.expire_time is not None
        assert repro_calls == 2
        h2 = fleet.acquire(repro_task, source_snapshot=second.id)
        fleet.release(h2)

        _wait_past(second.expire_time)
        third = fleet.ensure_task_snapshot(repro_task)
        assert third.id not in {first.id, second.id}
        assert repro_calls == 3
        h3 = fleet.acquire(repro_task, source_snapshot=third.id)
        fleet.release(h3)

        assert fleet._owned_snapshots.get(first.id) == first_gen
        assert {first.id, second.id, third.id} <= set(fleet._owned_snapshots)
        report = fleet.teardown(verify=True)
        assert report is not None and report.clean
        assert repro_driver.snapshots == {}
        assert fleet._owned_snapshots == {}
        assert fleet._task_snapshot_cache == {}

    # Controlled clock: exact boundary, concurrent refresh dedup, unswept old tag,
    # failed refresh, unset/naive/offset expire_time, and expiry during release.
    t0 = datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc)
    now_box = [t0]
    fake_dt = _make_fake_datetime(now_box)
    monkeypatch.setattr(fleet_mod, "datetime", fake_dt)
    monkeypatch.setattr(mock_mod, "datetime", fake_dt)

    calls = 0
    gate_next = False
    fail_next = False
    entered = threading.Event()
    proceed = threading.Event()

    def _hook(task: Task, handle: SandboxHandle) -> None:
        nonlocal calls, gate_next, fail_next
        calls += 1
        if gate_next:
            gate_next = False
            entered.set()
            assert proceed.wait(timeout=5.0)
        if fail_next:
            fail_next = False
            raise RuntimeError("refresh boom")

    class _ExpireOnReleaseMock(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.advance_on_release: timedelta | None = None

        def release(self, instance_id: str, recycle: bool = False) -> None:
            delta = self.advance_on_release
            if delta is not None:
                self.advance_on_release = None
                now_box[0] = now_box[0] + delta
            super().release(instance_id, recycle=recycle)

    driver = _ExpireOnReleaseMock()
    task = Task(id="exp", image="img")
    key = (task.id, task.image, task.template)
    with SandboxFleet(
        FleetConfig(
            backend="mock",
            task_setup_snapshot=_hook,
            task_setup_snapshot_ttl_s=60.0,
        ),
        driver=driver,
    ) as fleet:
        s1 = fleet.ensure_task_snapshot(task, labels={"v": "1"})
        assert s1.expire_time == t0 + timedelta(seconds=60) and calls == 1
        assert key in fleet._task_snapshot_cache
        s1_gen = fleet._owned_snapshots[s1.id]

        # One microsecond before expire_time is still a live cache hit.
        now_box[0] = s1.expire_time - timedelta(microseconds=1)
        hit = fleet.ensure_task_snapshot(task)
        assert hit.id == s1.id and calls == 1
        assert isinstance(hit.labels, dict)
        hit.labels["v"] = "mutated"
        assert fleet.ensure_task_snapshot(task).labels == {"v": "1"}

        # At exact expire_time, evict without dropping the unswept tag and dedup callers.
        now_box[0] = s1.expire_time
        gate_next = True
        results: list[SnapshotInfo] = []
        errors: list[BaseException] = []
        res_lock = threading.Lock()

        def _call() -> None:
            try:
                info = fleet.ensure_task_snapshot(task)
            except BaseException as exc:
                with res_lock:
                    errors.append(exc)
            else:
                with res_lock:
                    results.append(info)

        th1 = threading.Thread(target=_call, daemon=True)
        th2 = threading.Thread(target=_call, daemon=True)
        th1.start()
        try:
            assert entered.wait(timeout=5.0)
            assert key not in fleet._task_snapshot_cache
            assert fleet._owned_snapshots.get(s1.id) == s1_gen
            th2.start()
            time.sleep(0.02)
        finally:
            proceed.set()
        for th in (th1, th2):
            th.join(timeout=5.0)
            assert not th.is_alive()
        assert errors == [] and len(results) == 2
        s2 = results[0]
        assert results[1].id == s2.id and s2.id != s1.id and calls == 2
        assert s2.expire_time == s1.expire_time + timedelta(seconds=60)
        assert fleet.ensure_task_snapshot(task).id == s2.id and calls == 2
        assert s1.id in driver.snapshots and s2.id in driver.snapshots
        assert fleet._owned_snapshots.get(s1.id) == s1_gen
        s2_gen = fleet._owned_snapshots[s2.id]

        # A failed refresh leaves the expired entry evicted, old tag owned, handle released.
        now_box[0] = s2.expire_time
        fail_next = True
        with pytest.raises(RuntimeError, match="refresh boom"):
            fleet.ensure_task_snapshot(task)
        assert calls == 3
        assert key not in fleet._task_snapshot_cache
        assert fleet._owned_snapshots.get(s2.id) == s2_gen
        assert driver.instances == {}

        # Reusing an explicit name before the server sweeps fails with ALREADY_EXISTS
        # while keeping the old tag tracked for teardown.
        named_task = Task(id="exp-named", image="img")
        named_key = (named_task.id, named_task.image, named_task.template)
        sn = fleet.ensure_task_snapshot(named_task, name="exp-fixed")
        assert sn.expire_time is not None
        sn_gen = fleet._owned_snapshots[sn.id]
        now_box[0] = sn.expire_time
        with pytest.raises(RpcError) as exc_info:
            fleet.ensure_task_snapshot(named_task, name="exp-fixed")
        assert exc_info.value.code == grpc.StatusCode.ALREADY_EXISTS
        assert named_key not in fleet._task_snapshot_cache
        assert fleet._owned_snapshots.get(sn.id) == sn_gen
        assert driver.instances == {}

        # Naive expire_time is treated as UTC; non-UTC aware offsets compare in UTC.
        tz_task = Task(id="exp-tz", image="img")
        tz_key = (tz_task.id, tz_task.image, tz_task.template)
        stz1 = fleet.ensure_task_snapshot(tz_task)
        fleet._task_snapshot_cache[tz_key] = dataclasses.replace(
            stz1, expire_time=(now_box[0] + timedelta(microseconds=1)).replace(tzinfo=None)
        )
        assert fleet.ensure_task_snapshot(tz_task).id == stz1.id
        fleet._task_snapshot_cache[tz_key] = dataclasses.replace(
            stz1, expire_time=now_box[0].replace(tzinfo=None)
        )
        stz2 = fleet.ensure_task_snapshot(tz_task)
        assert stz2.id != stz1.id
        plus_two = timezone(timedelta(hours=2))
        fleet._task_snapshot_cache[tz_key] = dataclasses.replace(
            stz2, expire_time=(now_box[0] + timedelta(microseconds=1)).astimezone(plus_two)
        )
        assert fleet.ensure_task_snapshot(tz_task).id == stz2.id
        fleet._task_snapshot_cache[tz_key] = dataclasses.replace(
            stz2, expire_time=now_box[0].astimezone(plus_two)
        )
        stz3 = fleet.ensure_task_snapshot(tz_task)
        assert stz3.id != stz2.id

        # A snapshot that expires during setup-handle release is not cached,
        # stays tracked for teardown, and is recreated on the next call.
        rel_task = Task(id="exp-rel", image="img")
        rel_key = (rel_task.id, rel_task.image, rel_task.template)
        driver.advance_on_release = timedelta(seconds=60)
        sr1 = fleet.ensure_task_snapshot(rel_task)
        assert rel_key not in fleet._task_snapshot_cache
        assert sr1.id in fleet._owned_snapshots
        now_box[0] = now_box[0] - timedelta(seconds=30)
        sr2 = fleet.ensure_task_snapshot(rel_task)
        assert sr2.id != sr1.id and rel_key in fleet._task_snapshot_cache

        # Unset expire_time (time_to_live=0) never expires from the cache.
        no_ttl_task = Task(id="exp-none", image="img")
        s_none = fleet.ensure_task_snapshot(no_ttl_task, time_to_live=0)
        assert s_none.expire_time is None
        now_box[0] = now_box[0] + timedelta(days=3650)
        assert fleet.ensure_task_snapshot(no_ttl_task).id == s_none.id

        expected_owned = {s1.id, s2.id, sn.id, stz1.id, stz2.id, stz3.id, sr1.id, sr2.id, s_none.id}
        assert set(fleet._owned_snapshots) == expected_owned
        assert set(driver.snapshots) == expected_owned
        report = fleet.teardown(verify=True)
        assert report is not None and report.clean
        assert driver.snapshots == {}
        assert fleet._owned_snapshots == {}
        assert fleet._task_snapshot_cache == {}


async def test_fl110_async_ensure_task_snapshot_evicts_expired_entry(monkeypatch):
    """FL-110, FL-87: async ensure_task_snapshot evicts expired entries and keeps tracking."""
    # Real-clock TTL expiry followed by a simulated server sweep.
    repro_calls = 0

    async def _repro_hook(task: Task, handle: SandboxHandle) -> None:
        nonlocal repro_calls
        repro_calls += 1

    async def _wait_past(deadline: datetime) -> None:
        stop = time.monotonic() + 2.0
        while datetime.now(timezone.utc) < deadline and time.monotonic() < stop:
            await asyncio.sleep(0.001)
        assert datetime.now(timezone.utc) >= deadline

    repro_driver = MockBackendDriver()
    repro_task = Task(id="aexp-repro", image="img")
    repro_fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="mock",
            task_setup_snapshot=_repro_hook,
            task_setup_snapshot_ttl_s=1e-6,
        ),
        driver=repro_driver,
    )
    try:
        first = await repro_fleet.ensure_task_snapshot(repro_task)
        assert first.expire_time is not None and repro_calls == 1
        first_gen = repro_fleet._fleet._owned_snapshots[first.id]
        await _wait_past(first.expire_time)
        repro_driver.delete_snapshot(first.id, force=False)

        second = await repro_fleet.ensure_task_snapshot(repro_task)
        assert second.id != first.id and second.expire_time is not None
        assert repro_calls == 2
        h2 = await repro_fleet.acquire(repro_task, source_snapshot=second.id)
        await repro_fleet.release(h2)

        await _wait_past(second.expire_time)
        third = await repro_fleet.ensure_task_snapshot(repro_task)
        assert third.id not in {first.id, second.id}
        assert repro_calls == 3
        h3 = await repro_fleet.acquire(repro_task, source_snapshot=third.id)
        await repro_fleet.release(h3)

        assert repro_fleet._fleet._owned_snapshots.get(first.id) == first_gen
        assert {first.id, second.id, third.id} <= set(repro_fleet._fleet._owned_snapshots)
        report = await repro_fleet.teardown(verify=True)
        assert report is not None and report.clean
        assert repro_driver.snapshots == {}
        assert repro_fleet._fleet._owned_snapshots == {}
        assert repro_fleet._fleet._task_snapshot_cache == {}
    finally:
        await repro_fleet.close_async()

    # Controlled clock: exact boundary, concurrent refresh dedup, unswept old tag,
    # failed refresh, unset expire_time, and expiry during release_async.
    t0 = datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc)
    now_box = [t0]
    fake_dt = _make_fake_datetime(now_box)
    monkeypatch.setattr(fleet_mod, "datetime", fake_dt)
    monkeypatch.setattr(mock_mod, "datetime", fake_dt)

    calls = 0
    gate_next = False
    fail_next = False
    entered = asyncio.Event()
    proceed = asyncio.Event()

    async def _hook(task: Task, handle: SandboxHandle) -> None:
        nonlocal calls, gate_next, fail_next
        calls += 1
        if gate_next:
            gate_next = False
            entered.set()
            await asyncio.wait_for(proceed.wait(), timeout=5.0)
        if fail_next:
            fail_next = False
            raise RuntimeError("async refresh boom")

    class _ExpireOnReleaseAsyncMock(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.advance_on_release: timedelta | None = None

        async def release_async(self, instance_id: str, recycle: bool = False) -> None:
            delta = self.advance_on_release
            if delta is not None:
                self.advance_on_release = None
                now_box[0] = now_box[0] + delta
            super().release(instance_id, recycle=recycle)

    driver = _ExpireOnReleaseAsyncMock()
    task = Task(id="aexp", image="img")
    key = (task.id, task.image, task.template)
    af = AsyncSandboxFleet(
        FleetConfig(
            backend="mock",
            task_setup_snapshot=_hook,
            task_setup_snapshot_ttl_s=60.0,
        ),
        driver=driver,
    )
    try:
        s1 = await af.ensure_task_snapshot(task, labels={"v": "1"})
        assert s1.expire_time == t0 + timedelta(seconds=60) and calls == 1
        assert key in af._fleet._task_snapshot_cache
        s1_gen = af._fleet._owned_snapshots[s1.id]

        now_box[0] = s1.expire_time - timedelta(microseconds=1)
        hit = await af.ensure_task_snapshot(task)
        assert hit.id == s1.id and calls == 1
        assert isinstance(hit.labels, dict)
        hit.labels["v"] = "mutated"
        assert (await af.ensure_task_snapshot(task)).labels == {"v": "1"}

        now_box[0] = s1.expire_time
        gate_next = True
        w1 = asyncio.create_task(af.ensure_task_snapshot(task))
        w2: asyncio.Task[SnapshotInfo] | None = None
        try:
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            assert key not in af._fleet._task_snapshot_cache
            assert af._fleet._owned_snapshots.get(s1.id) == s1_gen
            w2 = asyncio.create_task(af.ensure_task_snapshot(task))
            await asyncio.sleep(0)
            loop = asyncio.get_running_loop()
            assert af._task_snapshot_inflight[loop][key].waiters == 2
        finally:
            proceed.set()
        assert w2 is not None
        r1, r2 = await asyncio.wait_for(asyncio.gather(w1, w2), timeout=5.0)
        assert r1.id == r2.id and r1.id != s1.id and calls == 2
        assert r1.expire_time == s1.expire_time + timedelta(seconds=60)
        assert (await af.ensure_task_snapshot(task)).id == r1.id and calls == 2
        assert s1.id in driver.snapshots and r1.id in driver.snapshots
        assert af._fleet._owned_snapshots.get(s1.id) == s1_gen
        r1_gen = af._fleet._owned_snapshots[r1.id]

        now_box[0] = r1.expire_time
        fail_next = True
        with pytest.raises(RuntimeError, match="async refresh boom"):
            await af.ensure_task_snapshot(task)
        assert calls == 3
        assert key not in af._fleet._task_snapshot_cache
        assert af._fleet._owned_snapshots.get(r1.id) == r1_gen
        assert driver.instances == {}

        rel_task = Task(id="aexp-rel", image="img")
        rel_key = (rel_task.id, rel_task.image, rel_task.template)
        driver.advance_on_release = timedelta(seconds=60)
        sr1 = await af.ensure_task_snapshot(rel_task)
        assert rel_key not in af._fleet._task_snapshot_cache
        assert sr1.id in af._fleet._owned_snapshots
        now_box[0] = now_box[0] - timedelta(seconds=30)
        sr2 = await af.ensure_task_snapshot(rel_task)
        assert sr2.id != sr1.id and rel_key in af._fleet._task_snapshot_cache

        no_ttl_task = Task(id="aexp-none", image="img")
        s_none = await af.ensure_task_snapshot(no_ttl_task, time_to_live=0)
        assert s_none.expire_time is None
        now_box[0] = now_box[0] + timedelta(days=3650)
        assert (await af.ensure_task_snapshot(no_ttl_task)).id == s_none.id

        expected_owned = {s1.id, r1.id, sr1.id, sr2.id, s_none.id}
        assert set(af._fleet._owned_snapshots) == expected_owned
        assert set(driver.snapshots) == expected_owned
        report = await af.teardown(verify=True)
        assert report is not None and report.clean
        assert driver.snapshots == {}
        assert af._fleet._owned_snapshots == {}
        assert af._fleet._task_snapshot_cache == {}
    finally:
        await af.close_async()
