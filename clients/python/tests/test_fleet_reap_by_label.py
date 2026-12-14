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

"""Fleet labeling and cross-process reap/verify by label: FL-59 to FL-73."""

from __future__ import annotations

import asyncio
import importlib.metadata
import inspect
import json
import logging
import math
import os
import re
import shutil
import subprocess
import sys
import sysconfig
import time
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, TypeVar

import grpc
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from ate_env_rl import (
    FLEET_OWNER_LABEL,
    FLEET_RUN_ID_LABEL,
    Client,
    EgressPolicy,
    EgressRule,
    EnvironmentInfo,
    EnvironmentPage,
    EnvironmentStatus,
    FleetConfig,
    HttpRule,
    HttpsRule,
    NotFoundError,
    PreflightError,
    ReapReport,
    RpcError,
    SandboxFleet,
    SandboxStartError,
    ServerInfo,
    Task,
    TeardownReport,
    reap_by_label,
    reap_by_label_async,
    reap_orphans,
    reap_orphans_async,
    verify_by_label,
    verify_by_label_async,
)
from ate_env_rl._gen.ateenv.v1alpha import env_pb2
from ate_env_rl.backend.base import BackendDriver
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.cli import main as cli_main
from ate_env_rl.config import ValidationError
from ate_env_rl.errors import FailedPreconditionError
from ate_env_rl.runtime.mock import MockRuntimeHook
from ate_env_rl.types import EnvironmentSpec, RawSandboxInstance

IMG_A = "docker.io/library/python@sha256:" + "a" * 64
IMG_B = "docker.io/library/python@sha256:" + "b" * 64
PYPI = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
GITHUB = EgressPolicy(rules=(EgressRule(http=HttpRule(hostnames=("github.com",))),))
_GENERATED_OWNER_RE = re.compile(r"^owner-[0-9a-f]{12}$")
_T = TypeVar("_T")


class _StubClient(Client):
    """Minimal in-memory Client stub for fast Hypothesis and settle tests."""

    def __init__(self, envs=None, delete_errors=None, list_fn=None, delete_fn=None):
        self.envs: dict[str, EnvironmentInfo] = dict(envs or {})
        self.delete_errors: dict[str, Exception] = dict(delete_errors or {})
        self.delete_calls: list[str] = []
        self._list_fn = list_fn
        self._delete_fn = delete_fn

    async def server_info(self, *, timeout=None) -> ServerInfo:
        return ServerInfo("stub", "0", "0", ("labels",))

    async def list_environments(
        self, *, atespace="ate-env", page_size=0, page_token="", statuses=(), label_selector=None, timeout=None
    ) -> EnvironmentPage:
        if self._list_fn is not None:
            return self._list_fn()
        items = [
            e for e in sorted(self.envs.values(), key=lambda x: x.id)
            if not label_selector or all(e.labels.get(k) == v for k, v in label_selector.items())
        ]
        if label_selector and page_token:
            items = [e for e in items if e.id > page_token]
        limit = page_size or 100
        page = items[:limit]
        tok = page[-1].id if label_selector and len(items) > limit else ""
        return EnvironmentPage(environments=tuple(page), next_page_token=tok)

    async def delete(self, id: str, *, atespace="ate-env", timeout=None) -> None:
        self.delete_calls.append(id)
        if self._delete_fn is not None:
            await self._delete_fn(id)
        if id in self.delete_errors:
            err = self.delete_errors[id]
            if isinstance(err, NotFoundError):
                self.envs.pop(id, None)
            raise err
        if id not in self.envs:
            raise NotFoundError(f"{id} not found")
        del self.envs[id]


async def _with_fleet(endpoint: str, fn: Callable[[SandboxFleet], _T], **cfg_kw: Any) -> _T:
    def _run() -> _T:
        fleet = SandboxFleet(FleetConfig(backend="substrate", endpoint=endpoint, **cfg_kw))
        try:
            return fn(fleet)
        finally:
            fleet.close()

    return await asyncio.to_thread(_run)


async def _assert_invalid_before_rpc(
    fakes, async_fn, sync_fn, client: Client, bad_cases: list[dict[str, Any]], *sync_pos: Any
) -> None:
    for kw in bad_cases:
        with pytest.raises(ValidationError):
            await async_fn(client, **kw)
        with pytest.raises(ValidationError):
            await asyncio.to_thread(sync_fn, client.endpoint, **kw)
    with pytest.raises(ValidationError):
        await asyncio.to_thread(sync_fn, client, *sync_pos)
    with pytest.raises(ValidationError):
        await async_fn(client, *sync_pos, auth_token="secret")
    assert fakes.environments.server_info_calls == 0
    assert fakes.environments.list_page_sizes == []


# ---------------------------------------------------------------------------
# FL-59: Configuration validation and default-off behavior
# ---------------------------------------------------------------------------


def test_fl59_config_validates_labeling_and_reserved_keys():
    default_cfg = FleetConfig()
    assert default_cfg.label_environments is False and default_cfg.owner is None

    for bad_flag in ("true", 1, 0, None):
        with pytest.raises(ValidationError):
            FleetConfig(label_environments=bad_flag)  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        FleetConfig(owner="worker-1")
    for bad_owner in ("", 123, ["w"], "x" * 257, "é" * 129, "bad\ud800owner"):
        with pytest.raises(ValidationError):
            FleetConfig(label_environments=True, owner=bad_owner)  # type: ignore[arg-type]

    # Exact 256 UTF-8 byte boundary, 30 custom labels, and round-trip.
    exact_30 = FleetConfig(
        label_environments=True,
        owner="é" * 128,
        run_id="run-1",
        labels={f"k{i:02d}": "v" if i else "" for i in range(30)},
    )
    assert len(exact_30.labels) == 30
    rt = FleetConfig.from_dict(json.loads(json.dumps(exact_30.to_dict())))
    assert rt.label_environments is True and rt.owner == "é" * 128 and rt.labels == exact_30.labels

    for flag in (False, True):
        for reserved in (FLEET_RUN_ID_LABEL, FLEET_OWNER_LABEL):
            with pytest.raises(ValidationError):
                FleetConfig(label_environments=flag, labels={reserved: "x"})

    for bad_labels in (
        {f"k{i:02d}": "v" for i in range(31)}, {"": "v"}, {"a" * 64: "v"}, {"bad\nkey": "v"}, {"café": "v"},
        {"k": "x" * 257}, {"k": "é" * 129}, {"k": "bad\ud800val"}, {"k": 123}, {123: "v"},
    ):
        with pytest.raises(ValidationError):
            FleetConfig(label_environments=True, labels=bad_labels)  # type: ignore[arg-type]

    assert FleetConfig(labels={"café": "v", "big": "x" * 300}).label_environments is False


async def test_fl59_default_off_sends_no_labels_and_skips_feature_check(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = False
    fakes.environments.server_info_unimplemented = True
    fakes.environments.domain_nodes = {"d0": ["n1"]}
    fakes.environments.template_selectors[("ate-env", "default-template")] = {}

    def _run(fleet: SandboxFleet):
        assert fleet.owner is None
        rep = fleet.preflight_report(strict=True)
        fleet.setup([Task(id="t1", image=IMG_A)])
        h = fleet.acquire(Task(id="t2", image=IMG_A))
        stored = {e.id: dict(e.labels) for e in fakes.environments.environments.values()}
        fleet.release(h)
        return rep, stored

    report, stored = await _with_fleet(
        client.endpoint, _run, run_id="run-off", labels={"team": "rl"}
    )
    assert fakes.environments.server_info_calls == 0
    assert report.check("labels") is None
    assert stored and all(lbls == {} for lbls in stored.values())


# ---------------------------------------------------------------------------
# FL-60: Cold & warm creates send labels, owner generation/logging, error preservation
# ---------------------------------------------------------------------------


async def test_fl60_cold_and_warm_creates_send_labels(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    custom = {"stage": "rollout", "empty": ""}

    def _run(fleet: SandboxFleet):
        fleet.setup([Task(id="s1", image=IMG_A)])
        fleet.warm_images([IMG_B], replicas=1, egress_policy=PYPI)
        fleet.warm_image(IMG_A, replicas=1, egress_policy=GITHUB)
        fleet.set_pool_replicas(IMG_B, 2)
        cold = fleet.acquire(Task(id="cold-1", image=IMG_A, egress_policy=EgressPolicy()))
        snap = {e.id: dict(e.labels) for e in fakes.environments.environments.values()}
        fleet.release(cold)
        return fleet.run_id, fleet.owner, snap

    run_id, owner, snap = await _with_fleet(
        client.endpoint,
        _run,
        run_id="run-60",
        owner="worker-a-1",
        label_environments=True,
        labels=custom,
        max_warmpool_replicas=1,
    )
    assert run_id == "run-60" and owner == "worker-a-1" and len(snap) == 6
    want = {"stage": "rollout", "empty": "", FLEET_RUN_ID_LABEL: "run-60", FLEET_OWNER_LABEL: "worker-a-1"}
    assert all(lbls == want for lbls in snap.values())


async def test_fl60_generated_owner_is_random_unique_and_logged(fake_stack, caplog):
    client, fakes = fake_stack
    fakes.environments.environment_store = True

    def _run(f1: SandboxFleet):
        f2 = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, tenancy="ate-env", run_id="run-log", label_environments=True)
        )
        try:
            assert isinstance(SandboxFleet.run_id, property) and isinstance(SandboxFleet.owner, property)
            with caplog.at_level(logging.INFO, logger="ate_env_rl.fleet"):
                f1.setup([])
            return f1.run_id, f1.owner, f2.owner
        finally:
            f2.close()

    run_id, o1, o2 = await _with_fleet(
        client.endpoint, _run, tenancy="ate-env", run_id="run-log", label_environments=True
    )
    assert o1 and o2 and o1 != o2 and _GENERATED_OWNER_RE.match(o1) and _GENERATED_OWNER_RE.match(o2)
    info = [r.getMessage() for r in caplog.records if r.name == "ate_env_rl.fleet" and r.levelno == logging.INFO and run_id in r.getMessage()]
    assert len(info) == 1 and o1 in info[0] and "ate-env" in info[0]


async def test_fl60_store_off_error_preserved_and_mock_records_labels(fake_stack, monkeypatch):
    client, fakes = fake_stack
    fakes.environments.environment_store = True

    def _flip(fleet: SandboxFleet):
        fleet.preflight()
        fakes.environments.environment_store = False
        with pytest.raises(SandboxStartError) as cold_err:
            fleet.acquire(Task(id="c1", image=IMG_A))
        with pytest.raises(SandboxStartError) as warm_err:
            fleet.warm_image(IMG_A, replicas=1)
        return str(cold_err.value), str(warm_err.value)

    for msg in await _with_fleet(
        client.endpoint, _flip, run_id="run-flip", owner="own-flip", label_environments=True
    ):
        assert ("environment store" in msg.lower() or "labels" in msg.lower()) and "ActorTemplate" not in msg

    async def _fail_create(self, *args, **kwargs):
        raise FailedPreconditionError("ActorTemplate labels check failed")

    monkeypatch.setattr(Client, "create", _fail_create)

    def _default_off(fleet: SandboxFleet):
        with pytest.raises(SandboxStartError) as cold_err:
            fleet.acquire(Task(id="c2", image=IMG_A))
        with pytest.raises(SandboxStartError) as warm_err:
            fleet.warm_image(IMG_A, replicas=1)
        return str(cold_err.value), str(warm_err.value)

    off_cold, off_warm = await _with_fleet(client.endpoint, _default_off, label_environments=False)
    assert "ActorTemplate" in off_cold and "ActorTemplate" in off_warm

    drv = MockBackendDriver()
    mf = SandboxFleet(
        FleetConfig(backend="mock", run_id="mock-run", owner="mock-owner", label_environments=True, labels={"env": "dev"}),
        driver=drv,
    )
    try:
        mf.setup([Task(id="m1", image=IMG_A)])
        mf.warm_image(IMG_B, replicas=1, egress_policy=PYPI)
        h = mf.acquire(Task(id="m2", image=IMG_A))
        want = {"env": "dev", FLEET_RUN_ID_LABEL: "mock-run", FLEET_OWNER_LABEL: "mock-owner"}
        assert drv.instances[h.sandbox_id].metadata["labels"] == want
        assert drv.warm_pool_labels[("default-template", IMG_A)] == want
        assert any(isinstance(k, tuple) and len(k) == 3 and k[1] == IMG_B and v == want for k, v in drv.warm_pool_labels.items())
    finally:
        mf.close()


# ---------------------------------------------------------------------------
# FL-61 & FL-62: Upfront, lazy, cached, and preflight_report server checks
# ---------------------------------------------------------------------------


async def test_fl61_init_makes_no_rpc(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = False

    def _check_init(fleet: SandboxFleet):
        assert fakes.environments.server_info_calls == 0 and fakes.environments.call_log == []

    await _with_fleet(client.endpoint, _check_init, label_environments=True)


async def test_fl61_preflight_and_setup_fail_without_labels(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = False

    def _run(fleet: SandboxFleet):
        for fn in (fleet.preflight, lambda: fleet.setup([Task(id="t1", image=IMG_A)])):
            with pytest.raises(PreflightError) as err:
                fn()
            assert "--environment-store=configmaps" in str(err.value)

    await _with_fleet(client.endpoint, _run, label_environments=True)
    assert fakes.environments.environments == {}


async def test_fl61_unimplemented_server_info_fails(fake_stack):
    client, fakes = fake_stack
    fakes.environments.server_info_unimplemented = True

    def _run(fleet: SandboxFleet):
        with pytest.raises(PreflightError) as err:
            fleet.preflight()
        assert "--environment-store=configmaps" in str(err.value)

    await _with_fleet(client.endpoint, _run, label_environments=True)
    assert fakes.environments.environments == {}


async def test_fl62_first_create_or_warm_checks_when_preflight_skipped(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = False
    actions = {
        "acquire": lambda f: f.acquire(Task(id="t1", image=IMG_A)),
        "warm_image": lambda f: f.warm_image(IMG_A, replicas=1),
        "warm_images": lambda f: f.warm_images([IMG_A], replicas=1),
        "set_pool_replicas": lambda f: f.set_pool_replicas(IMG_A, 1),
    }
    for fn in actions.values():
        def _exercise(fleet: SandboxFleet, _fn=fn):
            with pytest.raises(PreflightError) as err:
                _fn(fleet)
            assert "--environment-store=configmaps" in str(err.value)

        await _with_fleet(client.endpoint, _exercise, label_environments=True)
    assert fakes.environments.environments == {}


async def test_fl62_reuses_cached_server_info(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True

    def _first(f1: SandboxFleet):
        f1.preflight()
        f1.setup([Task(id="t1", image=IMG_A)])
        f1.warm_image(IMG_B, replicas=1)
        f1.set_pool_replicas(IMG_B, 2)
        f1.release(f1.acquire(Task(id="t2", image=IMG_A)))

    await _with_fleet(client.endpoint, _first, label_environments=True)
    c1 = fakes.environments.server_info_calls

    def _lazy(f2: SandboxFleet):
        f2.warm_image(IMG_A, replicas=1)
        f2.release(f2.acquire(Task(id="t3", image=IMG_A)))

    await _with_fleet(client.endpoint, _lazy, label_environments=True)
    assert c1 == 1 and fakes.environments.server_info_calls - c1 == 1


async def test_fl62_preflight_report_reports_labels_check(fake_stack):
    client, fakes = fake_stack
    fakes.environments.domain_nodes = {"d0": ["n1"]}
    fakes.environments.template_selectors[("ate-env", "default-template")] = {}

    def _run(f: SandboxFleet):
        return f.preflight_report(), f.backend._environment_labels, f._labels_checked

    fakes.environments.environment_store = True
    rep_ok, drv_labels, checked = await _with_fleet(client.endpoint, _run, label_environments=True)
    assert rep_ok.ok and rep_ok.check("labels").status == "ok" and drv_labels is None and checked is False

    fakes.environments.environment_store = False
    rep_off, _, _ = await _with_fleet(client.endpoint, _run, label_environments=True)
    assert not rep_off.ok and rep_off.check("labels").status == "failed"
    with pytest.raises(PreflightError) as strict_err:
        await _with_fleet(client.endpoint, lambda f: f.preflight_report(strict=True), label_environments=True)
    assert "labels" in str(strict_err.value)

    fakes.environments.server_info_unimplemented = True
    rep_unimpl, _, _ = await _with_fleet(client.endpoint, _run, label_environments=True)
    assert rep_unimpl.check("labels").status == "failed"

    rep_conn, _, _ = await _with_fleet("127.0.0.1:1", _run, label_environments=True)
    assert rep_conn.check("connectivity").status == "failed" and rep_conn.check("labels").status == "skipped"


# ---------------------------------------------------------------------------
# FL-64: Custom BackendDriver subclasses and duck-typed drivers
# ---------------------------------------------------------------------------


class _DuckTypedDriver:
    backend_name = "mock"
    def preflight(self): return None
    def ensure_template(self, env: EnvironmentSpec) -> str: return "tmpl"
    def warm_pool(self, template_id, replicas, wait=True, run_id=None, rootfs_image=None, **kw): return None
    def unwarm_pool(self, template_id, rootfs_image=None, **kw): return None
    def pool_size(self, template_id, rootfs_image=None, **kw): return 0
    def acquire(self, template_id, run_id, timeout_s=180.0, rootfs_image=None, **kw):
        return RawSandboxInstance("drv-1", "http://127.0.0.1:8000", template_id, run_id)
    def release(self, instance_id: str, recycle: bool = False): return None
    def reap(self, run_id: str) -> int: return 0
    def build_runtime(self, instance, data_plane="ate_env"): return MockRuntimeHook(), None


class _LegacySubclassDriver(_DuckTypedDriver, BackendDriver):
    pass


def test_fl64_custom_and_duck_typed_drivers_without_labeling():
    for drv in (_LegacySubclassDriver(), _DuckTypedDriver()):
        fleet = SandboxFleet(FleetConfig(label_environments=False), driver=drv)  # type: ignore[arg-type]
        fleet.setup([Task(id="t1", image=IMG_A)])
        fleet.release(fleet.acquire(Task(id="t2", image=IMG_A)))
        fleet.close()


def test_fl64_custom_and_duck_typed_drivers_fail_with_labeling():
    for drv in (_LegacySubclassDriver(), _DuckTypedDriver()):
        fleet = SandboxFleet(FleetConfig(label_environments=True), driver=drv)  # type: ignore[arg-type]
        try:
            rep = fleet.preflight_report()
            assert rep.check("labels") is not None and rep.check("labels").status == "failed"
            with pytest.raises(PreflightError):
                fleet.preflight_report(strict=True)
            for fn in (
                fleet.preflight,
                lambda: fleet.setup([Task(id="t1", image=IMG_A)]),
                lambda: fleet.acquire(Task(id="t1", image=IMG_A)),
                lambda: fleet.warm_image(IMG_A, replicas=1),
                lambda: fleet.set_pool_replicas(IMG_A, 1),
            ):
                with pytest.raises(PreflightError):
                    fn()
        finally:
            fleet.close()


# ---------------------------------------------------------------------------
# FL-65: In-process teardown scopes to owner and keeps FL-18 / FL-19 verify
# ---------------------------------------------------------------------------


async def test_fl65_in_process_teardown_spares_sibling_owner_in_same_run(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True

    def _run(fa: SandboxFleet):
        fb = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, run_id="shared-run", owner="owner-b", label_environments=True, max_warmpool_replicas=1)
        )
        try:
            fa.setup([Task(id="a-warm", image=IMG_A)])
            ha = fa.acquire(Task(id="a-cold", image=IMG_B))
            fb.setup([Task(id="b-warm", image=IMG_A)])
            hb = fb.acquire(Task(id="b-cold", image=IMG_B))
            a_ids = {e.id for e in fakes.environments.environments.values() if e.labels.get(FLEET_OWNER_LABEL) == "owner-a"}
            b_ids = {e.id for e in fakes.environments.environments.values() if e.labels.get(FLEET_OWNER_LABEL) == "owner-b"}
            assert len(a_ids) == 2 and len(b_ids) == 2 and ha.sandbox_id in a_ids and hb.sandbox_id in b_ids

            rep = fa.teardown(verify=True)
            assert rep is not None and rep.clean and rep.checked == 2
            assert {e.id for e in fakes.environments.environments.values()} == b_ids

            stuck = sorted(b_ids)[0]
            fakes.environments.delete_fail.add(stuck)
            with pytest.raises(Exception) as err:
                fb.teardown(verify=True)
            want_status = (
                EnvironmentStatus.SUSPENDED
                if fakes.environments.environments[("ate-env", stuck)].status == env_pb2.ENVIRONMENT_STATUS_SUSPENDED
                else EnvironmentStatus.RUNNING
            )
            assert err.value.teardown_report == TeardownReport(checked=2, surviving=(stuck,), by_status={want_status: 1})
            fakes.environments.delete_fail.clear()
        finally:
            fb.close()

    await _with_fleet(
        client.endpoint, _run, run_id="shared-run", owner="owner-a", label_environments=True, max_warmpool_replicas=1
    )


# ---------------------------------------------------------------------------
# FL-66 to FL-69: Cross-process reap_by_label
# ---------------------------------------------------------------------------


async def test_fl66_reap_by_label_validates_args_before_rpc(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    bad_cases: list[dict[str, Any]] = [
        {"run_id": ""}, {"run_id": " "}, {"run_id": "\t"}, {"run_id": 123}, {"run_id": "x" * 257},
        {"run_id": "é" * 129}, {"run_id": "bad\ud800id"},
        {"run_id": "ok", "owner": ""}, {"run_id": "ok", "owner": 42}, {"run_id": "ok", "owner": "x" * 257},
        {"run_id": "ok", "concurrency": 0}, {"run_id": "ok", "concurrency": True},
        {"run_id": "ok", "delete_timeout_s": 0}, {"run_id": "ok", "delete_timeout_s": -1.0},
        {"run_id": "ok", "delete_timeout_s": math.nan}, {"run_id": "ok", "delete_timeout_s": math.inf},
        {"run_id": "ok", "delete_timeout_s": True}, {"run_id": "ok", "deadline_s": 0.0},
        {"run_id": "ok", "deadline_s": -5.0}, {"run_id": "ok", "deadline_s": math.nan},
        {"run_id": "ok", "deadline_s": False}, {"run_id": "ok", "dry_run": "yes"},
    ]
    await _assert_invalid_before_rpc(fakes, reap_by_label_async, reap_by_label, client, bad_cases, "ok")


async def test_fl66_reap_by_label_fails_without_labels_feature(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = False
    with pytest.raises(PreflightError) as err_async:
        await reap_by_label_async(client, "r1")
    with pytest.raises(PreflightError) as err_sync:
        await asyncio.to_thread(reap_by_label, client.endpoint, "r1")
    fakes.environments.server_info_unimplemented = True
    with pytest.raises(PreflightError) as err_unimpl:
        await reap_by_label_async(client, "r1")
    for err in (err_async, err_sync, err_unimpl):
        assert "--environment-store=configmaps" in str(err.value)


async def test_fl67_reap_by_label_paginates_and_scopes_run_or_owner(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    for i in range(125):
        fakes.environments.seed_env(f"r1-o1-{i:03d}", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o1"})
    for i in range(10):
        fakes.environments.seed_env(f"r1-o2-{i:03d}", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o2"})
    for i in range(5):
        fakes.environments.seed_env(f"r2-o1-{i:03d}", labels={FLEET_RUN_ID_LABEL: "r2", FLEET_OWNER_LABEL: "o1"})
    for i in range(3):
        fakes.environments.seed_env(f"plain-{i}")

    rep1 = await asyncio.to_thread(reap_by_label, client.endpoint, "r1", owner="o1")
    assert rep1.ok and len(rep1.matched) == 125 and len(rep1.deleted) == 125
    assert fakes.environments.list_page_sizes == [100, 100]
    assert fakes.environments.list_selectors == [{FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o1"}] * 2
    assert {eid for (_, eid) in fakes.environments.environments} == {
        *(f"r1-o2-{i:03d}" for i in range(10)), *(f"r2-o1-{i:03d}" for i in range(5)), *(f"plain-{i}" for i in range(3))
    }

    fakes.environments.list_selectors.clear()
    rep2 = await reap_by_label_async(client, "r1")
    assert rep2.ok and len(rep2.deleted) == 10
    assert fakes.environments.list_selectors == [{FLEET_RUN_ID_LABEL: "r1"}]
    assert {eid for (_, eid) in fakes.environments.environments} == {
        *(f"r2-o1-{i:03d}" for i in range(5)), *(f"plain-{i}" for i in range(3))
    }


async def test_fl67_reap_by_label_skips_delete_without_selector_labels(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    good = fakes.environments.seed_env("good-1", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o1"})
    missing_run = fakes.environments.seed_env("missing-run-label", labels={FLEET_OWNER_LABEL: "o1"})
    wrong_owner = fakes.environments.seed_env("wrong-owner", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o2"})
    fakes.environments.list_override_envs = [good, missing_run, wrong_owner]

    rep = await reap_by_label_async(client, "r1", owner="o1")
    assert rep == ReapReport(matched=("good-1",), deleted=("good-1",))
    assert fakes.environments.deleted_call_ids == ["good-1"]


async def test_fl67_reap_by_label_dry_run_deletes_nothing(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    fakes.environments.seed_env("e1", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o1"})
    fakes.environments.seed_env("e2", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o2"})

    assert await reap_by_label_async(client, "r1", dry_run=True) == ReapReport(matched=("e1", "e2"), dry_run=True)
    assert await asyncio.to_thread(reap_by_label, client.endpoint, "r1", owner="o1", dry_run=True) == ReapReport(matched=("e1",), dry_run=True)
    assert fakes.environments.deleted_call_ids == []
    assert set(fakes.environments.environments) == {("ate-env", "e1"), ("ate-env", "e2")}


async def test_fl68_reap_by_label_caps_concurrency(fake_stack):
    assert inspect.signature(reap_by_label).parameters["concurrency"].default == 16
    assert inspect.signature(reap_by_label_async).parameters["concurrency"].default == 16
    assert inspect.signature(reap_by_label).parameters["delete_timeout_s"].default == 30.0
    assert inspect.signature(reap_by_label_async).parameters["delete_timeout_s"].default == 30.0
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    fakes.environments.delete_delay_s = 0.05
    for i in range(20):
        fakes.environments.seed_env(f"c-{i:02d}", labels={FLEET_RUN_ID_LABEL: "r-conc", FLEET_OWNER_LABEL: "o1"})
    rep = await reap_by_label_async(client, "r-conc", concurrency=4)
    assert rep.ok and len(rep.deleted) == 20 and 1 < fakes.environments.max_concurrent_deletes <= 4


async def test_fl68_reap_by_label_timeout_deadline_and_idempotent_rerun(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    for i in range(5):
        fakes.environments.seed_env(f"t-{i:02d}", labels={FLEET_RUN_ID_LABEL: "r-to", FLEET_OWNER_LABEL: "o1"})

    rep = await reap_by_label_async(client, "r-to", delete_timeout_s=12.5, deadline_s=60.0)
    assert rep.ok and len(rep.deleted) == 5
    assert all(t is not None and 0 < t <= 61.0 for t in fakes.environments.list_timeouts)
    assert all(t is not None and 0 < t <= 13.5 for t in fakes.environments.delete_timeouts)
    assert await reap_by_label_async(client, "r-to") == ReapReport()

    # Remaining deadline_s caps delete_timeout_s on the wire.
    fakes.environments.delete_timeouts.clear()
    for i in range(2):
        fakes.environments.seed_env(f"cap-{i}", labels={FLEET_RUN_ID_LABEL: "r-cap", FLEET_OWNER_LABEL: "o1"})
    cap_rep = await reap_by_label_async(client, "r-cap", delete_timeout_s=30.0, deadline_s=5.0)
    assert cap_rep.ok and len(cap_rep.deleted) == 2
    assert all(t is not None and 0 < t <= 6.0 for t in fakes.environments.delete_timeouts)

    for i in range(120):
        fakes.environments.seed_env(f"p-{i:03d}", labels={FLEET_RUN_ID_LABEL: "r-page-to", FLEET_OWNER_LABEL: "o1"})
    before_pages = len(fakes.environments.list_page_sizes)
    ticks = iter([0.0, 0.1, 0.2, 2.0])
    with pytest.raises(TimeoutError):
        await reap_by_label_async(client, "r-page-to", deadline_s=1.0, _clock=lambda: next(ticks))
    assert len(fakes.environments.list_page_sizes) == before_pages + 1

    # deadline_s also bounds GetServerInfo on the wire for both reap functions.
    fakes.environments.server_info_timeouts.clear()
    fakes.environments.server_info_delay_s = 0.5
    try:
        for call in (
            lambda: reap_by_label_async(client, "r-si-to", deadline_s=0.1),
            lambda: reap_orphans_async(client, alive_runs=["r-live"], deadline_s=0.1),
        ):
            t0 = time.monotonic()
            with pytest.raises(TimeoutError):
                await call()
            assert time.monotonic() - t0 < 0.4
        assert len(fakes.environments.server_info_timeouts) == 2
        assert all(t is not None and 0 < t <= 0.2 for t in fakes.environments.server_info_timeouts)
    finally:
        fakes.environments.server_info_delay_s = 0.0

    fakes.environments.list_fail_code = grpc.StatusCode.DEADLINE_EXCEEDED
    with pytest.raises(TimeoutError):
        await reap_by_label_async(client, "r-page-to")
    fakes.environments.list_fail_code = None

    now_t = [0.0]

    async def _advance(_eid: str) -> None:
        now_t[0] = 5.0

    stub = _StubClient(
        envs={f"d-{i}": EnvironmentInfo(f"d-{i}", "ate-env", None, EnvironmentStatus.RUNNING, labels={FLEET_RUN_ID_LABEL: "r-del-to", FLEET_OWNER_LABEL: "o1"}) for i in range(4)},
        delete_fn=_advance,
    )
    rep_to = await reap_by_label_async(stub, "r-del-to", concurrency=1, deadline_s=1.0, _clock=lambda: now_t[0])
    assert not rep_to.ok and len(rep_to.deleted) == 1 and len(rep_to.failed) == 3
    assert set(rep_to.deleted) | set(rep_to.failed) == set(rep_to.matched)


async def test_fl69_reap_continues_past_failures_without_retry(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    old = datetime.now(timezone.utc) - timedelta(seconds=300)
    errors = {
        "e-crashed": (grpc.StatusCode.FAILED_PRECONDITION, "actor CRASHED"),
        "e-quota": (grpc.StatusCode.RESOURCE_EXHAUSTED, "rate limit"),
        "e-unavail": (grpc.StatusCode.UNAVAILABLE, "transient"),
        "e-deadline": (grpc.StatusCode.DEADLINE_EXCEEDED, "rpc timeout"),
    }
    for eid, spec in errors.items():
        fakes.environments.seed_env(eid, labels={FLEET_RUN_ID_LABEL: "r-fail", FLEET_OWNER_LABEL: "o1"}, create_time=old)
        fakes.environments.delete_fail_codes[eid] = spec
    fakes.environments.seed_env("e-ok", labels={FLEET_RUN_ID_LABEL: "r-fail", FLEET_OWNER_LABEL: "o1"}, create_time=old)

    rep = await reap_by_label_async(client, "r-fail")
    assert not rep.ok and rep.deleted == ("e-ok",) and set(rep.failed) == set(errors)
    assert sorted(fakes.environments.deleted_call_ids) == sorted([*errors, "e-ok"])

    fakes.environments.deleted_call_ids.clear()
    fakes.environments.seed_env("e-ok2", labels={FLEET_RUN_ID_LABEL: "r-fail", FLEET_OWNER_LABEL: "o1"}, create_time=old)
    rep_orph = await reap_orphans_async(client, alive_runs=["other-live"])
    assert not rep_orph.ok and rep_orph.deleted == ("e-ok2",) and set(rep_orph.failed) == set(errors)
    assert sorted(fakes.environments.deleted_call_ids) == sorted([*errors, "e-ok2"])


async def test_fl69_not_found_counts_as_already_gone(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    fakes.environments.seed_env("gone-1", labels={FLEET_RUN_ID_LABEL: "r-nf", FLEET_OWNER_LABEL: "o1"})
    fakes.environments.seed_env("ok-1", labels={FLEET_RUN_ID_LABEL: "r-nf", FLEET_OWNER_LABEL: "o1"})
    fakes.environments.delete_not_found.add("gone-1")
    rep = await reap_by_label_async(client, "r-nf")
    assert rep.ok and rep == ReapReport(matched=("gone-1", "ok-1"), deleted=("ok-1",), already_gone=("gone-1",))


# ---------------------------------------------------------------------------
# FL-70 to FL-72: Cross-process reap_orphans safety guards & Hypothesis
# ---------------------------------------------------------------------------


async def test_fl70_reap_orphans_rejects_unsafe_arguments(fake_stack):
    assert inspect.signature(reap_orphans).parameters["min_age_s"].default == 60.0
    assert inspect.signature(reap_orphans_async).parameters["min_age_s"].default == 60.0
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    bad_cases: list[dict[str, Any]] = [
        {}, {"alive_runs": [], "run_id": None}, {"alive_runs": "run-1"}, {"alive_runs": b"run-1"},
        {"alive_runs": [""]}, {"alive_runs": [" "]}, {"alive_runs": ["\t"]}, {"alive_runs": [123]},
        {"alive_runs": ["x" * 257]}, {"alive_runs": ["é" * 129]},
        {"alive_owners": ["o1"]}, {"run_id": "", "alive_owners": ["o1"]},
        {"run_id": " ", "alive_owners": ["o1"]}, {"run_id": "\t", "alive_owners": ["o1"]},
        {"run_id": "x" * 257, "alive_owners": ["o1"]},
        {"run_id": "r1", "alive_owners": []}, {"run_id": "r1", "alive_owners": "owner-1"}, {"run_id": "r1", "alive_owners": b"owner-1"},
        {"run_id": "r1", "alive_owners": [""]}, {"run_id": "r1", "alive_owners": ["x" * 257]},
        {"alive_runs": ["r1"], "run_id": "r1", "alive_owners": ["o1"]}, {"alive_runs": ["r1"], "run_id": "r1"},
        {"alive_runs": ["r1"], "min_age_s": -1.0}, {"alive_runs": ["r1"], "min_age_s": True},
        {"alive_runs": ["r1"], "min_age_s": "60"}, {"alive_runs": ["r1"], "min_age_s": math.nan},
        {"alive_runs": ["r1"], "min_age_s": math.inf}, {"alive_runs": ["r1"], "min_age_s": 1e14},
        {"alive_runs": ["r1"], "min_age_s": 1e20},
        {"alive_runs": ["r1"], "min_age_s": timedelta.max.total_seconds()},
        {"alive_runs": ["r1"], "delete_timeout_s": 0.0},
        {"alive_runs": ["r1"], "deadline_s": -1.0},
    ]
    await _assert_invalid_before_rpc(fakes, reap_orphans_async, reap_orphans, client, bad_cases)


async def test_fl71_reap_orphans_spares_unlabeled_alive_and_young(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    now = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)
    hr_ago = now - timedelta(hours=1)
    fakes.environments.seed_env("unlabeled", create_time=hr_ago)
    fakes.environments.seed_env("non-fleet", labels={"team": "rl"}, create_time=hr_ago)
    fakes.environments.seed_env("only-run-label", labels={FLEET_RUN_ID_LABEL: "dead-run"}, create_time=hr_ago)
    fakes.environments.seed_env("only-owner-label", labels={FLEET_OWNER_LABEL: "dead-owner"}, create_time=hr_ago)
    fakes.environments.seed_env("alive-old", labels={FLEET_RUN_ID_LABEL: "live-run", FLEET_OWNER_LABEL: "o1"}, create_time=hr_ago)
    fakes.environments.seed_env("dead-no-ctime", labels={FLEET_RUN_ID_LABEL: "dead-run", FLEET_OWNER_LABEL: "o1"}, clear_create_time=True)
    fakes.environments.seed_env("dead-young", labels={FLEET_RUN_ID_LABEL: "dead-run", FLEET_OWNER_LABEL: "o1"}, create_time=now - timedelta(seconds=59))
    fakes.environments.seed_env("dead-old", labels={FLEET_RUN_ID_LABEL: "dead-run", FLEET_OWNER_LABEL: "o1"}, create_time=now - timedelta(seconds=60))

    rep = await reap_orphans_async(client, alive_runs=["live-run"], min_age_s=60.0, _now=lambda: now)
    assert rep.ok and rep.matched == ("dead-old",) and rep.deleted == ("dead-old",)
    assert fakes.environments.list_page_sizes == [1000]
    assert fakes.environments.list_selectors == [{}]

    fakes.environments.seed_env("dead-zero-age", labels={FLEET_RUN_ID_LABEL: "dead-run", FLEET_OWNER_LABEL: "o2"}, create_time=now)
    rep2 = await asyncio.to_thread(reap_orphans, client.endpoint, alive_runs=["live-run"], min_age_s=0.0)
    assert rep2.ok and set(rep2.deleted) == {"dead-young", "dead-zero-age"}
    assert {eid for (_, eid) in fakes.environments.environments} == {
        "unlabeled", "non-fleet", "only-run-label", "only-owner-label", "alive-old", "dead-no-ctime",
    }


async def test_fl71_reap_orphans_owner_mode_dry_run_and_unsupported_server(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    now = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)
    fakes.environments.seed_env("r1-live", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o-live"}, create_time=now - timedelta(seconds=120))
    fakes.environments.seed_env("r1-dead-old", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o-dead"}, create_time=now - timedelta(seconds=120))
    fakes.environments.seed_env("r1-dead-young", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o-dead"}, create_time=now - timedelta(seconds=10))
    fakes.environments.seed_env("r2-dead-old", labels={FLEET_RUN_ID_LABEL: "r2", FLEET_OWNER_LABEL: "o-dead"}, create_time=now - timedelta(seconds=120))

    assert await reap_orphans_async(client, run_id="r1", alive_owners=["o-live"], dry_run=True, _now=lambda: now) == ReapReport(matched=("r1-dead-old",), dry_run=True)
    assert fakes.environments.list_page_sizes == [100] and fakes.environments.deleted_call_ids == []
    assert fakes.environments.list_selectors == [{FLEET_RUN_ID_LABEL: "r1"}]

    real = await reap_orphans_async(client, run_id="r1", alive_owners=["o-live"], _now=lambda: now)
    assert real.ok and real.deleted == ("r1-dead-old",)
    assert {eid for (_, eid) in fakes.environments.environments} == {"r1-live", "r1-dead-young", "r2-dead-old"}

    # Client-side run check in owner mode spares another run even if the server ignores the selector.
    other_run_env = fakes.environments.environments[("ate-env", "r2-dead-old")]
    fakes.environments.deleted_call_ids.clear()
    fakes.environments.list_override_envs = [other_run_env]
    try:
        mismatch_rep = await reap_orphans_async(
            client, run_id="r1", alive_owners=["o-live"], _now=lambda: now
        )
        assert mismatch_rep == ReapReport()
        assert fakes.environments.deleted_call_ids == []
        assert ("ate-env", "r2-dead-old") in fakes.environments.environments
    finally:
        fakes.environments.list_override_envs = None

    fakes.environments.environment_store = False
    with pytest.raises(PreflightError) as err:
        await reap_orphans_async(client, alive_runs=["r1"])
    assert "--environment-store=configmaps" in str(err.value)
    fakes.environments.server_info_unimplemented = True
    with pytest.raises(PreflightError):
        await reap_orphans_async(client, run_id="r1", alive_owners=["o-live"])


@st.composite
def _orphan_scenario(draw):
    now = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)
    min_age_s = draw(st.sampled_from([0.0, 30.0, 60.0]))
    owner_mode, dry_run = draw(st.booleans()), draw(st.booleans())
    target_run = draw(st.sampled_from(["r1", "r2"]))
    alive_runs = draw(st.lists(st.sampled_from(["r1", "r2", "r3"]), min_size=1, max_size=2, unique=True))
    alive_owners = draw(st.lists(st.sampled_from(["o1", "o2", "o3"]), min_size=1, max_size=2, unique=True))
    envs: dict[str, EnvironmentInfo] = {}
    delete_errors: dict[str, Exception] = {}

    for idx in range(draw(st.integers(min_value=0, max_value=15))):
        eid = f"env-{idx:02d}"
        kind = draw(st.sampled_from(["unlabeled", "non_fleet", "run_only", "owner_only", "fleet"]))
        run_pick, own_pick = draw(st.sampled_from(["r1", "r2", "r3"])), draw(st.sampled_from(["o1", "o2", "o3"]))
        lbls = {
            "unlabeled": {},
            "non_fleet": {"team": "rl"},
            "run_only": {FLEET_RUN_ID_LABEL: run_pick},
            "owner_only": {FLEET_OWNER_LABEL: own_pick},
            "fleet": {FLEET_RUN_ID_LABEL: run_pick, FLEET_OWNER_LABEL: own_pick},
        }[kind]
        ctime = {
            "none": None,
            "below": now + timedelta(seconds=1.0) if min_age_s == 0.0 else now - timedelta(seconds=min_age_s - 1.0),
            "exact": now - timedelta(seconds=min_age_s),
            "above": now - timedelta(seconds=min_age_s + 10.0),
        }[draw(st.sampled_from(["none", "below", "exact", "above"]))]
        envs[eid] = EnvironmentInfo(eid, "ate-env", None, EnvironmentStatus.RUNNING, create_time=ctime, labels=lbls)
        err_kind = draw(st.sampled_from(["ok", "not_found", "rpc_fail"]))
        if err_kind != "ok":
            delete_errors[eid] = (
                NotFoundError("gone") if err_kind == "not_found" else RpcError("unavailable", grpc.StatusCode.UNAVAILABLE)
            )

    return dict(now=now, min_age_s=min_age_s, owner_mode=owner_mode, dry_run=dry_run, target_run=target_run, alive_runs=alive_runs, alive_owners=alive_owners, envs=envs, delete_errors=delete_errors)


@settings(max_examples=50, deadline=None)
@given(data=_orphan_scenario())
def test_fl72_prop_reap_orphans_invariants(data):
    stub = _StubClient(envs=data["envs"], delete_errors=data["delete_errors"])
    now, min_age_s, owner_mode, dry_run = data["now"], data["min_age_s"], data["owner_mode"], data["dry_run"]
    expected = {
        eid for eid, env in data["envs"].items()
        if (r := env.labels.get(FLEET_RUN_ID_LABEL, "")) and (o := env.labels.get(FLEET_OWNER_LABEL, ""))
        and ((r == data["target_run"] and o not in data["alive_owners"]) if owner_mode else (r not in data["alive_runs"]))
        and env.create_time is not None
        and not (min_age_s > 0.0 and (now - env.create_time) < timedelta(seconds=min_age_s))
    }
    kw: dict[str, Any] = (
        {"run_id": data["target_run"], "alive_owners": data["alive_owners"]}
        if owner_mode else {"alive_runs": data["alive_runs"]}
    )
    rep = asyncio.run(reap_orphans_async(stub, **kw, min_age_s=min_age_s, dry_run=dry_run, _now=lambda: now))

    assert set(rep.matched) == expected and rep.dry_run is dry_run
    if dry_run:
        assert rep.deleted == () and rep.already_gone == () and dict(rep.failed) == {} and rep.ok
        assert stub.delete_calls == []
        assert set(stub.envs) == set(data["envs"])
    else:
        d, g, f = set(rep.deleted), set(rep.already_gone), set(rep.failed)
        assert d.isdisjoint(g) and d.isdisjoint(f) and g.isdisjoint(f)
        assert d | g | f == expected and rep.ok is (not rep.failed)
        assert set(stub.delete_calls) == expected and len(stub.delete_calls) == len(expected)
        assert set(stub.envs) == (set(data["envs"]) - d - g)


# ---------------------------------------------------------------------------
# FL-73: Cross-process verify_by_label
# ---------------------------------------------------------------------------


async def test_fl73_verify_by_label_validates_and_checks_survivors(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    bad_cases: list[dict[str, Any]] = [
        {"run_id": ""}, {"run_id": " "}, {"run_id": "\t"}, {"run_id": 1}, {"run_id": "x" * 257},
        {"run_id": "r1", "owner": ""},
        {"run_id": "r1", "owner": "x" * 257}, {"run_id": "r1", "settle_s": -0.1}, {"run_id": "r1", "settle_s": True},
        {"run_id": "r1", "settle_s": math.nan}, {"run_id": "r1", "poll_s": 0.0}, {"run_id": "r1", "poll_s": -1.0},
        {"run_id": "r1", "poll_s": math.inf}, {"run_id": "r1", "poll_s": False},
    ]
    await _assert_invalid_before_rpc(fakes, verify_by_label_async, verify_by_label, client, bad_cases, "r1")

    fakes.environments.environment_store = False
    with pytest.raises(PreflightError) as err_off:
        await verify_by_label_async(client, "r1")
    assert "--environment-store=configmaps" in str(err_off.value)

    fakes.environments.environment_store = True
    fakes.environments.seed_env("s1", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o1"}, status=env_pb2.ENVIRONMENT_STATUS_RUNNING)
    fakes.environments.seed_env("s2", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o2"}, status=env_pb2.ENVIRONMENT_STATUS_SUSPENDED)
    fakes.environments.seed_env("other-run", labels={FLEET_RUN_ID_LABEL: "r2", FLEET_OWNER_LABEL: "o1"})

    rep_run = await verify_by_label_async(client, "r1")
    assert not rep_run.clean
    assert rep_run == TeardownReport(checked=2, surviving=("s1", "s2"), by_status={EnvironmentStatus.RUNNING: 1, EnvironmentStatus.SUSPENDED: 1})
    assert fakes.environments.list_page_sizes == [100]

    assert await asyncio.to_thread(verify_by_label, client.endpoint, "r1", owner="o1") == TeardownReport(
        checked=1, surviving=("s1",), by_status={EnvironmentStatus.RUNNING: 1}
    )
    clean_rep = await verify_by_label_async(client, "r-missing")
    assert clean_rep == TeardownReport(checked=0) and clean_rep.clean

    # Client-side selector filter ignores environments from other runs/owners returned by a non-conforming server.
    s1_env = fakes.environments.environments[("ate-env", "s1")]
    s2_env = fakes.environments.environments[("ate-env", "s2")]
    other_env = fakes.environments.environments[("ate-env", "other-run")]
    missing_run_env = fakes.environments.seed_env("no-run", labels={FLEET_OWNER_LABEL: "o1"})
    fakes.environments.list_override_envs = [other_env, s2_env, missing_run_env]
    try:
        only_unmatched = await verify_by_label_async(client, "r1", owner="o1")
        assert only_unmatched == TeardownReport(checked=0) and only_unmatched.clean
        fakes.environments.list_override_envs = [s1_env, other_env, s2_env, missing_run_env]
        mixed = await verify_by_label_async(client, "r1", owner="o1")
        assert mixed == TeardownReport(
            checked=1, surviving=("s1",), by_status={EnvironmentStatus.RUNNING: 1}
        )
    finally:
        fakes.environments.list_override_envs = None


async def test_fl73_verify_by_label_settle_catches_late_appearance():
    now, sleeps, reads = [0.0], [], 0

    def _list_late() -> EnvironmentPage:
        nonlocal reads
        reads += 1
        if reads == 2:
            return EnvironmentPage((EnvironmentInfo("late-1", "ate-env", None, EnvironmentStatus.SUSPENDED, labels={FLEET_RUN_ID_LABEL: "r-late", FLEET_OWNER_LABEL: "o1"}),), "")
        return EnvironmentPage((), "")

    async def _sleep(dt: float) -> None:
        sleeps.append(dt)
        now[0] += dt

    rep = await verify_by_label_async(
        _StubClient(list_fn=_list_late), "r-late", settle_s=0.2, poll_s=0.5, _clock=lambda: now[0], _sleep=_sleep
    )
    assert reads == 2 and sleeps == [pytest.approx(0.2)] and not rep.clean and rep.checked == 1 and rep.surviving == ("late-1",)

    now[0] = 0.0
    sleeps.clear()
    clean_rep = await verify_by_label_async(
        _StubClient(), "r-empty", settle_s=1.0, poll_s=0.5, _clock=lambda: now[0], _sleep=_sleep
    )
    assert clean_rep == TeardownReport(checked=0) and clean_rep.clean
    assert sleeps == [pytest.approx(0.5), pytest.approx(0.5)] and now[0] >= 1.0


# ---------------------------------------------------------------------------
# FL-75 to FL-77: ate-env-fleet CLI (reap, reap-orphans, verify, check, runs)
# ---------------------------------------------------------------------------


def _run_cli_proc(
    args: list[str], *, module: bool = False, env_extra: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    if env_extra:
        env.update(env_extra)
    if module:
        cmd = [sys.executable, "-m", "ate_env_rl.cli", *args]
    else:
        candidates = [
            Path(sys.executable).with_name("ate-env-fleet"),
            Path(sysconfig.get_path("scripts")) / "ate-env-fleet",
        ]
        exe = next((str(p) for p in candidates if p.exists()), shutil.which("ate-env-fleet"))
        assert exe is not None, "expected console script ate-env-fleet to be installed"
        cmd = [exe, *args]
    return subprocess.run(cmd, capture_output=True, text=True, env=env, check=False)


async def test_fl75_cli_reap_and_dry_run_exit_codes(fake_stack, tmp_path, monkeypatch, capsys):
    eps = [ep for ep in importlib.metadata.entry_points(group="console_scripts") if ep.name == "ate-env-fleet"]
    assert len(eps) == 1 and eps[0].value == "ate_env_rl.cli:main"

    client, fakes = fake_stack
    fakes.environments.environment_store = True
    monkeypatch.setenv("ATE_ENV_API_TARGET", client.endpoint)
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)
    fakes.environments.seed_env("c1", labels={FLEET_RUN_ID_LABEL: "cli-r1", FLEET_OWNER_LABEL: "o1"})
    fakes.environments.seed_env("c2", labels={FLEET_RUN_ID_LABEL: "cli-r1", FLEET_OWNER_LABEL: "o2"})
    fakes.environments.seed_env("c3", labels={FLEET_RUN_ID_LABEL: "cli-r1", FLEET_OWNER_LABEL: "o3"})
    fakes.environments.seed_env("alt-1", atespace="team-alt", labels={FLEET_RUN_ID_LABEL: "cli-r1", FLEET_OWNER_LABEL: "o1"})

    proc_txt = await asyncio.to_thread(_run_cli_proc, ["reap", "--run-id", "cli-r1", "--dry-run"], env_extra={"ATE_ENV_API_TARGET": client.endpoint})
    assert proc_txt.returncode == 0 and "dry-run matched=3" in proc_txt.stdout
    assert "c1" in proc_txt.stdout and "c2" in proc_txt.stdout and "c3" in proc_txt.stdout
    assert "atespace='ate-env'" in proc_txt.stderr and "run_id='cli-r1'" in proc_txt.stderr
    assert len(fakes.environments.environments) == 4

    proc = await asyncio.to_thread(_run_cli_proc, ["reap", "--run-id", "cli-r1", "--dry-run", "--json"], env_extra={"ATE_ENV_API_TARGET": client.endpoint})
    payload = json.loads(proc.stdout)
    assert proc.returncode == 0
    assert "atespace=" not in proc.stderr and "warning:" not in proc.stderr
    assert payload["atespace"] == "ate-env" and payload["run_id"] == "cli-r1" and payload["owner"] is None
    assert payload["matched"] == ["c1", "c2", "c3"] and payload["dry_run"] is True and payload["ok"] is True

    assert await asyncio.to_thread(cli_main, ["reap", "--run-id", "cli-r1", "--dry-run", "--json"]) == 0
    assert capsys.readouterr().err == ""

    # --owner scopes reap while sibling owners stay untouched.
    rc_owner = await asyncio.to_thread(cli_main, ["reap", "--run-id", "cli-r1", "--owner", "o2"])
    out_owner = capsys.readouterr()
    assert rc_owner == 0
    assert "matched=1 deleted=1" in out_owner.out and "  c2" in out_owner.out
    assert "atespace='ate-env'" in out_owner.err and "owner='o2'" in out_owner.err
    assert ("ate-env", "c1") in fakes.environments.environments
    assert ("ate-env", "c3") in fakes.environments.environments
    assert ("ate-env", "c2") not in fakes.environments.environments

    # --atespace scopes reap to team-alt without touching ate-env.
    rc_alt = await asyncio.to_thread(cli_main, ["reap", "--atespace", "team-alt", "--run-id", "cli-r1", "--json"])
    alt_out = json.loads(capsys.readouterr().out)
    assert rc_alt == 0 and alt_out["atespace"] == "team-alt" and alt_out["deleted"] == ["alt-1"]
    assert ("team-alt", "alt-1") not in fakes.environments.environments
    assert ("ate-env", "c1") in fakes.environments.environments

    # Failed deletes exit 1 and print failed ids on stderr and deleted ids on stdout in text mode.
    fakes.environments.delete_fail.add("c3")
    rc_fail_txt = await asyncio.to_thread(cli_main, ["reap", "--run-id", "cli-r1"])
    fail_txt = capsys.readouterr()
    assert rc_fail_txt == 1
    assert "matched=2 deleted=1 already_gone=0 failed=1" in fail_txt.out and "  c1" in fail_txt.out
    assert "failed c3:" in fail_txt.err

    # JSON mode reports failed delete and exit 1.
    rc_fail = await asyncio.to_thread(cli_main, ["reap", "--run-id", "cli-r1", "--json"])
    out_fail = json.loads(capsys.readouterr().out)
    assert rc_fail == 1 and "c3" in out_fail["failed"] and not out_fail["ok"]
    fakes.environments.delete_fail.clear()

    # --auth-token-file is forwarded by reap.
    tok_file = tmp_path / "reap-tok"
    tok_file.write_text("tok-reap\n", encoding="utf-8")
    fakes.environments.required_auth_token = "tok-reap"
    assert await asyncio.to_thread(cli_main, ["reap", "--run-id", "cli-r1"]) == 2
    capsys.readouterr()
    assert await asyncio.to_thread(cli_main, ["reap", "--auth-token-file", str(tok_file), "--run-id", "cli-r1", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["deleted"] == ["c3"]
    fakes.environments.required_auth_token = None

    # Exact flag names (allow_abbrev=False), whitespace atespace, DNS-1123 run-id, and invalid flags fail with 0 RPCs.
    before_list = len(fakes.environments.list_page_sizes)
    for bad_args in (
        ["reap", "--run-id", ""],
        ["reap", "--run-id", "cli-r1,cli-r2"],
        ["reap", "--run-id", "cli-r1\n"],
        ["reap", "--run-id", "cli-r1", "--owner", "o1,o2"],
        ["reap", "--run-id", "cli-r1", "--owner", "  "],
        ["reap", "--run-id", "cli-r1", "--atespace", "  "],
        ["reap", "--run-id", "cli-r1", "--atespace", " ate-env "],
        ["reap", "--run-id", "cli-r1", "--endpoint", f" {client.endpoint} "],
        ["reap", "--run-id", "cli-r1", "--concurrency", "2"],
        ["--end", client.endpoint, "reap", "--run-id", "cli-r1"],
        ["reap", "--run", "cli-r1"],
        ["reap", "--run-id", "cli-r1", "--o", "o1"],
        ["reap", "--run-id", "cli-r1", "--d"],
        ["reap", "--run-id", "cli-r1", "--auth-token", "secret-val"],
        ["reap", "--run-id", "cli-r1", "--deadline-s", "0"],
    ):
        assert await asyncio.to_thread(cli_main, bad_args) == 2
        err_out = capsys.readouterr().err
        if "--auth-token" in bad_args:
            assert "unrecognized arguments" in err_out
            assert "reading --auth-token-file" not in err_out
    assert len(fakes.environments.list_page_sizes) == before_list

    # --deadline-s bounds unresponsive server calls on reap.
    fakes.environments.server_info_delay_s = 0.5
    try:
        t0 = time.monotonic()
        assert await asyncio.to_thread(cli_main, ["reap", "--run-id", "cli-r1", "--deadline-s", "0.1"]) == 2
        assert time.monotonic() - t0 < 0.4
        capsys.readouterr()
    finally:
        fakes.environments.server_info_delay_s = 0.0

    # SIGTERM during slow deletes cancels in-flight deletes, prints verify guidance, and exits 143.
    for i in range(64):
        fakes.environments.seed_env(f"sig-{i:03d}", labels={FLEET_RUN_ID_LABEL: "sig-run", FLEET_OWNER_LABEL: "o1"})
    fakes.environments.delete_delay_s = 0.25
    before_sig_del = len(fakes.environments.deleted_call_ids)
    sub_env = dict(os.environ)
    sub_env["ATE_ENV_API_TARGET"] = client.endpoint
    sub_env.pop("SUBSTRATE_ENV_AUTH_TOKEN", None)
    sub_env.pop("SUBSTRATE_ENV_AUTH_TOKEN_FILE", None)
    sig_proc = subprocess.Popen(
        [sys.executable, "-m", "ate_env_rl.cli", "reap", "--run-id", "sig-run"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=sub_env,
    )
    try:
        deadline_wait = time.monotonic() + 5.0
        while len(fakes.environments.deleted_call_ids) < before_sig_del + 16 and time.monotonic() < deadline_wait:
            await asyncio.sleep(0.02)
        assert len(fakes.environments.deleted_call_ids) >= before_sig_del + 16
        sig_proc.terminate()
        sig_out, sig_err = await asyncio.to_thread(sig_proc.communicate, 5.0)
        assert sig_proc.returncode == 143
        assert sig_out == ""
        assert "verify" in sig_err
        assert "Traceback" not in sig_err
        remaining_sig = [eid for (sp, eid) in fakes.environments.environments if sp == "ate-env" and eid.startswith("sig-")]
        assert len(remaining_sig) > 0
    finally:
        if sig_proc.poll() is None:
            sig_proc.kill()
            sig_proc.wait()
        fakes.environments.delete_delay_s = 0.0
        for i in range(64):
            fakes.environments.environments.pop(("ate-env", f"sig-{i:03d}"), None)

    # main() restores any prior SIGTERM handler on the main thread.
    restore_code = (
        "import signal, sys\n"
        "from ate_env_rl.cli import main\n"
        "sentinel = lambda s, f: None\n"
        "signal.signal(signal.SIGTERM, sentinel)\n"
        "rc = main(['reap', '--endpoint', sys.argv[1], '--run-id', 'cli-r1', '--dry-run'])\n"
        "assert rc == 0, rc\n"
        "assert signal.getsignal(signal.SIGTERM) is sentinel, signal.getsignal(signal.SIGTERM)\n"
    )
    restore_proc = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", restore_code, client.endpoint],
        capture_output=True,
        text=True,
        env=sub_env,
        check=False,
    )
    assert restore_proc.returncode == 0, restore_proc.stderr

    # SIGTERM delivered during a scheduled event-loop callback must still cancel
    # the task and raise _TerminatedBySignal rather than being swallowed by Handle._run.
    callback_sigterm_code = (
        "import asyncio, os, signal, sys\n"
        "from ate_env_rl.cli import _TerminatedBySignal, _run_async\n"
        "async def _coro():\n"
        "    loop = asyncio.get_running_loop()\n"
        "    loop.call_soon(os.kill, os.getpid(), signal.SIGTERM)\n"
        "    await asyncio.sleep(0.5)\n"
        "try:\n"
        "    _run_async(_coro())\n"
        "except _TerminatedBySignal:\n"
        "    sys.exit(0)\n"
        "sys.exit(1)\n"
    )
    cb_proc = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", callback_sigterm_code],
        capture_output=True,
        text=True,
        check=False,
        timeout=10.0,
    )
    assert cb_proc.returncode == 0, (cb_proc.stdout, cb_proc.stderr)

    # KeyboardInterrupt prints guidance to run verify and exits 130.
    async def _raise_kb(*_a, **_kw):
        raise KeyboardInterrupt

    monkeypatch.setattr("ate_env_rl.cli._reap_async", _raise_kb)
    assert await asyncio.to_thread(cli_main, ["reap", "--run-id", "cli-r1"]) == 130
    assert "verify" in capsys.readouterr().err
    monkeypatch.undo()
    monkeypatch.setenv("ATE_ENV_API_TARGET", client.endpoint)
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)

    fakes.environments.environment_store = False
    assert await asyncio.to_thread(cli_main, ["reap", "--run-id", "cli-r1"]) == 2
    assert "--environment-store=configmaps" in capsys.readouterr().err


async def test_fl75_cli_reap_orphans_guards_and_failures(fake_stack, tmp_path, monkeypatch, capsys):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    monkeypatch.setenv("ATE_ENV_API_TARGET", client.endpoint)
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)
    now = datetime.now(timezone.utc)
    fakes.environments.seed_env("dead-old", labels={FLEET_RUN_ID_LABEL: "dead", FLEET_OWNER_LABEL: "o1"}, create_time=now - timedelta(seconds=120))
    fakes.environments.seed_env("dead-young", labels={FLEET_RUN_ID_LABEL: "dead", FLEET_OWNER_LABEL: "o1"}, create_time=now - timedelta(seconds=10))
    fakes.environments.seed_env("live-old", labels={FLEET_RUN_ID_LABEL: "live", FLEET_OWNER_LABEL: "o1"}, create_time=now - timedelta(seconds=120))
    fakes.environments.seed_env("live-b-old", labels={FLEET_RUN_ID_LABEL: "live-b", FLEET_OWNER_LABEL: "o1"}, create_time=now - timedelta(seconds=120))
    fakes.environments.seed_env("alt-dead", atespace="team-alt", labels={FLEET_RUN_ID_LABEL: "dead", FLEET_OWNER_LABEL: "o1"}, create_time=now - timedelta(seconds=120))

    # Comma-separated --alive-run and --alive-owner, non-DNS-1123 --alive-run, and flag prefixes fail with 0 deletes.
    bad_proc = await asyncio.to_thread(
        _run_cli_proc,
        ["reap-orphans", "--alive-run", "live,live-b"],
        env_extra={"ATE_ENV_API_TARGET": client.endpoint},
    )
    assert bad_proc.returncode == 2
    assert "--alive-run" in bad_proc.stderr
    assert fakes.environments.deleted_call_ids == []

    for bad_args in (
        ["reap-orphans"],
        ["reap-orphans", "--alive-run", "live,"],
        ["reap-orphans", "--alive-run", "live\n"],
        ["reap-orphans", "--alive-run", "LIVE"],
        ["reap-orphans", "--run-id", "dead,other", "--alive-owner", "o1"],
        ["reap-orphans", "--run-id", "dead", "--alive-owner", "o1,o2"],
        ["reap-orphans", "--run-id", "dead", "--alive-owner", "o1 o2"],
        ["reap-orphans", "--alive-run", "live", "--atespace", "  "],
        ["reap-orphans", "--alive-run", "live", "--min", "0"],
        ["reap-orphans", "--alive-run", "live", "--min-age", "0"],
    ):
        assert await asyncio.to_thread(cli_main, bad_args) == 2
        capsys.readouterr()
    assert fakes.environments.deleted_call_ids == []

    # Unmatched alive value prints a warning on stderr even in dry-run.
    assert await asyncio.to_thread(cli_main, ["reap-orphans", "--alive-run", "nosuchrun", "--dry-run"]) == 0
    warn_cap = capsys.readouterr()
    assert "warning: --alive-run matched no listed environments: nosuchrun" in warn_cap.err

    # Owner mode with a matched alive owner emits no warning.
    assert await asyncio.to_thread(cli_main, ["reap-orphans", "--run-id", "dead", "--alive-owner", "o1", "--dry-run"]) == 0
    own_ok_cap = capsys.readouterr()
    assert "warning:" not in own_ok_cap.err
    assert "run_id='dead'" in own_ok_cap.err and "alive_owners=['o1']" in own_ok_cap.err

    assert await asyncio.to_thread(cli_main, ["reap-orphans", "--alive-run", "live", "--alive-run", "live-b", "--dry-run"]) == 0
    dry_cap = capsys.readouterr()
    assert "dry-run matched=1" in dry_cap.out and "dead-old" in dry_cap.out
    assert "atespace='ate-env'" in dry_cap.err and "alive_runs=['live', 'live-b']" in dry_cap.err
    assert "warning:" not in dry_cap.err

    # --deadline-s bounds unresponsive server calls on reap-orphans.
    fakes.environments.server_info_delay_s = 0.5
    try:
        t0 = time.monotonic()
        assert await asyncio.to_thread(cli_main, ["reap-orphans", "--alive-run", "live", "--deadline-s", "0.1"]) == 2
        assert time.monotonic() - t0 < 0.4
        capsys.readouterr()
    finally:
        fakes.environments.server_info_delay_s = 0.0

    assert await asyncio.to_thread(cli_main, ["reap-orphans", "--alive-run", "live", "--alive-run", "live-b", "--dry-run", "--json"]) == 0
    dry_json_cap = capsys.readouterr()
    assert dry_json_cap.err == ""
    dry_json = json.loads(dry_json_cap.out)
    assert dry_json["atespace"] == "ate-env" and dry_json["alive_runs"] == ["live", "live-b"] and dry_json["matched"] == ["dead-old"]

    # --atespace scopes reap-orphans to team-alt without touching ate-env.
    assert await asyncio.to_thread(cli_main, ["reap-orphans", "--atespace", "team-alt", "--alive-run", "live"]) == 0
    alt_orphan_cap = capsys.readouterr()
    assert "matched=1 deleted=1" in alt_orphan_cap.out and "  alt-dead" in alt_orphan_cap.out
    assert ("team-alt", "alt-dead") not in fakes.environments.environments
    assert ("ate-env", "dead-old") in fakes.environments.environments

    fakes.environments.delete_fail.add("dead-old")
    assert await asyncio.to_thread(cli_main, ["reap-orphans", "--alive-run", "live", "--alive-run", "live-b", "--json"]) == 1
    assert "dead-old" in json.loads(capsys.readouterr().out)["failed"]

    # --auth-token-file is forwarded by reap-orphans.
    fakes.environments.delete_fail.clear()
    tok_file = tmp_path / "orphans-tok"
    tok_file.write_text("tok-orphans\n", encoding="utf-8")
    fakes.environments.required_auth_token = "tok-orphans"
    assert await asyncio.to_thread(cli_main, ["reap-orphans", "--run-id", "dead", "--alive-owner", "o-other", "--min-age-s", "0"]) == 2
    capsys.readouterr()
    assert await asyncio.to_thread(
        cli_main,
        ["reap-orphans", "--auth-token-file", str(tok_file), "--run-id", "dead", "--alive-owner", "o-other", "--min-age-s", "0", "--json"],
    ) == 0
    cap_own = capsys.readouterr()
    assert set(json.loads(cap_own.out)["deleted"]) == {"dead-old", "dead-young"}
    assert "warning: --alive-owner matched no listed environments in run 'dead': o-other" in cap_own.err
    assert ("ate-env", "live-old") in fakes.environments.environments
    assert ("ate-env", "live-b-old") in fakes.environments.environments


async def test_fl75_cli_verify_and_auth_env(fake_stack, tmp_path, monkeypatch, capsys):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    fakes.environments.required_auth_token = "tok-secret"
    endpoint = client.endpoint
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)

    assert await asyncio.to_thread(cli_main, ["--endpoint", endpoint, "verify", "--run-id", "r1"]) == 2
    capsys.readouterr()

    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "tok-secret")
    assert await asyncio.to_thread(cli_main, ["verify", "--endpoint", endpoint, "--run-id", "r1", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "atespace": "ate-env",
        "run_id": "r1",
        "owner": None,
        "checked": 0,
        "surviving": [],
        "by_status": {},
        "clean": True,
    }
    assert await asyncio.to_thread(cli_main, ["verify", "--endpoint", endpoint, "--run-id", "r1"]) == 0
    assert "clean: 0 surviving environments" in capsys.readouterr().out

    # --settle-s is forwarded by verify (reads at least twice when > 0 on empty run).
    before_lists = len(fakes.environments.list_page_sizes)
    assert await asyncio.to_thread(cli_main, ["verify", "--endpoint", endpoint, "--run-id", "r1", "--settle-s", "0.1"]) == 0
    assert len(fakes.environments.list_page_sizes) >= before_lists + 2
    capsys.readouterr()

    # SUBSTRATE_ENV_AUTH_TOKEN and SUBSTRATE_ENV_AUTH_TOKEN_FILE together fail with exit 2 and 0 RPCs.
    tok_file = tmp_path / "token"
    tok_file.write_text("  tok-secret\n", encoding="utf-8")
    before_si = fakes.environments.server_info_calls
    both_env = await asyncio.to_thread(
        _run_cli_proc,
        ["verify", "--endpoint", endpoint, "--run-id", "r1"],
        module=True,
        env_extra={
            "SUBSTRATE_ENV_AUTH_TOKEN": "tok-secret",
            "SUBSTRATE_ENV_AUTH_TOKEN_FILE": str(tok_file),
        },
    )
    assert both_env.returncode == 2
    assert "SUBSTRATE_ENV_AUTH_TOKEN" in both_env.stderr and "SUBSTRATE_ENV_AUTH_TOKEN_FILE" in both_env.stderr
    assert fakes.environments.server_info_calls == before_si

    # SUBSTRATE_ENV_AUTH_TOKEN_FILE works on CLI when SUBSTRATE_ENV_AUTH_TOKEN is unset.
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tok_file))
    assert await asyncio.to_thread(cli_main, ["verify", "--endpoint", endpoint, "--run-id", "r1"]) == 0
    capsys.readouterr()

    # Explicit --auth-token-file overrides both SUBSTRATE_ENV_AUTH_TOKEN and SUBSTRATE_ENV_AUTH_TOKEN_FILE.
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "wrong-token")
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tmp_path / "missing-env-tok"))
    fakes.environments.seed_env("surv-1", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o1"})
    fakes.environments.seed_env("surv-2", labels={FLEET_RUN_ID_LABEL: "r1", FLEET_OWNER_LABEL: "o2"})

    proc = await asyncio.to_thread(
        _run_cli_proc,
        ["verify", "--endpoint", endpoint, "--auth-token-file", str(tok_file), "--run-id", "r1", "--settle-s", "0.0", "--json"],
    )
    assert proc.returncode == 1
    assert json.loads(proc.stdout) == {
        "atespace": "ate-env",
        "run_id": "r1",
        "owner": None,
        "checked": 2,
        "surviving": ["surv-1", "surv-2"],
        "by_status": {"RUNNING": 2},
        "clean": False,
    }

    # --owner and --atespace scope verify.
    proc_own = await asyncio.to_thread(
        _run_cli_proc,
        ["verify", "--endpoint", endpoint, "--auth-token-file", str(tok_file), "--run-id", "r1", "--owner", "o2", "--json"],
    )
    assert proc_own.returncode == 1
    assert json.loads(proc_own.stdout)["surviving"] == ["surv-2"]
    assert json.loads(proc_own.stdout)["owner"] == "o2"

    proc_alt = await asyncio.to_thread(
        _run_cli_proc,
        ["verify", "--endpoint", endpoint, "--auth-token-file", str(tok_file), "--atespace", "team-alt", "--run-id", "r1", "--json"],
    )
    assert proc_alt.returncode == 0
    assert json.loads(proc_alt.stdout)["clean"] is True and json.loads(proc_alt.stdout)["atespace"] == "team-alt"

    # verify text mode prints one surviving id per line.
    m_ok = await asyncio.to_thread(
        _run_cli_proc,
        ["verify", "--endpoint", endpoint, "--auth-token-file", str(tok_file), "--run-id", "r1"],
        module=True,
    )
    assert m_ok.returncode == 1
    assert m_ok.stdout.splitlines() == ["surviving=2 (RUNNING=2)", "  surv-1", "  surv-2"]

    empty_file = tmp_path / "empty"
    empty_file.write_text("  \n", encoding="utf-8")
    multiline_file = tmp_path / "multiline"
    multiline_file.write_text("tok-a\ntok-b\n", encoding="utf-8")
    non_ascii_file = tmp_path / "non_ascii"
    non_ascii_file.write_text("tok-é\n", encoding="utf-8")
    binary_file = tmp_path / "binary"
    binary_file.write_bytes(b"\xff\xfe\x00\x01")
    for bad_tok in (
        str(empty_file),
        str(tmp_path / "missing"),
        str(tmp_path / "auth_token_file.txt"),
        str(multiline_file),
        str(non_ascii_file),
        str(binary_file),
    ):
        bad_proc = await asyncio.to_thread(
            _run_cli_proc,
            ["verify", "--endpoint", endpoint, "--auth-token-file", bad_tok, "--run-id", "r1"],
            module=True,
        )
        assert bad_proc.returncode == 2
        assert "--auth-token-file" in bad_proc.stderr
        assert bad_tok in bad_proc.stderr
        assert "tok-a" not in bad_proc.stderr and "tok-b" not in bad_proc.stderr

    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)
    for subcmd in (
        ["verify", "--endpoint", endpoint, "--run-id", "r1"],
        ["reap", "--endpoint", endpoint, "--run-id", "r1", "--dry-run"],
        ["reap-orphans", "--endpoint", endpoint, "--alive-run", "r1", "--dry-run"],
        ["check", "--endpoint", endpoint],
        ["runs", "--endpoint", endpoint],
    ):
        env_bad = await asyncio.to_thread(
            _run_cli_proc,
            subcmd,
            module=True,
            env_extra={"SUBSTRATE_ENV_AUTH_TOKEN": "tok-a\ntok-b", "SUBSTRATE_ENV_AUTH_TOKEN_FILE": ""},
        )
        assert env_bad.returncode == 2
        assert "SUBSTRATE_ENV_AUTH_TOKEN" in env_bad.stderr
        assert "tok-a" not in env_bad.stderr and "tok-b" not in env_bad.stderr

    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "tok-secret")
    before_si = fakes.environments.server_info_calls
    for bad_verify in (
        ["verify", "--endpoint", endpoint, "--run-id", "r1", "--atespace", "  "],
        ["verify", "--endpoint", endpoint, "--run-id", "r1", "--atespace", " ate-env "],
        ["verify", "--endpoint", f" {endpoint} ", "--run-id", "r1"],
        ["verify", "--endpoint", endpoint, "--run-id", "r1", "--poll-s", "0.1"],
        ["verify", "--endpoint", endpoint, "--run-id", "ra,rb"],
        ["verify", "--endpoint", endpoint, "--run-id", "r1", "--owner", "  "],
        ["verify", "--endpoint", endpoint, "--run", "r1"],
        ["verify", "--endpoint", endpoint, "--run-id", "r1", "--settle", "0"],
    ):
        assert await asyncio.to_thread(cli_main, bad_verify) == 2
        capsys.readouterr()
    assert fakes.environments.server_info_calls == before_si

    # --deadline-s bounds unresponsive server calls on verify and names the deadline on stderr.
    fakes.environments.server_info_delay_s = 0.5
    try:
        t0 = time.monotonic()
        assert await asyncio.to_thread(
            cli_main,
            ["verify", "--endpoint", endpoint, "--auth-token-file", str(tok_file), "--run-id", "r1", "--deadline-s", "0.1"],
        ) == 2
        assert time.monotonic() - t0 < 0.4
        verify_to_err = capsys.readouterr().err
        assert "deadline" in verify_to_err
    finally:
        fakes.environments.server_info_delay_s = 0.0


async def test_fl76_cli_check_passes_and_names_both_missing_flags(fake_stack, capsys):
    client, fakes = fake_stack

    fakes.environments.environment_store = True
    assert await asyncio.to_thread(cli_main, ["check", "--endpoint", client.endpoint, "--atespace", "team-a"]) == 0
    assert capsys.readouterr().out == "ok: labels and ListEnvironments are enabled for atespace team-a\n"
    assert fakes.environments.list_page_sizes == [1]
    assert fakes.environments.list_selectors == [{"ate-env.dev/run-id": "__ate_env_fleet_check__"}]

    fakes.environments.environment_store = False
    assert await asyncio.to_thread(cli_main, ["check", "--endpoint", client.endpoint, "--atespace", "team-a"]) == 2
    err_store = capsys.readouterr().err
    assert len(err_store.strip().splitlines()) == 1
    assert err_store.count("--environment-store=configmaps") == 1 and "--environment-metadata" in err_store
    assert "--list-environments-atespaces" not in err_store
    assert "ListEnvironments failed" not in err_store

    fakes.environments.environment_store = True
    fakes.environments.list_permission_denied_atespaces.add("team-b")
    assert await asyncio.to_thread(cli_main, ["check", "--endpoint", client.endpoint, "--atespace", "team-b"]) == 2
    err_perm = capsys.readouterr().err
    assert "--list-environments-atespaces" in err_perm and "--environment-store=configmaps" not in err_perm

    authz_msg = 'principal "token:static" may not use atespace "team-c"'
    fakes.environments.list_permission_denied_detail["team-c"] = authz_msg
    assert await asyncio.to_thread(cli_main, ["check", "--endpoint", client.endpoint, "--atespace", "team-c"]) == 2
    err_authz = capsys.readouterr().err
    assert authz_msg in err_authz
    assert "--list-environments-atespaces" not in err_authz

    fakes.environments.environment_store = False
    assert await asyncio.to_thread(cli_main, ["check", "--endpoint", client.endpoint, "--atespace", "team-b"]) == 2
    err_both = capsys.readouterr().err
    assert "--environment-store=configmaps" in err_both and "--environment-metadata" in err_both and "--list-environments-atespaces" in err_both

    fakes.environments.server_info_unimplemented = True
    assert await asyncio.to_thread(cli_main, ["check", "--endpoint", client.endpoint, "--atespace", "team-b"]) == 2
    err_unimpl = capsys.readouterr().err
    assert "--environment-store=configmaps" in err_unimpl and "--list-environments-atespaces" in err_unimpl
    assert await asyncio.to_thread(cli_main, ["check", "--endpoint", client.endpoint, "--json"]) == 2
    capsys.readouterr()

    fakes.environments.server_info_unimplemented = False
    fakes.environments.server_info_delay_s = 0.5
    try:
        t0 = time.monotonic()
        assert await asyncio.to_thread(cli_main, ["check", "--endpoint", client.endpoint, "--atespace", "team-a", "--deadline-s", "0.1"]) == 2
        assert time.monotonic() - t0 < 0.4
        capsys.readouterr()
    finally:
        fakes.environments.server_info_delay_s = 0.0

    before_si = fakes.environments.server_info_calls
    before_list = len(fakes.environments.list_page_sizes)
    assert await asyncio.to_thread(cli_main, ["check", "--endpoint", "   ", "--atespace", "team-a"]) == 2
    assert await asyncio.to_thread(cli_main, ["check", "--endpoint", client.endpoint, "--atespace", "   "]) == 2
    assert fakes.environments.server_info_calls == before_si
    assert len(fakes.environments.list_page_sizes) == before_list
    capsys.readouterr()


async def test_fl77_cli_runs_groups_fleet_envs_and_ignores_others(fake_stack, capsys):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    t1, t2 = datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc), datetime(2026, 12, 10, 11, 0, tzinfo=timezone.utc)
    fakes.environments.seed_env("a1", labels={FLEET_RUN_ID_LABEL: "run-a", FLEET_OWNER_LABEL: "own-1"}, create_time=t2)
    fakes.environments.seed_env("a2", labels={FLEET_RUN_ID_LABEL: "run-a", FLEET_OWNER_LABEL: "own-1"}, create_time=t1)
    fakes.environments.seed_env("b1", labels={FLEET_RUN_ID_LABEL: "run-b", FLEET_OWNER_LABEL: "own-2"}, clear_create_time=True)
    fakes.environments.seed_env("c1", labels={FLEET_RUN_ID_LABEL: "run\tc\\d", FLEET_OWNER_LABEL: "own\r\n3"}, clear_create_time=True)
    fakes.environments.seed_env("plain")
    fakes.environments.seed_env("custom-only", labels={"team": "rl"})
    fakes.environments.seed_env("run-only", labels={FLEET_RUN_ID_LABEL: "run-c"})
    fakes.environments.seed_env("other-space", atespace="other", labels={FLEET_RUN_ID_LABEL: "run-x", FLEET_OWNER_LABEL: "own-x"})

    assert await asyncio.to_thread(cli_main, ["runs", "--endpoint", client.endpoint, "--atespace", "ate-env", "--json"]) == 0
    assert fakes.environments.list_page_sizes == [1000]
    assert json.loads(capsys.readouterr().out) == {
        "atespace": "ate-env",
        "runs": [
            {"run_id": "run\tc\\d", "owner": "own\r\n3", "count": 1, "oldest_create_time": None},
            {"run_id": "run-a", "owner": "own-1", "count": 2, "oldest_create_time": t1.isoformat()},
            {"run_id": "run-b", "owner": "own-2", "count": 1, "oldest_create_time": None},
        ],
    }

    assert await asyncio.to_thread(cli_main, ["runs", "--endpoint", client.endpoint, "--atespace", "ate-env"]) == 0
    txt_lines = capsys.readouterr().out.splitlines()
    assert len(txt_lines) == 3
    assert all(len(line.split("\t")) == 4 for line in txt_lines)
    assert "run\\tc\\\\d\town\\r\\n3\t1\t-" in txt_lines
    assert any(line.startswith("run-a\town-1\t2\t") for line in txt_lines)
    assert "run-b\town-2\t1\t-" in txt_lines

    before_si = fakes.environments.server_info_calls
    before_list = len(fakes.environments.list_page_sizes)
    assert await asyncio.to_thread(cli_main, ["runs", "--endpoint", "   ", "--atespace", "ate-env"]) == 2
    assert await asyncio.to_thread(cli_main, ["runs", "--endpoint", client.endpoint, "--atespace", "   "]) == 2
    assert fakes.environments.server_info_calls == before_si
    assert len(fakes.environments.list_page_sizes) == before_list
    capsys.readouterr()

    fakes.environments.server_info_delay_s = 0.5
    try:
        t0 = time.monotonic()
        assert await asyncio.to_thread(cli_main, ["runs", "--endpoint", client.endpoint, "--atespace", "ate-env", "--deadline-s", "0.1"]) == 2
        assert time.monotonic() - t0 < 0.4
        capsys.readouterr()
    finally:
        fakes.environments.server_info_delay_s = 0.0

    fakes.environments.environment_store = False
    assert await asyncio.to_thread(cli_main, ["runs", "--endpoint", client.endpoint, "--atespace", "ate-env"]) == 2
    assert "--environment-store=configmaps" in capsys.readouterr().err
