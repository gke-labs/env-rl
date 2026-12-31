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

"""Fleet environment time-to-live tests (FL-36 through FL-48)."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
import os
import pathlib
import random
import subprocess
import sys
import textwrap
import threading
import time
from collections.abc import AsyncIterator, Iterator
from datetime import datetime, timedelta, timezone
from typing import Any

import grpc
import grpc.aio
import pytest

import ate_env_rl.backend._ttl as _ttl_mod
from ate_env_rl import FleetConfig, ObservabilityConfig, SandboxFleet, Task
from ate_env_rl._gen.ateenv.v1alpha import env_pb2, env_pb2_grpc
from ate_env_rl.backend.base import BackendDriver, _accepts_kwarg
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.backend.substrate import (
    RENEWAL_CALL_TIMEOUT_S,
    RENEWAL_MAX_BACKOFF_S,
    SubstrateBackendDriver,
)
from ate_env_rl.client import DEFAULT_ATESPACE, Client
from ate_env_rl.config import (
    MAX_TIME_TO_LIVE_S,
    MIN_TIME_TO_LIVE_S,
    WARM_POOL_RUN_ID,
    ValidationError,
)
from ate_env_rl.errors import (
    FailedPreconditionError,
    InfrastructureError,
    NotFoundError,
    PreflightError,
    RpcError,
    SandboxStartError,
)
from ate_env_rl.faults import (
    FAULT_CAT_CREATE_TIMEOUT,
    FAULT_PHASE_BEFORE_EPISODE,
    FAULT_TIER_BEFORE_EPISODE,
    classify_fault,
)
from ate_env_rl.loop_runner import LoopRunner
from ate_env_rl.observability import Observer
from ate_env_rl.runtime.mock import MockRuntimeHook
from ate_env_rl.strategies import run_naive, run_pipelined, run_sliding
from ate_env_rl.types import (
    EgressPolicy,
    EgressRule,
    EnvironmentInfo,
    EnvironmentStatus,
    FleetPlan,
    HttpsRule,
    PlacementDomain,
    PreflightCheck,
    RawSandboxInstance,
    ServerInfo,
    Template,
)

from .fakes import FakeEnvironmentService

IMG = "docker.io/library/python@sha256:" + "d" * 64
IMG2 = "docker.io/library/python@sha256:" + "e" * 64
PYPI = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
DENY_ALL = EgressPolicy()


def _wake_controller(ctrl: Any) -> None:
    loop = ctrl._loop
    if loop is None or loop.is_closed():
        return
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    if running is loop:
        ctrl._wake_on_loop()
        return
    try:
        loop.call_soon_threadsafe(ctrl._wake_on_loop)
    except RuntimeError:
        pass


class _FakeClock:
    """Thread-safe controllable monotonic clock for deterministic renewal tests."""

    def __init__(self, initial: float = 1000.0) -> None:
        self._lock = threading.Lock()
        self._now = initial
        self._targets: list[Any] = []

    def attach(self, target: Any) -> Any:
        ttl = getattr(target, "_ttl", target)
        with self._lock:
            self._targets.append(ttl)
        return target

    def now(self) -> float:
        with self._lock:
            return self._now

    def advance(self, delta: float) -> float:
        with self._lock:
            self._now += delta
            targets = list(self._targets)
            val = self._now
        for ttl in targets:
            _wake_controller(ttl)
        return val

    def set(self, value: float) -> None:
        with self._lock:
            self._now = value
            targets = list(self._targets)
        for ttl in targets:
            _wake_controller(ttl)


class _FakeEnvHandle:
    def __init__(self, env_id: str, client: _FakeTtlClient) -> None:
        self.id = env_id
        self._client = client

    async def info(self) -> EnvironmentInfo:
        return await self._client.get(self.id)

    async def wait_for_ready(self, timeout: float = 180.0) -> None:
        return None


class _FakeTtlClient:
    """Deterministic in-memory Client double for fleet/driver TTL tests."""

    def __init__(
        self,
        *,
        environment_store: bool = True,
        unimplemented_server_info: bool = False,
        features_override: tuple[str, ...] | None = None,
        clock: _FakeClock | None = None,
    ) -> None:
        self.endpoint = "127.0.0.1:7777"
        self.environment_store = environment_store
        self.unimplemented_server_info = unimplemented_server_info
        self.features_override = features_override
        self.clock = clock or _FakeClock()
        self.server_info_calls = 0
        self.server_info_timeouts: list[Any] = []
        self.preflight_fail = False
        self.created: list[dict[str, Any]] = []
        self.environments: dict[str, EnvironmentInfo] = {}
        self.ttl_calls: list[tuple[str, float, float]] = []
        self.ttl_attempt_count = 0
        self.active_ttl_calls = 0
        self.max_active_ttl_calls = 0
        self.ttl_gate: asyncio.Event | None = None
        self.ttl_started: asyncio.Event | None = None
        self.ttl_hang_ids: set[str] = set()
        self.ttl_fail_queue: dict[str, list[Exception]] = {}
        self.ttl_always_fail: dict[str, Exception] = {}
        self.create_fail_precondition: str | None = None
        self.suspend_gate: asyncio.Event | None = None
        self.suspend_entered: asyncio.Event | None = None
        self.suspend_fail_ids: set[str] = set()
        self.delete_fail_ids: set[str] = set()
        self.delete_gate: asyncio.Event | None = None
        self.delete_entered: asyncio.Event | None = None
        self.closed = False

    async def server_info(self, *, timeout: Any = None) -> ServerInfo:
        self.server_info_calls += 1
        self.server_info_timeouts.append(timeout)
        if self.unimplemented_server_info:
            raise RpcError("GetServerInfo unimplemented", grpc.StatusCode.UNIMPLEMENTED)
        if self.features_override is not None:
            features = self.features_override
        else:
            features = ("time_to_live", "labels") if self.environment_store else ()
        return ServerInfo(
            server="sandboxenv-rl", version="fake", substrate_version="fake", features=features
        )

    def env(self, id: str, *, atespace: str = DEFAULT_ATESPACE) -> _FakeEnvHandle:
        return _FakeEnvHandle(id, self)

    async def list_placement_domains(self, *args: Any, **kwargs: Any) -> list[Any]:
        return [PlacementDomain(name="default", nodes=1, workers=1)]

    async def get(self, id: str, *, atespace: str = DEFAULT_ATESPACE) -> EnvironmentInfo:
        if id.startswith("preflight-probe-"):
            if self.preflight_fail:
                raise RuntimeError("connectivity probe failed")
            raise NotFoundError(f"{id} not found")
        info = self.environments.get(id)
        if info is None:
            raise NotFoundError(f"environment {id!r} not found")
        return info

    async def create(
        self,
        id: str,
        *,
        atespace: str = DEFAULT_ATESPACE,
        template_name: str | None = None,
        template_atespace: str | None = None,
        rootfs_image: str | None = None,
        worker_selector: Any = None,
        time_to_live: float | timedelta | None = None,
        egress_policy: Any = None,
        labels: Any = None,
    ) -> _FakeEnvHandle:
        if self.create_fail_precondition is not None:
            raise FailedPreconditionError(self.create_fail_precondition)
        if time_to_live is not None and not self.environment_store:
            raise FailedPreconditionError(
                "time_to_live needs the environment store, and this server runs without it "
                '(ate-env-api --environment-store=configmaps; GetServerInfo lists "time_to_live" '
                "when it is on)"
            )
        self.created.append(
            {
                "id": id,
                "template_name": template_name,
                "time_to_live": time_to_live,
                "egress_policy": egress_policy,
                "labels": dict(labels) if labels is not None else None,
            }
        )
        now = datetime.now(timezone.utc)
        exp = now + timedelta(seconds=float(time_to_live)) if time_to_live is not None else None
        self.environments[id] = EnvironmentInfo(
            id=id,
            atespace=atespace,
            template=Template(name=template_name or "default", atespace=atespace),
            status=EnvironmentStatus.RUNNING,
            create_time=now,
            expire_time=exp,
        )
        return _FakeEnvHandle(id, self)

    async def suspend(self, id: str, *, atespace: str = DEFAULT_ATESPACE) -> None:
        if self.suspend_entered is not None:
            self.suspend_entered.set()
        if self.suspend_gate is not None:
            await self.suspend_gate.wait()
        if id in self.suspend_fail_ids:
            raise RuntimeError(f"suspend failed for {id}")
        if id not in self.environments:
            raise NotFoundError(f"environment {id!r} not found")

    async def delete(self, id: str, *, atespace: str = DEFAULT_ATESPACE) -> None:
        if self.delete_entered is not None:
            self.delete_entered.set()
        if self.delete_gate is not None:
            await self.delete_gate.wait()
        if id in self.delete_fail_ids:
            raise RuntimeError(f"delete failed for {id}")
        if self.environments.pop(id, None) is None:
            raise NotFoundError(f"environment {id!r} not found")

    async def set_time_to_live(
        self,
        id: str,
        time_to_live: float | timedelta | None,
        *,
        atespace: str = DEFAULT_ATESPACE,
    ) -> EnvironmentInfo:
        self.ttl_attempt_count += 1
        self.active_ttl_calls += 1
        self.max_active_ttl_calls = max(self.max_active_ttl_calls, self.active_ttl_calls)
        try:
            if self.ttl_started is not None:
                self.ttl_started.set()
            if id in self.ttl_hang_ids:
                await asyncio.Event().wait()
            if self.ttl_gate is not None:
                await self.ttl_gate.wait()
            queue = self.ttl_fail_queue.get(id)
            if queue:
                raise queue.pop(0)
            if id in self.ttl_always_fail:
                raise self.ttl_always_fail[id]
            info = self.environments.get(id)
            if info is None:
                raise NotFoundError(f"environment {id!r} not found")
            ttl_s = float(
                time_to_live.total_seconds()
                if isinstance(time_to_live, timedelta)
                else time_to_live
            )
            self.ttl_calls.append((id, ttl_s, self.clock.now()))
            return info
        finally:
            self.active_ttl_calls -= 1

    async def close(self) -> None:
        self.closed = True


class _FakeEnvServiceWithTtlTracking(FakeEnvironmentService):
    """FakeEnvironmentService extension tracking SetEnvironmentTimeToLive calls."""

    def __init__(self, *, environment_store: bool = False) -> None:
        super().__init__()
        self.environment_store = environment_store
        self.unimplemented_server_info = False
        self.create_requests: list[env_pb2.CreateEnvironmentRequest] = []
        self.ttl_requests: list[tuple[str, float]] = []

    async def GetServerInfo(self, request, context):
        if self.unimplemented_server_info:
            await context.abort(grpc.StatusCode.UNIMPLEMENTED, "GetServerInfo unimplemented")
        return await super().GetServerInfo(request, context)

    async def CreateEnvironment(self, request, context):
        req_copy = env_pb2.CreateEnvironmentRequest()
        req_copy.CopyFrom(request)
        self.create_requests.append(req_copy)
        return await super().CreateEnvironment(request, context)

    async def SetEnvironmentTimeToLive(self, request, context):
        resp = await super().SetEnvironmentTimeToLive(request, context)
        self.ttl_requests.append((request.id, request.time_to_live.ToTimedelta().total_seconds()))
        return resp


class _GrpcServerThread:
    """Runs an in-process grpc.aio fake server on a background thread."""

    def __init__(self, *, environment_store: bool = False) -> None:
        self.service = _FakeEnvServiceWithTtlTracking(environment_store=environment_store)
        self.endpoint = ""
        self._ready = threading.Event()
        self._stop_loop: asyncio.AbstractEventLoop | None = None
        self._stop_event: asyncio.Event | None = None
        self._thread = threading.Thread(target=self._run, name="fake-grpc-server", daemon=True)

    def _run(self) -> None:
        async def _serve() -> None:
            self._stop_loop = asyncio.get_running_loop()
            self._stop_event = asyncio.Event()
            server = grpc.aio.server()
            env_pb2_grpc.add_EnvironmentServiceServicer_to_server(self.service, server)
            port = server.add_insecure_port("127.0.0.1:0")
            await server.start()
            self.endpoint = f"127.0.0.1:{port}"
            self._ready.set()
            await self._stop_event.wait()
            await server.stop(None)

        asyncio.run(_serve())

    def __enter__(self) -> _GrpcServerThread:
        self._thread.start()
        assert self._ready.wait(timeout=10.0)
        return self

    def __exit__(self, *args: Any) -> None:
        if self._stop_loop is not None and self._stop_event is not None:
            try:
                self._stop_loop.call_soon_threadsafe(self._stop_event.set)
            except RuntimeError:
                pass
        self._thread.join(timeout=5.0)


@contextlib.asynccontextmanager
async def _ttl_driver(
    *,
    ttl: float | None = 90.0,
    environment_store: bool = True,
    renewal_concurrency: int = 16,
    seed: int = 0,
) -> AsyncIterator[tuple[SubstrateBackendDriver, _FakeTtlClient, _FakeClock]]:
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=environment_store, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client,
            clock=clock.now,
            rng=random.Random(seed),
            time_to_live_s=ttl,
            renewal_concurrency=renewal_concurrency,
        )
    )
    try:
        yield driver, client, clock
    finally:
        client.delete_fail_ids.clear()
        await driver.reap_async("run-1")
        await driver.close_async()


@contextlib.contextmanager
def _ttl_fleet(
    *,
    ttl: float | None = 90.0,
    environment_store: bool = True,
    unimplemented_server_info: bool = False,
    preflight: bool = False,
    seed: int = 0,
    driver_ttl: float | None = None,
) -> Iterator[tuple[SandboxFleet, SubstrateBackendDriver, _FakeTtlClient, _FakeClock]]:
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(
        environment_store=environment_store,
        unimplemented_server_info=unimplemented_server_info,
        clock=clock,
    )
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client,
            clock=clock.now,
            rng=random.Random(seed),
            time_to_live_s=driver_ttl,
        )
    )
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=ttl, preflight=preflight),
        driver=driver,
    )
    try:
        yield fleet, driver, client, clock
    finally:
        client.delete_fail_ids.clear()
        try:
            fleet.teardown()
        finally:
            fleet.close()


def _prom_sample(metric: str, **labels: str) -> float | None:
    try:
        from prometheus_client import REGISTRY
    except ImportError:
        return None
    return REGISTRY.get_sample_value(metric, labels) or 0.0


def _ttl_thread_names() -> list[str]:
    return [t.name for t in threading.enumerate() if t.name == "ate-substrate-driver-ttl"]


async def _wait_until(pred, *, timeout_s: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not pred():
        if time.monotonic() >= deadline:
            raise AssertionError("condition did not become true within timeout")
        await asyncio.sleep(0.005)


def _wait_until_sync(pred, *, timeout_s: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not pred():
        if time.monotonic() >= deadline:
            raise AssertionError("condition did not become true within timeout")
        time.sleep(0.005)


# ---------------------------------------------------------------------------
# FL-36: FleetConfig.time_to_live_s validation and opt-in behavior
# ---------------------------------------------------------------------------


def test_fl36_config_validates_time_to_live_s() -> None:
    """FL-36: time_to_live_s defaults to None, round-trips, and rejects invalid values."""
    assert MIN_TIME_TO_LIVE_S == 90.0
    assert MAX_TIME_TO_LIVE_S == 9_223_372_036.0
    assert FleetConfig().time_to_live_s is None

    for val in (90, 90.0, 180.5, MAX_TIME_TO_LIVE_S):
        cfg = FleetConfig(time_to_live_s=val)
        assert isinstance(cfg.time_to_live_s, float)
        assert cfg.time_to_live_s == float(val)
        d = cfg.to_dict()
        assert json.loads(json.dumps(d))["time_to_live_s"] == float(val)
        assert FleetConfig.from_dict(d).time_to_live_s == float(val)

    d_none = FleetConfig().to_dict()
    assert json.loads(json.dumps(d_none))["time_to_live_s"] is None
    assert FleetConfig.from_dict(d_none).time_to_live_s is None

    for bad in (
        True,
        False,
        "90",
        float("nan"),
        float("inf"),
        float("-inf"),
        -1,
        0,
        89.9,
        MAX_TIME_TO_LIVE_S + 1.0,
        1e300,
        10**400,
    ):
        with pytest.raises(ValidationError) as exc:
            FleetConfig(time_to_live_s=bad)  # type: ignore[arg-type]
        assert str(int(MIN_TIME_TO_LIVE_S)) in str(exc.value)
        assert f"{MAX_TIME_TO_LIVE_S:g}" in str(exc.value)
    with pytest.raises(ValidationError):
        SubstrateBackendDriver(client=_FakeTtlClient(), time_to_live_s=1e300)
    with pytest.raises(ValidationError):
        FleetConfig.from_dict({"time_to_live_s": 89.9})


def test_fl36_unset_time_to_live_sends_nothing_and_skips_renewal() -> None:
    """FL-36: unset time_to_live_s skips GetServerInfo, sends no field, spawns no renewal."""
    with _GrpcServerThread(environment_store=False) as srv:
        fleet = SandboxFleet(
            FleetConfig(
                backend="substrate", endpoint=srv.endpoint, preflight=False, max_warmpool_replicas=1
            )
        )
        try:
            fleet.preflight()
            report = fleet.preflight_report()
            assert all(c.name != "time_to_live" for c in report.checks)
            fleet.setup([Task(id="t1", image=IMG)])
            h = fleet.acquire(Task(id="t1", image=IMG))
            fleet.warm_image(IMG2, replicas=1)
            fleet.release(h)
            fleet.teardown()
            assert srv.service.server_info_calls == 0
            assert srv.service.ttl_requests == []
            assert len(srv.service.create_requests) >= 2
            assert all(not req.HasField("time_to_live") for req in srv.service.create_requests)
            assert _ttl_thread_names() == []
            assert fleet.backend._ttl._task is None
        finally:
            fleet.close()


# ---------------------------------------------------------------------------
# FL-37: Cold and warm creates send time_to_live; store-off error attribution
# ---------------------------------------------------------------------------


def test_fl37_cold_create_sends_time_to_live() -> None:
    """FL-37: cold create sends time_to_live and server sets expire_time."""
    with _GrpcServerThread(environment_store=True) as srv:
        fleet = SandboxFleet(
            FleetConfig(
                backend="substrate", endpoint=srv.endpoint, time_to_live_s=120.0, preflight=False
            )
        )
        try:
            h = fleet.acquire(Task(id="cold", image=IMG))
            req = srv.service.create_requests[-1]
            assert req.id == h.sandbox_id
            assert req.time_to_live.ToTimedelta() == timedelta(seconds=120)
            env = srv.service.environments[("ate-env", h.sandbox_id)]
            assert env.expire_time.ToDatetime() == env.create_time.ToDatetime() + timedelta(seconds=120)
        finally:
            fleet.teardown()
            fleet.close()

        # MAX_TIME_TO_LIVE_S also fits FakeEnvironmentService datetime.max cleanly.
        fleet_max = SandboxFleet(
            FleetConfig(
                backend="substrate",
                endpoint=srv.endpoint,
                time_to_live_s=MAX_TIME_TO_LIVE_S,
                preflight=False,
            )
        )
        try:
            h_max = fleet_max.acquire(Task(id="cold-max", image=IMG))
            req_max = srv.service.create_requests[-1]
            assert req_max.time_to_live.ToTimedelta() == timedelta(seconds=MAX_TIME_TO_LIVE_S)
            assert ("ate-env", h_max.sandbox_id) in srv.service.environments
        finally:
            fleet_max.teardown()
            fleet_max.close()


def test_fl37_warm_pool_create_sends_time_to_live() -> None:
    """FL-37: setup, warm_images, warm_image, set_pool_replicas send time_to_live across egress policies."""
    with _GrpcServerThread(environment_store=True) as srv:
        fleet = SandboxFleet(
            FleetConfig(
                backend="substrate",
                endpoint=srv.endpoint,
                time_to_live_s=150.0,
                preflight=False,
                max_warmpool_replicas=1,
            )
        )
        try:
            fleet.setup(
                [
                    Task(id="t-none", image=IMG),
                    Task(id="t-deny", image=IMG, egress_policy=DENY_ALL),
                    Task(id="t-pypi", image=IMG, egress_policy=PYPI),
                ]
            )
            fleet.warm_images([IMG2], replicas=1, egress_policy=PYPI)
            fleet.warm_image(IMG2, replicas=1, egress_policy=DENY_ALL)
            fleet.set_pool_replicas(IMG2, 2, egress_policy=None)
            assert len(srv.service.create_requests) == 7
            assert all(
                req.time_to_live.ToTimedelta() == timedelta(seconds=150)
                for req in srv.service.create_requests
            )
        finally:
            fleet.teardown()
            fleet.close()


def test_fl37_mock_driver_records_time_to_live() -> None:
    """FL-37: MockBackendDriver records TTL on warm pools and acquired metadata."""
    fleet = SandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=120.0, max_warmpool_replicas=1)
    )
    try:
        driver: MockBackendDriver = fleet.backend  # type: ignore[assignment]
        fleet.setup(
            [
                Task(id="t-none", image=IMG),
                Task(id="t-deny", image=IMG, egress_policy=DENY_ALL),
                Task(id="t-pypi", image=IMG, egress_policy=PYPI),
            ]
        )
        assert len(driver.warm_pool_ttls) == 3
        assert all(v == 120.0 for v in driver.warm_pool_ttls.values())

        h = fleet.acquire(Task(id="t-cold", image=IMG2, egress_policy=PYPI))
        assert driver.instances[h.sandbox_id].metadata["time_to_live_s"] == 120.0

        fleet.warm_image(IMG2, replicas=1, egress_policy=DENY_ALL)
        fleet.set_pool_replicas(IMG2, 2, egress_policy=PYPI)
        assert all(v == 120.0 for v in driver.warm_pool_ttls.values())

        fleet.unwarm_image(IMG2, egress_policy=DENY_ALL)
        # Negative resize_pool clears warm_pool_ttls too (matching warm_pool_labels).
        driver.resize_pool("default-template", 2, rootfs_image=IMG2)
        assert ("default-template", IMG2) in driver.warm_pool_ttls
        driver.resize_pool("default-template", -1, rootfs_image=IMG2)
        assert ("default-template", IMG2) not in driver.warm_pool_ttls
        fleet.release(h)
    finally:
        fleet.teardown()
        fleet.close()


def test_fl37_create_store_off_error_does_not_blame_template() -> None:
    """FL-37: store/TTL/labels FailedPreconditionError keeps store context, never ActorTemplate."""
    with _ttl_fleet(ttl=120.0) as (fleet, _drv, client, _clk):
        fleet.preflight()
        client.environment_store = False

        for fn in (
            lambda: fleet.acquire(Task(id="cold", image=IMG)),
            lambda: fleet.warm_image(IMG, replicas=1),
        ):
            with pytest.raises(SandboxStartError) as exc_info:
                fn()
            msg = str(exc_info.value)
            assert "ActorTemplate" not in msg
            assert "environment store" in msg.lower() or "time_to_live" in msg.lower()

        # Multi-replica warm create stops after the first store-off refusal instead of retrying others.
        _drv.warm_create_budget = 1
        attempts_seen = 0
        orig_create = client.create

        async def _counting_create(*args: Any, **kwargs: Any) -> Any:
            nonlocal attempts_seen
            attempts_seen += 1
            return await orig_create(*args, **kwargs)

        client.create = _counting_create  # type: ignore[method-assign]
        try:
            with pytest.raises(SandboxStartError) as exc_multi:
                fleet.warm_image(IMG, replicas=4)
            assert "ActorTemplate" not in str(exc_multi.value)
            assert attempts_seen == 1
        finally:
            client.create = orig_create  # type: ignore[method-assign]
            _drv.warm_create_budget = None

        # Other store/TTL FailedPreconditionError phrasings also avoid blaming ActorTemplate.
        client.environment_store = True
        for err_text in (
            "time_to_live requires --environment-store=configmaps",
            "environment store is disabled",
            "TIME_TO_LIVE unsupported by this server",
        ):
            client.create_fail_precondition = err_text
            for fn in (
                lambda: fleet.acquire(Task(id="cold-phrase", image=IMG)),
                lambda: fleet.warm_image(IMG, replicas=1),
            ):
                with pytest.raises(SandboxStartError) as exc_info:
                    fn()
                msg = str(exc_info.value)
                assert "ActorTemplate" not in msg
                assert err_text in msg

        # Non-store FailedPreconditionError still names ActorTemplate.
        client.create_fail_precondition = "template missing or invalid"
        with pytest.raises(SandboxStartError) as exc_tmpl:
            fleet.acquire(Task(id="tmpl-err", image=IMG))
        assert "ActorTemplate" in str(exc_tmpl.value)
        client.create_fail_precondition = None

    # Store-off FailedPreconditionError when ttl is None stays neutral (never formats None).
    with _ttl_fleet(ttl=None) as (fleet_no_ttl, _drv2, client_no_ttl, _clk2):
        client_no_ttl.create_fail_precondition = (
            "labels needs the environment store, and this server runs without it "
            '(ate-env-api --environment-store=configmaps; GetServerInfo lists "labels" when it is on)'
        )
        for fn in (
            lambda: fleet_no_ttl.acquire(Task(id="cold-no-ttl", image=IMG)),
            lambda: fleet_no_ttl.warm_image(IMG, replicas=1),
        ):
            with pytest.raises(SandboxStartError) as exc_info:
                fn()
            msg = str(exc_info.value)
            assert "ActorTemplate" not in msg
            assert "time_to_live=None" not in msg
            assert "needs the environment store, and this server runs without it" in msg

        # With label_environments=False, a template error mentioning "labels" still blames ActorTemplate.
        client_no_ttl.create_fail_precondition = "ActorTemplate labels check failed"
        for fn in (
            lambda: fleet_no_ttl.acquire(Task(id="cold-tmpl-lbl", image=IMG)),
            lambda: fleet_no_ttl.warm_image(IMG, replicas=1),
        ):
            with pytest.raises(SandboxStartError) as exc_info:
                fn()
            assert "ActorTemplate" in str(exc_info.value)

    # With label_environments=True, a "labels" FailedPreconditionError keeps the labels message.
    client_lbl = _FakeTtlClient(environment_store=True)
    driver_lbl = SubstrateBackendDriver(client=client_lbl)
    fleet_lbl = SandboxFleet(
        FleetConfig(backend="substrate", label_environments=True, preflight=False),
        driver=driver_lbl,
    )
    try:
        fleet_lbl.preflight()
        client_lbl.create_fail_precondition = "labels disabled on this server"
        for fn in (
            lambda: fleet_lbl.acquire(Task(id="cold-lbl", image=IMG)),
            lambda: fleet_lbl.warm_image(IMG, replicas=1),
        ):
            with pytest.raises(SandboxStartError) as exc_info:
                fn()
            msg = str(exc_info.value)
            assert "ActorTemplate" not in msg
            assert "labels disabled on this server" in msg
    finally:
        fleet_lbl.close()


# ---------------------------------------------------------------------------
# FL-38: Init makes no RPC; preflight/setup require GetServerInfo time_to_live
# ---------------------------------------------------------------------------


def test_fl38_init_makes_no_rpc() -> None:
    """FL-38: SandboxFleet.__init__ with time_to_live_s makes no RPCs."""
    client = _FakeTtlClient(environment_store=False)
    f1 = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0),
        driver=SubstrateBackendDriver(client=client),
    )
    assert client.server_info_calls == 0
    assert client.created == []
    f1.close()

    f2 = SandboxFleet(
        FleetConfig(backend="substrate", endpoint="127.0.0.1:1", time_to_live_s=120.0)
    )
    f2.close()


def test_fl38_preflight_and_setup_fail_without_feature() -> None:
    """FL-38: preflight and setup fail with PreflightError naming --environment-store=configmaps."""
    with _ttl_fleet(ttl=120.0, environment_store=False) as (fleet, _drv, client, _clk):
        for fn in (fleet.preflight, lambda: fleet.setup([Task(id="t1", image=IMG)])):
            with pytest.raises(PreflightError) as err:
                fn()
            assert "--environment-store=configmaps" in str(err.value)
        assert client.created == []


def test_fl38_unimplemented_server_info_fails() -> None:
    """FL-38: UNIMPLEMENTED GetServerInfo raises PreflightError naming --environment-store=configmaps."""
    with _GrpcServerThread(environment_store=False) as srv:
        srv.service.unimplemented_server_info = True
        fleet = SandboxFleet(
            FleetConfig(
                backend="substrate", endpoint=srv.endpoint, time_to_live_s=120.0, preflight=False
            )
        )
        try:
            for fn in (fleet.preflight, lambda: fleet.setup([Task(id="t1", image=IMG)])):
                with pytest.raises(PreflightError) as err:
                    fn()
                assert "--environment-store=configmaps" in str(err.value)
            assert srv.service.create_requests == []
        finally:
            fleet.close()


def test_fl38_server_info_timeout_without_timeout_s_raises_preflight_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-38: TimeoutError from server_info() with timeout_s=None yields PreflightError, not TypeError."""
    client = _FakeTtlClient(environment_store=True)

    async def _timeout_server_info(*, timeout: Any = None) -> ServerInfo:
        raise TimeoutError("rpc timed out")

    monkeypatch.setattr(client, "server_info", _timeout_server_info)
    driver = SubstrateBackendDriver(client=client)
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False), driver=driver
    )
    try:
        for fn in (fleet.preflight, lambda: fleet.setup([Task(id="t1", image=IMG)])):
            with pytest.raises(PreflightError, match="Timed out checking environment TTL support"):
                fn()
        rep = fleet.preflight_report()
        ttl_check = rep.check("time_to_live")
        assert ttl_check is not None
        assert ttl_check.status == "failed"
        assert "Timed out checking environment TTL support" in ttl_check.detail
        assert "TypeError" not in ttl_check.detail
        with pytest.raises(PreflightError, match="Timed out checking environment TTL support"):
            fleet.preflight_report(strict=True)
    finally:
        fleet.close()


def test_fl38_run_with_preflight_checks_ttl_before_image_preflight(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-38: run() with preflight=True checks TTL before running image preflight probes."""
    client = _FakeTtlClient(environment_store=False)
    driver = SubstrateBackendDriver(client=client)
    preflight_images_calls: list[Any] = []

    def _spy_preflight_images(images: Any, **kwargs: Any) -> Any:
        preflight_images_calls.append(list(images))
        return None

    monkeypatch.setattr(driver, "preflight_images", _spy_preflight_images)
    fleet = SandboxFleet(
        FleetConfig(
            backend="substrate", strategy="none", time_to_live_s=120.0, preflight=True
        ),
        driver=driver,
    )
    try:
        fleet.load_tasks([Task(id="t1", image=IMG)])
        with pytest.raises(PreflightError, match="--environment-store=configmaps"):
            fleet.run(lambda _t, _h: "ok")
        assert preflight_images_calls == []
        assert client.created == []
    finally:
        fleet.close()


# ---------------------------------------------------------------------------
# FL-39: Lazy check when preflight skipped, check caching, and preflight_report
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "op",
    [
        lambda f: f.acquire(Task(id="t", image=IMG)),
        lambda f: f.warm_image(IMG, replicas=1),
        lambda f: f.warm_images([IMG], replicas=1),
        lambda f: f.set_pool_replicas(IMG, 1),
    ],
    ids=["acquire", "warm_image", "warm_images", "set_pool_replicas"],
)
def test_fl39_first_create_or_warm_checks_when_preflight_skipped(op: Any) -> None:
    """FL-39: acquire, warm_image, warm_images, set_pool_replicas each fail lazily before create."""
    with _ttl_fleet(ttl=120.0, environment_store=False) as (fleet, drv, client, _clk):
        assert drv.time_to_live_s is None
        with pytest.raises(PreflightError) as err:
            op(fleet)
        assert "--environment-store=configmaps" in str(err.value)
        assert client.created == []
        assert client.server_info_calls == 1
        assert drv.time_to_live_s is None


def test_fl39_concurrent_acquire_timeout_bounds_lock_wait_and_remaining_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-39: concurrent acquire(timeout_s=...) bounds lock wait and never clamps expired budget."""
    # Part A: worker 1 stalls in GetServerInfo(timeout_s=180); worker 2 times out waiting on lock.
    client = _FakeTtlClient(environment_store=True)
    w1_entered = threading.Event()
    w1_release = threading.Event()

    async def _gated_server_info(*, timeout: Any = None) -> ServerInfo:
        w1_entered.set()
        await asyncio.to_thread(w1_release.wait, 5.0)
        return ServerInfo(
            server="sandboxenv-rl",
            version="fake",
            substrate_version="fake",
            features=("time_to_live", "labels"),
        )

    monkeypatch.setattr(client, "server_info", _gated_server_info)
    driver = SubstrateBackendDriver(client=client)
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False), driver=driver
    )
    w1_result: list[Any] = []

    def _run_w1() -> None:
        try:
            w1_result.append(fleet.acquire(Task(id="t1", image=IMG), timeout_s=180.0))
        except BaseException as exc:
            w1_result.append(exc)

    t1 = threading.Thread(target=_run_w1)
    try:
        t1.start()
        assert w1_entered.wait(timeout=2.0)

        start = time.monotonic()
        with pytest.raises(
            SandboxStartError, match="Timed out checking environment TTL support"
        ) as lock_err:
            fleet.acquire(Task(id="t2", image=IMG), timeout_s=0.05)
        elapsed = time.monotonic() - start
        assert elapsed < 1.0
        assert isinstance(lock_err.value.__cause__, TimeoutError)
        assert classify_fault(lock_err.value, FAULT_PHASE_BEFORE_EPISODE) == (
            FAULT_TIER_BEFORE_EPISODE,
            FAULT_CAT_CREATE_TIMEOUT,
        )
        assert client.created == []
    finally:
        w1_release.set()
        t1.join(timeout=5.0)
        fleet.teardown()
        fleet.close()

    # Part B: remaining budget <= 0 after feature check raises SandboxStartError without backend.acquire.
    class _SlowCheckDriver(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.acquire_calls = 0

        def check_time_to_live(self) -> None:
            time.sleep(0.08)

        def acquire(self, *args: Any, **kwargs: Any) -> RawSandboxInstance:
            self.acquire_calls += 1
            return super().acquire(*args, **kwargs)

    slow_drv = _SlowCheckDriver()
    fleet_slow = SandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=120.0), driver=slow_drv
    )
    try:
        with pytest.raises(SandboxStartError, match="Timed out acquiring") as budget_err:
            fleet_slow.acquire(Task(id="t-expired", image=IMG), timeout_s=0.03)
        assert isinstance(budget_err.value.__cause__, TimeoutError)
        assert classify_fault(budget_err.value, FAULT_PHASE_BEFORE_EPISODE) == (
            FAULT_TIER_BEFORE_EPISODE,
            FAULT_CAT_CREATE_TIMEOUT,
        )
        assert slow_drv.acquire_calls == 0
    finally:
        fleet_slow.close()

    # Part C: after worker 1 fails check, worker 2 subtracts wait from both check and backend.acquire timeout_s.
    seen_check_timeouts: list[float | None] = []
    seen_acquire_timeouts: list[float] = []
    w1_in = threading.Event()
    w1_fail_go = threading.Event()

    class _RecordingDriver(MockBackendDriver):
        def check_time_to_live(self, *, timeout_s: float | None = None) -> None:
            seen_check_timeouts.append(timeout_s)
            if len(seen_check_timeouts) == 1:
                w1_in.set()
                w1_fail_go.wait(timeout=2.0)
                raise PreflightError("transient check failure")

        def acquire(
            self,
            template_id: str,
            run_id: str,
            timeout_s: float = 180.0,
            rootfs_image: str | None = None,
            egress_policy: EgressPolicy | None = None,
        ) -> RawSandboxInstance:
            seen_acquire_timeouts.append(timeout_s)
            return super().acquire(
                template_id,
                run_id,
                timeout_s=timeout_s,
                rootfs_image=rootfs_image,
                egress_policy=egress_policy,
            )

    rec_drv = _RecordingDriver()
    fleet_rec = SandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=120.0), driver=rec_drv
    )
    t_w1 = threading.Thread(
        target=lambda: pytest.raises(
            PreflightError, fleet_rec.acquire, Task(id="w1", image=IMG), timeout_s=5.0
        )
    )
    try:
        t_w1.start()
        assert w1_in.wait(timeout=2.0)

        def _release_soon() -> None:
            time.sleep(0.06)
            w1_fail_go.set()

        t_rel = threading.Thread(target=_release_soon)
        t_rel.start()
        h = fleet_rec.acquire(Task(id="w2", image=IMG), timeout_s=0.5)
        t_rel.join(timeout=2.0)
        t_w1.join(timeout=2.0)
        assert len(seen_check_timeouts) == 2
        assert seen_check_timeouts[1] is not None
        assert 0 < seen_check_timeouts[1] <= 0.45
        assert len(seen_acquire_timeouts) == 1
        assert 0 < seen_acquire_timeouts[0] <= 0.45
        fleet_rec.release(h)
    finally:
        w1_fail_go.set()
        t_w1.join(timeout=2.0)
        fleet_rec.close()

    # Part D: when check_labels consumes the acquire budget before check_time_to_live runs,
    # _remaining_budget raises SandboxStartError caused by TimeoutError without calling check_time_to_live.
    class _SlowLabelsDriver(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.ttl_checks = 0
            self.acquire_calls = 0

        def check_labels(self) -> None:
            time.sleep(0.06)

        def check_time_to_live(self) -> None:
            self.ttl_checks += 1

        def acquire(self, *args: Any, **kwargs: Any) -> RawSandboxInstance:
            self.acquire_calls += 1
            return super().acquire(*args, **kwargs)

    slow_lbl_drv = _SlowLabelsDriver()
    fleet_slow_lbl = SandboxFleet(
        FleetConfig(
            backend="mock",
            time_to_live_s=120.0,
            label_environments=True,
            preflight=False,
        ),
        driver=slow_lbl_drv,
    )
    try:
        with pytest.raises(
            SandboxStartError, match="Timed out checking environment TTL"
        ) as rem_err:
            fleet_slow_lbl.acquire(Task(id="t-rem", image=IMG), timeout_s=0.03)
        assert isinstance(rem_err.value.__cause__, TimeoutError)
        assert classify_fault(rem_err.value, FAULT_PHASE_BEFORE_EPISODE) == (
            FAULT_TIER_BEFORE_EPISODE,
            FAULT_CAT_CREATE_TIMEOUT,
        )
        assert slow_lbl_drv.ttl_checks == 0
        assert slow_lbl_drv.acquire_calls == 0
    finally:
        fleet_slow_lbl.close()


def test_fl39_fleet_acquire_timeout_bounds_ttl_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-39: fleet.acquire(..., timeout_s=0.1) bounds a stalled GetServerInfo as create_timeout."""
    for label_envs in (False, True):
        client = _FakeTtlClient(environment_store=True)

        async def _stalled_server_info() -> ServerInfo:
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

        monkeypatch.setattr(client, "server_info", _stalled_server_info)
        driver = SubstrateBackendDriver(client=client)
        fleet = SandboxFleet(
            FleetConfig(
                backend="substrate",
                time_to_live_s=120.0,
                label_environments=label_envs,
                preflight=False,
            ),
            driver=driver,
        )
        try:
            start = time.monotonic()
            with pytest.raises(
                SandboxStartError, match="Timed out checking environment TTL"
            ) as err:
                fleet.acquire(Task(id="t1", image=IMG), timeout_s=0.1)
            assert time.monotonic() - start < 2.0
            assert isinstance(err.value.__cause__, TimeoutError)
            assert classify_fault(err.value, FAULT_PHASE_BEFORE_EPISODE) == (
                FAULT_TIER_BEFORE_EPISODE,
                FAULT_CAT_CREATE_TIMEOUT,
            )
            assert client.created == []
        finally:
            fleet.close()


def test_fl39_acquire_server_info_deadline_exceeded_maps_to_create_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-39: GetServerInfo RpcError(DEADLINE_EXCEEDED) during acquire maps to create_timeout."""
    for label_envs in (False, True):
        client = _FakeTtlClient(environment_store=True)

        async def _deadline_server_info(*_args: Any, **_kwargs: Any) -> ServerInfo:
            raise RpcError("Deadline Exceeded", code=grpc.StatusCode.DEADLINE_EXCEEDED)

        monkeypatch.setattr(client, "server_info", _deadline_server_info)
        driver = SubstrateBackendDriver(client=client)
        fleet = SandboxFleet(
            FleetConfig(
                backend="substrate",
                time_to_live_s=120.0,
                label_environments=label_envs,
                preflight=False,
            ),
            driver=driver,
        )
        try:
            with pytest.raises(SandboxStartError) as err:
                fleet.acquire(Task(id="t-dl", image=IMG), timeout_s=0.05)
            assert isinstance(err.value.__cause__, RpcError)
            assert err.value.__cause__.code == grpc.StatusCode.DEADLINE_EXCEEDED
            assert classify_fault(err.value, FAULT_PHASE_BEFORE_EPISODE) == (
                FAULT_TIER_BEFORE_EPISODE,
                FAULT_CAT_CREATE_TIMEOUT,
            )
            assert client.created == []

            # preflight() without acquire timeout_s still raises PreflightError.
            with pytest.raises(PreflightError) as pre_err:
                fleet.preflight()
            assert isinstance(pre_err.value.__cause__, RpcError)
            assert pre_err.value.__cause__.code == grpc.StatusCode.DEADLINE_EXCEEDED
        finally:
            fleet.close()

    # Non-deadline RpcError still raises PreflightError during acquire.
    client_unavail = _FakeTtlClient(environment_store=True)

    async def _unavail_server_info(*_args: Any, **_kwargs: Any) -> ServerInfo:
        raise RpcError("Unavailable", code=grpc.StatusCode.UNAVAILABLE)

    monkeypatch.setattr(client_unavail, "server_info", _unavail_server_info)
    fleet_unavail = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False),
        driver=SubstrateBackendDriver(client=client_unavail),
    )
    try:
        with pytest.raises(PreflightError) as unavail_err:
            fleet_unavail.acquire(Task(id="t-unavail", image=IMG), timeout_s=0.5)
        assert isinstance(unavail_err.value.__cause__, RpcError)
        assert unavail_err.value.__cause__.code == grpc.StatusCode.UNAVAILABLE
    finally:
        fleet_unavail.close()


async def test_fl39_lazy_ttl_check_obeys_acquire_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-39: stalled GetServerInfo during lazy check respects acquire_async(timeout_s=...)."""
    client = _FakeTtlClient(environment_store=True)

    async def _stalled_server_info() -> ServerInfo:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    monkeypatch.setattr(client, "server_info", _stalled_server_info)
    driver = SubstrateBackendDriver(client=client, time_to_live_s=120.0)
    try:
        with pytest.raises(SandboxStartError, match="Timed out acquiring"):
            await driver.acquire_async("default-template", "run-1", timeout_s=0.05)
        assert client.created == []
    finally:
        await driver.close_async()


def test_fl39_passed_check_is_reused() -> None:
    """FL-39: GetServerInfo runs once across subsequent creates and warms on injected driver."""
    with _ttl_fleet(ttl=120.0) as (fleet, drv, client, _clk):
        assert drv.time_to_live_s is None
        h1 = fleet.acquire(Task(id="t1", image=IMG))
        assert drv.time_to_live_s == 120.0
        assert client.created[0]["time_to_live"] == 120.0
        fleet.warm_image(IMG, replicas=1)
        fleet.warm_images([IMG2], replicas=1)
        fleet.set_pool_replicas(IMG2, 2)
        h2 = fleet.acquire(Task(id="t2", image=IMG2))
        assert client.server_info_calls == 1
        fleet.release(h1)
        fleet.release(h2)


def test_fl63_shared_server_info_checks_ttl_and_labels() -> None:
    """FL-63: enabling both time_to_live_s and label_environments uses one GetServerInfo RPC."""
    # 1. preflight() issues one GetServerInfo RPC and caches both checks for subsequent ops.
    client = _FakeTtlClient(environment_store=True)
    driver = SubstrateBackendDriver(client=client)
    fleet = SandboxFleet(
        FleetConfig(
            backend="substrate",
            time_to_live_s=120.0,
            label_environments=True,
            run_id="fl63-run",
            owner="fl63-owner",
            preflight=False,
        ),
        driver=driver,
    )
    try:
        fleet.preflight()
        assert client.server_info_calls == 1
        assert driver.time_to_live_s == 120.0
        assert driver._environment_labels is not None
        h = fleet.acquire(Task(id="t1", image=IMG))
        fleet.warm_image(IMG2, replicas=1)
        fleet.set_pool_replicas(IMG2, 2)
        assert client.server_info_calls == 1
        assert client.created[0]["time_to_live"] == 120.0
        assert client.created[0]["labels"]["ate-env.dev/run-id"] == "fl63-run"
        assert client.created[0]["labels"]["ate-env.dev/owner"] == "fl63-owner"
        fleet.release(h)
    finally:
        fleet.teardown()
        fleet.close()

    # 2. setup() issues one GetServerInfo RPC.
    client_setup = _FakeTtlClient(environment_store=True)
    fleet_setup = SandboxFleet(
        FleetConfig(
            backend="substrate",
            time_to_live_s=120.0,
            label_environments=True,
            preflight=False,
            max_warmpool_replicas=1,
        ),
        driver=SubstrateBackendDriver(client=client_setup),
    )
    try:
        fleet_setup.setup([Task(id="t1", image=IMG)])
        assert client_setup.server_info_calls == 1
    finally:
        fleet_setup.teardown()
        fleet_setup.close()

    # 3. Lazy first create (preflight/setup skipped) issues one GetServerInfo RPC and reuses it.
    client_lazy = _FakeTtlClient(environment_store=True)
    fleet_lazy = SandboxFleet(
        FleetConfig(
            backend="substrate",
            time_to_live_s=120.0,
            label_environments=True,
            preflight=False,
        ),
        driver=SubstrateBackendDriver(client=client_lazy),
    )
    try:
        h1 = fleet_lazy.acquire(Task(id="t1", image=IMG))
        h2 = fleet_lazy.acquire(Task(id="t2", image=IMG2))
        assert client_lazy.server_info_calls == 1
        fleet_lazy.release(h1)
        fleet_lazy.release(h2)
    finally:
        fleet_lazy.teardown()
        fleet_lazy.close()

    # 4. preflight_report() evaluates both checks from one GetServerInfo RPC across all feature combos.
    combos = [
        (("labels", "time_to_live"), False, "ok", "ok"),
        (("labels",), False, "ok", "failed"),
        (("time_to_live",), False, "failed", "ok"),
        ((), False, "failed", "failed"),
        ((), True, "failed", "failed"),
    ]
    for features, unimpl, exp_labels, exp_ttl in combos:
        c = _FakeTtlClient(
            environment_store=bool(features),
            unimplemented_server_info=unimpl,
            features_override=features,
        )
        drv = SubstrateBackendDriver(client=c)
        f = SandboxFleet(
            FleetConfig(
                backend="substrate",
                time_to_live_s=120.0,
                label_environments=True,
                preflight=False,
            ),
            driver=drv,
        )
        try:
            rep = f.preflight_report()
            assert c.server_info_calls == 1
            lbl_chk = rep.check("labels")
            ttl_chk = rep.check("time_to_live")
            assert lbl_chk is not None and lbl_chk.status == exp_labels
            assert ttl_chk is not None and ttl_chk.status == exp_ttl
            # Read-only: driver state and cached flags remain untouched.
            assert drv.time_to_live_s is None
            assert drv._environment_labels is None
            assert f._ttl_ready is False
            assert f._labels_checked is False
            if exp_labels == "ok" and exp_ttl == "ok":
                assert f.preflight_report(strict=True).ok
                assert c.server_info_calls == 2
            else:
                with pytest.raises(PreflightError) as err:
                    f.preflight_report(strict=True)
                assert c.server_info_calls == 2
                if exp_labels == "failed":
                    assert "labels" in str(err.value)
                if exp_ttl == "failed":
                    assert "time_to_live" in str(err.value)
                # Lazy acquire also fails in one RPC without creating anything.
                before = c.server_info_calls
                with pytest.raises(PreflightError) as acq_err:
                    f.acquire(Task(id="t-fail", image=IMG))
                assert c.server_info_calls == before + 1
                assert c.created == []
                if not unimpl:
                    if exp_labels == "failed":
                        assert "environment labels" in str(acq_err.value)
                    if exp_ttl == "failed":
                        assert "environment TTL" in str(acq_err.value)
        finally:
            f.close()

    # 5. Custom driver whose check_server_features omits a requested key fails only that key in
    # preflight_report() and raises PreflightError in preflight()/acquire(); an empty detail
    # falls back to "<feature> check failed (<status>)".
    class _PartialFeaturesDriver(MockBackendDriver):
        def check_server_features(self, features: Any) -> dict[str, PreflightCheck]:
            return {"labels": PreflightCheck("labels", "ok")}

    partial_fleet = SandboxFleet(
        FleetConfig(
            backend="mock",
            time_to_live_s=120.0,
            label_environments=True,
            preflight=False,
        ),
        driver=_PartialFeaturesDriver(),
    )
    try:
        rep = partial_fleet.preflight_report()
        lbl_chk = rep.check("labels")
        ttl_chk = rep.check("time_to_live")
        assert lbl_chk is not None and lbl_chk.status == "ok"
        assert ttl_chk is not None and ttl_chk.status == "failed"
        assert "omitted 'time_to_live'" in ttl_chk.detail
        with pytest.raises(PreflightError, match="omitted 'time_to_live'"):
            partial_fleet.preflight()
        with pytest.raises(PreflightError, match="omitted 'time_to_live'"):
            partial_fleet.acquire(Task(id="t-partial", image=IMG))
    finally:
        partial_fleet.close()

    class _EmptyDetailFeaturesDriver(MockBackendDriver):
        def check_server_features(self, features: Any) -> dict[str, PreflightCheck]:
            return {
                "labels": PreflightCheck("labels", "failed", ""),
                "time_to_live": PreflightCheck("time_to_live", "ok"),
            }

    empty_detail_fleet = SandboxFleet(
        FleetConfig(
            backend="mock",
            time_to_live_s=120.0,
            label_environments=True,
            preflight=False,
        ),
        driver=_EmptyDetailFeaturesDriver(),
    )
    try:
        with pytest.raises(PreflightError, match=r"labels check failed \(failed\)"):
            empty_detail_fleet.preflight()
    finally:
        empty_detail_fleet.close()

    # 6. Connectivity failure skips both checks with 0 GetServerInfo calls.
    c_conn = _FakeTtlClient(environment_store=True)
    c_conn.preflight_fail = True
    f_conn = SandboxFleet(
        FleetConfig(
            backend="substrate",
            time_to_live_s=120.0,
            label_environments=True,
            preflight=False,
        ),
        driver=SubstrateBackendDriver(client=c_conn),
    )
    try:
        rep_conn = f_conn.preflight_report()
        assert c_conn.server_info_calls == 0
        assert rep_conn.check("labels").status == "skipped"  # type: ignore[union-attr]
        assert rep_conn.check("time_to_live").status == "skipped"  # type: ignore[union-attr]
    finally:
        f_conn.close()


def test_fl39_preflight_report_reports_time_to_live_check() -> None:
    """FL-39: preflight_report reports ok, failed (never skipped) on off or UNIMPLEMENTED."""
    for store_on, unimpl, expected_status in (
        (True, False, "ok"),
        (False, False, "failed"),
        (False, True, "failed"),
    ):
        with _ttl_fleet(
            ttl=120.0, environment_store=store_on, unimplemented_server_info=unimpl
        ) as (fleet, _drv, _client, _clk):
            rep = fleet.preflight_report()
            ttl_checks = [c for c in rep.checks if c.name == "time_to_live"]
            assert len(ttl_checks) == 1
            assert ttl_checks[0].status == expected_status
            if expected_status == "ok":
                assert fleet.preflight_report(strict=True).ok
            else:
                with pytest.raises(PreflightError) as err:
                    fleet.preflight_report(strict=True)
                assert "time_to_live" in str(err.value)


def test_fl39_preflight_report_skips_on_connectivity_failure_without_mutating() -> None:
    """FL-39: skips on connectivity failure; read-only check never calls configure_time_to_live."""
    with _ttl_fleet(ttl=120.0) as (fleet_fail, _drv, client_fail, _clk):
        client_fail.preflight_fail = True
        rep = fleet_fail.preflight_report()
        by_name = {c.name: c for c in rep.checks}
        assert by_name["connectivity"].status == "failed"
        assert by_name["time_to_live"].status == "skipped"
        assert client_fail.server_info_calls == 0

    client_ok = _FakeTtlClient(environment_store=True)
    driver = SubstrateBackendDriver(client=client_ok)
    configured_calls: list[float] = []
    real_configure = driver.configure_time_to_live

    def _spy_configure(val: float) -> None:
        configured_calls.append(val)
        real_configure(val)

    driver.configure_time_to_live = _spy_configure  # type: ignore[method-assign]
    fleet_ok = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0), driver=driver
    )
    try:
        rep = fleet_ok.preflight_report()
        assert any(c.name == "time_to_live" and c.status == "ok" for c in rep.checks)
        assert configured_calls == []
        assert driver.time_to_live_s is None
        assert fleet_ok._ttl_ready is False
    finally:
        fleet_ok.close()


# ---------------------------------------------------------------------------
# FL-40: Custom / duck-typed drivers and driver-level configuration
# ---------------------------------------------------------------------------


class _MinimalDuckDriver:
    backend_name = "mock"

    def preflight(self) -> None:
        pass

    def ensure_template(self, image: str) -> str:
        return f"tmpl-{image}"

    def warm_pool(self, *args: Any, **kwargs: Any) -> None:
        pass

    def unwarm_pool(self, *args: Any, **kwargs: Any) -> None:
        pass

    def acquire(
        self, template_id: str, run_id: str, timeout_s: float = 180.0, rootfs_image: str | None = None
    ) -> RawSandboxInstance:
        return RawSandboxInstance("custom-1", template_id, "localhost", run_id)

    def release(self, instance_id: str, recycle: bool = False) -> None:
        pass

    def reap(self, run_id: str) -> int:
        return 0


class _MinimalCustomDriver(_MinimalDuckDriver, BackendDriver):
    def build_runtime(
        self, instance: RawSandboxInstance, data_plane: str = "ate_env"
    ) -> tuple[Any, None]:
        return MockRuntimeHook(), None


def _assert_driver_without_ttl_support(driver_factory: Any) -> None:
    f_unset = SandboxFleet(FleetConfig(backend="mock"), driver=driver_factory())
    f_unset.preflight()
    f_unset.release(f_unset.acquire(Task(id="t1", image=IMG)))
    f_unset.teardown()

    f_set = SandboxFleet(FleetConfig(backend="mock", time_to_live_s=120.0), driver=driver_factory())
    for fn in (
        f_set.preflight,
        lambda: f_set.acquire(Task(id="t1", image=IMG)),
        lambda: f_set.warm_image(IMG, replicas=1),
    ):
        with pytest.raises(PreflightError):
            fn()
    rep = f_set.preflight_report()
    assert any(c.name == "time_to_live" and c.status == "failed" for c in rep.checks)


def test_fl40_custom_backend_driver_works_without_ttl_and_fails_with_ttl() -> None:
    """FL-40: BackendDriver subclass without TTL methods works unset, raises PreflightError when set."""
    d = _MinimalCustomDriver()
    with pytest.raises(NotImplementedError):
        d.check_time_to_live()
    with pytest.raises(NotImplementedError):
        d.configure_time_to_live(120.0)
    _assert_driver_without_ttl_support(_MinimalCustomDriver)


def test_fl40_duck_typed_driver_without_methods_fails_with_preflight_error() -> None:
    """FL-40: duck-typed driver without TTL methods works unset and raises PreflightError when set."""
    _assert_driver_without_ttl_support(_MinimalDuckDriver)


def test_fl40_driver_validates_and_configure_overrides_init() -> None:
    """FL-40: driver validates TTL in init/configure; direct driver TTL keeps value and lazy-checks."""
    for bad in (True, float("nan"), 89.9):
        with pytest.raises(ValidationError):
            SubstrateBackendDriver(client=_FakeTtlClient(), time_to_live_s=bad)  # type: ignore[arg-type]
        with pytest.raises(ValidationError):
            MockBackendDriver(time_to_live_s=bad)  # type: ignore[arg-type]

    for drv in (
        SubstrateBackendDriver(client=_FakeTtlClient(), time_to_live_s=120.0),
        MockBackendDriver(time_to_live_s=120.0),
    ):
        assert drv.time_to_live_s == 120.0
        for bad in (None, 89.9, True):
            with pytest.raises(ValidationError):
                drv.configure_time_to_live(bad)  # type: ignore[arg-type]
        drv.configure_time_to_live(180.0)
        assert drv.time_to_live_s == 180.0
        if hasattr(drv, "close"):
            drv.close()

    # Driver-init time_to_live_s=120.0 kept when FleetConfig.time_to_live_s is None.
    with _ttl_fleet(ttl=None, driver_ttl=120.0) as (fleet, drv2, client, _clk):
        h = fleet.acquire(Task(id="t1", image=IMG))
        assert drv2.time_to_live_s == 120.0
        assert client.server_info_calls == 1
        assert client.created[0]["time_to_live"] == 120.0
        fleet.release(h)

    # Direct-TTL driver fails lazily with PreflightError when store is off (cold and warm).
    for op in (
        lambda f: f.acquire(Task(id="t1", image=IMG)),
        lambda f: f.warm_image(IMG, replicas=1),
    ):
        with _ttl_fleet(ttl=None, driver_ttl=120.0, environment_store=False) as (
            fleet_off,
            _drv_off,
            client_off,
            _clk,
        ):
            with pytest.raises(PreflightError) as err:
                op(fleet_off)
            assert "--environment-store=configmaps" in str(err.value)
            assert client_off.server_info_calls == 1
            assert client_off.created == []

    # Direct-TTL driver also lazy-checks and sends TTL on warm_image when store is on.
    with _ttl_fleet(ttl=None, driver_ttl=120.0) as (fleet_warm, drv_warm, client_warm, _clk):
        fleet_warm.warm_image(IMG, replicas=1)
        assert drv_warm.time_to_live_s == 120.0
        assert client_warm.server_info_calls == 1
        assert client_warm.created[0]["time_to_live"] == 120.0

    # _accepts_kwarg ignores positional-only and var-positional parameters unless **kwargs exists.
    def _pos_only(timeout_s: float, /) -> None:
        pass

    def _pos_only_with_kwargs(timeout_s: float, /, **kwargs: Any) -> None:
        pass

    def _var_pos(*timeout_s: Any) -> None:
        pass

    def _kw_only(*, timeout_s: float | None = None) -> None:
        pass

    def _pos_or_kw(timeout_s: float | None = None) -> None:
        pass

    assert _accepts_kwarg(_pos_only, "timeout_s") is False
    assert _accepts_kwarg(_var_pos, "timeout_s") is False
    assert _accepts_kwarg(_pos_only_with_kwargs, "timeout_s") is True
    assert _accepts_kwarg(_kw_only, "timeout_s") is True
    assert _accepts_kwarg(_pos_or_kw, "timeout_s") is True

    # MockBackendDriver.configure_time_to_live rejects enabling or changing TTL when live or
    # warm-pooled environments exist, allows idempotent re-configuration, and succeeds once empty.
    mock_drv = MockBackendDriver()
    inst_m = mock_drv.acquire("default-template", "run-1")
    with pytest.raises(PreflightError, match="without a TTL"):
        mock_drv.configure_time_to_live(120.0)
    mock_drv.release(inst_m.instance_id, recycle=False)
    mock_drv.warm_pool("default-template", 1)
    with pytest.raises(PreflightError, match="without a TTL"):
        mock_drv.configure_time_to_live(120.0)
    mock_drv.unwarm_pool("default-template")
    mock_drv.configure_time_to_live(120.0)
    inst_m2 = mock_drv.acquire("default-template", "run-2")
    mock_drv.configure_time_to_live(120.0)  # idempotent same TTL succeeds
    with pytest.raises(PreflightError, match="Cannot change time_to_live_s"):
        mock_drv.configure_time_to_live(180.0)
    mock_drv.release(inst_m2.instance_id, recycle=False)
    mock_drv.configure_time_to_live(180.0)
    assert mock_drv.time_to_live_s == 180.0

    # FleetConfig.time_to_live_s overrides driver-init time_to_live_s.
    with _ttl_fleet(ttl=180.0, driver_ttl=120.0) as (fleet3, drv3, client3, _clk):
        fleet3.preflight()
        h3 = fleet3.acquire(Task(id="t1", image=IMG))
        assert drv3.time_to_live_s == 180.0
        assert client3.created[0]["time_to_live"] == 180.0
        fleet3.release(h3)


# ---------------------------------------------------------------------------
# FL-41: Active, pooled, suspending, and recycled environment renewals
# ---------------------------------------------------------------------------


async def test_fl41_renews_active_environment() -> None:
    """FL-41: active environment is renewed at initial stagger and then steady T/3."""
    async with _ttl_driver() as (driver, client, clock):
        inst = await driver.acquire_async("default-template", "run-1")
        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) == 1)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) == 2)
        assert [c[0] for c in client.ttl_calls] == [inst.instance_id, inst.instance_id]
        assert all(c[1] == 90.0 for c in client.ttl_calls)
        await driver.release_async(inst.instance_id)


async def test_fl41_configure_time_to_live_rejects_existing_untracked_actors() -> None:
    """FL-41: configure_time_to_live fails fast if driver already owns non-TTL warm or held actors."""
    async with _ttl_driver(ttl=None) as (driver, _client, _clock):
        inst = await driver.acquire_async("default-template", "run-1")
        with pytest.raises(PreflightError, match="already owns environments"):
            driver.configure_time_to_live(90.0)
        await driver.release_async(inst.instance_id, recycle=False)

        await driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
        with pytest.raises(PreflightError, match="already owns environments"):
            driver.configure_time_to_live(90.0)

        await driver.reap_async("run-1")
        driver.configure_time_to_live(90.0)
        assert driver.time_to_live_s == 90.0


async def test_fl41_configure_time_to_live_rejects_inflight_release_suspend_and_delete() -> None:
    """FL-41: configure_time_to_live rejects calls while _release_internal holds a popped actor."""
    # Part A: non-TTL actor paused inside recycle suspend().
    async with _ttl_driver(ttl=None) as (driver, client, _clock):
        inst = await driver.acquire_async("default-template", "run-1")
        client.suspend_entered = asyncio.Event()
        client.suspend_gate = asyncio.Event()
        rel_task = asyncio.create_task(driver.release_async(inst.instance_id, recycle=True))
        try:
            await asyncio.wait_for(client.suspend_entered.wait(), timeout=2.0)
            assert inst.instance_id not in driver._owned_actors
            with pytest.raises(PreflightError, match="already owns environments"):
                driver.configure_time_to_live(90.0)
        finally:
            client.suspend_gate.set()
            await rel_task
        # Actor is now in the warm pool; configure_time_to_live must still reject.
        with pytest.raises(PreflightError, match="already owns environments"):
            driver.configure_time_to_live(90.0)

    # Part B: non-TTL actor paused inside a failing delete().
    async with _ttl_driver(ttl=None) as (driver, client, _clock):
        inst = await driver.acquire_async("default-template", "run-1")
        client.delete_fail_ids.add(inst.instance_id)
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        del_task = asyncio.create_task(driver.release_async(inst.instance_id, recycle=False))
        try:
            await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
            assert inst.instance_id not in driver._owned_actors
            with pytest.raises(PreflightError, match="already owns environments"):
                driver.configure_time_to_live(90.0)
        finally:
            client.delete_gate.set()
            await del_task
        # Delete failed, so actor returned to _owned_actors; still rejected until deleted.
        with pytest.raises(PreflightError, match="already owns environments"):
            driver.configure_time_to_live(90.0)
        client.delete_fail_ids.clear()
        client.delete_entered = None
        client.delete_gate = None
        await driver.release_async(inst.instance_id, recycle=False)
        driver.configure_time_to_live(90.0)
        assert driver.time_to_live_s == 90.0


def test_fl41_shared_driver_conflicting_ttl_fails_and_matching_ttl_succeeds() -> None:
    """FL-41: shared driver with live actors rejects a different TTL and allows matching TTL."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(SubstrateBackendDriver(client=client, clock=clock.now))
    fleet1 = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    fleet_diff = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False), driver=driver
    )
    fleet_same = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    try:
        h1 = fleet1.acquire(Task(id="t1", image=IMG))
        with pytest.raises(PreflightError, match="Cannot change time_to_live"):
            fleet_diff.preflight()
        with pytest.raises(PreflightError, match="Cannot change time_to_live"):
            fleet_diff.acquire(Task(id="t-diff", image=IMG))

        fleet_same.preflight()
        h2 = fleet_same.acquire(Task(id="t-same", image=IMG))
        assert h2.sandbox_id in driver._ttl._entries
        fleet1.release(h1)
        fleet_same.release(h2)
    finally:
        fleet_same.teardown()
        fleet1.teardown()
        driver.close()


async def test_fl41_shared_driver_rejects_inflight_create_and_post_preflight_conflict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-41: configure_time_to_live fails while non-TTL create is in flight, and after post-preflight drift."""
    # Part A: non-TTL cold create in flight blocks configure_time_to_live.
    async with _ttl_driver(ttl=None) as (driver, client, _clock):
        create_entered = asyncio.Event()
        create_release = asyncio.Event()
        orig_create = client.create

        async def _gated_create(*args: Any, **kwargs: Any) -> Any:
            create_entered.set()
            await create_release.wait()
            return await orig_create(*args, **kwargs)

        monkeypatch.setattr(client, "create", _gated_create)
        acq_task = asyncio.create_task(driver.acquire_async("default-template", "run-1"))
        try:
            await asyncio.wait_for(create_entered.wait(), timeout=2.0)
            with pytest.raises(PreflightError, match="already owns environments"):
                driver.configure_time_to_live(90.0)
        finally:
            create_release.set()
            await acq_task

    # Part A2: non-TTL warm create in flight blocks configure_time_to_live.
    async with _ttl_driver(ttl=None) as (driver_w, client_w, _clock_w):
        warm_entered = asyncio.Event()
        warm_release = asyncio.Event()
        orig_create_w = client_w.create

        async def _gated_warm_create(*args: Any, **kwargs: Any) -> Any:
            warm_entered.set()
            await warm_release.wait()
            return await orig_create_w(*args, **kwargs)

        monkeypatch.setattr(client_w, "create", _gated_warm_create)
        warm_task = asyncio.create_task(
            driver_w.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
        )
        try:
            await asyncio.wait_for(warm_entered.wait(), timeout=2.0)
            with pytest.raises(PreflightError, match="already owns environments"):
                driver_w.configure_time_to_live(90.0)
        finally:
            warm_release.set()
            await warm_task

    # Part B: Fleet A preflights (0 live actors), Fleet B switches TTL & acquires, Fleet A acquire fails.
    clock2 = _FakeClock(1000.0)
    client2 = _FakeTtlClient(environment_store=True, clock=clock2)
    driver2 = clock2.attach(SubstrateBackendDriver(client=client2, clock=clock2.now))
    fleet_a = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver2
    )
    fleet_b = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False), driver=driver2
    )
    try:
        await asyncio.to_thread(fleet_a.preflight)
        assert driver2.time_to_live_s == 90.0
        hb = await asyncio.to_thread(fleet_b.acquire, Task(id="tb", image=IMG))
        assert driver2.time_to_live_s == 120.0
        with pytest.raises(PreflightError, match="Cannot change time_to_live"):
            await asyncio.to_thread(fleet_a.acquire, Task(id="ta", image=IMG))
        await asyncio.to_thread(fleet_b.release, hb)
    finally:
        await asyncio.to_thread(fleet_b.teardown)
        await asyncio.to_thread(fleet_a.teardown)
        await driver2.close_async()


@pytest.mark.parametrize("wait_flag", [True, False], ids=["wait", "nowait"])
async def test_fl41_renews_pooled_and_recycled_environments(wait_flag: bool) -> None:
    """FL-41: renews during warm suspend (wait=True & wait=False), idle pool, claim, and recycle."""
    async with _ttl_driver() as (driver, client, clock):
        state_lock_checks: list[tuple[str, bool, bool]] = []
        orig_set_state = driver._ttl.set_state_nowait

        def _spy_set_state(
            actor_id: str, state: Any, *, run_id: str | None = None
        ) -> None:
            in_pool = any(actor_id in ids for ids in driver._warm_paused_pool.values())
            state_lock_checks.append((state, driver._lock.locked(), in_pool))
            orig_set_state(actor_id, state, run_id=run_id)

        driver._ttl.set_state_nowait = _spy_set_state  # type: ignore[method-assign]
        client.suspend_gate = asyncio.Event()
        client.suspend_entered = asyncio.Event()
        warm_task = asyncio.create_task(
            driver.warm_pool_async("default-template", 1, wait=wait_flag, run_id="run-w")
        )
        await asyncio.wait_for(client.suspend_entered.wait(), timeout=2.0)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) >= 1)
        aid = client.ttl_calls[0][0]

        client.suspend_gate.set()
        await warm_task
        await _wait_until(lambda: driver.pool_size("default-template") == 1)

        # Idle in _warm_paused_pool.
        before_idle = len(client.ttl_calls)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) > before_idle)

        # Claimed (state -> held).
        inst = await driver.acquire_async("default-template", "run-1")
        assert inst.instance_id == aid
        assert driver._ttl._entries[aid].state == "held"
        before_held = len(client.ttl_calls)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) > before_held)

        # Recycle suspend() blocked -> still renews DURING recycle suspend().
        client.suspend_gate = asyncio.Event()
        client.suspend_entered = asyncio.Event()
        rec_task = asyncio.create_task(driver.release_async(aid, recycle=True))
        await asyncio.wait_for(client.suspend_entered.wait(), timeout=2.0)
        before_rec = len(client.ttl_calls)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) > before_rec)

        client.suspend_gate.set()
        await rec_task
        assert driver._ttl._entries[aid].state == "pooled"
        assert state_lock_checks == [("held", True, False), ("pooled", True, False)]
        before_repool = len(client.ttl_calls)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) > before_repool)


@pytest.mark.parametrize("two_loops", [False, True], ids=["one_loop", "two_loops"])
async def test_fl41_recycle_after_cancelled_reap_deletes_untracked_actor(two_loops: bool) -> None:
    """FL-41 (#287): a recycle after a reap cancelled in delete() does not pool an unrenewed actor."""
    make_driver = _owned_ttl_driver if two_loops else _ttl_driver
    async with make_driver() as (driver, client, clock):
        inst = await driver.acquire_async("default-template", "run-1")
        aid = inst.instance_id
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        reap_task = asyncio.create_task(driver.reap_async("run-1"))
        await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
        reap_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reap_task
        client.delete_entered = None
        client.delete_gate = None
        assert aid in driver._owned_actors
        await _wait_until(lambda: aid not in driver._ttl._entries)

        await driver.release_async(aid, recycle=True)
        assert driver.pool_size("default-template") == 0
        assert aid not in driver._owned_actors
        assert aid not in client.environments

        run2 = await driver.acquire_async("default-template", "run-2")
        assert run2.instance_id != aid
        await _wait_until(lambda: run2.instance_id in driver._ttl._entries)
        before = len(client.ttl_calls)
        clock.advance(60.0)
        await _wait_until(
            lambda: any(c[0] == run2.instance_id for c in client.ttl_calls[before:])
        )


# ---------------------------------------------------------------------------
# FL-42: Pre-delete removal, failed-delete immediate restore, vanished warm actor
# ---------------------------------------------------------------------------


async def test_fl42_stops_renewing_before_mid_run_delete() -> None:
    """FL-42: id leaves renewal set BEFORE DeleteEnvironment completes across all delete paths."""
    async with _ttl_driver() as (driver, client, _clock):
        # 1. release(recycle=False)
        inst = await driver.acquire_async("default-template", "run-1")
        aid1 = inst.instance_id
        assert aid1 in driver._ttl._entries
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        rel_task = asyncio.create_task(driver.release_async(aid1, recycle=False))
        await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
        assert aid1 not in driver._ttl._entries
        client.delete_gate.set()
        await rel_task

        # 2. unwarm_pool
        await driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
        aid2 = next(iter(driver._ttl._entries))
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        unw_task = asyncio.create_task(driver.unwarm_pool_async("default-template"))
        await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
        assert aid2 not in driver._ttl._entries
        client.delete_gate.set()
        await unw_task

        # 3. resize_pool shrink
        await driver.warm_pool_async("default-template", 2, wait=True, run_id="run-1")
        assert len(driver._ttl._entries) == 2
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        res_task = asyncio.create_task(driver.resize_pool_async("default-template", 1))
        await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
        assert len(driver._ttl._entries) == 1
        client.delete_gate.set()
        await res_task

        # 4. failed warm suspend
        await driver.unwarm_pool_async("default-template")
        original_create = client.create

        async def _create_and_fail_suspend(aid: str, **kw: Any) -> Any:
            client.suspend_fail_ids.add(aid)
            return await original_create(aid, **kw)

        client.create = _create_and_fail_suspend  # type: ignore[method-assign]
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        warm_fail_task = asyncio.create_task(
            driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
        )
        await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
        assert driver._ttl._entries == {}
        client.delete_gate.set()
        await warm_fail_task


async def test_fl42_restores_id_and_renews_immediately_when_mid_run_delete_fails() -> None:
    """FL-42: failed mid-run delete restores id and triggers immediate renewal without waiting T/3."""
    async with _ttl_driver() as (driver, client, _clock):
        # 1. Failed release(recycle=False) -> swallowed, actor kept & immediate renewal fires.
        aid1 = (await driver.acquire_async("default-template", "run-1")).instance_id
        client.delete_fail_ids.add(aid1)
        await driver.release_async(aid1, recycle=False)
        assert aid1 in driver._ttl._entries
        await _wait_until(lambda: any(c[0] == aid1 for c in client.ttl_calls))

        # 2. Failed unwarm_pool.
        client.delete_fail_ids.clear()
        await driver.release_async(aid1, recycle=False)
        client.ttl_calls.clear()
        await driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
        aid2 = next(iter(driver._ttl._entries))
        client.delete_fail_ids.add(aid2)
        await driver.unwarm_pool_async("default-template")
        assert aid2 in driver._ttl._entries
        await _wait_until(lambda: any(c[0] == aid2 for c in client.ttl_calls))


def test_fl42_warm_claim_not_found_removes_id_and_counts_pooled_loss() -> None:
    """FL-42: vanished warm actor dropped on claim counts once in pooled metric and RunReport."""
    with _ttl_fleet() as (fleet, driver, client, clock):
        base_pooled = _prom_sample(
            "ate_env_fleet_ttl_lost_environments_total", backend="substrate", state="pooled"
        )
        # Case A: vanished before renewal loop noticed -> claim detects NotFoundError.
        fleet.warm_image(IMG, replicas=1)
        warm_id = next(iter(driver._ttl._entries))
        client.environments.pop(warm_id)
        with fleet.observer.run("none", backend="substrate") as rep1:
            h1 = fleet.acquire(Task(id="t1", image=IMG))
        assert warm_id not in driver._ttl._entries
        assert h1.sandbox_id != warm_id
        assert rep1.ttl_lost_pooled == 1
        if base_pooled is not None:
            assert (
                _prom_sample(
                    "ate_env_fleet_ttl_lost_environments_total",
                    backend="substrate",
                    state="pooled",
                )
                == base_pooled + 1
            )
        fleet.release(h1)

        # Case B: renewal loop sees NotFoundError first -> warm claim must NOT double-count.
        fleet.warm_image(IMG, replicas=1)
        warm_id2 = next(iter(driver._ttl._entries))
        client.environments.pop(warm_id2)
        with fleet.observer.run("none", backend="substrate") as rep2:
            clock.advance(35.0)
            _wait_until_sync(lambda: warm_id2 not in driver._ttl._entries)
            h2 = fleet.acquire(Task(id="t2", image=IMG))
        assert rep2.ttl_lost_pooled == 1
        if base_pooled is not None:
            assert (
                _prom_sample(
                    "ate_env_fleet_ttl_lost_environments_total",
                    backend="substrate",
                    state="pooled",
                )
                == base_pooled + 2
            )
        fleet.release(h2)


# ---------------------------------------------------------------------------
# FL-43: Staggering, bounded call timeout, concurrency cap, earliest deadline
# ---------------------------------------------------------------------------


async def test_fl43_renewals_are_staggered_per_environment() -> None:
    """FL-43: initial renewals stagger across [T/6, T/3) and steady state runs at T/3."""
    async with _ttl_driver(seed=42) as (driver, client, clock):
        ids = [(await driver.acquire_async("default-template", "run-1")).instance_id for _ in range(10)]
        first_dues = [driver._ttl._entries[aid].next_due_at for aid in ids]
        assert all(1015.0 <= due < 1030.0 for due in first_dues)
        assert len({round(d, 4) for d in first_dues}) > 1

        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) == 10)
        for aid in ids:
            entry = driver._ttl._entries[aid]
            assert entry.next_due_at == pytest.approx(entry.last_renewed_at + 30.0)


async def test_fl43_slow_retried_create_anchors_ttl_to_create_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-43: slow/retried create anchors last_renewed_at to pre-create timestamp."""
    async with _ttl_driver() as (driver, client, clock):
        attempts = 0
        orig_create = client.create

        async def slow_retried_create(*args: Any, **kwargs: Any) -> Any:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                clock.advance(10.0)
                await orig_create(*args, **kwargs)
                raise RuntimeError("transient connection reset after server created actor")
            clock.advance(10.0)
            raise RuntimeError("AlreadyExists: environment already exists")

        monkeypatch.setattr(client, "create", slow_retried_create)
        inst = await driver.acquire_async("default-template", "run-1")
        entry = driver._ttl._entries[inst.instance_id]
        assert entry.last_renewed_at == pytest.approx(1000.0)
        assert entry.next_due_at >= 1020.0
        clock.advance(10.0)
        await _wait_until(lambda: len(client.ttl_calls) == 1)


async def test_fl43_renewal_call_uses_bounded_wait_for_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-43: renewal wraps Client.set_time_to_live in asyncio.wait_for with timeout=10s."""
    assert RENEWAL_CALL_TIMEOUT_S == 10.0
    assert RENEWAL_CALL_TIMEOUT_S < MIN_TIME_TO_LIVE_S / 3.0
    assert "timeout" not in inspect.signature(Client.set_time_to_live).parameters

    seen_timeouts: list[float | None] = []
    real_wait_for = asyncio.wait_for

    async def _spy_wait_for(aw: Any, timeout: float | None = None) -> Any:
        seen_timeouts.append(timeout)
        return await real_wait_for(aw, timeout=timeout)

    async with _ttl_driver() as (driver, client, clock):
        inst = await driver.acquire_async("default-template", "run-1")
        monkeypatch.setattr(_ttl_mod, "_wait_for", _spy_wait_for)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) == 1)
        assert any(t == 10.0 for t in seen_timeouts)

        monkeypatch.setattr(_ttl_mod, "RENEWAL_CALL_TIMEOUT_S", 0.02)
        client.ttl_hang_ids.add(inst.instance_id)
        clock.advance(30.0)
        await _wait_until(lambda: driver._ttl._entries[inst.instance_id].consecutive_failures >= 1)
        client.ttl_hang_ids.clear()
        clock.advance(1.5)
        await _wait_until(lambda: len(client.ttl_calls) == 2)


async def test_fl43_inflight_renewals_are_capped() -> None:
    """FL-43: default concurrency cap of 16 bounds concurrent SetEnvironmentTimeToLive RPCs."""
    async with _ttl_driver() as (driver, client, clock):
        client.ttl_gate = asyncio.Event()
        for _ in range(24):
            await driver.acquire_async("default-template", "run-1")
        clock.advance(30.0)
        await _wait_until(lambda: client.active_ttl_calls == 16)
        await asyncio.sleep(0.02)
        assert client.max_active_ttl_calls == 16
        client.ttl_gate.set()
        await _wait_until(lambda: len(client.ttl_calls) == 24)
        assert client.max_active_ttl_calls == 16


@pytest.mark.parametrize("bad", [0, -1, True, 1.5, "4"])
def test_fl43_renewal_concurrency_validation(bad: Any) -> None:
    """FL-43: renewal_concurrency rejects non-positive, bool, and non-int values."""
    with pytest.raises(ValueError, match="renewal_concurrency"):
        SubstrateBackendDriver(client=_FakeTtlClient(), renewal_concurrency=bad)


async def test_fl43_custom_renewal_concurrency_bounds_inflight() -> None:
    """FL-43: custom renewal_concurrency=4 caps concurrent SetEnvironmentTimeToLive RPCs at 4."""
    async with _ttl_driver(renewal_concurrency=4) as (driver, client, clock):
        client.ttl_gate = asyncio.Event()
        for _ in range(10):
            await driver.acquire_async("default-template", "run-1")
        clock.advance(30.0)
        await _wait_until(lambda: client.active_ttl_calls == 4)
        await asyncio.sleep(0.02)
        assert client.max_active_ttl_calls == 4
        client.ttl_gate.set()
        await _wait_until(lambda: len(client.ttl_calls) == 10)
        assert client.max_active_ttl_calls == 4


async def test_fl43_late_renewals_order_by_earliest_deadline() -> None:
    """FL-43: capped dispatch prioritizes overdue entries by earliest expiration deadline."""
    async with _ttl_driver(renewal_concurrency=1) as (driver, client, clock):
        e_ok = await driver.acquire_async("default-template", "run-1")
        e_mid = await driver.acquire_async("default-template", "run-1")
        e_late = await driver.acquire_async("default-template", "run-1")

        entries = driver._ttl._entries
        for inst, last_at in ((e_ok, 960.0), (e_mid, 940.0), (e_late, 920.0)):
            entries[inst.instance_id].last_renewed_at = last_at
            entries[inst.instance_id].next_due_at = 990.0
        driver._ttl._rebuild_heaps_on_loop()

        clock.advance(30.0)
        await _wait_until(lambda: len(client.ttl_calls) == 3)
        assert [c[0] for c in client.ttl_calls] == [
            e_late.instance_id,
            e_mid.instance_id,
            e_ok.instance_id,
        ]


# ---------------------------------------------------------------------------
# FL-44: Backoff, log rate-limiting, recovery log, and late renewal accounting
# ---------------------------------------------------------------------------


async def test_fl44_failed_renewal_retries_with_jittered_backoff_until_success() -> None:
    """FL-44: failed renewals retry with jittered exponential backoff capped at 5s."""
    assert RENEWAL_MAX_BACKOFF_S == 5.0
    async with _ttl_driver(seed=7) as (driver, client, clock):
        aid = (await driver.acquire_async("default-template", "run-1")).instance_id
        client.ttl_fail_queue[aid] = [RuntimeError(f"err-{i}") for i in range(5)]

        expected_bounds = [(0.5, 1.0), (1.0, 2.0), (2.0, 4.0), (2.5, 5.0), (2.5, 5.0)]
        clock.advance(30.0)
        for attempt, (lo, hi) in enumerate(expected_bounds, start=1):
            await _wait_until(lambda a=attempt: driver._ttl._entries[aid].consecutive_failures == a)
            entry = driver._ttl._entries[aid]
            assert lo <= entry.next_due_at - clock.now() <= hi
            clock.set(entry.next_due_at)

        await _wait_until(lambda: len(client.ttl_calls) == 1)
        assert driver._ttl._entries[aid].consecutive_failures == 0


async def test_fl44_repeated_renewal_failures_rate_limit_logs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-44: first warning immediate, per-env debug, summary once per T/3, info recovery."""
    caplog.set_level(logging.DEBUG, logger="ate_env_rl.backend.substrate.ttl")
    async with _ttl_driver(ttl=180.0) as (driver, client, clock):
        e1 = (await driver.acquire_async("default-template", "run-1")).instance_id
        e2 = (await driver.acquire_async("default-template", "run-1")).instance_id
        err = RuntimeError("apiserver busy")
        client.ttl_always_fail[e1] = err
        client.ttl_always_fail[e2] = err

        def _warn_msgs() -> list[str]:
            return [
                r.message
                for r in caplog.records
                if r.levelno == logging.WARNING and "apiserver busy" in r.message
            ]

        clock.advance(60.0)
        await _wait_until(lambda: len(_warn_msgs()) == 1 and client.ttl_attempt_count >= 2)
        for _ in range(3):
            before = client.ttl_attempt_count
            clock.advance(5.0)
            await _wait_until(lambda b=before: client.ttl_attempt_count >= b + 1)
        assert len(_warn_msgs()) == 1
        assert len([r for r in caplog.records if r.levelno == logging.DEBUG]) >= 2

        attempts_before_summary = client.ttl_attempt_count
        clock.advance(45.0)
        await _wait_until(
            lambda: len(_warn_msgs()) == 2 and client.ttl_attempt_count >= attempts_before_summary + 1
        )
        summary_msg = _warn_msgs()[-1]
        assert "2 environment(s)" in summary_msg
        assert "failed attempts" in summary_msg
        assert "RuntimeError: apiserver busy" in summary_msg

        before_suppressed = client.ttl_attempt_count
        clock.advance(5.0)
        await _wait_until(lambda: client.ttl_attempt_count >= before_suppressed + 1)
        assert len(_warn_msgs()) == 2

        client.ttl_always_fail.clear()
        clock.advance(6.0)
        await _wait_until(lambda: len(client.ttl_calls) == 2)
        assert (
            len(
                [
                    r
                    for r in caplog.records
                    if r.levelno == logging.INFO and "recovered" in r.message.lower()
                ]
            )
            == 1
        )


def test_fl44_late_renewal_warns_and_counts(caplog: pytest.LogCaptureFixture) -> None:
    """FL-44: renewal > 2T/3 logs WARNING, increments Prometheus counter and RunReport."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    with _ttl_fleet() as (fleet, _drv, client, clock):
        base_late = _prom_sample("ate_env_fleet_ttl_late_renewals_total", backend="substrate")
        with fleet.observer.run("none", backend="substrate") as report:
            h = fleet.acquire(Task(id="t1", image=IMG))
            clock.advance(65.0)
            _wait_until_sync(lambda: len(client.ttl_calls) == 1)
            fleet.release(h)
        assert any("2T/3" in r.message for r in caplog.records if r.levelno == logging.WARNING)
        if base_late is not None:
            assert (
                _prom_sample("ate_env_fleet_ttl_late_renewals_total", backend="substrate")
                == base_late + 1
            )
        assert report.ttl_late_renewals == 1
        assert report.to_dict()["ttl"]["late_renewals"] == 1
        assert "ttl:" in report.summary()


# ---------------------------------------------------------------------------
# FL-45: NotFound handling and silent removal races
# ---------------------------------------------------------------------------


def test_fl45_not_found_stops_renewing_warns_with_state_and_counts(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-45: NotFound removes id, logs distinct held/pooled warnings, increments counters and report."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    with _ttl_fleet() as (fleet, driver, client, clock):
        base_held = _prom_sample(
            "ate_env_fleet_ttl_lost_environments_total", backend="substrate", state="held"
        )
        base_pooled = _prom_sample(
            "ate_env_fleet_ttl_lost_environments_total", backend="substrate", state="pooled"
        )
        with fleet.observer.run("none", backend="substrate") as report:
            fleet.warm_image(IMG, replicas=1)
            pooled_id = next(iter(driver._ttl._entries))
            held_id = fleet.acquire(Task(id="held", image=IMG2)).sandbox_id

            client.environments.pop(pooled_id)
            client.environments.pop(held_id)
            clock.advance(35.0)
            _wait_until_sync(lambda: driver._ttl._entries == {})

            before_calls = len(client.ttl_calls)
            clock.advance(100.0)
            time.sleep(0.02)
            assert len(client.ttl_calls) == before_calls

        msgs = [r.message for r in caplog.records if r.levelno == logging.WARNING]
        assert any("active rollout" in m and held_id in m for m in msgs)
        assert any("warm-pool" in m.lower() and pooled_id in m for m in msgs)
        if base_held is not None:
            assert (
                _prom_sample(
                    "ate_env_fleet_ttl_lost_environments_total", backend="substrate", state="held"
                )
                == base_held + 1
            )
        if base_pooled is not None:
            assert (
                _prom_sample(
                    "ate_env_fleet_ttl_lost_environments_total",
                    backend="substrate",
                    state="pooled",
                )
                == base_pooled + 1
            )
        assert report.ttl_lost_held == 1
        assert report.ttl_lost_pooled == 1
        assert report.to_dict()["ttl"] == {"late_renewals": 0, "lost_held": 1, "lost_pooled": 1}


async def test_fl45_not_found_for_removed_id_is_silent(caplog: pytest.LogCaptureFixture) -> None:
    """FL-45: in-flight renewal returning NotFound after delete/teardown logs nothing and counts 0."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    reg = None
    try:
        from prometheus_client import CollectorRegistry

        reg = CollectorRegistry()
    except ImportError:
        pass
    obs = Observer(ObservabilityConfig(enable_metrics=(reg is not None)), registry=reg)
    async with _ttl_driver() as (driver, client, clock):
        client.ttl_gate = asyncio.Event()
        client.ttl_started = asyncio.Event()
        driver.observer = obs
        with obs.run("none", backend="substrate") as report:
            aid = (await driver.acquire_async("default-template", "run-1")).instance_id
            clock.advance(30.0)
            await asyncio.wait_for(client.ttl_started.wait(), timeout=2.0)
            await driver.release_async(aid, recycle=False)
            client.ttl_gate.set()
            await asyncio.sleep(0.02)

        assert [r for r in caplog.records if r.levelno == logging.WARNING] == []
        assert report.ttl_lost_held == 0
        assert report.ttl_lost_pooled == 0
        if reg is not None:
            for st in ("held", "pooled"):
                assert (
                    reg.get_sample_value(
                        "ate_env_fleet_ttl_lost_environments_total",
                        {"backend": "substrate", "state": st},
                    )
                    or 0.0
                ) == 0.0


# ---------------------------------------------------------------------------
# FL-46: Exception isolation and done-callback automatic restart
# ---------------------------------------------------------------------------


async def test_fl46_renewal_exception_does_not_stop_other_ids() -> None:
    """FL-46: unexpected exception on one id leaves other ids renewing."""
    async with _ttl_driver() as (driver, client, clock):
        bad = (await driver.acquire_async("default-template", "run-1")).instance_id
        good = (await driver.acquire_async("default-template", "run-1")).instance_id
        client.ttl_always_fail[bad] = RuntimeError("unexpected boom")

        clock.advance(30.0)
        await _wait_until(lambda: any(c[0] == good for c in client.ttl_calls))
        clock.advance(30.0)
        await _wait_until(lambda: sum(1 for c in client.ttl_calls if c[0] == good) >= 2)


async def test_fl46_done_callback_logs_error_and_restarts_immediately(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-46: unexpected task cancellation or failure logs ERROR and restarts renewal task."""
    caplog.set_level(logging.ERROR, logger="ate_env_rl.backend.substrate.ttl")
    async with _ttl_driver() as (driver, client, clock):
        aid = (await driver.acquire_async("default-template", "run-1")).instance_id
        first_task = driver._ttl._task
        assert first_task is not None

        first_task.cancel()
        await _wait_until(
            lambda: driver._ttl._task is not None and driver._ttl._task is not first_task
        )
        second_task = driver._ttl._task
        assert any(r.levelno == logging.ERROR for r in caplog.records)

        caplog.clear()
        orig_clock = driver._ttl._clock
        boom = {"raised": False}

        def _flaky_clock() -> float:
            if not boom["raised"]:
                boom["raised"] = True
                raise RuntimeError("loop crash")
            return orig_clock()

        driver._ttl._clock = _flaky_clock
        assert driver._ttl._wake is not None
        driver._ttl._wake.set()
        await _wait_until(
            lambda: driver._ttl._task is not None and driver._ttl._task is not second_task
        )
        assert any(r.levelno == logging.ERROR for r in caplog.records)

        clock.advance(30.0)
        await _wait_until(lambda: any(c[0] == aid for c in client.ttl_calls))


# ---------------------------------------------------------------------------
# FL-47: Capacity warning on setup() and run()
# ---------------------------------------------------------------------------


def _ttl_warns(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.levelno == logging.WARNING and "writes/s" in r.message]


def test_fl47_setup_warns_when_planned_renewal_rate_exceeds_threshold(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-47: setup logs one WARNING when 3*N/T > 25, mentioning single default ate-env-api replica."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.fleet")

    cases = [
        # (max_concurrent, max_warmpool_replicas, warm_per_task, num_tasks, expected_warns)
        (1000, 0, False, 1, 1),
        (10, 2, False, 1, 0),
        (500, 500, True, 500, 0),  # anti-double-count: max(500, 500) -> 16.7/s
        (10, 800, True, 800, 1),
    ]
    for max_c, max_w, per_task, n_tasks, expected in cases:
        fleet = SandboxFleet(
            FleetConfig(
                backend="mock",
                time_to_live_s=90.0,
                max_concurrent=max_c,
                max_warmpool_replicas=max_w,
                warm_per_task=per_task,
            )
        )
        try:
            caplog.clear()
            fleet.setup([Task(id=f"t-{i}", image="repo-img") for i in range(n_tasks)])
            warns = _ttl_warns(caplog)
            assert len(warns) == expected
            if expected:
                assert "ate-env-api" in warns[0].message
                assert "50 QPS" in warns[0].message
        finally:
            fleet.teardown()
            fleet.close()


@pytest.mark.parametrize(
    "strat,max_c,warm_r,run_c,expected",
    [
        ("sliding", 1000, 0, 800, 1),
        ("pipelined", 1000, 0, 800, 1),
        ("none", 1000, 0, 800, 1),
        ("naive", 1000, 0, 800, 1),
        ("none", 500, 500, 500, 0),
        ("none", 10, 800, 10, 1),
        ("naive", 10, 0, 800, 1),
    ],
    ids=[
        "sliding-high",
        "pipelined-high",
        "none-high",
        "naive-high",
        "none-no-double-count",
        "none-warm-high",
        "naive-conc-above-setup",
    ],
)
def test_fl47_run_warns_when_planned_renewal_rate_exceeds_threshold(
    caplog: pytest.LogCaptureFixture,
    strat: str,
    max_c: int,
    warm_r: int,
    run_c: int,
    expected: int,
) -> None:
    """FL-47: sliding, pipelined, none, and naive strategies each warn once (no double count)."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.fleet")
    fleet = SandboxFleet(
        FleetConfig(
            backend="mock",
            strategy=strat,
            time_to_live_s=90.0,
            max_concurrent=max_c,
            max_warmpool_replicas=0,
        )
    )
    try:
        if warm_r:
            fleet.warm_image("repo-img", replicas=warm_r)
        fleet.load_tasks([Task(id="t1", image="repo-img")])
        caplog.clear()
        fleet.run(lambda _t, _h: "ok", concurrency=run_c)
        assert len(_ttl_warns(caplog)) == expected, strat
    finally:
        fleet.teardown()
        fleet.close()


def test_fl47_strategies_tolerate_duck_typed_fleet_without_ttl_warn() -> None:
    """FL-47: strategies guard _warn_ttl_capacity_for_plan via getattr for duck-typed fleets."""

    class _DuckFleet:
        def __init__(self) -> None:
            self.config = FleetConfig(backend="mock", batch_size=2)
            self.tasks = [Task(id="t1", image=IMG)]
            self.run_id = "duck-run"

        def preflight(self) -> None:
            pass

        def setup(self) -> None:
            pass

        def plan(self) -> FleetPlan:
            return FleetPlan([], default_egress_policy=None)

        def warm_images(self, images: list[str], **kwargs: Any) -> None:
            pass

        def unwarm_image(self, image: str, **kwargs: Any) -> None:
            pass

        def acquire(self, task: Task) -> Any:
            return task.id

        def release(self, handle: Any) -> None:
            pass

        def teardown(self) -> None:
            pass

    for strat_fn in (run_naive, run_sliding, run_pipelined):
        duck = _DuckFleet()
        res = strat_fn(duck, lambda _t, h: f"done:{h}", concurrency=1)
        assert res == ["done:t1"]


# ---------------------------------------------------------------------------
# FL-48: Teardown/close lifecycle, shared driver, signal hooks, and reuse
# ---------------------------------------------------------------------------


def test_fl48_teardown_and_close_cancel_renewal_and_stop_thread() -> None:
    """FL-48: dedicated renewal thread starts on create, teardown cancels task, close stops thread/client."""
    with _GrpcServerThread(environment_store=True) as srv:
        fleet = SandboxFleet(
            FleetConfig(
                backend="substrate", endpoint=srv.endpoint, time_to_live_s=90.0, preflight=False
            )
        )
        try:
            assert _ttl_thread_names() == []
            fleet.acquire(Task(id="t1", image=IMG))
            assert len(_ttl_thread_names()) == 1
            assert fleet.backend._ttl._task is not None
            _wait_until_sync(lambda: fleet.backend._ttl._client is not None)

            fleet.teardown()
            assert fleet.backend._ttl._entries == {}
            assert fleet.backend._ttl._task is None

            fleet.close()
            assert _ttl_thread_names() == []
            assert fleet.backend._ttl._runner is None
            assert fleet.backend._ttl._client is None
        finally:
            fleet.close()


def test_fl48_failed_teardown_deletes_are_not_renewed() -> None:
    """FL-48: environments whose teardown delete failed are never renewed afterwards."""
    with _ttl_fleet() as (fleet, driver, client, clock):
        h = fleet.acquire(Task(id="t1", image=IMG))
        client.delete_fail_ids.add(h.sandbox_id)
        with pytest.raises(InfrastructureError):
            fleet.teardown()
        assert driver._ttl._entries == {}
        assert driver._ttl._task is None
        before = len(client.ttl_calls)
        clock.advance(120.0)
        time.sleep(0.02)
        assert len(client.ttl_calls) == before


def test_fl48_teardown_keeps_renewal_running_for_other_run_ids(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-48: run A teardown removes run A + pooled run B ids silently while keeping run B active."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    fleet_a = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    fleet_b = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    try:
        ha = fleet_a.acquire(Task(id="a1", image=IMG))
        fleet_b.warm_image(IMG2, replicas=1)
        hb = fleet_b.acquire(Task(id="b1", image=IMG))
        assert len(driver._ttl._entries) == 3

        fleet_a.teardown()
        assert list(driver._ttl._entries) == [hb.sandbox_id]
        assert driver._ttl._task is not None
        assert [r for r in caplog.records if r.name == "ate_env_rl.backend.substrate.ttl"] == []

        client.ttl_calls.clear()
        clock.advance(30.0)
        _wait_until_sync(lambda: len(client.ttl_calls) == 1)
        assert [c[0] for c in client.ttl_calls] == [hb.sandbox_id]
        assert ha.sandbox_id not in client.environments

        fleet_b.teardown()
        assert driver._ttl._entries == {}
        assert driver._ttl._task is None
    finally:
        driver.close()


def test_fl48_caller_loop_runner_and_signal_handler_cancel() -> None:
    """FL-48: caller loop_runner stays open after teardown; SIGTERM while holding fleet._lock does not deadlock."""
    runner = LoopRunner("caller-loop")
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client,
            loop_runner=runner,
            clock=clock.now,
            rng=random.Random(0),
            time_to_live_s=90.0,
        )
    )
    fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver
    )
    try:
        fleet.acquire(Task(id="t1", image=IMG))
        assert driver._ttl._task is not None
        fleet.teardown()
        assert driver._ttl._task is None
        assert runner.run(asyncio.sleep(0, result="alive")) == "alive"
    finally:
        fleet.close()
        assert runner.run(asyncio.sleep(0, result="still-alive")) == "still-alive"
        runner.stop()

    script = textwrap.dedent("""
        import logging, os, signal, time
        from ate_env_rl import FleetConfig, SandboxFleet, Task
        from tests.test_fleet_time_to_live import _GrpcServerThread, IMG

        err_records = []

        class _ErrHandler(logging.Handler):
            def emit(self, record):
                if record.levelno >= logging.ERROR:
                    err_records.append(record.getMessage())

        logging.getLogger("ate_env_rl").addHandler(_ErrHandler())
        prior_calls = []
        signal.signal(signal.SIGTERM, lambda signum, _f: prior_calls.append(signum))
        with _GrpcServerThread(environment_store=True) as srv:
            fleet = SandboxFleet(
                FleetConfig(
                    backend="substrate",
                    endpoint=srv.endpoint,
                    time_to_live_s=90.0,
                    exit_hooks=True,
                    preflight=False,
                )
            )
            h = fleet.acquire(Task(id="t1", image=IMG))
            assert ("ate-env", h.sandbox_id) in srv.service.environments
            with fleet._lock:
                os.kill(os.getpid(), signal.SIGTERM)
                for _ in range(50):
                    time.sleep(0.002)
            assert prior_calls == [signal.SIGTERM], prior_calls
            assert srv.service.environments == {}, srv.service.environments
            assert fleet.backend._ttl._task is None
            assert err_records == [], err_records
            fleet.close()
        print("OK", flush=True)
    """)
    client_dir = pathlib.Path(__file__).resolve().parents[1]
    env = os.environ.copy()
    existing_pp = env.get("PYTHONPATH", "")
    parts = [str(client_dir), str(client_dir / "src")]
    if existing_pp:
        parts.append(existing_pp)
    env["PYTHONPATH"] = os.pathsep.join(parts)
    res = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
        cwd=client_dir,
        env=env,
    )
    assert res.returncode == 0, res.stderr
    assert "OK" in res.stdout


async def test_fl48_interleaved_reap_on_other_run_keeps_new_held_create_tracked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-48: reap('run-A') between create() and track_async() on shared driver keeps run-B tracked."""
    async with _ttl_driver() as (driver, client, clock):
        inst_a = await driver.acquire_async("default-template", "run-A")
        assert inst_a.instance_id in driver._ttl._entries

        reap_after_create = asyncio.Event()
        orig_track = driver._ttl.track_async

        async def _track_with_interleaved_reap(*args: Any, **kwargs: Any) -> None:
            if not reap_after_create.is_set():
                reap_after_create.set()
                await driver.reap_async("run-A")
            await orig_track(*args, **kwargs)

        monkeypatch.setattr(driver._ttl, "track_async", _track_with_interleaved_reap)

        try:
            inst_b = await driver.acquire_async("default-template", "run-B")
            assert reap_after_create.is_set()
            assert inst_b.instance_id in driver._ttl._entries
            clock.advance(30.0)
            await _wait_until(lambda: any(c[0] == inst_b.instance_id for c in client.ttl_calls))
        finally:
            await driver.reap_async("run-A")
            await driver.reap_async("run-B")


def test_fl48_reuse_after_teardown_renews_new_creates_only() -> None:
    """FL-48: reusing fleet after teardown restarts renewal lazily for new creates only."""
    with _ttl_fleet() as (fleet, driver, client, clock):
        h1 = fleet.acquire(Task(id="t1", image=IMG))
        fleet.teardown()
        assert driver._ttl._entries == {}
        assert driver._ttl._task is None

        client.ttl_calls.clear()
        h2 = fleet.acquire(Task(id="t2", image=IMG))
        assert list(driver._ttl._entries) == [h2.sandbox_id]
        clock.advance(30.0)
        _wait_until_sync(lambda: len(client.ttl_calls) == 1)
        assert [c[0] for c in client.ttl_calls] == [h2.sandbox_id]
        assert h1.sandbox_id not in {c[0] for c in client.ttl_calls}


async def test_fl48_reap_cancel_during_ttl_removal_observes_warm_remove_and_deletes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-48: cancelling reap during remove_for_teardown_async still deletes to_reap and updates warm_remove."""
    async with _ttl_driver() as (driver, client, _clock):
        obs = Observer(ObservabilityConfig(enable_metrics=False))
        driver.observer = obs
        release = asyncio.Event()
        try:
            with obs.run("none", backend="substrate"):
                inst = await driver.acquire_async("default-template", "run-1")
                await driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
                assert len(client.environments) == 2
                assert obs._warm.get("substrate", 0) == 1

                entered = asyncio.Event()
                orig_remove = driver._ttl.remove_for_teardown_async
                gated_once = False

                async def _gated_remove(*args: Any, **kwargs: Any) -> None:
                    nonlocal gated_once
                    if not gated_once:
                        gated_once = True
                        entered.set()
                        try:
                            await release.wait()
                        except asyncio.CancelledError:
                            await orig_remove(*args, **kwargs)
                            raise
                    await orig_remove(*args, **kwargs)

                monkeypatch.setattr(driver._ttl, "remove_for_teardown_async", _gated_remove)

                reap_task = asyncio.create_task(driver.reap_async("run-1"))
                await asyncio.wait_for(entered.wait(), timeout=2.0)
                assert obs._warm.get("substrate", 0) == 0

                driver._closing = True
                reap_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await reap_task

                assert inst.instance_id in driver._owned_actors or not client.environments
                await _wait_until(lambda: not client.environments)
                assert driver._ttl._entries == {}
        finally:
            driver._closing = False
            release.set()


async def test_fl48_interleaved_reap_own_run_then_other_run_fences_track_async(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-48: reap('run-1') during create() + reap('run-2') before track_async fences TTL tracking."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    # Part A: cold create overlapped by reap('run-1'), then reaped by reap('run-2') before track_async.
    for fail_reap_delete in (False, True):
        caplog.clear()
        async with _ttl_driver() as (driver, client, clock):
            orig_create = client.create
            orig_track = driver._ttl.track_async
            created_id: list[str] = []

            async def _create_with_own_reap(aid: str, **kwargs: Any) -> Any:
                created_id.append(aid)
                await driver.reap_async("run-1")
                return await orig_create(aid, **kwargs)

            async def _track_with_other_reap(aid: str, *args: Any, **kwargs: Any) -> None:
                if fail_reap_delete:
                    client.delete_fail_ids.add(aid)
                    with pytest.raises(InfrastructureError):
                        await driver.reap_async("run-2")
                else:
                    await driver.reap_async("run-2")
                await orig_track(aid, *args, **kwargs)

            monkeypatch.setattr(client, "create", _create_with_own_reap)
            monkeypatch.setattr(driver._ttl, "track_async", _track_with_other_reap)

            inst = await driver.acquire_async("default-template", "run-1")
            assert inst.instance_id == created_id[0]
            assert inst.instance_id not in driver._ttl._entries
            clock.advance(60.0)
            await asyncio.sleep(0.02)
            assert client.ttl_calls == []
            assert [
                r
                for r in caplog.records
                if r.name == "ate_env_rl.backend.substrate.ttl" and r.levelno == logging.WARNING
            ] == []
            client.delete_fail_ids.clear()

    # Part B: warm claim after own run was reaped sets entry.run_id=None so any run's reap drops it.
    async with _ttl_driver() as (driver, client, clock):
        await driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
        warm1 = next(iter(driver._ttl._entries))
        orig_get = client.get
        injected_second = False

        async def _get_with_reap_and_refill(aid: str, **kwargs: Any) -> Any:
            nonlocal injected_second
            if aid == warm1 and not injected_second:
                injected_second = True
                await driver.reap_async("run-1")
                await driver.warm_pool_async("default-template", 1, wait=True, run_id="run-2")
            return await orig_get(aid, **kwargs)

        monkeypatch.setattr(client, "get", _get_with_reap_and_refill)
        inst = await driver.acquire_async("default-template", "run-1")
        assert inst.instance_id != warm1
        assert driver._owned_actors[inst.instance_id].run_id == WARM_POOL_RUN_ID
        assert driver._ttl._entries[inst.instance_id].run_id is None
        # Another run's reap must remove it cleanly from both _owned_actors and _ttl._entries.
        await driver.reap_async("run-other")
        assert inst.instance_id not in driver._ttl._entries
        assert inst.instance_id not in driver._owned_actors


async def test_fl48_cancel_or_timeout_during_track_async_reowns_and_stops_renewal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-48: timeout or cancel inside track_async re-owns under WARM_POOL_RUN_ID and stops renewal."""
    # Case A: acquire_async(timeout_s=0.05) times out inside track_async after entry was added.
    async with _ttl_driver() as (driver, client, clock):
        orig_track = driver._ttl.track_async
        track_entered = asyncio.Event()

        async def _stalled_track(*args: Any, **kwargs: Any) -> None:
            await orig_track(*args, **kwargs)
            track_entered.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(driver._ttl, "track_async", _stalled_track)
        with pytest.raises(SandboxStartError, match="Timed out acquiring"):
            await driver.acquire_async("default-template", "run-1", timeout_s=0.05)
        assert track_entered.is_set()
        assert len(client.created) == 1
        aid = client.created[0]["id"]
        assert aid in driver._owned_actors
        assert driver._owned_actors[aid].run_id == WARM_POOL_RUN_ID
        await _wait_until(lambda: aid not in driver._ttl._entries)
        clock.advance(60.0)
        await asyncio.sleep(0.02)
        assert client.ttl_calls == []
        # Any other run's reap now deletes the abandoned actor.
        reaped = await driver.reap_async("run-other")
        assert reaped == 1
        assert aid not in client.environments

    # Case B: direct task cancellation inside track_async.
    async with _ttl_driver() as (driver, client, clock):
        orig_track = driver._ttl.track_async
        track_entered = asyncio.Event()

        async def _stalled_track2(*args: Any, **kwargs: Any) -> None:
            await orig_track(*args, **kwargs)
            track_entered.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(driver._ttl, "track_async", _stalled_track2)
        task = asyncio.create_task(driver.acquire_async("default-template", "run-1"))
        await asyncio.wait_for(track_entered.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        aid = client.created[0]["id"]
        assert driver._owned_actors[aid].run_id == WARM_POOL_RUN_ID
        await _wait_until(lambda: aid not in driver._ttl._entries)
        clock.advance(60.0)
        await asyncio.sleep(0.02)
        assert client.ttl_calls == []
        assert await driver.reap_async("run-other") == 1


@pytest.mark.parametrize("wait_flag", [True, False], ids=["wait", "nowait"])
@pytest.mark.parametrize("cancel_reap", [False, True], ids=["completed-reap", "cancelled-reap"])
async def test_fl48_failed_delete_of_warm_create_after_teardown_is_not_renewed(
    wait_flag: bool,
    cancel_reap: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-48: failed delete of a warm create completing after teardown is never re-added to renewal."""
    async with _ttl_driver() as (driver, client, clock):
        client.suspend_entered = asyncio.Event()
        client.suspend_gate = asyncio.Event()
        warm_task = asyncio.create_task(
            driver.warm_pool_async("default-template", 1, wait=wait_flag, run_id="run-1")
        )
        await asyncio.wait_for(client.suspend_entered.wait(), timeout=2.0)
        aid = next(iter(driver._ttl._entries))

        if cancel_reap:
            # Cancel reap before remove_for_teardown_async drops pooled ids so the
            # post-teardown delete paths (_delete_abandoned / _delete_unpooled_after_teardown)
            # must themselves strip TTL before attempting the failing delete.
            reap_entered = asyncio.Event()
            orig_remove = driver._ttl.remove_for_teardown_async

            async def _cancel_before_remove(*args: Any, **kwargs: Any) -> None:
                reap_entered.set()
                await asyncio.Event().wait()

            monkeypatch.setattr(driver._ttl, "remove_for_teardown_async", _cancel_before_remove)
            reap_task = asyncio.create_task(driver.reap_async("run-1"))
            await asyncio.wait_for(reap_entered.wait(), timeout=2.0)
            reap_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await reap_task
            monkeypatch.setattr(driver._ttl, "remove_for_teardown_async", orig_remove)
            assert aid in driver._ttl._entries
        else:
            await driver.reap_async("run-1")

        client.delete_fail_ids.add(aid)
        client.delete_entered = asyncio.Event()
        client.suspend_gate.set()
        await warm_task
        await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
        if not wait_flag:
            await _wait_until(lambda: not driver._background_tasks)

        assert aid in driver._owned_actors
        assert aid not in driver._ttl._entries
        assert driver._ttl._task is None
        clock.advance(120.0)
        await asyncio.sleep(0.02)
        assert client.ttl_calls == []


def _ttl_thread_names() -> list[str]:
    return [
        t.name
        for t in threading.enumerate()
        if t.is_alive() and t.name in ("ate-substrate-driver-ttl", "ate-ttl-runner-stop")
    ]


@contextlib.asynccontextmanager
async def _owned_ttl_driver(
    *,
    ttl: float = 90.0,
    seed: int = 0,
) -> AsyncIterator[tuple[SubstrateBackendDriver, _FakeTtlClient, _FakeClock]]:
    clock = _FakeClock(1000.0)
    shared_client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(
        SubstrateBackendDriver(
            api_endpoint="127.0.0.1:0",
            clock=clock.now,
            rng=random.Random(seed),
            time_to_live_s=ttl,
        )
    )
    driver._new_client = lambda: shared_client  # type: ignore[method-assign]
    driver._ttl._client_factory = lambda: shared_client  # type: ignore[assignment]
    driver._ttl_needs_lazy_check = False
    try:
        yield driver, shared_client, clock
    finally:
        shared_client.delete_fail_ids.clear()
        shared_client.delete_gate = None
        await driver.close_async()
        await _wait_until(lambda: _ttl_thread_names() == [], timeout_s=5.0)


@contextlib.asynccontextmanager
async def _pause_loop_thread(loop: asyncio.AbstractEventLoop) -> AsyncIterator[threading.Event]:
    entered = threading.Event()
    release = threading.Event()
    loop.call_soon_threadsafe(lambda: (entered.set(), release.wait(timeout=5.0)))
    assert await asyncio.to_thread(entered.wait, 5.0)
    try:
        yield release
    finally:
        release.set()


async def test_fl42_release_cancel_during_restore_keeps_ttl() -> None:
    """FL-42: cancelling release_async while awaiting two-loop restore still restores TTL."""
    async with _owned_ttl_driver() as (driver, client, clock):
        inst = await driver.acquire_async("default-template", "run-1")
        aid = inst.instance_id
        runner = driver._ttl._runner
        assert runner is not None

        client.delete_fail_ids.add(aid)
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        rel_task = asyncio.create_task(driver.release_async(aid, recycle=False))
        await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
        assert aid not in driver._ttl._entries

        now = clock.now()
        async with _pause_loop_thread(runner.loop):
            client.delete_gate.set()
            await _wait_until(lambda: len(driver._ttl._pending_calls) == 1)
            rel_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await rel_task

        await asyncio.to_thread(runner.run, asyncio.sleep(0))
        await _wait_until(lambda: aid in driver._ttl._entries)
        assert aid in driver._owned_actors
        entry = driver._ttl._entries[aid]
        assert entry.state == "held"
        assert entry.run_id == "run-1"
        assert entry.next_due_at <= now or len(client.ttl_calls) >= 1
        assert not driver._ttl._pending_calls


async def test_fl42_unwarm_cancel_during_restore_keeps_ttl() -> None:
    """FL-42: cancelling unwarm_pool_async while awaiting two-loop restore still restores TTL."""
    async with _owned_ttl_driver() as (driver, client, clock):
        await driver.warm_pool_async("default-template", 1)
        aid = next(iter(driver._owned_actors))
        runner = driver._ttl._runner
        assert runner is not None

        client.delete_fail_ids.add(aid)
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        unwarm_task = asyncio.create_task(driver.unwarm_pool_async("default-template"))
        await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
        assert aid not in driver._ttl._entries

        now = clock.now()
        async with _pause_loop_thread(runner.loop):
            client.delete_gate.set()
            await _wait_until(lambda: len(driver._ttl._pending_calls) == 1)
            unwarm_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await unwarm_task

        await asyncio.to_thread(runner.run, asyncio.sleep(0))
        await _wait_until(lambda: aid in driver._ttl._entries)
        assert aid in driver._owned_actors
        entry = driver._ttl._entries[aid]
        assert entry.state == "pooled"
        assert entry.run_id is None
        assert entry.next_due_at <= now or len(client.ttl_calls) >= 1
        assert not driver._ttl._pending_calls


@pytest.mark.parametrize("op", ["release", "unwarm"])
@pytest.mark.parametrize("when", ["before_pop", "during_pop", "after_pop", "after_resume"])
async def test_fl42_cancel_during_remove_for_delete_keeps_ttl(
    monkeypatch: pytest.MonkeyPatch, op: str, when: str
) -> None:
    """FL-42 (#277): a two-loop release(recycle=False) or unwarm cancelled while
    awaiting remove_for_delete_async keeps the actor owned and renewed, also
    when the controller loop already took the entry."""
    async with _owned_ttl_driver() as (driver, client, clock):
        if op == "release":
            aid = (await driver.acquire_async("default-template", "run-1")).instance_id
            state, run_id = "held", "run-1"
        else:
            await driver.warm_pool_async("default-template", 1)
            aid = next(iter(driver._owned_actors))
            state, run_id = "pooled", None
        runner = driver._ttl._runner
        assert runner is not None
        client.delete_entered = asyncio.Event()

        pop_gate = threading.Event()
        orig_remove = driver._ttl._remove_for_delete_on_loop

        def _remove_on_loop(actor_id: str, cancel_if_empty: bool) -> Any:
            entry = orig_remove(actor_id, cancel_if_empty)
            if when == "during_pop":
                assert pop_gate.wait(timeout=5.0)
            return entry

        monkeypatch.setattr(driver._ttl, "_remove_for_delete_on_loop", _remove_on_loop)

        def _drain_controller() -> None:
            # Blocks the caller loop until the controller loop ran what it had queued.
            asyncio.run_coroutine_threadsafe(asyncio.sleep(0), runner.loop).result(timeout=5.0)

        if op == "release":
            coro = driver.release_async(aid, recycle=False)
        else:
            coro = driver.unwarm_pool_async("default-template")
        async with _pause_loop_thread(runner.loop) as resume:
            task = asyncio.create_task(coro)
            await _wait_until(lambda: len(driver._ttl._pending_calls) == 1)
            if when == "before_pop":
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            resume.set()
            if when == "after_pop":
                _drain_controller()
                assert aid not in driver._ttl._entries
                task.cancel()
            elif when == "after_resume":
                _drain_controller()
                assert aid not in driver._ttl._entries
                # The result reaches the caller loop first, then the cancel.
                await asyncio.sleep(0)
                task.cancel()
            elif when == "during_pop":
                await asyncio.to_thread(_wait_until_sync, lambda: aid not in driver._ttl._entries)
                task.cancel()
            if when != "before_pop":
                with pytest.raises(asyncio.CancelledError):
                    await task
        pop_gate.set()

        await asyncio.to_thread(runner.run, asyncio.sleep(0))
        await _wait_until(lambda: aid in driver._ttl._entries)
        assert not client.delete_entered.is_set()
        assert aid in client.environments
        assert aid in driver._owned_actors
        entry = driver._ttl._entries[aid]
        assert entry.state == state
        assert entry.run_id == run_id
        clock.advance(120.0)
        await _wait_until(lambda: any(call[0] == aid for call in client.ttl_calls))


async def test_fl42_fl48_release_cancel_after_pop_then_reap_stops_renewal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-42, FL-48 (#277): a release cancelled after the controller took the
    entry, then a reap of its run: the entry the cancel put back leaves renewal
    and the actor is deleted, not renewed."""
    async with _owned_ttl_driver() as (driver, client, clock):
        aid = (await driver.acquire_async("default-template", "run-1")).instance_id
        runner = driver._ttl._runner
        assert runner is not None

        async with _pause_loop_thread(runner.loop) as resume:
            task = asyncio.create_task(driver.release_async(aid, recycle=False))
            await _wait_until(lambda: len(driver._ttl._pending_calls) == 1)
            resume.set()
            asyncio.run_coroutine_threadsafe(asyncio.sleep(0), runner.loop).result(timeout=5.0)
            assert aid not in driver._ttl._entries
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        await driver.reap_async("run-1")
        await asyncio.to_thread(runner.run, asyncio.sleep(0))
        assert aid not in driver._owned_actors
        assert aid not in client.environments
        assert aid not in driver._ttl._entries
        calls = len(client.ttl_calls)
        clock.advance(120.0)
        await asyncio.sleep(0.05)
        assert all(call[0] != aid for call in client.ttl_calls[calls:])


@pytest.mark.parametrize("reap_delete_fails", [False, True])
async def test_fl42_fl48_unwarm_cancel_during_concurrent_reap_does_not_restore_ttl(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    reap_delete_fails: bool,
) -> None:
    """FL-42, FL-48 (#277): when a second thread's reap increments _ttl_reap_seq
    before _delete_unpooled reads it, cancelling unwarm_pool_async after the
    controller took the entry must not restore the actor into renewal."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    async with _owned_ttl_driver() as (driver, client, clock):
        await driver.warm_pool_async("default-template", 1)
        aid = next(iter(driver._owned_actors))
        runner = driver._ttl._runner
        assert runner is not None
        if reap_delete_fails:
            client.delete_fail_ids.add(aid)

        unwarm_before_delete = asyncio.Event()
        allow_delete_unpooled = asyncio.Event()
        orig_delete_unpooled = driver._delete_unpooled
        gated_unwarm = False

        async def _gated_delete_unpooled(
            actor_id: str, why: str, *, background: bool = False
        ) -> bool:
            nonlocal gated_unwarm
            if not gated_unwarm and actor_id == aid and not background:
                gated_unwarm = True
                unwarm_before_delete.set()
                await allow_delete_unpooled.wait()
            return await orig_delete_unpooled(actor_id, why, background=background)

        reap_before_ttl_remove = threading.Event()
        allow_reap_ttl_remove = threading.Event()
        orig_remove_for_teardown = driver._ttl.remove_for_teardown_async
        gated_reap = False

        async def _gated_remove_for_teardown(*args: Any, **kwargs: Any) -> None:
            nonlocal gated_reap
            if not gated_reap:
                gated_reap = True
                reap_before_ttl_remove.set()
                assert await asyncio.to_thread(allow_reap_ttl_remove.wait, 5.0)
            await orig_remove_for_teardown(*args, **kwargs)

        monkeypatch.setattr(driver, "_delete_unpooled", _gated_delete_unpooled)
        monkeypatch.setattr(driver._ttl, "remove_for_teardown_async", _gated_remove_for_teardown)

        reap_done = threading.Event()
        reap_exc: list[BaseException] = []

        def _run_reap_thread() -> None:
            try:
                asyncio.run(driver.reap_async("run-other"))
            except BaseException as exc:
                reap_exc.append(exc)
            finally:
                reap_done.set()

        reap_thread = threading.Thread(target=_run_reap_thread, daemon=True)
        try:
            # 1. unwarm pops the actor from the pool and pauses before _delete_unpooled.
            unwarm_task = asyncio.create_task(driver.unwarm_pool_async("default-template"))
            await asyncio.wait_for(unwarm_before_delete.wait(), timeout=5.0)

            # 2. A second thread's reap takes to_reap, increments _reaping and
            # _ttl_reap_seq, and pauses before remove_for_teardown_async.
            reap_thread.start()
            assert await asyncio.to_thread(reap_before_ttl_remove.wait, 5.0)
            assert driver._reaping == 1

            # 3. _delete_unpooled reads the same _ttl_reap_seq while _reaping > 0
            # and queues remove_for_delete_async on the controller loop.
            async with _pause_loop_thread(runner.loop) as resume:
                allow_delete_unpooled.set()
                await _wait_until(lambda: len(driver._ttl._pending_calls) == 1)
                resume.set()
                # Drain controller synchronously so the entry is popped, while the
                # result callback has not run on this caller loop yet.
                asyncio.run_coroutine_threadsafe(asyncio.sleep(0), runner.loop).result(timeout=5.0)
                assert aid not in driver._ttl._entries

                # 4. Let the reap finish removing TTL and deleting the actor before
                # this caller loop resumes unwarm_task.
                allow_reap_ttl_remove.set()
                assert reap_done.wait(timeout=5.0)

                # 5. Cancel unwarm_task before it receives the removed entry.
                unwarm_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await unwarm_task
        finally:
            allow_delete_unpooled.set()
            allow_reap_ttl_remove.set()
            if reap_thread.is_alive():
                reap_thread.join(timeout=5.0)

        if reap_delete_fails:
            assert len(reap_exc) == 1
            assert isinstance(reap_exc[0], InfrastructureError)
        else:
            assert reap_exc == []

        await asyncio.to_thread(runner.run, asyncio.sleep(0))
        assert aid not in driver._owned_actors
        assert aid not in driver._ttl._entries
        calls = len(client.ttl_calls)
        clock.advance(120.0)
        await asyncio.to_thread(runner.run, asyncio.sleep(0.05))
        assert all(call[0] != aid for call in client.ttl_calls[calls:])
        not_found_warnings = [
            r.getMessage()
            for r in caplog.records
            if r.name == "ate_env_rl.backend.substrate.ttl"
            and r.levelno == logging.WARNING
            and "expired on the server" in r.getMessage()
        ]
        assert not_found_warnings == []


async def test_fl42_fl45_acquire_cancel_during_warm_claim_not_found_drops_actor(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-42, FL-45: cancelling acquire_async during warm-claim NotFound drops actor and counts once."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    obs = Observer(ObservabilityConfig(enable_metrics=False))
    async with _owned_ttl_driver() as (driver, client, _clock):
        driver.observer = obs
        with obs.run("none", backend="substrate") as report:
            await driver.warm_pool_async("default-template", 1, run_id="run-0")
            aid = next(iter(driver._owned_actors))
            runner = driver._ttl._runner
            assert runner is not None

            # Expire the pooled actor on the server so warm-claim get() raises NotFoundError.
            client.environments.pop(aid, None)
            async with _pause_loop_thread(runner.loop):
                acq_task = asyncio.create_task(driver.acquire_async("default-template", "run-1"))
                await _wait_until(lambda: len(driver._ttl._pending_calls) == 1)
                acq_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await acq_task
                # try/finally popped _owned_actors even though acquire_async was cancelled.
                assert aid not in driver._owned_actors

            await asyncio.to_thread(runner.run, asyncio.sleep(0))
            await _wait_until(lambda: aid not in driver._ttl._entries)
            assert aid not in driver._owned_actors
            assert driver._ttl._entries == {}
            assert not driver._ttl._pending_calls
            assert report.ttl_lost_pooled == 1
            assert report.ttl_lost_held == 0
            warnings = [
                r.getMessage()
                for r in caplog.records
                if r.name == "ate_env_rl.backend.substrate.ttl"
                and r.levelno == logging.WARNING
                and "expired on the server" in r.getMessage()
            ]
            assert len(warnings) == 1
            assert "warm-pool" in warnings[0].lower()


async def test_fl48_close_async_clears_cancelled_commit_on_cancel_call() -> None:
    """FL-48: close_async resolves and drops a queued commit_on_cancel call without reviving TTL."""
    async with _owned_ttl_driver() as (driver, client, _clock):
        inst = await driver.acquire_async("default-template", "run-1")
        aid = inst.instance_id
        runner = driver._ttl._runner
        assert runner is not None

        client.delete_fail_ids.add(aid)
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        rel_task = asyncio.create_task(driver.release_async(aid, recycle=False))
        await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)

        async with _pause_loop_thread(runner.loop) as release:
            client.delete_gate.set()
            await _wait_until(lambda: len(driver._ttl._pending_calls) == 1)
            rel_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await rel_task
            assert len(driver._ttl._pending_calls) == 1

            close_task = asyncio.create_task(driver.close_async())
            await _wait_until(lambda: driver._ttl._closing and driver._ttl._loop is None)
            release.set()
            await close_task

        assert driver._ttl._entries == {}
        assert driver._ttl._task is None
        assert not driver._ttl._pending_calls


async def test_fl41_cancelled_recycle_keeps_ttl_when_other_run_reaps_after_return_popped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-41 (#236): a concurrent other-run teardown after _return_popped keeps TTL renewal."""
    async with _ttl_driver() as (driver, client, clock):
        inst = await driver.acquire_async("default-template", "run-A")
        aid = inst.instance_id
        client.suspend_entered = asyncio.Event()
        client.suspend_gate = asyncio.Event()

        orig_return_popped = driver._return_popped

        def _return_popped_then_other_run_teardown(
            actor_id: str, instance: Any, teardowns: int
        ) -> bool:
            torn_down = orig_return_popped(actor_id, instance, teardowns)
            # Increment _teardowns directly to model a concurrent reap of another
            # run starting right after _return_popped releases self._lock (a real
            # reap of run-B on another thread also bumps _ttl_reap_seq and records
            # a teardown generation for run-B, yielding the same outcome for run-A).
            with driver._lock:
                driver._teardowns += 1
            return torn_down

        monkeypatch.setattr(driver, "_return_popped", _return_popped_then_other_run_teardown)

        rel_task = asyncio.create_task(driver.release_async(aid, recycle=True))
        await asyncio.wait_for(client.suspend_entered.wait(), timeout=2.0)
        rel_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await rel_task

        assert driver._owned_actors[aid].run_id == "run-A"
        assert aid in driver._ttl._entries
        clock.advance(60.0)
        await _wait_until(lambda: any(c[0] == aid for c in client.ttl_calls))


async def test_fl42_failed_delete_restores_ttl_when_other_run_reaps_after_return_popped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-42 (#236): a concurrent other-run teardown after _return_popped still restores TTL on failed delete."""
    async with _ttl_driver() as (driver, client, clock):
        inst = await driver.acquire_async("default-template", "run-A")
        aid = inst.instance_id
        client.delete_fail_ids.add(aid)

        orig_return_popped = driver._return_popped

        def _return_popped_then_other_run_teardown(
            actor_id: str, instance: Any, teardowns: int
        ) -> bool:
            torn_down = orig_return_popped(actor_id, instance, teardowns)
            # Direct _teardowns bump models a concurrent other-run reap after
            # _return_popped releases self._lock; a real run-B reap matches.
            with driver._lock:
                driver._teardowns += 1
            return torn_down

        monkeypatch.setattr(driver, "_return_popped", _return_popped_then_other_run_teardown)

        await driver.release_async(aid, recycle=False)

        assert driver._owned_actors[aid].run_id == "run-A"
        assert aid in driver._ttl._entries
        clock.advance(60.0)
        await _wait_until(lambda: any(c[0] == aid for c in client.ttl_calls))


async def test_fl42_cancelled_delete_restores_ttl_when_other_run_reaps_after_return_popped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-42 (#236): cancelling release_async(recycle=False) in delete() still restores TTL
    via _restore_ttl_after_failed_delete_nowait when another run reaps after _return_popped."""
    async with _ttl_driver() as (driver, client, clock):
        inst = await driver.acquire_async("default-template", "run-A")
        aid = inst.instance_id
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()

        orig_return_popped = driver._return_popped

        def _return_popped_then_other_run_teardown(
            actor_id: str, instance: Any, teardowns: int
        ) -> bool:
            torn_down = orig_return_popped(actor_id, instance, teardowns)
            with driver._lock:
                driver._teardowns += 1
            return torn_down

        monkeypatch.setattr(driver, "_return_popped", _return_popped_then_other_run_teardown)

        try:
            rel_task = asyncio.create_task(driver.release_async(aid, recycle=False))
            await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
            rel_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await rel_task
        finally:
            client.delete_gate.set()

        assert driver._owned_actors[aid].run_id == "run-A"
        assert aid in driver._ttl._entries
        clock.advance(60.0)
        await _wait_until(lambda: any(c[0] == aid for c in client.ttl_calls))


async def test_ac15_9_cancelled_delete_unpooled_after_teardown_retries_in_background() -> None:
    """AC-15.9 (#246): cancelling _delete_unpooled_after_teardown(torn_down=True) outside
    close() spawns a background delete so the actor does not stay live on the server."""
    async with _ttl_driver() as (driver, client, clock):
        inst = await driver.acquire_async("default-template", "run-1")
        aid = inst.instance_id
        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()

        try:
            task = asyncio.create_task(
                driver._delete_unpooled_after_teardown(aid, "test-teardown", torn_down=True)
            )
            await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            closing = driver._closing
            bg_ids = list(driver._background_deletes.values())
            in_ttl = aid in driver._ttl._entries
        finally:
            client.delete_gate.set()

        # Outside close(), a single background delete must be queued to finish deletion.
        assert not closing
        assert bg_ids == [aid]
        assert not in_ttl

        await _wait_until(lambda: not driver._background_tasks)
        assert aid not in driver._owned_actors
        assert aid not in client.environments
        clock.advance(120.0)
        await asyncio.sleep(0.02)
        assert client.ttl_calls == []


async def test_ac15_9_cancelled_delete_unpooled_after_teardown_in_ttl_removal_retries_in_background(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC-15.9 (#246): cancelling _delete_unpooled_after_teardown(torn_down=True) while
    awaiting remove_for_delete_async (before _delete_unpooled starts) spawns a background delete."""
    async with _ttl_driver() as (driver, client, _clock):
        inst = await driver.acquire_async("default-template", "run-1")
        aid = inst.instance_id
        removal_entered = asyncio.Event()
        removal_gate = asyncio.Event()
        orig_remove = driver._ttl.remove_for_delete_async

        async def gated_remove(actor_id: str, *args: Any, **kwargs: Any) -> Any:
            if not removal_entered.is_set():
                removal_entered.set()
                await removal_gate.wait()
            return await orig_remove(actor_id, *args, **kwargs)

        monkeypatch.setattr(driver._ttl, "remove_for_delete_async", gated_remove)

        try:
            task = asyncio.create_task(
                driver._delete_unpooled_after_teardown(aid, "test-removal-cancel", torn_down=True)
            )
            await asyncio.wait_for(removal_entered.wait(), timeout=2.0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            bg_ids = list(driver._background_deletes.values())
        finally:
            removal_gate.set()

        assert bg_ids == [aid]
        await _wait_until(lambda: not driver._background_tasks)
        assert aid not in driver._owned_actors
        assert aid not in client.environments


async def test_ac15_9_cancelled_warm_pool_abandoned_delete_retries_in_background() -> None:
    """AC-15.9 (#246): cancelling warm_pool while _delete_abandoned deletes post-teardown actors
    outside close() retries deletion in the background."""
    async with _ttl_driver() as (driver, client, _clock):
        client.suspend_entered = asyncio.Event()
        client.suspend_gate = asyncio.Event()
        warm_task = asyncio.create_task(
            driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
        )
        await asyncio.wait_for(client.suspend_entered.wait(), timeout=2.0)
        aid = next(iter(driver._ttl._entries))

        await driver.reap_async("run-1")

        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        try:
            client.suspend_gate.set()
            await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)

            warm_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await warm_task

            bg_ids = list(driver._background_deletes.values())
        finally:
            client.delete_gate.set()

        assert bg_ids == [aid]
        await _wait_until(lambda: not driver._background_tasks)
        assert aid not in driver._owned_actors
        assert aid not in client.environments


async def test_ac15_9_warm_pool_failed_suspend_cancelled_delete_spawns_single_background_delete() -> None:
    """AC-15.9 (#246): warm_pool_async(wait=True) with a reap during a failing suspend() and
    a cancel in delete() must queue at most one background delete for the actor."""
    async with _ttl_driver() as (driver, client, _clock):
        client.suspend_entered = asyncio.Event()
        client.suspend_gate = asyncio.Event()
        warm_task = asyncio.create_task(
            driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
        )
        await asyncio.wait_for(client.suspend_entered.wait(), timeout=2.0)
        aid = next(iter(driver._ttl._entries))
        client.suspend_fail_ids.add(aid)

        await driver.reap_async("run-1")

        client.delete_entered = asyncio.Event()
        client.delete_gate = asyncio.Event()
        try:
            client.suspend_gate.set()
            await asyncio.wait_for(client.delete_entered.wait(), timeout=2.0)

            warm_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await warm_task

            bg_ids = list(driver._background_deletes.values())
        finally:
            client.delete_gate.set()

        assert bg_ids == [aid], f"expected 1 background delete, got {bg_ids}"
        await _wait_until(lambda: not driver._background_tasks)
        assert aid not in driver._owned_actors
        assert aid not in client.environments


async def test_fl48_cancelled_torn_down_delete_in_ttl_removal_drops_renewal_two_loop() -> None:
    """Issue #288: in two-loop mode, cancelling acquire_async while _delete_unpooled_after_teardown
    awaits remove_for_delete_async drops TTL renewal via remove_nowait even if no background delete
    runs."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    runner = LoopRunner("ttl-test-288-a")
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client,
            clock=clock.now,
            rng=random.Random(0),
            time_to_live_s=90.0,
        )
    )
    driver._ttl._loop = runner.loop
    try:
        # Acquire under run-1 and recycle into warm pool (TTL entry is pooled).
        inst = await driver.acquire_async("default-template", "run-1")
        aid = inst.instance_id
        await driver.release_async(aid, recycle=True)
        await _wait_until(
            lambda: aid in driver._ttl._entries and driver._ttl._entries[aid].state == "pooled"
        )

        # Acquire under run-0 pops aid and blocks in get(); reap run-0 while get() is blocked.
        get_entered = asyncio.Event()
        get_gate = asyncio.Event()
        orig_get = client.get

        async def gated_get(env_id: str, **kwargs: Any) -> Any:
            if env_id == aid:
                get_entered.set()
                await get_gate.wait()
            return await orig_get(env_id, **kwargs)

        client.get = gated_get  # type: ignore[method-assign]
        acq_task = asyncio.create_task(driver.acquire_async("default-template", "run-0"))
        await asyncio.wait_for(get_entered.wait(), timeout=2.0)
        await driver.reap_async("run-0")

        # Pause the renewal loop so remove_for_delete_async queues and waits on it.
        loop_paused = threading.Event()
        loop_release = threading.Event()

        def _hold_loop() -> None:
            loop_paused.set()
            loop_release.wait(timeout=5.0)

        runner.loop.call_soon_threadsafe(_hold_loop)
        assert loop_paused.wait(timeout=2.0)

        rfd_entered = asyncio.Event()
        orig_rfd = driver._ttl.remove_for_delete_async

        async def tracked_rfd(*args: Any, **kwargs: Any) -> Any:
            rfd_entered.set()
            return await orig_rfd(*args, **kwargs)

        driver._ttl.remove_for_delete_async = tracked_rfd  # type: ignore[method-assign]
        try:
            get_gate.set()
            await asyncio.wait_for(rfd_entered.wait(), timeout=2.0)
            # Let remove_for_delete_async enqueue its cross-loop future before cancelling.
            await asyncio.sleep(0.02)

            acq_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await acq_task

            # Cancel the spawned background delete before its first step so only remove_nowait
            # from _delete_unpooled_after_teardown can drop the TTL entry.
            for bg_task in list(driver._background_tasks):
                bg_task.cancel()
            await asyncio.gather(*list(driver._background_tasks), return_exceptions=True)
        finally:
            loop_release.set()

        # Drain queued callbacks on the renewal loop and verify aid is no longer renewed.
        await asyncio.to_thread(runner.run, asyncio.sleep(0))
        assert aid not in driver._ttl._entries
        assert driver._owned_actors[aid].run_id == WARM_POOL_RUN_ID
        client.ttl_calls.clear()
        clock.advance(120.0)
        await asyncio.to_thread(runner.run, asyncio.sleep(0.02))
        assert client.ttl_calls == []
    finally:
        await driver.reap_async("run-1")
        await driver.close_async()
        runner.stop()


async def test_fl48_cancelled_abandoned_delete_in_ttl_removal_drops_renewal_two_loop() -> None:
    """Issue #288: in two-loop mode, cancelling warm_pool_async while _delete_abandoned awaits
    remove_for_teardown_async drops TTL renewal via remove_nowait even if no background delete
    runs."""
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    runner = LoopRunner("ttl-test-288-b")
    driver = clock.attach(
        SubstrateBackendDriver(
            client=client,
            clock=clock.now,
            rng=random.Random(0),
            time_to_live_s=90.0,
        )
    )
    driver._ttl._loop = runner.loop
    try:
        client.suspend_entered = asyncio.Event()
        client.suspend_gate = asyncio.Event()
        warm_task = asyncio.create_task(
            driver.warm_pool_async("default-template", 1, wait=True, run_id="run-1")
        )
        await asyncio.wait_for(client.suspend_entered.wait(), timeout=2.0)
        await _wait_until(lambda: bool(driver._ttl._entries))
        aid = next(iter(driver._ttl._entries))

        # Reap run-1 while suspend is in flight so warm_pool enters _delete_abandoned(torn_down=True).
        await driver.reap_async("run-1")

        # Pause the renewal loop right before remove_for_teardown_async runs.
        loop_paused = threading.Event()
        loop_release = threading.Event()

        def _hold_loop() -> None:
            loop_paused.set()
            loop_release.wait(timeout=5.0)

        runner.loop.call_soon_threadsafe(_hold_loop)
        assert loop_paused.wait(timeout=2.0)

        rft_entered = asyncio.Event()
        orig_rft = driver._ttl.remove_for_teardown_async

        async def tracked_rft(*args: Any, **kwargs: Any) -> Any:
            rft_entered.set()
            return await orig_rft(*args, **kwargs)

        driver._ttl.remove_for_teardown_async = tracked_rft  # type: ignore[method-assign]
        try:
            client.suspend_gate.set()
            await asyncio.wait_for(rft_entered.wait(), timeout=2.0)
            await asyncio.sleep(0.02)

            warm_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await warm_task

            for bg_task in list(driver._background_tasks):
                bg_task.cancel()
            await asyncio.gather(*list(driver._background_tasks), return_exceptions=True)
        finally:
            loop_release.set()

        await asyncio.to_thread(runner.run, asyncio.sleep(0))
        assert aid not in driver._ttl._entries
        assert driver._owned_actors[aid].run_id == WARM_POOL_RUN_ID
        client.ttl_calls.clear()
        clock.advance(120.0)
        await asyncio.to_thread(runner.run, asyncio.sleep(0.02))
        assert client.ttl_calls == []
    finally:
        await driver.reap_async("run-1")
        await driver.close_async()
        runner.stop()
