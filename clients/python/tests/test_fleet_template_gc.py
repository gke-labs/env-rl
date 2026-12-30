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

"""Derived-template quota, deleting, and gc=failed errors in the Python fleet.

Covers FL-111 to FL-114 (docs/plans/ate-env-api/template-gc.md PR 7, #44).
"""

from __future__ import annotations

import asyncio
import collections
import logging
import pickle
import re
import time
from pathlib import Path
from typing import Any

import grpc
import pytest

from ate_env_rl import FleetConfig, SandboxFleet
from ate_env_rl.async_fleet import AsyncSandboxFleet
from ate_env_rl.backend import substrate
from ate_env_rl.backend.substrate import SubstrateBackendDriver
from ate_env_rl.config import WARM_POOL_RUN_ID, ObservabilityConfig, TracerConfig
from ate_env_rl.errors import (
    START_FAILURE_CRASHED,
    START_FAILURE_NO_CAPACITY,
    FailedPreconditionError,
    NotFoundError,
    RpcError,
    SandboxStartError,
)
from ate_env_rl.faults import (
    FAULT_CAT_CREATE_TIMEOUT,
    FAULT_CAT_OTHER,
    FAULT_CAT_TRANSPORT_ERROR,
    FAULT_PHASE_BEFORE_EPISODE,
    FAULT_TIER_BEFORE_EPISODE,
    classify_fault,
)
from ate_env_rl.lookahead import LookaheadWarmer
from ate_env_rl.telemetry import metrics
from ate_env_rl.types import Task

IMG = "docker.io/library/python@sha256:" + "0123456789ab" + "c" * 52
OTHER_IMG = "docker.io/library/python@sha256:" + "0123456789ab" + "d" * 52
DERIVED_TMPL = "ate-env-base-0123456789ab"
ATESPACE = "ate-env"

# Exact server messages from TG-2, TG-8/TG-18, TG-44, and TG-45.
QUOTA_MSG = (
    f'atespace "{ATESPACE}" has 500 derived templates, the limit '
    "(--derived-templates-per-atespace) is 500; delete unused ones or turn on --template-gc-idle"
)
DELETING_MSG = f'derived template "{DERIVED_TMPL}" is being deleted; try again'
DIRECT_GONE_MSG = f'actor template "{DERIVED_TMPL}" not found in atespace "{ATESPACE}"'


def _gc_failed_msg(
    template: str = DERIVED_TMPL,
    *,
    atespace: str = ATESPACE,
    tries: int | str = 5,
    record: str | None = None,
) -> str:
    rec = f"ate-env-tmpl.{atespace}.{template}" if record is None else record
    return (
        f'derived template "{template}" could not be deleted after {tries} tries; '
        f"delete the template or its record ({rec})"
    )


GC_FAILED_MSG = _gc_failed_msg()


class _TimeProxy:
    """Delegates to ``time`` while reading a mutable monotonic clock."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def monotonic(self) -> float:
        return self.now

    def __getattr__(self, name: str) -> Any:
        return getattr(time, name)


class _AsyncioProxy:
    """Delegates to ``asyncio`` while recording positive sleeps and ``wait_for`` timeouts."""

    def __init__(self, *, clock: _TimeProxy | None = None) -> None:
        self.sleeps: list[float] = []
        self.wait_for_timeouts: list[float | None] = []
        self._clock = clock

    async def sleep(self, delay: float, result: Any = None) -> Any:
        if delay > 0:
            self.sleeps.append(delay)
            if self._clock is not None:
                self._clock.now += delay
        return await asyncio.sleep(0, result=result)

    async def wait_for(self, fut: Any, timeout: float | None) -> Any:
        self.wait_for_timeouts.append(timeout)
        return await asyncio.wait_for(fut, timeout=timeout)

    def __getattr__(self, name: str) -> Any:
        return getattr(asyncio, name)


class _ScriptedClient:
    """Minimal async client for deterministic timing, cancellation, and teardown tests."""

    def __init__(self, on_create: Any) -> None:
        self._on_create = on_create
        self.endpoint = "127.0.0.1:0"
        self.creates: list[str] = []
        self.live: set[str] = set()
        self.deleted: list[str] = []

    async def create(self, actor_id: str, **kwargs: Any) -> None:
        self.creates.append(actor_id)
        await self._on_create(actor_id, len(self.creates), kwargs)
        self.live.add(actor_id)

    async def suspend(self, actor_id: str, **kwargs: Any) -> None:
        return None

    async def delete(self, actor_id: str, **kwargs: Any) -> None:
        self.deleted.append(actor_id)
        self.live.discard(actor_id)

    async def close(self) -> None:
        return None


def _spy_subphases(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, float, str, str]]:
    recorded: list[tuple[str, float, str, str]] = []
    orig = metrics.observe_subphase

    def _record(phase: str, seconds: float, status: str = "ok", *, source: str = "direct") -> None:
        recorded.append((phase, seconds, status, source))
        orig(phase, seconds, status=status, source=source)

    monkeypatch.setattr(metrics, "observe_subphase", _record)
    return recorded


def _wire_claims(recorded: list[tuple[str, float, str, str]]) -> list[tuple[str, float, str, str]]:
    return [row for row in recorded if row[0] == "wire_claim"]


def _spy_client_faults(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, str]]:
    recorded: list[tuple[str, str, str]] = []
    orig = metrics.record_client_fault

    def _record(operation: str, exc: BaseException, phase: str) -> tuple[str, str]:
        tier, category = orig(operation, exc, phase)
        recorded.append((operation, tier, category))
        return tier, category

    monkeypatch.setattr(metrics, "record_client_fault", _record)
    return recorded


def _reset_env_fake(fakes: Any) -> None:
    env = fakes.environments
    env.call_log.clear()
    env.create_fail = None
    env.create_fail_queue.clear()
    env.create_start_failure = None
    env.create_deadlines.clear()
    env.create_ids.clear()


def _fleet(endpoint: str, **kwargs: Any) -> SandboxFleet:
    return SandboxFleet(FleetConfig(backend="substrate", endpoint=endpoint, **kwargs))


def _wait_background_tasks(driver: SubstrateBackendDriver, timeout_s: float = 5.0) -> None:
    deadline = time.monotonic() + timeout_s
    while True:
        with driver._lock:
            pending = bool(driver._background_tasks)
        if not pending:
            return
        if time.monotonic() >= deadline:
            raise AssertionError("timed out waiting for driver._background_tasks to drain")
        time.sleep(0.005)


def _isolated_client_faults(monkeypatch: pytest.MonkeyPatch) -> Any:
    prom = pytest.importorskip("prometheus_client")
    reg = prom.CollectorRegistry()
    counter = prom.Counter(
        "ate_env_client_faults_total",
        "Client faults (isolated test registry)",
        ["operation", "tier", "category"],
        registry=reg,
    )
    monkeypatch.setattr(metrics, "_CLIENT_FAULTS", counter)
    monkeypatch.setattr(metrics, "_ENABLED", True)
    return reg


def _client_fault_counts(reg: Any) -> dict[tuple[str, str, str], float]:
    out: dict[tuple[str, str, str], float] = {}
    for family in reg.collect():
        if family.name == "ate_env_client_faults":
            for sample in family.samples:
                if sample.name == "ate_env_client_faults_total" and sample.value:
                    key = (
                        sample.labels["operation"],
                        sample.labels["tier"],
                        sample.labels["category"],
                    )
                    out[key] = sample.value
    return out


def _by_name(finished: Any) -> dict[str, list[Any]]:
    grouped: dict[str, list[Any]] = collections.defaultdict(list)
    for sp in finished:
        grouped[sp.name].append(sp)
    return grouped


def _assert_refusal_err(
    exc: SandboxStartError,
    *,
    code: grpc.StatusCode,
    message: str,
    cause_type: type[BaseException],
    forbid_actor_template: bool = False,
    label: str = "",
) -> None:
    assert exc.retryable is False, label
    assert exc.reason is None, label
    assert message in str(exc), label
    assert isinstance(exc.__cause__, cause_type), label
    if cause_type is RpcError:
        assert exc.__cause__.code == code, label
    if forbid_actor_template:
        assert "ActorTemplate" not in str(exc), label
        assert "invalid or does not exist" not in str(exc), label


def _assert_warm_pool_refusal(
    endpoint: str,
    fakes: Any,
    *,
    code: grpc.StatusCode,
    message: str,
    cause_type: type[BaseException],
    forbid_actor_template: bool = False,
) -> None:
    def _check_err(exc: SandboxStartError) -> None:
        _assert_refusal_err(
            exc,
            code=code,
            message=message,
            cause_type=cause_type,
            forbid_actor_template=forbid_actor_template,
        )

    # Unbounded budget: at most the 16-slot semaphore starts before queued creates stop.
    _reset_env_fake(fakes)
    fakes.environments.create_fail = (code, message)
    fleet = _fleet(endpoint)
    try:
        with pytest.raises(SandboxStartError) as exc_info:
            fleet.warm_image(IMG, replicas=20)
        _check_err(exc_info.value)
        assert 1 <= fakes.environments.call_log.count("create") <= 16
        assert fleet.pool_size(IMG) == 0
        assert fleet.backend._warm_inflight == {}
        assert fleet.backend._owned_actors == {}
        assert fakes.environments.environments == {}
    finally:
        fleet.close()

    # warm_create_budget=1: stops strictly after the first refusal for wait=True and wait=False.
    for wait in (True, False):
        _reset_env_fake(fakes)
        fakes.environments.create_fail = (code, message)
        fleet = _fleet(endpoint, warm_create_budget=1)
        try:
            with pytest.raises(SandboxStartError) as exc_info:
                fleet.warm_image(IMG, replicas=4, wait=wait)
            _check_err(exc_info.value)
            assert fakes.environments.call_log.count("create") == 1
            _wait_background_tasks(fleet.backend)
            assert fleet.pool_size(IMG) == 0
            assert fleet.backend._warm_inflight == {}
            assert fleet.backend._owned_actors == {}
            assert fakes.environments.environments == {}
        finally:
            fleet.close()

    # One created sibling plus a refusal: the sibling stays owned and pooled; teardown deletes it.
    for wait in (True, False):
        _reset_env_fake(fakes)
        fakes.environments.create_fail_queue = [None, (code, message), (code, message)]
        fakes.environments.create_fail = (code, message)
        fleet = _fleet(endpoint, warm_create_budget=1)
        try:
            with pytest.raises(SandboxStartError) as exc_info:
                fleet.warm_image(IMG, replicas=4, wait=wait)
            _check_err(exc_info.value)
            assert fakes.environments.call_log.count("create") == 2
            _wait_background_tasks(fleet.backend)
            assert fleet.pool_size(IMG) == 1
            assert fleet.backend._warm_inflight == {}
            assert len(fleet.backend._owned_actors) == 1
            assert sum(fleet._obs._warm.values()) == 1
            assert len(fakes.environments.environments) == 1
            fleet.teardown()
            assert fleet.pool_size(IMG) == 0
            assert fleet.backend._owned_actors == {}
            assert fakes.environments.environments == {}
        finally:
            fleet.close()

    # set_pool_replicas, warm_images, and setup propagate the refusal.
    _reset_env_fake(fakes)
    fakes.environments.create_fail = (code, message)
    fleet = _fleet(endpoint, warm_create_budget=1, strategy="naive")
    try:
        with pytest.raises(SandboxStartError) as exc_info:
            fleet.set_pool_replicas(IMG, 3)
        _check_err(exc_info.value)
        assert fakes.environments.call_log.count("create") == 1

        _reset_env_fake(fakes)
        fakes.environments.create_fail = (code, message)
        with pytest.raises(SandboxStartError) as exc_info:
            fleet.warm_images([IMG], replicas=2)
        _check_err(exc_info.value)
        assert fakes.environments.call_log.count("create") == 1

        _reset_env_fake(fakes)
        fakes.environments.create_fail = (code, message)
        fleet.load_tasks([Task(id="t-setup-1", image=IMG), Task(id="t-setup-2", image=IMG)])
        with pytest.raises(SandboxStartError) as exc_info:
            fleet.setup()
        _check_err(exc_info.value)
        assert fakes.environments.call_log.count("create") == 1

        # LookaheadWarmer records the error in WarmReport.errors, or raises with fail_fast=True.
        _reset_env_fake(fakes)
        fakes.environments.create_fail = (code, message)
        warmer = LookaheadWarmer(fleet)
        report = warmer.add(0, {IMG: 2}, wait=True)
        assert not report.ok
        assert IMG in report.errors
        assert isinstance(report.errors[IMG], SandboxStartError)
        _check_err(report.errors[IMG])
        assert report.changes == {}
        assert warmer.requested == {}
        assert fakes.environments.call_log.count("create") == 1

        _reset_env_fake(fakes)
        fakes.environments.create_fail = (code, message)
        fast_warmer = LookaheadWarmer(fleet, fail_fast=True)
        with pytest.raises(SandboxStartError) as exc_info:
            fast_warmer.add(0, {IMG: 2}, wait=True)
        _check_err(exc_info.value)
    finally:
        fleet.close()


async def _assert_warm_pool_refusal_deletes_sibling_and_beats_retryable(
    refusal: BaseException,
) -> None:
    for mode in ("reap", "drain"):
        for wait in (True, False):
            both_entered = asyncio.Event()
            release = asyncio.Event()

            async def _on_create(
                _actor_id: str,
                idx: int,
                _kwargs: dict[str, Any],
                _entered: asyncio.Event = both_entered,
                _release: asyncio.Event = release,
            ) -> None:
                if idx == 2:
                    _entered.set()
                await _release.wait()
                if idx == 2:
                    raise refusal

            fake_client = _ScriptedClient(_on_create)
            driver = SubstrateBackendDriver(client=fake_client)
            warm_task = asyncio.create_task(
                driver.warm_pool_async("tmpl", 2, wait=wait, run_id="run-1")
            )
            await asyncio.wait_for(both_entered.wait(), timeout=2.0)
            if mode == "reap":
                await driver.reap_async("run-1")
            else:
                await driver.unwarm_pool_async("tmpl")
            release.set()
            with pytest.raises(SandboxStartError) as exc_info:
                await warm_task
            assert exc_info.value.retryable is False, (mode, wait)
            assert exc_info.value.__cause__ is refusal, (mode, wait)
            assert fake_client.live == set(), (mode, wait)
            assert len(fake_client.deleted) == 1, (mode, wait)
            assert driver._owned_actors == {}, (mode, wait)
            assert driver._warm_inflight == {}, (mode, wait)
            assert driver._warm_paused_pool == {}, (mode, wait)

    # Task 0 fails with a retryable NotFoundError and task 1 fails with a non-retryable refusal.
    # warm_pool raises the non-retryable refusal instead of masking it behind task 0.
    both_entered = asyncio.Event()

    async def _mixed_create(_actor_id: str, idx: int, _kwargs: dict[str, Any]) -> None:
        if idx == 2:
            both_entered.set()
        await both_entered.wait()
        if idx == 1:
            raise NotFoundError("template missing")
        raise refusal

    driver = SubstrateBackendDriver(client=_ScriptedClient(_mixed_create))
    with pytest.raises(SandboxStartError) as exc_info:
        await driver.warm_pool_async("tmpl", 2, run_id="run-1")
    assert exc_info.value.retryable is False
    assert exc_info.value.__cause__ is refusal
    assert driver._warm_inflight == {}


# --- FL-111: RESOURCE_EXHAUSTED quota refusal -------------------------------- #


async def test_fl111_quota_refusal_stops_acquire_without_retry(
    fake_stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FL-111: unmarked RESOURCE_EXHAUSTED stops cold acquire once with retryable=False."""
    client, fakes = fake_stack
    aio = _AsyncioProxy()
    monkeypatch.setattr(substrate, "asyncio", aio)
    subphases = _spy_subphases(monkeypatch)

    cases = [
        ("quota", QUOTA_MSG, Task(id="t-quota", image=IMG)),
        ("other", "rate limit exceeded on create", Task(id="t-other", image=IMG)),
        (
            "already-exists-text",
            "quota exhausted; template already exists in another check",
            Task(id="t-ae", image=IMG),
        ),
        ("direct-template", QUOTA_MSG, Task(id="t-direct", image=IMG, template=DERIVED_TMPL)),
    ]

    def _run() -> None:
        fleet = _fleet(client.endpoint)
        try:
            for label, msg, task in cases:
                _reset_env_fake(fakes)
                aio.sleeps.clear()
                subphases.clear()
                fakes.environments.create_fail = (grpc.StatusCode.RESOURCE_EXHAUSTED, msg)

                with pytest.raises(SandboxStartError) as exc_info:
                    fleet.acquire(task)

                exc = exc_info.value
                assert exc.retryable is False, label
                assert exc.reason is None, label
                assert msg in str(exc), label
                assert isinstance(exc.__cause__, RpcError), label
                assert exc.__cause__.code == grpc.StatusCode.RESOURCE_EXHAUSTED, label
                assert fakes.environments.call_log.count("create") == 1, label
                if task.template is not None:
                    assert fakes.environments.last_create_request.rootfs_image == "", label
                assert aio.sleeps == [], label
                wire = _wire_claims(subphases)
                assert [(p, st, src) for p, _, st, src in wire] == [
                    ("wire_claim", "error", "cold_create")
                ], label
                assert fleet.backend._owned_actors == {}, label
                assert fleet.backend._inflight_cold_creates == 0, label
                assert fleet._active_handles == {}, label
                assert fakes.environments.environments == {}, label
                rebuilt = pickle.loads(pickle.dumps(exc))
                assert rebuilt.retryable is False, label
                assert rebuilt.reason is None, label
                assert msg in str(rebuilt), label
                assert classify_fault(exc, FAULT_PHASE_BEFORE_EPISODE) == (
                    FAULT_TIER_BEFORE_EPISODE,
                    FAULT_CAT_OTHER,
                ), label

            # UNAVAILABLE followed by RESOURCE_EXHAUSTED stops on attempt 2.
            _reset_env_fake(fakes)
            aio.sleeps.clear()
            subphases.clear()
            fakes.environments.create_fail_queue = [
                (grpc.StatusCode.UNAVAILABLE, DELETING_MSG),
                (grpc.StatusCode.RESOURCE_EXHAUSTED, QUOTA_MSG),
            ]
            with pytest.raises(SandboxStartError) as exc_info:
                fleet.acquire(Task(id="t-after-unavail", image=IMG))
            exc = exc_info.value
            assert exc.retryable is False
            assert QUOTA_MSG in str(exc)
            assert isinstance(exc.__cause__, RpcError)
            assert exc.__cause__.code == grpc.StatusCode.RESOURCE_EXHAUSTED
            assert fakes.environments.call_log.count("create") == 2
            assert aio.sleeps == pytest.approx([0.05])
            assert [(p, st, src) for p, _, st, src in _wire_claims(subphases)] == [
                ("wire_claim", "error", "cold_create")
            ]
            assert fleet.backend._owned_actors == {}
            assert fleet.backend._inflight_cold_creates == 0
        finally:
            fleet.close()

        # With time_to_live_s enabled, a refused create is neither owned nor tracked.
        _reset_env_fake(fakes)
        fakes.environments.environment_store = True
        fakes.environments.create_fail = (grpc.StatusCode.RESOURCE_EXHAUSTED, QUOTA_MSG)
        ttl_fleet = _fleet(client.endpoint, time_to_live_s=120.0)
        try:
            with pytest.raises(SandboxStartError) as exc_info:
                ttl_fleet.acquire(Task(id="t-ttl", image=IMG))
            assert exc_info.value.retryable is False
            assert fakes.environments.call_log.count("create") == 1
            assert ttl_fleet.backend._owned_actors == {}
            assert ttl_fleet.backend._ttl._entries == {}
        finally:
            ttl_fleet.close()

    await asyncio.to_thread(_run)


async def test_fl111_quota_refusal_fails_warm_pool_and_stops_queued(fake_stack) -> None:
    """FL-111: RESOURCE_EXHAUSTED in warm_pool stops queued creates and raises retryable=False."""
    client, fakes = fake_stack
    await asyncio.to_thread(
        _assert_warm_pool_refusal,
        client.endpoint,
        fakes,
        code=grpc.StatusCode.RESOURCE_EXHAUSTED,
        message=QUOTA_MSG,
        cause_type=RpcError,
    )
    await _assert_warm_pool_refusal_deletes_sibling_and_beats_retryable(
        RpcError(QUOTA_MSG, code=grpc.StatusCode.RESOURCE_EXHAUSTED)
    )


async def test_fl111_quota_refusal_fleet_run_and_telemetry(
    fake_stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FL-111: SandboxFleet.run stores the refusal and records (tier1_before_episode, other)."""
    client, fakes = fake_stack
    faults = _spy_client_faults(monkeypatch)
    fakes.environments.create_fail = (grpc.StatusCode.RESOURCE_EXHAUSTED, QUOTA_MSG)

    def _run() -> None:
        fleet = _fleet(client.endpoint, strategy="none")
        try:
            fleet.load_tasks([Task(id="t-run", image=IMG)])
            results = fleet.run(lambda _t, _sb: "ok", concurrency=1)
            assert len(results) == 1
            exc = results[0]
            assert isinstance(exc, SandboxStartError)
            assert exc.retryable is False
            assert QUOTA_MSG in str(exc)
            assert fakes.environments.call_log.count("create") == 1

            assert fleet.report is not None
            fc = fleet.report.fault_classification
            assert fc["all_rollouts"] == 1
            assert fc["tier1_dropped"] == 1
            assert fc["infra_dropped"] == 1
            assert fc["infra_fault_rate"] == 1.0
            assert fc["meets_target"] is False
            assert [
                (c["tier"], c["category"], c["dropped"]) for c in fc["categories"]
            ] == [(FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_OTHER, 1)]
        finally:
            fleet.close()

    await asyncio.to_thread(_run)
    assert faults.count(("acquire", FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_OTHER)) == 1
    assert faults.count(("create_environment", FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_OTHER)) == 1

    # Under the default sliding strategy, a warm_pool refusal tears down and raises before acquire
    # without entering fault_classification.
    def _run_sliding() -> None:
        _reset_env_fake(fakes)
        fakes.environments.create_fail_queue = [None]
        fakes.environments.create_fail = (grpc.StatusCode.RESOURCE_EXHAUSTED, QUOTA_MSG)
        fleet = _fleet(client.endpoint, strategy="sliding", warm_create_budget=1)
        try:
            fleet.load_tasks([Task(id="s-1", image=IMG), Task(id="s-2", image=IMG)])
            with pytest.raises(SandboxStartError) as exc_info:
                fleet.run(lambda _t, _sb: "ok", concurrency=1)
            assert exc_info.value.retryable is False
            assert QUOTA_MSG in str(exc_info.value)
            assert fleet.report is not None
            fc = fleet.report.fault_classification
            assert fc["all_rollouts"] == 0
            assert fc["infra_dropped"] == 0
            assert fc["categories"] == []
            assert fleet.backend._owned_actors == {}
            assert fakes.environments.environments == {}
        finally:
            fleet.close()

    await asyncio.to_thread(_run_sliding)


async def test_fl111_start_failure_trailer_and_other_rpc_errors_unchanged(
    fake_stack, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """FL-111: ate-env-start-failure trailers and other RpcError codes keep prior behavior."""
    client, fakes = fake_stack
    aio = _AsyncioProxy()
    monkeypatch.setattr(substrate, "asyncio", aio)

    trailers = [
        (grpc.StatusCode.RESOURCE_EXHAUSTED, "no worker has room", START_FAILURE_NO_CAPACITY),
        (grpc.StatusCode.FAILED_PRECONDITION, "crashed while waking", START_FAILURE_CRASHED),
    ]

    def _run() -> None:
        fleet = _fleet(client.endpoint)
        try:
            for code, msg, reason in trailers:
                _reset_env_fake(fakes)
                aio.sleeps.clear()
                fakes.environments.create_start_failure = (code, msg, reason)
                with pytest.raises(SandboxStartError) as exc_info:
                    fleet.acquire(Task(id=f"t-{reason}", image=IMG))
                exc = exc_info.value
                assert exc.retryable is True, reason
                assert isinstance(exc.__cause__, SandboxStartError), reason
                assert exc.__cause__.reason == reason, reason
                assert fakes.environments.call_log.count("create") == 4, reason
                assert aio.sleeps == pytest.approx([0.05, 0.10, 0.15]), reason

                _reset_env_fake(fakes)
                fakes.environments.create_start_failure = (code, msg, reason)
                caplog.clear()
                with caplog.at_level(logging.WARNING, logger="ate_env_rl.backend.substrate"):
                    fleet.warm_image(IMG, replicas=2)
                assert fakes.environments.call_log.count("create") == 2, reason
                assert fleet.pool_size(IMG) == 0, reason
                assert fleet.backend._warm_inflight == {}, reason
                assert (
                    sum(
                        1
                        for rec in caplog.records
                        if rec.levelno == logging.WARNING and msg in rec.getMessage()
                    )
                    == 2
                ), reason

            # INTERNAL still retries and succeeds on a later attempt.
            _reset_env_fake(fakes)
            aio.sleeps.clear()
            fakes.environments.create_fail_queue = [
                (grpc.StatusCode.INTERNAL, "transient internal error"),
                None,
            ]
            handle = fleet.acquire(Task(id="t-internal", image=IMG))
            assert fakes.environments.call_log.count("create") == 2
            assert aio.sleeps == pytest.approx([0.05])
            fleet.release(handle)

            # ALREADY_EXISTS still treats the create as succeeded.
            _reset_env_fake(fakes)
            aio.sleeps.clear()
            fakes.environments.create_fail = (
                grpc.StatusCode.ALREADY_EXISTS,
                "environment already exists",
            )
            handle = fleet.acquire(Task(id="t-exists", image=IMG))
            assert fakes.environments.call_log.count("create") == 1
            assert aio.sleeps == []
            fleet.release(handle)
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


# --- FL-112: UNAVAILABLE while a derived template is being deleted ---------- #


async def test_fl112_deleting_unavailable_retries_four_times_and_fails(
    fake_stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FL-112: UNAVAILABLE retries 4 times with no per-call deadline and maps to transport_error."""
    client, fakes = fake_stack
    aio = _AsyncioProxy()
    monkeypatch.setattr(substrate, "asyncio", aio)
    subphases = _spy_subphases(monkeypatch)

    def _run() -> None:
        fleet = _fleet(client.endpoint)
        try:
            fakes.environments.create_fail = (grpc.StatusCode.UNAVAILABLE, DELETING_MSG)
            with pytest.raises(SandboxStartError) as exc_info:
                fleet.acquire(Task(id="t-del", image=IMG))
            exc = exc_info.value
            assert exc.retryable is True
            assert exc.reason is None
            assert DELETING_MSG in str(exc)
            assert isinstance(exc.__cause__, RpcError)
            assert exc.__cause__.code == grpc.StatusCode.UNAVAILABLE
            assert fakes.environments.call_log.count("create") == 4
            assert len(set(fakes.environments.create_ids)) == 1
            assert fakes.environments.create_deadlines == [None, None, None, None]
            assert aio.sleeps == pytest.approx([0.05, 0.10, 0.15])
            assert aio.wait_for_timeouts == [180.0]
            assert [(p, st, src) for p, _, st, src in _wire_claims(subphases)] == [
                ("wire_claim", "error", "cold_create")
            ]
            assert fleet.backend._owned_actors == {}
            assert fleet.backend._inflight_cold_creates == 0
            assert classify_fault(exc, FAULT_PHASE_BEFORE_EPISODE) == (
                FAULT_TIER_BEFORE_EPISODE,
                FAULT_CAT_TRANSPORT_ERROR,
            )

            # __cause__ is the fourth (last) RpcError.
            _reset_env_fake(fakes)
            fourth_msg = f"{DELETING_MSG} (attempt 4)"
            fakes.environments.create_fail_queue = [
                (grpc.StatusCode.UNAVAILABLE, DELETING_MSG),
                (grpc.StatusCode.UNAVAILABLE, DELETING_MSG),
                (grpc.StatusCode.UNAVAILABLE, DELETING_MSG),
                (grpc.StatusCode.UNAVAILABLE, fourth_msg),
            ]
            with pytest.raises(SandboxStartError) as exc_info:
                fleet.acquire(Task(id="t-last", image=IMG))
            assert isinstance(exc_info.value.__cause__, RpcError)
            assert fourth_msg in str(exc_info.value.__cause__)
            assert fourth_msg in str(exc_info.value)
        finally:
            fleet.close()

    await asyncio.to_thread(_run)

    # Simulated four 30 s server waits plus 0.30 s backoff record 120.3 s on the fake clock,
    # and acquire_async passes the 180 s default timeout to asyncio.wait_for.
    clock = _TimeProxy()
    timed_aio = _AsyncioProxy(clock=clock)
    monkeypatch.setattr(substrate, "time", clock)
    monkeypatch.setattr(substrate, "asyncio", timed_aio)
    subphases.clear()
    raised: list[RpcError] = []

    async def _slow_deleting(_actor_id: str, _idx: int, _kwargs: dict[str, Any]) -> None:
        clock.now += 30.0
        err = RpcError(DELETING_MSG, code=grpc.StatusCode.UNAVAILABLE)
        raised.append(err)
        raise err

    driver = SubstrateBackendDriver(client=_ScriptedClient(_slow_deleting))
    with pytest.raises(SandboxStartError) as exc_info:
        await driver.acquire_async("ate-env-base", "run-1", rootfs_image=IMG)
    assert len(raised) == 4
    assert exc_info.value.__cause__ is raised[-1]
    assert classify_fault(exc_info.value, FAULT_PHASE_BEFORE_EPISODE) == (
        FAULT_TIER_BEFORE_EPISODE,
        FAULT_CAT_TRANSPORT_ERROR,
    )
    assert timed_aio.sleeps == pytest.approx([0.05, 0.10, 0.15])
    assert timed_aio.wait_for_timeouts == [180.0]
    wire = _wire_claims(subphases)
    assert len(wire) == 1
    phase, elapsed, status, source = wire[0]
    assert (phase, status, source) == ("wire_claim", "error", "cold_create")
    assert elapsed == pytest.approx(120.3)
    assert driver._owned_actors == {}
    assert driver._inflight_cold_creates == 0


async def test_fl112_deleting_unavailable_succeeds_on_later_attempt(
    fake_stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FL-112: three UNAVAILABLE responses followed by success return the sandbox."""
    client, fakes = fake_stack
    aio = _AsyncioProxy()
    monkeypatch.setattr(substrate, "asyncio", aio)
    subphases = _spy_subphases(monkeypatch)
    fakes.environments.create_fail_queue = [
        (grpc.StatusCode.UNAVAILABLE, DELETING_MSG),
        (grpc.StatusCode.UNAVAILABLE, DELETING_MSG),
        (grpc.StatusCode.UNAVAILABLE, DELETING_MSG),
        None,
    ]

    def _run() -> None:
        fleet = _fleet(client.endpoint)
        try:
            handle = fleet.acquire(Task(id="t-recover", image=IMG))
            assert fakes.environments.call_log.count("create") == 4
            assert fakes.environments.create_ids == [handle.sandbox_id] * 4
            assert aio.sleeps == pytest.approx([0.05, 0.10, 0.15])
            assert [(p, st, src) for p, _, st, src in _wire_claims(subphases)] == [
                ("wire_claim", "ok", "cold_create")
            ]
            assert (ATESPACE, handle.sandbox_id) in fakes.environments.environments
            assert fleet.backend._inflight_cold_creates == 0
            fleet.release(handle)
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl112_deleting_unavailable_records_transport_error_in_run_report(
    fake_stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FL-112: 4 UNAVAILABLE failures count as transport_error against infra_fault_rate."""
    client, fakes = fake_stack
    monkeypatch.setattr(substrate, "asyncio", _AsyncioProxy())
    faults = _spy_client_faults(monkeypatch)
    fakes.environments.create_fail_queue = [None]
    fakes.environments.create_fail = (grpc.StatusCode.UNAVAILABLE, DELETING_MSG)

    def _run() -> None:
        fleet = _fleet(client.endpoint, strategy="none")
        try:
            fleet.load_tasks([Task(id="t-ok", image=IMG), Task(id="t-fail", image=IMG)])
            results = fleet.run(lambda task, _sb: task.id, concurrency=1)
            assert results[0] == "t-ok"
            assert isinstance(results[1], SandboxStartError)
            assert results[1].retryable is True
            assert DELETING_MSG in str(results[1])
            assert fakes.environments.call_log.count("create") == 5

            assert fleet.report is not None
            fc = fleet.report.fault_classification
            assert fc["all_rollouts"] == 2
            assert fc["tier1_dropped"] == 1
            assert fc["infra_dropped"] == 1
            assert fc["infra_fault_rate"] == pytest.approx(0.5)
            assert fc["meets_target"] is False
            assert [
                (c["tier"], c["category"], c["dropped"]) for c in fc["categories"]
            ] == [(FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_TRANSPORT_ERROR, 1)]
        finally:
            fleet.close()

    await asyncio.to_thread(_run)
    assert faults.count(("acquire", FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_TRANSPORT_ERROR)) == 1
    assert (
        faults.count(("create_environment", FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_TRANSPORT_ERROR))
        == 4
    )


async def test_fl112_deleting_unavailable_records_fault_metrics_and_spans(
    spans, fake_stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FL-112: fault counter and acquire spans record transport_error (other for FL-111/FL-113)."""
    client, fakes = fake_stack
    monkeypatch.setattr(substrate, "asyncio", _AsyncioProxy())
    reg = _isolated_client_faults(monkeypatch)

    def _run_case(
        fleet: SandboxFleet,
        code: grpc.StatusCode,
        msg: str,
        expected_category: str,
        expected_detail: str,
        expected_creates: int,
    ) -> None:
        _reset_env_fake(fakes)
        spans.clear()
        fakes.environments.create_fail = (code, msg)
        with pytest.raises(SandboxStartError):
            fleet.acquire(Task(id=f"t-{code.name}", image=IMG))
        by_name = _by_name(spans.get_finished_spans())
        for span_name in ("ate_env_fleet.acquire", "ate_env_client.acquire"):
            (sp,) = by_name[span_name]
            assert sp.attributes["ate_env.fault.tier"] == FAULT_TIER_BEFORE_EPISODE, span_name
            assert sp.attributes["ate_env.fault.category"] == expected_category, span_name
            assert sp.attributes["ate_env.fault.detail"] == expected_detail, span_name
        create_spans = by_name["ate_env_client.create_environment"]
        assert len(create_spans) == expected_creates
        for sp in create_spans:
            assert sp.attributes["ate_env.fault.tier"] == FAULT_TIER_BEFORE_EPISODE
            assert sp.attributes["ate_env.fault.category"] == expected_category
            assert "ate_env.fault.detail" in sp.attributes

    def _run() -> None:
        fleet = _fleet(
            client.endpoint,
            tracing=TracerConfig(enable_tracing=True),
            observability=ObservabilityConfig(enable_metrics=False),
        )
        try:
            _run_case(
                fleet,
                grpc.StatusCode.UNAVAILABLE,
                DELETING_MSG,
                FAULT_CAT_TRANSPORT_ERROR,
                "SandboxStartError(cause=RpcError, cause_code=UNAVAILABLE)",
                4,
            )
            expected: dict[tuple[str, str, str], float] = {
                ("acquire", FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_TRANSPORT_ERROR): 1.0,
                ("create_environment", FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_TRANSPORT_ERROR): 4.0,
            }
            assert _client_fault_counts(reg) == expected

            _run_case(
                fleet,
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                QUOTA_MSG,
                FAULT_CAT_OTHER,
                "SandboxStartError(cause=RpcError, cause_code=RESOURCE_EXHAUSTED)",
                1,
            )
            expected[("acquire", FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_OTHER)] = 1.0
            expected[("create_environment", FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_OTHER)] = 1.0
            assert _client_fault_counts(reg) == expected

            _run_case(
                fleet,
                grpc.StatusCode.FAILED_PRECONDITION,
                GC_FAILED_MSG,
                FAULT_CAT_OTHER,
                "SandboxStartError(cause=FailedPreconditionError)",
                1,
            )
            expected[("acquire", FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_OTHER)] = 2.0
            expected[("create_environment", FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_OTHER)] = 2.0
            assert _client_fault_counts(reg) == expected
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl112_deleting_unavailable_shorter_timeout_is_create_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-112: timeout_s expiring mid-retry cancels, owns the actor, and maps to create_timeout."""
    entered_second = asyncio.Event()
    never = asyncio.Event()

    class _ExpireAfterSecond(_AsyncioProxy):
        async def wait_for(self, fut: Any, timeout: float | None) -> Any:
            self.wait_for_timeouts.append(timeout)
            task = asyncio.ensure_future(fut)
            await asyncio.wait_for(entered_second.wait(), timeout=5.0)
            return await asyncio.wait_for(task, timeout=0.0)

    aio = _ExpireAfterSecond()
    monkeypatch.setattr(substrate, "asyncio", aio)
    subphases = _spy_subphases(monkeypatch)

    async def _on_create(_actor_id: str, idx: int, _kwargs: dict[str, Any]) -> None:
        if idx == 1:
            raise RpcError(DELETING_MSG, code=grpc.StatusCode.UNAVAILABLE)
        entered_second.set()
        await never.wait()

    fake_client = _ScriptedClient(_on_create)
    driver = SubstrateBackendDriver(client=fake_client)
    with pytest.raises(SandboxStartError) as exc_info:
        await driver.acquire_async("ate-env-base", "run-1", rootfs_image=IMG, timeout_s=0.1)

    exc = exc_info.value
    assert aio.wait_for_timeouts == [0.1]
    assert entered_second.is_set()
    assert len(fake_client.creates) == 2
    assert len(set(fake_client.creates)) == 1
    assert exc.retryable is True
    assert isinstance(exc.__cause__, asyncio.TimeoutError)
    assert classify_fault(exc, FAULT_PHASE_BEFORE_EPISODE) == (
        FAULT_TIER_BEFORE_EPISODE,
        FAULT_CAT_CREATE_TIMEOUT,
    )
    assert [(p, st, src) for p, _, st, src in _wire_claims(subphases)] == [
        ("wire_claim", "error", "cold_create")
    ]
    assert {inst.run_id for inst in driver._owned_actors.values()} == {WARM_POOL_RUN_ID}
    assert driver._inflight_cold_creates == 0

    await driver.reap_async("run-2")
    assert driver._owned_actors == {}
    assert fake_client.deleted == [fake_client.creates[0]]


async def test_fl112_unavailable_with_already_exists_text_still_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-112: UNAVAILABLE saying "already exists" retries 4 times and never counts as created."""
    aio = _AsyncioProxy()
    monkeypatch.setattr(substrate, "asyncio", aio)
    subphases = _spy_subphases(monkeypatch)
    msg = "record already exists; backing service unavailable"
    raised: list[RpcError] = []

    async def _on_create(_actor_id: str, idx: int, _kwargs: dict[str, Any]) -> None:
        err = RpcError(f"{msg} (attempt {idx})", code=grpc.StatusCode.UNAVAILABLE)
        raised.append(err)
        raise err

    fake_client = _ScriptedClient(_on_create)
    driver = SubstrateBackendDriver(client=fake_client)
    with pytest.raises(SandboxStartError) as exc_info:
        await driver.acquire_async("ate-env-base", "run-1", rootfs_image=IMG)

    exc = exc_info.value
    assert len(fake_client.creates) == 4
    assert len(set(fake_client.creates)) == 1
    assert aio.sleeps == pytest.approx([0.05, 0.10, 0.15])
    assert exc.retryable is True
    assert exc.reason is None
    assert exc.__cause__ is raised[-1]
    assert f"{msg} (attempt 4)" in str(exc)
    assert classify_fault(exc, FAULT_PHASE_BEFORE_EPISODE) == (
        FAULT_TIER_BEFORE_EPISODE,
        FAULT_CAT_TRANSPORT_ERROR,
    )
    assert [(p, st, src) for p, _, st, src in _wire_claims(subphases)] == [
        ("wire_claim", "error", "cold_create")
    ]
    assert driver._owned_actors == {}
    assert driver._inflight_cold_creates == 0
    assert fake_client.live == set()


async def test_fl112_deleting_unavailable_warm_pool_logs_and_skips(
    fake_stack, caplog: pytest.LogCaptureFixture
) -> None:
    """FL-112: UNAVAILABLE in warm_pool tries once per replica, warns, and skips without raising."""
    client, fakes = fake_stack
    fakes.environments.create_fail = (grpc.StatusCode.UNAVAILABLE, DELETING_MSG)

    def _run() -> None:
        fleet = _fleet(client.endpoint)
        try:
            with caplog.at_level(logging.WARNING, logger="ate_env_rl.backend.substrate"):
                fleet.warm_image(IMG, replicas=2)
            assert fakes.environments.call_log.count("create") == 2
            warnings = [
                rec
                for rec in caplog.records
                if rec.levelno == logging.WARNING and DELETING_MSG in rec.getMessage()
            ]
            assert len(warnings) == 2
            assert fleet.pool_size(IMG) == 0
            assert fleet.backend._warm_inflight == {}
            assert fleet.backend._owned_actors == {}
            assert fakes.environments.environments == {}
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


# --- FL-113: gc=failed FailedPreconditionError ------------------------------ #


async def test_fl113_gc_failed_acquire_keeps_message_and_is_non_retryable(
    fake_stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FL-113: gc=failed FailedPrecondition keeps the server message and sets retryable=False."""
    client, fakes = fake_stack
    aio = _AsyncioProxy()
    monkeypatch.setattr(substrate, "asyncio", aio)
    subphases = _spy_subphases(monkeypatch)

    cases = [
        ("5-tries", _gc_failed_msg(tries=5), Task(id="t-5", image=IMG)),
        ("10-tries", _gc_failed_msg(tries=10), Task(id="t-10", image=IMG)),
        ("direct-name", GC_FAILED_MSG, Task(id="t-direct", image=IMG, template=DERIVED_TMPL)),
    ]

    def _run() -> None:
        fleet = _fleet(client.endpoint, strategy="none")
        try:
            for label, msg, task in cases:
                _reset_env_fake(fakes)
                aio.sleeps.clear()
                subphases.clear()
                fakes.environments.create_fail = (grpc.StatusCode.FAILED_PRECONDITION, msg)

                with pytest.raises(SandboxStartError) as exc_info:
                    fleet.acquire(task)

                exc = exc_info.value
                assert exc.retryable is False, label
                assert exc.reason is None, label
                assert msg in str(exc), label
                assert "ActorTemplate" not in str(exc), label
                assert "invalid or does not exist" not in str(exc), label
                assert isinstance(exc.__cause__, FailedPreconditionError), label
                assert fakes.environments.call_log.count("create") == 1, label
                if task.template is not None:
                    assert fakes.environments.last_create_request.rootfs_image == "", label
                assert aio.sleeps == [], label
                assert [(p, st, src) for p, _, st, src in _wire_claims(subphases)] == [
                    ("wire_claim", "error", "cold_create")
                ], label
                assert fleet.backend._owned_actors == {}, label
                assert fleet.backend._inflight_cold_creates == 0, label
                assert fleet._active_handles == {}, label
                rebuilt = pickle.loads(pickle.dumps(exc))
                assert rebuilt.retryable is False, label
                assert rebuilt.reason is None, label
                assert msg in str(rebuilt), label
                assert classify_fault(exc, FAULT_PHASE_BEFORE_EPISODE) == (
                    FAULT_TIER_BEFORE_EPISODE,
                    FAULT_CAT_OTHER,
                ), label

            # UNAVAILABLE followed by gc=failed stops on attempt 2.
            _reset_env_fake(fakes)
            aio.sleeps.clear()
            subphases.clear()
            fakes.environments.create_fail_queue = [
                (grpc.StatusCode.UNAVAILABLE, DELETING_MSG),
                (grpc.StatusCode.FAILED_PRECONDITION, GC_FAILED_MSG),
            ]
            with pytest.raises(SandboxStartError) as exc_info:
                fleet.acquire(Task(id="t-after-unavail", image=IMG))
            exc = exc_info.value
            assert exc.retryable is False
            assert GC_FAILED_MSG in str(exc)
            assert "ActorTemplate" not in str(exc)
            assert isinstance(exc.__cause__, FailedPreconditionError)
            assert fakes.environments.call_log.count("create") == 2
            assert aio.sleeps == pytest.approx([0.05])
            assert [(p, st, src) for p, _, st, src in _wire_claims(subphases)] == [
                ("wire_claim", "error", "cold_create")
            ]

            # SandboxFleet.run records (tier1_before_episode, other) in RunReport.
            _reset_env_fake(fakes)
            fakes.environments.create_fail = (grpc.StatusCode.FAILED_PRECONDITION, GC_FAILED_MSG)
            fleet.load_tasks([Task(id="t-run", image=IMG)])
            results = fleet.run(lambda _t, _sb: "ok", concurrency=1)
            assert len(results) == 1
            assert isinstance(results[0], SandboxStartError)
            assert results[0].retryable is False
            assert fleet.report is not None
            fc = fleet.report.fault_classification
            assert fc["all_rollouts"] == 1
            assert fc["tier1_dropped"] == 1
            assert fc["infra_dropped"] == 1
            assert fc["infra_fault_rate"] == 1.0
            assert fc["meets_target"] is False
            assert [
                (c["tier"], c["category"], c["dropped"]) for c in fc["categories"]
            ] == [(FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_OTHER, 1)]
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl113_gc_failed_precedes_labels_and_ttl_store_check(fake_stack) -> None:
    """FL-113: gc=failed stays non-retryable when labels/TTL are on and names contain 'labels'."""
    client, fakes = fake_stack
    msg = _gc_failed_msg(template="my-labels-0123456789ab", atespace="labels")
    fakes.environments.environment_store = True

    def _run() -> None:
        fleet = _fleet(
            client.endpoint,
            label_environments=True,
            time_to_live_s=120.0,
            warm_create_budget=1,
        )
        try:
            for call in (
                lambda: fleet.acquire(Task(id="t-lbl", image=IMG)),
                lambda: fleet.warm_image(IMG, replicas=3),
            ):
                _reset_env_fake(fakes)
                fakes.environments.create_fail = (grpc.StatusCode.FAILED_PRECONDITION, msg)
                with pytest.raises(SandboxStartError) as exc_info:
                    call()
                exc = exc_info.value
                assert exc.retryable is False
                assert exc.reason is None
                assert msg in str(exc)
                assert "with time_to_live=" not in str(exc)
                assert "ActorTemplate" not in str(exc)
                assert isinstance(exc.__cause__, FailedPreconditionError)
                assert fakes.environments.call_log.count("create") == 1
                assert fleet.backend._owned_actors == {}
                assert fleet.backend._ttl._entries == {}
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl113_gc_failed_fails_warm_pool_and_stops_queued(fake_stack) -> None:
    """FL-113: gc=failed in warm_pool stops queued creates and raises retryable=False."""
    client, fakes = fake_stack
    await asyncio.to_thread(
        _assert_warm_pool_refusal,
        client.endpoint,
        fakes,
        code=grpc.StatusCode.FAILED_PRECONDITION,
        message=GC_FAILED_MSG,
        cause_type=FailedPreconditionError,
        forbid_actor_template=True,
    )
    await _assert_warm_pool_refusal_deletes_sibling_and_beats_retryable(
        FailedPreconditionError(GC_FAILED_MSG)
    )


async def test_fl113_other_failed_preconditions_and_not_found_unchanged(fake_stack) -> None:
    """FL-113: TG-44, near-misses, NotFoundError, and store-off errors stay retryable=True."""
    client, fakes = fake_stack
    digest_collision = (
        f'actor template "{DERIVED_TMPL}" exists but runs "{OTHER_IMG}", not "{IMG}"; '
        "delete it or use another base template"
    )
    template_error_cases: list[tuple[str, grpc.StatusCode, str, Task]] = [
        (
            "tg44-direct-gone",
            grpc.StatusCode.FAILED_PRECONDITION,
            DIRECT_GONE_MSG,
            Task(id="t-tg44", image=IMG, template=DERIVED_TMPL),
        ),
        (
            "missing-base",
            grpc.StatusCode.FAILED_PRECONDITION,
            (
                'base actor template "ate-env-base" not found in atespace "ate-env"; '
                "register it first (ate-env manifest template)"
            ),
            Task(id="t-base", image=IMG),
        ),
        (
            "digest-collision",
            grpc.StatusCode.FAILED_PRECONDITION,
            digest_collision,
            Task(id="t-digest", image=IMG),
        ),
        (
            "prefixed",
            grpc.StatusCode.FAILED_PRECONDITION,
            f"upstream: {GC_FAILED_MSG}",
            Task(id="t-prefix", image=IMG),
        ),
        (
            "trailing-newline",
            grpc.StatusCode.FAILED_PRECONDITION,
            f"{GC_FAILED_MSG}\n",
            Task(id="t-nl", image=IMG),
        ),
        (
            "not-found",
            grpc.StatusCode.NOT_FOUND,
            GC_FAILED_MSG,
            Task(id="t-nf", image=IMG),
        ),
    ]

    def _run() -> None:
        fleet = _fleet(client.endpoint)
        try:
            for label, code, msg, task in template_error_cases:
                expected_cause = (
                    NotFoundError if code == grpc.StatusCode.NOT_FOUND else FailedPreconditionError
                )
                for path, call in (
                    ("acquire", lambda t=task: fleet.acquire(t)),
                    ("warm_pool", lambda: fleet.warm_image(IMG, replicas=1)),
                ):
                    _reset_env_fake(fakes)
                    fakes.environments.create_fail = (code, msg)
                    with pytest.raises(SandboxStartError) as exc_info:
                        call()
                    exc = exc_info.value
                    assert exc.retryable is True, (label, path)
                    assert "ActorTemplate '" in str(exc), (label, path)
                    assert "invalid or does not exist" in str(exc), (label, path)
                    assert isinstance(exc.__cause__, expected_cause), (label, path)
                    assert fakes.environments.call_log.count("create") == 1, (label, path)
        finally:
            fleet.close()

        # FL-37 (time_to_live) and FL-60 (labels) store-off refusals stay retryable without
        # blaming ActorTemplate.
        for label, cfg_kwargs, needle in (
            ("fl37-ttl", {"time_to_live_s": 120.0}, "time_to_live"),
            ("fl60-labels", {"label_environments": True}, "labels"),
        ):
            _reset_env_fake(fakes)
            fakes.environments.environment_store = True
            store_fleet = _fleet(client.endpoint, **cfg_kwargs)
            try:
                store_fleet.preflight()
                fakes.environments.environment_store = False
                for path, call in (
                    ("acquire", lambda f=store_fleet: f.acquire(Task(id="t-store", image=IMG))),
                    ("warm_pool", lambda f=store_fleet: f.warm_image(IMG, replicas=1)),
                ):
                    _reset_env_fake(fakes)
                    with pytest.raises(SandboxStartError) as exc_info:
                        call()
                    exc = exc_info.value
                    assert exc.retryable is True, (label, path)
                    assert "ActorTemplate" not in str(exc), (label, path)
                    assert needle in str(exc).lower(), (label, path)
                    assert isinstance(exc.__cause__, FailedPreconditionError), (label, path)
                    assert fakes.environments.call_log.count("create") == 1, (label, path)
            finally:
                store_fleet.close()

    await asyncio.to_thread(_run)

    # Pure syntax near-misses checked directly on FailedPreconditionError, independent of gRPC
    # message encoding.
    near_misses = [
        ("trailing-newline", f"{GC_FAILED_MSG}\n"),
        ("trailing-text", f"{GC_FAILED_MSG} extra"),
        ("zero-tries", _gc_failed_msg(tries=0)),
        ("leading-zero-tries", _gc_failed_msg(tries="05")),
        ("non-ascii-tries", _gc_failed_msg(tries="\u0665")),
        (
            "empty-template",
            _gc_failed_msg(template="", record=f"ate-env-tmpl.{ATESPACE}.{DERIVED_TMPL}"),
        ),
        ("mismatched-name", _gc_failed_msg(record=f"ate-env-tmpl.{ATESPACE}.other-tmpl")),
        ("uppercase-template", _gc_failed_msg(template="Bad-Tmpl")),
        ("uppercase-atespace", _gc_failed_msg(atespace="Bad-Ns")),
        ("underscore-template", _gc_failed_msg(template="time_to_live")),
        ("leading-hyphen-template", _gc_failed_msg(template="-bad")),
        ("too-long-template", _gc_failed_msg(template="a" * 64)),
        ("wrong-prefix", _gc_failed_msg(record=f"other.{ATESPACE}.{DERIVED_TMPL}")),
        ("missing-dot", _gc_failed_msg(record=f"ate-env-tmpl.{DERIVED_TMPL}")),
        ("extra-dot", _gc_failed_msg(record=f"ate-env-tmpl.a.b.{DERIVED_TMPL}")),
        (
            "missing-record-clause",
            f'derived template "{DERIVED_TMPL}" could not be deleted after 5 tries',
        ),
        ("actor-subject", GC_FAILED_MSG.replace("derived template", "actor", 1)),
    ]
    for label, bad in near_misses:
        assert not substrate._is_template_gc_failed_error(FailedPreconditionError(bad)), label


def test_fl113_gc_failed_regex_matches_server_go() -> None:
    """FL-113: pin _TEMPLATE_GC_FAILED_RE to errTemplateGCFailed and TemplateObjectName in Go."""
    repo_root = Path(__file__).resolve().parents[3]
    record_go = repo_root / "internal" / "apiservice" / "templaterecord.go"
    templates_go = repo_root / "internal" / "envstore" / "templates.go"
    if not record_go.exists() or not templates_go.exists():
        pytest.skip("server Go files not present outside monorepo checkout")

    record_src = record_go.read_text()
    templates_src = templates_go.read_text()

    tries_m = re.search(r"\btemplateGCDeleteTries\s*=\s*(\d+)\b", record_src)
    assert tries_m is not None, "expected templateGCDeleteTries in templaterecord.go"
    fn_m = re.search(
        r"func errTemplateGCFailed\(atespace, name string\) error \{\s*"
        r'return status\.Errorf\(codes\.FailedPrecondition,\s*"([^"]+)",\s*'
        r"name, templateGCDeleteTries, envstore\.TemplateObjectName\(atespace, name\)\)\s*\}",
        record_src,
    )
    assert fn_m is not None, "expected errTemplateGCFailed in templaterecord.go"
    prefix_m = re.search(r'\btemplateObjectPrefix\s*=\s*"([^"]+)"', templates_src)
    assert prefix_m is not None, "expected templateObjectPrefix in templates.go"
    assert 'return templateObjectPrefix + atespace + "." + template' in templates_src

    record_name = f"{prefix_m.group(1)}{ATESPACE}.{DERIVED_TMPL}"
    rendered = (
        fn_m.group(1)
        .replace("%q", f'"{DERIVED_TMPL}"', 1)
        .replace("%d", tries_m.group(1), 1)
        .replace("%s", record_name, 1)
    )
    assert rendered == GC_FAILED_MSG
    assert substrate._is_template_gc_failed_error(FailedPreconditionError(rendered))

    gone_m = re.search(
        r"func errDirectTemplateGone\(atespace, name string\) error \{\s*"
        r'return status\.Errorf\(codes\.FailedPrecondition,\s*"([^"]+)",\s*name, atespace\)\s*\}',
        record_src,
    )
    assert gone_m is not None, "expected errDirectTemplateGone in templaterecord.go"
    gone = gone_m.group(1).replace("%q", f'"{DERIVED_TMPL}"', 1).replace("%q", f'"{ATESPACE}"', 1)
    assert gone == DIRECT_GONE_MSG
    assert not substrate._is_template_gc_failed_error(FailedPreconditionError(gone))


# --- FL-114: AsyncSandboxFleet parity --------------------------------------- #


async def test_fl114_async_fleet_quota_and_gc_failed_match_sync(
    fake_stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FL-114: AsyncSandboxFleet matches FL-111 and FL-113 and re-raises in run()."""
    client, fakes = fake_stack
    aio = _AsyncioProxy()
    monkeypatch.setattr(substrate, "asyncio", aio)
    faults = _spy_client_faults(monkeypatch)
    subphases = _spy_subphases(monkeypatch)

    cases = [
        ("quota", grpc.StatusCode.RESOURCE_EXHAUSTED, QUOTA_MSG, RpcError, False),
        (
            "gc-failed",
            grpc.StatusCode.FAILED_PRECONDITION,
            GC_FAILED_MSG,
            FailedPreconditionError,
            True,
        ),
    ]

    for label, code, msg, cause_type, forbid_actor_template in cases:
        cfg = FleetConfig(
            backend="substrate",
            endpoint=client.endpoint,
            strategy="none",
            warm_create_budget=1,
        )
        fleet = AsyncSandboxFleet(cfg)
        driver = fleet.backend

        def _check(
            exc: SandboxStartError,
            _label: str = label,
            _msg: str = msg,
            _ct: type[BaseException] = cause_type,
            _code: grpc.StatusCode = code,
            _f: bool = forbid_actor_template,
        ) -> None:
            _assert_refusal_err(
                exc,
                code=_code,
                message=_msg,
                cause_type=_ct,
                forbid_actor_template=_f,
                label=_label,
            )

        try:
            # acquire
            _reset_env_fake(fakes)
            aio.sleeps.clear()
            faults.clear()
            subphases.clear()
            fakes.environments.create_fail = (code, msg)
            with pytest.raises(SandboxStartError) as exc_info:
                await fleet.acquire(Task(id=f"a-{label}", image=IMG))
            _check(exc_info.value)
            assert fakes.environments.call_log.count("create") == 1
            assert aio.sleeps == []
            assert [(p, st, src) for p, _, st, src in _wire_claims(subphases)] == [
                ("wire_claim", "error", "cold_create")
            ]
            assert faults.count(("acquire", FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_OTHER)) == 1
            assert (
                faults.count(("create_environment", FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_OTHER))
                == 1
            )
            assert driver._owned_actors == {}

            # acquire_batch releases a succeeded sibling before re-raising the refusal.
            _reset_env_fake(fakes)
            fakes.environments.create_fail_queue = [None, (code, msg)]
            with pytest.raises(SandboxStartError) as exc_info:
                await fleet.acquire_batch(
                    [Task(id=f"b1-{label}", image=IMG), Task(id=f"b2-{label}", image=IMG)]
                )
            _check(exc_info.value)
            assert fakes.environments.call_log.count("create") == 2
            assert fakes.environments.environments == {}
            assert driver._owned_actors == {}

            # warm_image and set_pool_replicas stop after 1 create with warm_create_budget=1.
            _reset_env_fake(fakes)
            fakes.environments.create_fail = (code, msg)
            with pytest.raises(SandboxStartError) as exc_info:
                await fleet.warm_image(IMG, replicas=4)
            _check(exc_info.value)
            assert fakes.environments.call_log.count("create") == 1
            assert fleet.pool_size(IMG) == 0
            assert driver._warm_inflight == {}

            _reset_env_fake(fakes)
            fakes.environments.create_fail = (code, msg)
            with pytest.raises(SandboxStartError) as exc_info:
                await fleet.set_pool_replicas(IMG, 3)
            _check(exc_info.value)
            assert fakes.environments.call_log.count("create") == 1
            assert fleet.pool_size(IMG) == 0
            assert driver._warm_inflight == {}

            # run() re-raises while still recording the fault in fleet.report.
            _reset_env_fake(fakes)
            fakes.environments.create_fail_queue = [None]
            fakes.environments.create_fail = (code, msg)
            fleet.load_tasks([Task(id="r-ok", image=IMG), Task(id="r-fail", image=IMG)])

            async def _proc(task: Task, _sb: Any) -> str:
                return task.id

            with pytest.raises(SandboxStartError) as exc_info:
                await fleet.run(_proc, concurrency=1)
            _check(exc_info.value)
            assert fakes.environments.call_log.count("create") == 2
            assert fleet.report is not None
            fc = fleet.report.fault_classification
            assert fc["all_rollouts"] == 2
            assert fc["tier1_dropped"] == 1
            assert fc["infra_dropped"] == 1
            assert fc["infra_fault_rate"] == pytest.approx(0.5)
            assert fc["meets_target"] is False
            assert [
                (c["tier"], c["category"], c["dropped"]) for c in fc["categories"]
            ] == [(FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_OTHER, 1)]
        finally:
            try:
                await fleet.teardown()
            finally:
                await fleet.close_async()


async def test_fl114_async_fleet_deleting_unavailable_matches_sync(
    fake_stack, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """FL-114: AsyncSandboxFleet matches FL-112 and records transport_error on run()."""
    client, fakes = fake_stack
    aio = _AsyncioProxy()
    monkeypatch.setattr(substrate, "asyncio", aio)
    faults = _spy_client_faults(monkeypatch)

    cfg = FleetConfig(backend="substrate", endpoint=client.endpoint, strategy="none")
    fleet = AsyncSandboxFleet(cfg)
    driver = fleet.backend
    try:
        # 4 UNAVAILABLE failures.
        fakes.environments.create_fail = (grpc.StatusCode.UNAVAILABLE, DELETING_MSG)
        with pytest.raises(SandboxStartError) as exc_info:
            await fleet.acquire(Task(id="a-del", image=IMG))
        exc = exc_info.value
        assert exc.retryable is True
        assert exc.reason is None
        assert DELETING_MSG in str(exc)
        assert isinstance(exc.__cause__, RpcError)
        assert exc.__cause__.code == grpc.StatusCode.UNAVAILABLE
        assert fakes.environments.call_log.count("create") == 4
        assert fakes.environments.create_deadlines == [None, None, None, None]
        assert aio.sleeps == pytest.approx([0.05, 0.10, 0.15])
        assert faults.count(("acquire", FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_TRANSPORT_ERROR)) == 1
        assert (
            faults.count(
                ("create_environment", FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_TRANSPORT_ERROR)
            )
            == 4
        )
        assert classify_fault(exc, FAULT_PHASE_BEFORE_EPISODE) == (
            FAULT_TIER_BEFORE_EPISODE,
            FAULT_CAT_TRANSPORT_ERROR,
        )

        # 3 UNAVAILABLE then success on attempt 4.
        _reset_env_fake(fakes)
        aio.sleeps.clear()
        fakes.environments.create_fail_queue = [
            (grpc.StatusCode.UNAVAILABLE, DELETING_MSG),
            (grpc.StatusCode.UNAVAILABLE, DELETING_MSG),
            (grpc.StatusCode.UNAVAILABLE, DELETING_MSG),
            None,
        ]
        handle = await fleet.acquire(Task(id="a-ok", image=IMG))
        assert fakes.environments.call_log.count("create") == 4
        assert aio.sleeps == pytest.approx([0.05, 0.10, 0.15])
        await fleet.release(handle)

        # acquire_batch releases the succeeded sibling when the other exhausts 4 retries.
        _reset_env_fake(fakes)
        fakes.environments.create_fail_queue = [None]
        fakes.environments.create_fail = (grpc.StatusCode.UNAVAILABLE, DELETING_MSG)
        with pytest.raises(SandboxStartError) as exc_info:
            await fleet.acquire_batch(
                [Task(id="b-ok", image=IMG), Task(id="b-del", image=IMG)]
            )
        assert exc_info.value.retryable is True
        assert DELETING_MSG in str(exc_info.value)
        assert fakes.environments.call_log.count("create") == 5
        assert fakes.environments.environments == {}
        assert driver._owned_actors == {}

        # warm_image and set_pool_replicas log WARNING and skip without raising.
        for call in (
            lambda: fleet.warm_image(IMG, replicas=2),
            lambda: fleet.set_pool_replicas(IMG, 2),
        ):
            _reset_env_fake(fakes)
            fakes.environments.create_fail = (grpc.StatusCode.UNAVAILABLE, DELETING_MSG)
            caplog.clear()
            with caplog.at_level(logging.WARNING, logger="ate_env_rl.backend.substrate"):
                await call()
            assert fakes.environments.call_log.count("create") == 2
            assert (
                sum(
                    1
                    for rec in caplog.records
                    if rec.levelno == logging.WARNING and DELETING_MSG in rec.getMessage()
                )
                == 2
            )
            assert fleet.pool_size(IMG) == 0
            assert driver._warm_inflight == {}
            assert driver._owned_actors == {}

        # run() re-raises while recording (tier1_before_episode, transport_error).
        _reset_env_fake(fakes)
        fakes.environments.create_fail = (grpc.StatusCode.UNAVAILABLE, DELETING_MSG)
        fleet.load_tasks([Task(id="r-del", image=IMG)])

        async def _proc(task: Task, _sb: Any) -> str:
            return task.id

        with pytest.raises(SandboxStartError) as exc_info:
            await fleet.run(_proc, concurrency=1)
        assert exc_info.value.retryable is True
        assert DELETING_MSG in str(exc_info.value)
        assert fakes.environments.call_log.count("create") == 4
        assert fleet.report is not None
        fc = fleet.report.fault_classification
        assert fc["all_rollouts"] == 1
        assert fc["tier1_dropped"] == 1
        assert fc["infra_dropped"] == 1
        assert fc["infra_fault_rate"] == 1.0
        assert fc["meets_target"] is False
        assert [
            (c["tier"], c["category"], c["dropped"]) for c in fc["categories"]
        ] == [(FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_TRANSPORT_ERROR, 1)]
    finally:
        try:
            await fleet.teardown()
        finally:
            await fleet.close_async()
