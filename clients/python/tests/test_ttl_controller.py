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

"""Direct unit tests for _TtlRenewalController and TTL observability counters."""

from __future__ import annotations

import asyncio
import concurrent.futures
import gc
import logging
import random
import threading
import time
import warnings
from typing import Any

import pytest

import ate_env_rl.backend._ttl as _ttl_mod
from ate_env_rl.backend._ttl import (
    _MAX_TRACKED_RUN_TEARDOWN_GENS,
    DEFAULT_RENEWAL_CONCURRENCY,
    RENEWAL_CALL_TIMEOUT_S,
    RENEWAL_MAX_BACKOFF_S,
    _RenewalEntry,
    _TtlRenewalController,
)
from ate_env_rl.config import ObservabilityConfig
from ate_env_rl.errors import FailedPreconditionError, NotFoundError
from ate_env_rl.loop_runner import LoopRunner


def _wake_controller(ctrl: _TtlRenewalController) -> None:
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
    def __init__(self, initial: float = 1000.0) -> None:
        self._lock = threading.Lock()
        self._now = initial
        self._targets: list[_TtlRenewalController] = []

    def attach(self, ctrl: _TtlRenewalController) -> _TtlRenewalController:
        with self._lock:
            self._targets.append(ctrl)
        return ctrl

    def now(self) -> float:
        with self._lock:
            return self._now

    def advance(self, delta: float) -> float:
        with self._lock:
            self._now += delta
            targets = list(self._targets)
            val = self._now
        for ctrl in targets:
            _wake_controller(ctrl)
        return val


class _FakeRenewalClient:
    def __init__(self, clock: _FakeClock | None = None) -> None:
        self.clock = clock or _FakeClock()
        self.calls: list[tuple[str, float, float]] = []
        self.raised_errors: list[tuple[str, Exception]] = []
        self.attempts = 0
        self.active = 0
        self.max_active = 0
        self.gate: asyncio.Event | None = None
        self.gate_ids: set[str] = set()
        self.started: asyncio.Event | None = None
        self.hang_ids: set[str] = set()
        self.fail_queue: dict[str, list[Exception]] = {}
        self.always_fail: dict[str, Exception] = {}
        self.call_durations: dict[str, float] = {}
        self.closed = False
        self.close_calls = 0
        self.close_gate: asyncio.Event | None = None

    async def set_time_to_live(
        self, id: str, time_to_live: float, *, atespace: str = "ate-env"
    ) -> None:
        self.attempts += 1
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            if self.started is not None:
                self.started.set()
            if id in self.hang_ids:
                await asyncio.Event().wait()
            if self.gate is not None and (not self.gate_ids or id in self.gate_ids):
                await self.gate.wait()
            duration = self.call_durations.get(id, 0.0)
            if duration > 0.0:
                self.clock.advance(duration)
            queue = self.fail_queue.get(id)
            if queue:
                exc = queue.pop(0)
                self.raised_errors.append((id, exc))
                raise exc
            if id in self.always_fail:
                exc = self.always_fail[id]
                self.raised_errors.append((id, exc))
                raise exc
            self.calls.append((id, time_to_live, self.clock.now()))
        finally:
            self.active -= 1

    async def close(self) -> None:
        self.close_calls += 1
        if self.close_gate is not None:
            await self.close_gate.wait()
        self.closed = True


async def _wait_until(pred: Any, *, timeout_s: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not pred():
        if time.monotonic() >= deadline:
            raise AssertionError("condition did not become true within timeout")
        await asyncio.sleep(0.002)


def _wait_until_sync(pred: Any, *, timeout_s: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not pred():
        if time.monotonic() >= deadline:
            raise AssertionError("condition did not become true within timeout")
        time.sleep(0.002)


async def _settle(client: _FakeRenewalClient) -> None:
    idle = 0
    prev = client.attempts
    for _ in range(500):
        await asyncio.sleep(0)
        if client.active == 0 and client.attempts == prev:
            idle += 1
            if idle >= 3:
                return
        else:
            idle = 0
            prev = client.attempts


def _controller(
    clock: _FakeClock,
    client: _FakeRenewalClient | None = None,
    *,
    owns_client: bool = False,
    max_inflight: int = DEFAULT_RENEWAL_CONCURRENCY,
    rng_seed: int = 0,
    observe: Any = None,
) -> tuple[_TtlRenewalController, _FakeRenewalClient, list[tuple[Any, ...]]]:
    cli = client or _FakeRenewalClient(clock)
    ev: list[tuple[Any, ...]] = []
    ctrl = _TtlRenewalController(
        owns_client=owns_client,
        client_factory=lambda: cli,  # type: ignore[arg-type,return-value]
        injected_client=None if owns_client else cli,  # type: ignore[arg-type]
        atespace="ate-env",
        observe=observe if observe is not None else (lambda *args: ev.append(args)),
        clock=clock.now,
        rng=random.Random(rng_seed),
        max_inflight=max_inflight,
    )
    clock.attach(ctrl)
    return ctrl, cli, ev


async def test_ttl_controller_stagger_cadence_and_created_at_anchor() -> None:
    """FL-43: staggered [T/6, T/3) initial delay, T/3 cadence, created_at, and start_time anchor."""
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, rng_seed=42)
    try:
        for i in range(8):
            await ctrl.track_async(f"e-{i}", 90.0, "held", run_id="r1")
        dues = [ctrl._entries[f"e-{i}"].next_due_at for i in range(8)]
        assert all(1015.0 <= d < 1030.0 for d in dues)
        assert len({round(d, 4) for d in dues}) > 1

        clock.advance(30.0)
        await _wait_until(lambda: len(client.calls) == 8)
        for i in range(8):
            e = ctrl._entries[f"e-{i}"]
            assert e.next_due_at == pytest.approx(e.last_renewed_at + 30.0)

        clock.advance(20.0)
        await ctrl.track_async("slow", 90.0, "held", run_id="r1", created_at=1030.0)
        entry = ctrl._entries["slow"]
        assert entry.last_renewed_at == pytest.approx(1030.0)
        assert entry.next_due_at >= 1050.0
        # Renewal with nonzero duration anchors last_renewed_at to start_time, not end_time.
        client.call_durations["slow"] = 4.0
        clock.advance(10.0)  # now = 1060.0 when renewal starts, 1064.0 when it finishes
        await _wait_until(lambda: any(c[0] == "slow" for c in client.calls))
        assert clock.now() == pytest.approx(1064.0)
        assert entry.last_renewed_at == pytest.approx(1060.0)
        assert entry.next_due_at == pytest.approx(1090.0)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_input_validation_and_invalid_entry_guard(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-43, FL-45: validate constructor args, ttl_s, created_at, and state at call time."""
    clock = _FakeClock(1000.0)
    for bad_cap in (0, -1, True, False, 1.5):
        with pytest.raises(ValueError, match="max_inflight"):
            _controller(clock, max_inflight=bad_cap)  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="injected_client"):
        _TtlRenewalController(
            owns_client=False,
            client_factory=lambda: _FakeRenewalClient(clock),  # type: ignore[arg-type,return-value]
            injected_client=None,
            atespace="ate-env",
            observe=lambda *_a: None,
        )

    ctrl, _, _ = _controller(clock)
    try:
        for bad_ttl in (0.0, -5.0, 0.5, True, False, float("nan"), float("inf"), 1e300):
            with pytest.raises(ValueError):
                await ctrl.track_async("e", bad_ttl, "held")  # type: ignore[arg-type]
        for bad_ts in (float("nan"), float("inf"), float("-inf"), True, False):
            with pytest.raises(ValueError):
                await ctrl.track_async("e", 90.0, "held", created_at=bad_ts)  # type: ignore[arg-type]
        for bad_state in ("bogus", "", "HELD", None):
            with pytest.raises(ValueError, match="state"):
                await ctrl.track_async("e", 90.0, bad_state)  # type: ignore[arg-type]
            with pytest.raises(ValueError, match="state"):
                ctrl._track_on_loop("e", 90.0, bad_state, None, 0, None)  # type: ignore[arg-type]
            with pytest.raises(ValueError, match="state"):
                ctrl.set_state_nowait("e", bad_state)  # type: ignore[arg-type]
            with pytest.raises(ValueError, match="state"):
                ctrl._set_state_on_loop("e", bad_state)  # type: ignore[arg-type]
            bad_entry = _RenewalEntry("e", 90.0, bad_state, 1000.0, 1020.0)  # type: ignore[arg-type]
            with pytest.raises(ValueError, match="state"):
                await ctrl.restore_after_failed_delete_async("e", bad_entry)
            with pytest.raises(ValueError, match="state"):
                ctrl.restore_after_failed_delete_nowait("e", bad_entry)

        # Defensive guard in _renew_one stops invalid mutated entry without calling RPC.
        caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
        await ctrl.track_async("mut", 90.0, "held", run_id="r1")
        ctrl._entries["mut"].ttl_s = 0.0
        clock.advance(30.0)
        await _wait_until(lambda: "mut" not in ctrl._entries)
        assert any("invalid ttl_s" in r.message for r in caplog.records)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_call_timeout_and_short_ttl_bound(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-43, FL-44: per-call wait_for timeout (10 s and T/3 bound for T < 30 s) and timeout log."""
    assert RENEWAL_CALL_TIMEOUT_S == 10.0
    seen_rpc_timeouts: list[float | None] = []
    real_wait_for = asyncio.wait_for

    async def spy_wait_for(aw: Any, timeout: float | None = None) -> Any:
        cr_code = getattr(aw, "cr_code", None)
        if getattr(cr_code, "co_name", None) == "set_time_to_live":
            seen_rpc_timeouts.append(timeout)
        return await real_wait_for(aw, timeout=timeout)

    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    monkeypatch.setattr(_ttl_mod, "_wait_for", spy_wait_for)
    try:
        await ctrl.track_async("std", 90.0, "held", run_id="r1")
        await ctrl.track_async("short", 15.0, "held", run_id="r1")
        clock.advance(30.0)
        await _wait_until(lambda: len(client.calls) >= 2)
        assert 10.0 in seen_rpc_timeouts
        assert 5.0 in seen_rpc_timeouts
    finally:
        await ctrl.close_async()

    async def fast_wait_for(aw: Any, timeout: float | None = None) -> Any:
        cr_code = getattr(aw, "cr_code", None)
        if getattr(cr_code, "co_name", None) == "set_time_to_live" and timeout == RENEWAL_CALL_TIMEOUT_S:
            return await real_wait_for(aw, timeout=0.02)
        return await real_wait_for(aw, timeout=timeout)

    clock2 = _FakeClock(1000.0)
    ctrl2, client2, _ = _controller(clock2)
    monkeypatch.setattr(_ttl_mod, "_wait_for", fast_wait_for)
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    try:
        client2.hang_ids.add("hung")
        await ctrl2.track_async("hung", 90.0, "held", run_id="r1")
        clock2.advance(30.0)
        await _wait_until(lambda: ctrl2._entries["hung"].consecutive_failures >= 1)
        assert any(
            "TimeoutError: timed out after 10s" in r.message
            for r in caplog.records
            if r.levelno == logging.WARNING
        )
        client2.hang_ids.discard("hung")
        clock2.advance(2.0)
        await _wait_until(lambda: len(client2.calls) == 1)
    finally:
        await ctrl2.close_async()


async def test_ttl_controller_inflight_cap_bounds_concurrency() -> None:
    """FL-43: in-flight renewal RPCs never exceed DEFAULT_RENEWAL_CONCURRENCY (16)."""
    assert DEFAULT_RENEWAL_CONCURRENCY == 16
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    client.gate = asyncio.Event()
    try:
        for i in range(24):
            await ctrl.track_async(f"cap-{i}", 90.0, "held", run_id="r1")
        clock.advance(30.0)
        await _wait_until(lambda: client.attempts == 16)
        await asyncio.sleep(0.01)
        assert client.max_active == 16
        assert client.active == 16
        client.gate.set()
        await _wait_until(lambda: len(client.calls) == 24)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_earliest_deadline_ordering() -> None:
    """FL-43: ready renewals dispatch in earliest-deadline order even when due order differs."""
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, max_inflight=1)
    client.gate = asyncio.Event()
    client.gate_ids = {"blocker"}
    client.started = asyncio.Event()
    try:
        # Hold the single concurrency slot with "blocker" while three ready entries queue.
        # Give "blocker" ttl_s=300 so its next renewal after 1000 is at 1100 (not immediately re-due at 1035).
        await ctrl.track_async("blocker", 300.0, "held", run_id="r1", created_at=800.0)
        await asyncio.wait_for(client.started.wait(), timeout=2.0)

        # Opposite due-time vs expiration-deadline ordering:
        #   late-dl:  next_due_at = 1000.0,         deadline = 900 + 300 = 1200.0
        #   mid-dl:   next_due_at in [1000, 1010),  deadline = 950 + 180 = 1130.0
        #   early-dl: next_due_at in [1015, 1030),  deadline = 1000 + 90 = 1090.0
        await ctrl.track_async("late-dl", 300.0, "held", run_id="r1", created_at=900.0)
        await ctrl.track_async("mid-dl", 180.0, "held", run_id="r1", created_at=950.0)
        await ctrl.track_async("early-dl", 90.0, "held", run_id="r1", created_at=1000.0)
        assert (
            ctrl._entries["late-dl"].next_due_at
            <= ctrl._entries["mid-dl"].next_due_at
            < ctrl._entries["early-dl"].next_due_at
        )

        clock.advance(35.0)
        # Wait until _run_loop has moved all three into _ready_heap behind "blocker".
        await _wait_until(lambda: len(ctrl._ready_heap) >= 3)
        client.gate.set()
        await _wait_until(lambda: len(client.calls) == 4)
        assert [c[0] for c in client.calls] == ["blocker", "early-dl", "mid-dl", "late-dl"]
    finally:
        await ctrl.close_async()


async def test_ttl_controller_backoff_and_high_failure_count_no_overflow() -> None:
    """FL-44: jittered capped exponential backoff (1/2/4/5 s) without constant delay or overflow."""
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, rng_seed=7)
    try:
        expected_bases = (
            1.0,
            2.0,
            4.0,
            RENEWAL_MAX_BACKOFF_S,
            RENEWAL_MAX_BACKOFF_S,
            RENEWAL_MAX_BACKOFF_S,
            RENEWAL_MAX_BACKOFF_S,
            RENEWAL_MAX_BACKOFF_S,
            RENEWAL_MAX_BACKOFF_S,
        )
        client.fail_queue["b"] = [RuntimeError(f"boom-{i}") for i in range(len(expected_bases))]
        await ctrl.track_async("b", 90.0, "held", run_id="r1")
        clock.advance(30.0)
        await _wait_until(lambda: ctrl._entries["b"].consecutive_failures == 1)
        deltas: list[tuple[float, float]] = []
        for expected_base in expected_bases:
            entry = ctrl._entries["b"]
            delta = entry.next_due_at - clock.now()
            assert 0.5 * expected_base <= delta <= expected_base
            deltas.append((expected_base, delta))
            prev = entry.consecutive_failures
            clock.advance(delta + 0.01)
            await _wait_until(
                lambda prev=prev: len(client.calls) == 1
                or ctrl._entries["b"].consecutive_failures > prev
            )
        capped_deltas = [d for base, d in deltas if base == RENEWAL_MAX_BACKOFF_S]
        assert len({round(d, 4) for d in capped_deltas}) > 1
        assert any(0.5 * RENEWAL_MAX_BACKOFF_S < d < RENEWAL_MAX_BACKOFF_S for d in capped_deltas)
        assert len(client.calls) == 1
        assert ctrl._entries["b"].consecutive_failures == 0

        # Real _renew_one failure with consecutive_failures=2000 must not raise OverflowError.
        entry = ctrl._entries["b"]
        entry.consecutive_failures = 2000
        client.fail_queue["b"] = [RuntimeError("high-count")]
        clock.advance(30.0)
        await _wait_until(lambda: entry.consecutive_failures == 2001)
        delta = entry.next_due_at - clock.now()
        assert 0.5 * RENEWAL_MAX_BACKOFF_S <= delta <= RENEWAL_MAX_BACKOFF_S
        clock.advance(delta + 0.01)
        await _wait_until(lambda: len(client.calls) == 2)
        assert entry.consecutive_failures == 0
    finally:
        await ctrl.close_async()


async def test_ttl_controller_rate_limited_warning_recovery_and_late_dedup(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-44: fleet-level rate limit on failure and late warnings, INFO recovery, and late dedup."""
    caplog.set_level(logging.DEBUG, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, client, events = _controller(clock)
    try:
        # Failure past 2T/3 emits ttl_late_renewal once even across repeated failures,
        # and does not double-count on eventual recovery; resets after success.
        client.always_fail["late"] = RuntimeError("apiserver busy")
        await ctrl.track_async("late", 90.0, "held", run_id="r1")
        clock.advance(61.0)
        await _wait_until(lambda: ctrl._entries["late"].consecutive_failures >= 1)
        assert events.count(("ttl_late_renewal",)) == 1
        assert len([r for r in caplog.records if r.levelno == logging.WARNING]) == 2  # late + fail

        # Subsequent failure inside T/3 suppressed (debug only) and late_recorded deduplicated.
        clock.advance(6.0)
        await _wait_until(lambda: ctrl._entries["late"].consecutive_failures >= 2)
        assert events.count(("ttl_late_renewal",)) == 1
        assert len([r for r in caplog.records if r.levelno == logging.WARNING]) == 2

        # Recover past 2T/3: no duplicate late event; INFO recovery emitted; late_recorded resets.
        client.always_fail.clear()
        clock.advance(6.0)
        await _wait_until(lambda: len(client.calls) == 1)
        assert events.count(("ttl_late_renewal",)) == 1
        assert not ctrl._entries["late"].late_recorded
        assert any(r.levelno == logging.INFO and "recovered" in r.message for r in caplog.records)

        # Next renewal cycle going past 2T/3 records a fresh late renewal.
        clock.advance(65.0)
        await _wait_until(lambda: len(client.calls) == 2)
        assert events.count(("ttl_late_renewal",)) == 2
    finally:
        await ctrl.close_async()

    # Many environments going late together emit 1 late WARNING within T/3 while counting all.
    caplog.clear()
    clock2 = _FakeClock(1000.0)
    ctrl2, client2, events2 = _controller(clock2)
    try:
        for i in range(12):
            await ctrl2.track_async(f"bulk-{i}", 90.0, "held", run_id="r1")
        clock2.advance(65.0)
        await _wait_until(lambda: len(client2.calls) == 12)
        assert events2.count(("ttl_late_renewal",)) == 12
        late_warnings = [
            r for r in caplog.records if r.levelno == logging.WARNING and "2T/3" in r.message
        ]
        assert len(late_warnings) == 1
    finally:
        await ctrl2.close_async()


async def test_ttl_controller_observer_exception_isolation(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-46: observer exceptions are logged and do not disrupt renewal scheduling."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)

    def _bad_observe(*_args: Any) -> None:
        raise RuntimeError("observer down")

    ctrl, client, _ = _controller(clock, observe=_bad_observe)
    try:
        await ctrl.track_async("iso", 90.0, "held", run_id="r1")
        clock.advance(61.0)
        await _wait_until(lambda: len(client.calls) == 1)
        await asyncio.sleep(0.01)
        entry = ctrl._entries["iso"]
        assert entry.last_renewed_at == pytest.approx(1061.0)
        assert entry.next_due_at == pytest.approx(1091.0)
        assert entry.consecutive_failures == 0
        assert entry.late_recorded is False
        assert len(client.calls) == 1
        assert any("observer callback" in r.message for r in caplog.records)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_not_found_and_removed_race(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-45: NotFound warns and counts per state; removed-id races stay silent on all errors."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, client, events = _controller(clock)
    try:
        await ctrl.track_async("h1", 90.0, "held", run_id="r1")
        await ctrl.track_async("p1", 90.0, "pooled")
        client.always_fail["h1"] = NotFoundError("missing held")
        client.always_fail["p1"] = NotFoundError("missing pooled")
        clock.advance(30.0)
        await _wait_until(lambda: not ctrl._entries)
        assert ("ttl_lost", "held") in events
        assert ("ttl_lost", "pooled") in events
        msgs = [r.message for r in caplog.records if r.levelno == logging.WARNING]
        assert any("active rollout" in m for m in msgs)
        assert any("idle in pool" in m for m in msgs)

        # Keep "keeper" tracked so _run_loop stays alive across removals and in-flight
        # renewals actually raise NotFoundError and RuntimeError after remove_for_delete_async.
        caplog.clear()
        events.clear()
        client.raised_errors.clear()
        client.gate = asyncio.Event()
        client.gate_ids = {"race-nf", "race-err"}
        client.started = asyncio.Event()
        await ctrl.track_async("keeper", 300.0, "held", run_id="r1")
        await ctrl.track_async("race-nf", 90.0, "held", run_id="r1")
        await ctrl.track_async("race-err", 90.0, "held", run_id="r1")
        client.always_fail["race-nf"] = NotFoundError("already gone")
        client.always_fail["race-err"] = RuntimeError("transient boom")
        clock.advance(65.0)  # also past 2T/3 to prove late warning/counter stay silent on race-err
        await _wait_until(lambda: client.active >= 2)
        await ctrl.remove_for_delete_async("race-nf")
        await ctrl.remove_for_delete_async("race-err")
        assert ctrl._task is not None and not ctrl._task.done()
        client.gate.set()
        await _wait_until(
            lambda: {aid for aid, _ in client.raised_errors} >= {"race-nf", "race-err"}
        )
        await asyncio.sleep(0.02)
        assert caplog.records == []
        assert events == []
        assert ctrl._failing_ids == set()
        assert "race-nf" not in ctrl._entries
        assert "race-err" not in ctrl._entries
        assert "keeper" in ctrl._entries
    finally:
        await ctrl.close_async()


async def test_ttl_controller_restore_after_failed_delete_and_fencing() -> None:
    """FL-42, FL-48: restore after failed delete renews immediately and obeys teardown fencing."""
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    try:
        await ctrl.track_async("a1", 90.0, "held", run_id="r1", teardown_gen=1)
        removed1 = await ctrl.remove_for_delete_async("a1")
        assert removed1 is not None
        clock.advance(5.0)
        await ctrl.restore_after_failed_delete_async("a1", removed1, run_id="r1", teardown_gen=1)
        await _wait_until(lambda: any(c[0] == "a1" for c in client.calls))

        # restore_after_failed_delete_nowait schedules immediate renewal without advancing T/3.
        await ctrl.track_async("a2", 90.0, "held", run_id="r1", teardown_gen=1)
        removed2 = await ctrl.remove_for_delete_async("a2")
        assert removed2 is not None
        client.calls.clear()
        ctrl.restore_after_failed_delete_nowait("a2", removed2, run_id="r1", teardown_gen=1)
        await _wait_until(lambda: any(c[0] == "a2" for c in client.calls))

        # Reap bumps run r1 and pool teardown gen -> stale restores are fenced out.
        await ctrl.remove_for_teardown_async(["a1"], run_id="r1", teardown_gen=5)
        await ctrl.restore_after_failed_delete_async("stale-r1", removed1, run_id="r1", teardown_gen=4)
        pooled_entry = _RenewalEntry("stale-p", 90.0, "pooled", 1000.0, 1020.0)
        ctrl.restore_after_failed_delete_nowait("stale-p", pooled_entry, run_id=None, teardown_gen=4)
        await asyncio.sleep(0.01)
        assert "stale-r1" not in ctrl._entries
        assert "stale-p" not in ctrl._entries
    finally:
        await ctrl.close_async()


async def test_ttl_controller_report_warm_claim_not_found_and_remove_nowait(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-42, FL-45: warm-claim NotFound reports pooled loss once; remove_nowait cancels empty task."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, _, events = _controller(clock)
    try:
        await ctrl.track_async("w-gone", 90.0, "pooled")
        await ctrl.report_warm_claim_not_found_async("w-gone")
        assert "w-gone" not in ctrl._entries
        assert events == [("ttl_lost", "pooled")]
        assert any("idle in pool" in r.message for r in caplog.records)

        # Repeated report after already removed is a silent no-op.
        caplog.clear()
        events.clear()
        await ctrl.report_warm_claim_not_found_async("w-gone")
        assert events == []
        assert caplog.records == []

        await ctrl.track_async("tmp", 90.0, "held", run_id="r1")
        task = ctrl._task
        assert task is not None
        ctrl.remove_nowait("tmp")
        # Synchronous cancel before yielding to the event loop.
        assert "tmp" not in ctrl._entries
        assert ctrl._task is None
        assert task.cancelling() > 0 or task.cancelled()
        await asyncio.gather(task, return_exceptions=True)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_exception_isolation_and_restart(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-46: per-entry failure does not stall other ids; unexpected cancel logs and restarts."""
    caplog.set_level(logging.ERROR, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    try:
        await ctrl.track_async("bad", 90.0, "held", run_id="r1")
        await ctrl.track_async("good", 90.0, "held", run_id="r2")
        client.always_fail["bad"] = RuntimeError("kaboom")
        clock.advance(30.0)
        await _wait_until(lambda: any(c[0] == "good" for c in client.calls))

        first_task = ctrl._task
        assert first_task is not None
        first_task.cancel()
        await _wait_until(lambda: ctrl._task is not None and ctrl._task is not first_task)
        assert any(r.levelno == logging.ERROR for r in caplog.records)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_repeated_crash_restart_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-46: repeated renewal task crashes back off via call_later."""
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    try:
        scheduled_delays: list[float] = []
        loop = asyncio.get_running_loop()
        orig_call_later = loop.call_later

        def _spy_call_later(delay: float, cb: Any, *args: Any) -> asyncio.TimerHandle:
            if cb == ctrl._ensure_task_on_loop:
                scheduled_delays.append(delay)
                return orig_call_later(0.01, cb, *args)
            return orig_call_later(delay, cb, *args)

        monkeypatch.setattr(loop, "call_later", _spy_call_later)
        crashes_left = 2

        def _flaky_clock() -> float:
            nonlocal crashes_left
            if crashes_left > 0:
                crashes_left -= 1
                raise RuntimeError("boom")
            return clock.now()

        await ctrl.track_async("e1", 90.0, "held", run_id="r1")
        ctrl._clock = _flaky_clock
        _wake_controller(ctrl)
        # 1st crash restarts immediately; 2nd crash hits call_later backoff (0.1s).
        await _wait_until(lambda: len(scheduled_delays) == 1)
        assert scheduled_delays == [0.1]
        await _wait_until(lambda: ctrl._task is not None and ctrl._pending_restart_timer is None)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.calls) == 1)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_second_clock_call_crash_keeps_crash_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-46: crash before wait_for preserves crash backoff counter."""
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    try:
        scheduled_delays: list[float] = []
        loop = asyncio.get_running_loop()
        orig_call_later = loop.call_later

        def _spy_call_later(delay: float, cb: Any, *args: Any) -> asyncio.TimerHandle:
            if cb == ctrl._ensure_task_on_loop:
                scheduled_delays.append(delay)
                return orig_call_later(0.01, cb, *args)
            return orig_call_later(delay, cb, *args)

        monkeypatch.setattr(loop, "call_later", _spy_call_later)
        call_num = 0
        crashes_left = 2

        def _fail_on_second_clock_call() -> float:
            nonlocal call_num, crashes_left
            call_num += 1
            # Every task start calls _clock() once at top of loop and once before wait_for.
            if crashes_left > 0 and call_num % 2 == 0:
                crashes_left -= 1
                raise RuntimeError("delay clock crash")
            return clock.now()

        await ctrl.track_async("e1", 90.0, "held", run_id="r1")
        ctrl._clock = _fail_on_second_clock_call
        _wake_controller(ctrl)
        await _wait_until(lambda: len(scheduled_delays) == 1)
        assert scheduled_delays == [0.1]
        await _wait_until(lambda: ctrl._task is not None and ctrl._pending_restart_timer is None)
        clock.advance(30.0)
        await _wait_until(lambda: len(client.calls) == 1)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_teardown_fencing_and_lru_cap() -> None:
    """FL-48: per-run and pool teardown fences stay bounded and monotonic across close."""
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock)
    try:
        await ctrl.remove_for_teardown_async([], run_id="r1", teardown_gen=2)
        await ctrl.track_async("pooled-stale", 90.0, "pooled", teardown_gen=1)
        await ctrl.track_async("r1-stale", 90.0, "held", run_id="r1", teardown_gen=1)
        await ctrl.track_async("r2-fresh", 90.0, "held", run_id="r2", teardown_gen=1)
        assert "pooled-stale" not in ctrl._entries
        assert "r1-stale" not in ctrl._entries
        assert "r2-fresh" in ctrl._entries

        await ctrl.track_async("w1", 90.0, "pooled", teardown_gen=2)
        ctrl.set_state_nowait("w1", "held", run_id="r3")
        await asyncio.sleep(0.01)
        assert ctrl._entries["w1"].state == "held"
        assert ctrl._entries["w1"].run_id == "r3"
        # Returning to pooled clears run_id even when a run_id argument is passed.
        ctrl.set_state_nowait("w1", "pooled", run_id="r3")
        await asyncio.sleep(0.01)
        assert ctrl._entries["w1"].state == "pooled"
        assert ctrl._entries["w1"].run_id is None

        # Exceed _MAX_TRACKED_RUN_TEARDOWN_GENS: LRU eviction bounds dict and preserves fence.
        total = _MAX_TRACKED_RUN_TEARDOWN_GENS + 50
        for idx in range(total):
            ctrl._record_teardown_gen(f"run-{idx}", idx + 1)
        assert len(ctrl._min_run_teardown_gen) == _MAX_TRACKED_RUN_TEARDOWN_GENS
        assert ctrl._min_evicted_run_teardown_gen == 50
        assert ctrl._is_stale_teardown("held", "run-0", 49)
        assert not ctrl._is_stale_teardown("held", "never-reaped", 50)

        # Fences remain monotonic across standalone close and reuse.
        await ctrl.close_async()
        await ctrl.track_async("stale-r1-after-close", 90.0, "held", run_id="r1", teardown_gen=49)
        await ctrl.track_async("stale-pool-after-close", 90.0, "pooled", teardown_gen=1)
        assert "stale-r1-after-close" not in ctrl._entries
        assert "stale-pool-after-close" not in ctrl._entries
    finally:
        await ctrl.close_async()


def test_ttl_controller_owned_runner_tracks_before_loop_starts_running(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-48, FL-49: owned LoopRunner accepts call_soon_threadsafe before run_forever starts."""
    entered_run_loop = threading.Event()
    allow_run_forever = threading.Event()
    enqueued = threading.Event()
    orig_run_loop = LoopRunner._run_loop

    def gated_run_loop(self: LoopRunner) -> None:
        if self._thread.name == "ate-substrate-driver-ttl":
            entered_run_loop.set()
            allow_run_forever.wait(timeout=5.0)
        orig_run_loop(self)

    orig_ensure = _TtlRenewalController._ensure_owned_runner

    def wrapped_ensure(ctrl_self: _TtlRenewalController) -> LoopRunner | None:
        first_init = ctrl_self._runner is None
        runner = orig_ensure(ctrl_self)
        if first_init and runner is not None:
            orig_call_soon = runner.loop.call_soon_threadsafe

            def tracked_call_soon(cb: Any, *args: Any, **kwargs: Any) -> Any:
                h = orig_call_soon(cb, *args, **kwargs)
                enqueued.set()
                return h

            runner.loop.call_soon_threadsafe = tracked_call_soon  # type: ignore[method-assign]
        return runner

    monkeypatch.setattr(LoopRunner, "_run_loop", gated_run_loop)
    monkeypatch.setattr(_ttl_mod._TtlRenewalController, "_ensure_owned_runner", wrapped_ensure)

    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, owns_client=True)
    try:
        err: list[BaseException] = []
        done = threading.Event()

        def worker() -> None:
            try:
                asyncio.run(ctrl.track_async("early", 90.0, "held", run_id="r1"))
            except BaseException as exc:  # noqa: BLE001
                err.append(exc)
            finally:
                done.set()

        t = threading.Thread(target=worker)
        t.start()
        assert entered_run_loop.wait(timeout=5.0)
        assert enqueued.wait(timeout=5.0)
        assert ctrl._runner is not None and not ctrl._runner.loop.is_running()
        allow_run_forever.set()
        assert done.wait(timeout=5.0)
        t.join(timeout=2.0)
        assert err == []
        assert "early" in ctrl._entries
        clock.advance(30.0)
        _wait_until_sync(lambda: [c[0] for c in client.calls] == ["early"])
    finally:
        allow_run_forever.set()
        ctrl.close_sync()
        assert client.closed


async def test_ttl_controller_call_on_loop_stop_and_cancel_races(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-48: cross-thread _call_on_loop resolves cleanly across runner stop and cancellation."""
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock, owns_client=True)
    runner = ctrl._ensure_owned_runner()
    assert runner is not None
    queued = threading.Event()
    orig_call_soon = runner.loop.call_soon_threadsafe
    dropped = False

    def drop_first(cb: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal dropped
        if not dropped:
            dropped = True
            queued.set()
            return None
        return orig_call_soon(cb, *args, **kwargs)

    monkeypatch.setattr(runner.loop, "call_soon_threadsafe", drop_first)
    call_task = asyncio.create_task(ctrl._call_on_loop(lambda: "should-unblock"))
    assert await asyncio.to_thread(queued.wait, 5.0)
    await asyncio.to_thread(ctrl.close_sync)
    assert await asyncio.wait_for(call_task, timeout=5.0) is None

    ctrl2, _, _ = _controller(clock)
    loop_errors: list[dict[str, Any]] = []
    runner2 = LoopRunner("ttl-cancel-test")
    runner2.loop.set_exception_handler(lambda _loop, ctx: loop_errors.append(ctx))
    ctrl2._owns_client = True
    ctrl2._runner = runner2
    ctrl2._loop = runner2.loop
    try:
        for _ in range(15):
            gate = threading.Event()
            release = threading.Event()
            runner2.loop.call_soon_threadsafe(
                lambda e=gate, g=release: (e.set(), g.wait(timeout=2.0))
            )
            assert gate.wait(timeout=2.0)
            task = asyncio.create_task(ctrl2._call_on_loop(lambda: True))
            await _wait_until(lambda: bool(ctrl2._pending_calls))
            next(iter(ctrl2._pending_calls)).cancel()
            release.set()
            try:
                await asyncio.wait_for(task, timeout=2.0)
            except asyncio.CancelledError:
                pass
            runner2.run(asyncio.sleep(0))
        assert loop_errors == []
    finally:
        ctrl2._owns_client = False
        ctrl2._runner = None
        ctrl2._loop = None
        runner2.stop()
        await ctrl2.close_async()


def test_ttl_controller_injected_closed_loop_recovery_and_close(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-49: injected client controller recovers tracked entries onto a new running loop."""
    caplog.set_level(logging.ERROR, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    loop1 = asyncio.new_event_loop()
    try:
        loop1.run_until_complete(ctrl.track_async("x1", 90.0, "held", run_id="r1"))
        clock.advance(30.0)
        loop1.run_until_complete(_wait_until(lambda: len(client.calls) == 1))
    finally:
        loop1.close()

    loop2 = asyncio.new_event_loop()
    try:
        loop2.run_until_complete(ctrl.track_async("x2", 90.0, "held", run_id="r1"))
        assert ctrl._loop is loop2
        assert any(r.levelno == logging.ERROR for r in caplog.records)
        client.calls.clear()
        clock.advance(30.0)
        loop2.run_until_complete(_wait_until(lambda: {c[0] for c in client.calls} == {"x1", "x2"}))
        loop2.run_until_complete(ctrl.close_async())
        assert ctrl._entries == {}
    finally:
        loop2.close()


def test_ttl_controller_injected_loop_close_sync_and_timeout_fallback(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-48, FL-49: close_sync shuts down injected loops and schedules loop-thread reset on timeout."""
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock)
    runner = LoopRunner("injected-sync-close")
    try:
        runner.run(ctrl.track_async("s1", 90.0, "held", run_id="r1"))
        ctrl.close_sync()
        assert ctrl._entries == {}
        assert ctrl._task is None

        # Timeout fallback schedules _close_reset on injected loop thread rather than caller thread.
        caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
        runner.run(ctrl.track_async("s2", 90.0, "held", run_id="r1"))
        reset_threads: list[int] = []
        orig_reset = ctrl._close_reset

        def _spy_reset(**kwargs: Any) -> None:
            reset_threads.append(threading.get_ident())
            orig_reset(**kwargs)

        monkeypatch.setattr(ctrl, "_close_reset", _spy_reset)
        orig_rcts = asyncio.run_coroutine_threadsafe

        def _timeout_rcts(coro: Any, loop: asyncio.AbstractEventLoop) -> Any:
            fut = orig_rcts(coro, loop)
            orig_result = fut.result

            def _raise_timeout(*args: Any, **kwargs: Any) -> Any:
                orig_result(timeout=5.0)
                raise concurrent.futures.TimeoutError()

            fut.result = _raise_timeout  # type: ignore[method-assign]
            return fut

        monkeypatch.setattr(_ttl_mod, "_run_coroutine_threadsafe", _timeout_rcts)
        caller_tid = threading.get_ident()
        ctrl.close_sync()
        _wait_until_sync(lambda: len(reset_threads) == 1)
        assert reset_threads[0] != caller_tid
        assert ctrl._entries == {}
        assert any("Timed out or cancelled" in r.message for r in caplog.records)
    finally:
        runner.stop()


def test_ttl_controller_close_on_owned_runner_thread_stops_runner() -> None:
    """FL-48: close_async and close_sync invoked on the owned runner thread stop it cleanly."""
    for use_async in (True, False):
        clock = _FakeClock(1000.0)
        ctrl, client, _ = _controller(clock, owns_client=True)
        runner = ctrl._ensure_owned_runner()
        assert runner is not None
        runner_thread = runner._thread
        runner.run(ctrl.track_async("owned", 90.0, "held", run_id="r1"))
        _wait_until_sync(lambda: ctrl._client is not None)
        if use_async:
            runner.run(ctrl.close_async())
        else:
            done = threading.Event()
            runner.loop.call_soon_threadsafe(lambda: (ctrl.close_sync(), done.set()))
            assert done.wait(timeout=5.0)
        runner_thread.join(timeout=5.0)
        assert not runner_thread.is_alive()
        assert client.closed
        assert ctrl._entries == {}


def test_ttl_controller_close_async_on_owned_runner_thread_stops_even_if_client_close_raises() -> (
    None
):
    """FL-48: owned runner stops even when client.close raises on the runner thread."""
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, owns_client=True)

    async def _failing_close() -> None:
        raise RuntimeError("close boom")

    client.close = _failing_close  # type: ignore[method-assign]
    runner = ctrl._ensure_owned_runner()
    assert runner is not None
    runner_thread = runner._thread
    runner.run(ctrl.track_async("owned", 90.0, "held", run_id="r1"))
    _wait_until_sync(lambda: ctrl._client is not None)
    with pytest.raises(RuntimeError, match="close boom"):
        runner.run(ctrl.close_async())
    runner_thread.join(timeout=5.0)
    assert not runner_thread.is_alive()
    assert ctrl._entries == {}


async def test_ttl_controller_standalone_close_allows_reuse_and_begin_close_logs_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-48: standalone close allows reuse; begin_close blocks tracking in owned and injected modes."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, owns_client=True)
    try:
        # Standalone close_async leaves controller reusable on a fresh runner.
        await ctrl.track_async("first", 90.0, "held", run_id="r1")
        await ctrl.close_async()
        assert not ctrl._closing

        await ctrl.track_async("reused", 90.0, "held", run_id="r2")
        assert "reused" in ctrl._entries
        clock.advance(30.0)
        await _wait_until(lambda: any(c[0] == "reused" for c in client.calls))

        # begin_close() rejects track_async with a WARNING until end_close().
        caplog.clear()
        ctrl.begin_close()
        await ctrl.track_async("blocked", 90.0, "held", run_id="r2")
        assert "blocked" not in ctrl._entries
        assert any(
            r.levelno == logging.WARNING and "controller is closing" in r.message
            for r in caplog.records
        )

        ctrl.end_close()
        await ctrl.track_async("restored", 90.0, "held", run_id="r2")
        assert "restored" in ctrl._entries
    finally:
        ctrl.end_close()
        await ctrl.close_async()

    # Injected mode: begin_close() blocks track_async and _track_on_loop directly.
    caplog.clear()
    clock2 = _FakeClock(1000.0)
    ctrl2, _, _ = _controller(clock2, owns_client=False)
    try:
        ctrl2.begin_close()
        await ctrl2.track_async("blocked-inj", 90.0, "held", run_id="r1")
        assert "blocked-inj" not in ctrl2._entries
        assert any(
            r.levelno == logging.WARNING and "controller is closing" in r.message
            for r in caplog.records
        )
        ctrl2._track_on_loop("blocked-direct", 90.0, "held", "r1", 0, None)
        assert "blocked-direct" not in ctrl2._entries
    finally:
        ctrl2.end_close()
        await ctrl2.close_async()


async def test_ttl_controller_removals_and_teardown_work_during_begin_close() -> None:
    """FL-48: removals and teardown continue to run inside a begin_close bracket."""
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock, owns_client=True)
    try:
        await ctrl.track_async("del-1", 90.0, "held", run_id="r1")
        await ctrl.track_async("reap-1", 90.0, "held", run_id="r1")
        await ctrl.track_async("pool-1", 90.0, "pooled")

        ctrl.begin_close()
        removed = await ctrl.remove_for_delete_async("del-1")
        assert removed is not None
        assert "del-1" not in ctrl._entries

        await ctrl.remove_for_teardown_async(["reap-1", "pool-1"], run_id="r1", teardown_gen=2)
        assert ctrl._entries == {}
    finally:
        ctrl.end_close()
        await ctrl.close_async()


async def test_ttl_controller_reuse_during_on_loop_thread_stop_keeps_new_runner_futures(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-48: _closing stays active until runner stops, stale loop callbacks reject, and reuse works."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, owns_client=True)
    old_runner = ctrl._ensure_owned_runner()
    assert old_runner is not None
    stop_entered = threading.Event()
    release_stop = threading.Event()
    orig_stop = old_runner.stop

    def _gated_stop() -> None:
        stop_entered.set()
        release_stop.wait(timeout=5.0)
        orig_stop()

    old_runner.stop = _gated_stop  # type: ignore[method-assign]
    try:
        await ctrl.track_async("old", 90.0, "held", run_id="r1")
        await asyncio.to_thread(old_runner.run, ctrl.close_async())
        assert await asyncio.to_thread(stop_entered.wait, 5.0)

        # _closing stays True until old_runner.stop() finishes; track_async is rejected cleanly.
        assert ctrl._closing
        await ctrl.track_async("blocked-mid-stop", 90.0, "held", run_id="r2")
        assert "blocked-mid-stop" not in ctrl._entries
        assert any("controller is closing" in r.message for r in caplog.records)

        # Let old_runner finish stopping; _closing clears and reuse creates a fresh runner.
        release_stop.set()
        await asyncio.to_thread(old_runner._thread.join, 5.0)
        assert not old_runner._thread.is_alive()
        await _wait_until(lambda: not ctrl._closing)

        await ctrl.track_async("fresh", 90.0, "held", run_id="r2")
        assert "fresh" in ctrl._entries
        new_runner = ctrl._runner
        assert new_runner is not None and new_runner is not old_runner

        # Resolving old_runner.loop's pending calls never disturbs new_runner's pending futures.
        new_gate_entered = threading.Event()
        new_gate_release = threading.Event()
        new_runner.loop.call_soon_threadsafe(
            lambda: (new_gate_entered.set(), new_gate_release.wait(timeout=5.0))
        )
        assert await asyncio.to_thread(new_gate_entered.wait, 5.0)
        pending_new_call = asyncio.create_task(ctrl._call_on_loop(lambda: "kept"))
        await _wait_until(lambda: bool(ctrl._pending_calls))

        ctrl._resolve_pending_calls_on_close(loop_stopped=True, target_loop=old_runner.loop)
        assert not pending_new_call.done()
        new_gate_release.set()
        assert await asyncio.wait_for(pending_new_call, timeout=5.0) == "kept"

        client.calls.clear()
        clock.advance(30.0)
        await _wait_until(lambda: any(c[0] == "fresh" for c in client.calls))
    finally:
        release_stop.set()
        await ctrl.close_async()


async def test_ttl_controller_remove_and_retrack_ignores_stale_heap_gen() -> None:
    """FL-43: monotonic schedule_gen prevents stale heap entries from renewing re-tracked ids early."""
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, rng_seed=0)
    try:
        await ctrl.track_async("a1", 90.0, "held", run_id="r1")
        assert await ctrl.remove_for_delete_async("a1") is not None
        await ctrl.track_async("a1", 300.0, "held", run_id="r1")
        assert 1050.0 <= ctrl._entries["a1"].next_due_at < 1100.0

        # Advance past the old 90s schedule [1015, 1030) but before the new 300s schedule [1050, 1100).
        clock.advance(40.0)
        await asyncio.sleep(0.02)
        assert client.calls == []

        # Advance to the new schedule -> renews once with ttl_s=300.0.
        clock.advance(60.0)
        await _wait_until(lambda: len(client.calls) == 1)
        assert client.calls[0][0] == "a1"
        assert client.calls[0][1] == pytest.approx(300.0)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_heap_rebuild_compacts_stale_entries() -> None:
    """FL-43: repeated reschedules trigger _rebuild_heaps_on_loop and bound heap size."""
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock)
    try:
        for _ in range(80):
            await ctrl.track_async("churn", 90.0, "held", run_id="r1")
        assert len(ctrl._entries) == 1
        assert len(ctrl._due_heap) + len(ctrl._ready_heap) <= 20
    finally:
        await ctrl.close_async()


async def test_ttl_controller_ensure_task_cancels_armed_restart_timer() -> None:
    """FL-46: _ensure_task_on_loop cancels any armed crash-backoff timer before starting."""
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock)
    loop = asyncio.get_running_loop()
    try:
        ctrl._loop = loop
        timer = loop.call_later(60.0, lambda: None)
        ctrl._pending_restart_timer = timer
        await ctrl.track_async("e1", 90.0, "held", run_id="r1")
        assert timer.cancelled()
        assert ctrl._pending_restart_timer is None
    finally:
        await ctrl.close_async()


def test_ttl_controller_injected_mutations_after_loop_close(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-42, FL-45, FL-48, FL-49: every mutation updates _entries after loop1.close() without revivals."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")

    # 1. remove_for_teardown_async: emptying avoids revival and false ttl_lost on next track.
    clock = _FakeClock(1000.0)
    ctrl, client, events = _controller(clock)
    loop1 = asyncio.new_event_loop()
    try:
        loop1.run_until_complete(ctrl.track_async("td-1", 90.0, "held", run_id="r1"))
    finally:
        loop1.close()
    loop2 = asyncio.new_event_loop()
    try:
        client.always_fail["td-1"] = NotFoundError("already deleted")
        loop2.run_until_complete(
            ctrl.remove_for_teardown_async(["td-1"], run_id="r1", teardown_gen=3)
        )
        assert "td-1" not in ctrl._entries
        loop2.run_until_complete(ctrl.track_async("td-new", 90.0, "held", run_id="r2"))
        clock.advance(30.0)
        loop2.run_until_complete(_wait_until(lambda: [c[0] for c in client.calls] == ["td-new"]))
        assert events == []
        loop2.run_until_complete(ctrl.close_async())
    finally:
        loop2.close()

    # 1b. remove_for_teardown_async with remaining entry recovers remaining entry onto loop 2.
    clock_td2 = _FakeClock(1000.0)
    ctrl_td2, client_td2, _ = _controller(clock_td2)
    loop1 = asyncio.new_event_loop()
    try:
        loop1.run_until_complete(ctrl_td2.track_async("td-drop", 90.0, "held", run_id="r1"))
        loop1.run_until_complete(ctrl_td2.track_async("td-keep", 90.0, "held", run_id="r2"))
    finally:
        loop1.close()
    loop2 = asyncio.new_event_loop()
    try:
        loop2.run_until_complete(
            ctrl_td2.remove_for_teardown_async(["td-drop"], run_id="r1", teardown_gen=1)
        )
        assert set(ctrl_td2._entries) == {"td-keep"}
        assert ctrl_td2._loop is loop2
        clock_td2.advance(30.0)
        loop2.run_until_complete(
            _wait_until(lambda: [c[0] for c in client_td2.calls] == ["td-keep"])
        )
        loop2.run_until_complete(ctrl_td2.close_async())
    finally:
        loop2.close()

    # 2. remove_for_delete_async: returns entry, updates _entries, recovers remaining onto loop 2.
    clock_del = _FakeClock(1000.0)
    ctrl_del, client_del, events_del = _controller(clock_del)
    loop1 = asyncio.new_event_loop()
    try:
        loop1.run_until_complete(ctrl_del.track_async("del-1", 90.0, "held", run_id="r1"))
        loop1.run_until_complete(ctrl_del.track_async("del-keep", 90.0, "held", run_id="r1"))
    finally:
        loop1.close()
    loop2 = asyncio.new_event_loop()
    try:
        client_del.always_fail["del-1"] = NotFoundError("deleted")
        removed = loop2.run_until_complete(ctrl_del.remove_for_delete_async("del-1"))
        assert removed is not None and removed.actor_id == "del-1"
        assert set(ctrl_del._entries) == {"del-keep"}
        assert ctrl_del._loop is loop2
        clock_del.advance(30.0)
        loop2.run_until_complete(
            _wait_until(lambda: [c[0] for c in client_del.calls] == ["del-keep"])
        )
        assert events_del == []
        loop2.run_until_complete(ctrl_del.close_async())
    finally:
        loop2.close()

    # 3. report_warm_claim_not_found_async: removes id, counts once, recovers remaining onto loop 2.
    clock_wc = _FakeClock(1000.0)
    ctrl_wc, client_wc, events_wc = _controller(clock_wc)
    loop1 = asyncio.new_event_loop()
    try:
        loop1.run_until_complete(ctrl_wc.track_async("wc-gone", 90.0, "pooled"))
        loop1.run_until_complete(ctrl_wc.track_async("wc-keep", 90.0, "pooled"))
    finally:
        loop1.close()
    loop2 = asyncio.new_event_loop()
    try:
        loop2.run_until_complete(ctrl_wc.report_warm_claim_not_found_async("wc-gone"))
        assert set(ctrl_wc._entries) == {"wc-keep"}
        assert events_wc == [("ttl_lost", "pooled")]
        assert ctrl_wc._loop is loop2
        clock_wc.advance(30.0)
        loop2.run_until_complete(
            _wait_until(lambda: [c[0] for c in client_wc.calls] == ["wc-keep"])
        )
        assert events_wc == [("ttl_lost", "pooled")]
        loop2.run_until_complete(ctrl_wc.close_async())
    finally:
        loop2.close()

    # 4. restore_after_failed_delete_async: recovers onto loop 2 and renews immediately.
    clock_rst = _FakeClock(1000.0)
    ctrl_rst, client_rst, _ = _controller(clock_rst)
    loop1 = asyncio.new_event_loop()
    try:
        loop1.run_until_complete(ctrl_rst.track_async("rst-1", 90.0, "held", run_id="r1"))
        removed_rst = loop1.run_until_complete(ctrl_rst.remove_for_delete_async("rst-1"))
        assert removed_rst is not None
    finally:
        loop1.close()
    loop2 = asyncio.new_event_loop()
    try:
        loop2.run_until_complete(
            ctrl_rst.restore_after_failed_delete_async("rst-1", removed_rst, run_id="r1")
        )
        assert ctrl_rst._loop is loop2
        assert "rst-1" in ctrl_rst._entries
        loop2.run_until_complete(
            _wait_until(lambda: [c[0] for c in client_rst.calls] == ["rst-1"])
        )
        loop2.run_until_complete(ctrl_rst.close_async())
    finally:
        loop2.close()

    # 5. remove_nowait (sync after loop1.close() AND inside loop2): drops id and recovers remaining.
    clock_rn = _FakeClock(1000.0)
    ctrl_rn, client_rn, events_rn = _controller(clock_rn)
    loop1 = asyncio.new_event_loop()
    try:
        loop1.run_until_complete(ctrl_rn.track_async("rn-sync", 90.0, "held", run_id="r1"))
        loop1.run_until_complete(ctrl_rn.track_async("rn-loop2", 90.0, "held", run_id="r1"))
        loop1.run_until_complete(ctrl_rn.track_async("rn-keep", 90.0, "held", run_id="r1"))
    finally:
        loop1.close()
    ctrl_rn.remove_nowait("rn-sync")
    assert "rn-sync" not in ctrl_rn._entries
    loop2 = asyncio.new_event_loop()
    try:
        client_rn.always_fail["rn-sync"] = NotFoundError("gone")
        client_rn.always_fail["rn-loop2"] = NotFoundError("gone")

        async def _remove_on_loop2() -> None:
            ctrl_rn.remove_nowait("rn-loop2")

        loop2.run_until_complete(_remove_on_loop2())
        assert set(ctrl_rn._entries) == {"rn-keep"}
        assert ctrl_rn._loop is loop2
        clock_rn.advance(30.0)
        loop2.run_until_complete(
            _wait_until(lambda: [c[0] for c in client_rn.calls] == ["rn-keep"])
        )
        assert events_rn == []
        loop2.run_until_complete(ctrl_rn.close_async())
    finally:
        loop2.close()

    # 6. set_state_nowait after loop1.close(): updates state/run_id directly and recovers onto loop 2.
    clock_ss = _FakeClock(1000.0)
    ctrl_ss, client_ss, _ = _controller(clock_ss)
    loop1 = asyncio.new_event_loop()
    try:
        loop1.run_until_complete(ctrl_ss.track_async("ss-1", 90.0, "pooled"))
    finally:
        loop1.close()
    ctrl_ss.set_state_nowait("ss-1", "held", run_id="r9")
    assert ctrl_ss._entries["ss-1"].state == "held"
    assert ctrl_ss._entries["ss-1"].run_id == "r9"
    loop2 = asyncio.new_event_loop()
    try:
        async def _set_back_pooled() -> None:
            ctrl_ss.set_state_nowait("ss-1", "pooled")

        loop2.run_until_complete(_set_back_pooled())
        assert ctrl_ss._entries["ss-1"].state == "pooled"
        assert ctrl_ss._entries["ss-1"].run_id is None
        assert ctrl_ss._loop is loop2
        clock_ss.advance(30.0)
        loop2.run_until_complete(
            _wait_until(lambda: [c[0] for c in client_ss.calls] == ["ss-1"])
        )
        loop2.run_until_complete(ctrl_ss.close_async())
    finally:
        loop2.close()


async def test_ttl_controller_concurrent_double_close_closes_client() -> None:
    """FL-48, FL-49: concurrent close_async/close_sync calls wait and always close the owned client."""
    for use_sync_race in (False, True):
        clock = _FakeClock(1000.0)
        ctrl, client, _ = _controller(clock, owns_client=True)
        client.gate = asyncio.Event()
        client.started = asyncio.Event()
        client.close_gate = asyncio.Event()
        await ctrl.track_async("in-flight", 90.0, "held", run_id="r1")
        clock.advance(30.0)
        await _wait_until(lambda: client.attempts == 1)

        if use_sync_race:
            barrier = threading.Barrier(4)
            errors: list[BaseException] = []

            def _sync_closer() -> None:
                try:
                    barrier.wait(timeout=5.0)
                    ctrl.close_sync()
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)

            threads = [threading.Thread(target=_sync_closer) for _ in range(4)]
            for t in threads:
                t.start()
            await _wait_until(lambda: client.close_calls == 1)
            assert not client.closed
            assert all(t.is_alive() for t in threads)
            runner = ctrl._active_close_runner
            assert runner is not None
            runner.loop.call_soon_threadsafe(client.close_gate.set)
            for t in threads:
                await asyncio.to_thread(t.join, 5.0)
                assert not t.is_alive()
            assert errors == []
        else:
            closers = [asyncio.create_task(ctrl.close_async()) for _ in range(4)]
            await _wait_until(lambda: client.close_calls == 1)
            assert not client.closed
            assert all(not c.done() for c in closers)
            runner = ctrl._active_close_runner
            assert runner is not None
            runner.loop.call_soon_threadsafe(client.close_gate.set)
            await asyncio.wait_for(asyncio.gather(*closers), timeout=5.0)

        assert client.closed is True
        assert client.close_calls == 1
        assert ctrl._closing is False
        assert ctrl._runner is None


async def test_ttl_controller_stale_loop_callback_rejected_during_runner_close(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-48: stale-loop _invoke callbacks are rejected and _closing stays active on close_sync too."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, owns_client=True)
    old_runner = ctrl._ensure_owned_runner()
    assert old_runner is not None
    stop_entered = threading.Event()
    release_stop = threading.Event()
    orig_stop = old_runner.stop

    def _gated_stop() -> None:
        stop_entered.set()
        release_stop.wait(timeout=5.0)
        orig_stop()

    old_runner.stop = _gated_stop  # type: ignore[method-assign]
    try:
        await ctrl.track_async("seed", 90.0, "held", run_id="r1")
        _wait_until_sync(lambda: ctrl._client is not None)

        # Hold old_runner loop so a queued _call_on_loop callback sits on old_runner.loop
        # while close_sync() clears self._loop from another thread before _invoke runs.
        loop_blocked = threading.Event()
        release_loop = threading.Event()
        old_runner.loop.call_soon_threadsafe(
            lambda: (loop_blocked.set(), release_loop.wait(timeout=5.0))
        )
        assert await asyncio.to_thread(loop_blocked.wait, 5.0)

        invoked = False

        def _stale_fn() -> bool:
            nonlocal invoked
            invoked = True
            return True

        stale_task = asyncio.create_task(ctrl._call_on_loop(_stale_fn))
        await _wait_until(lambda: bool(ctrl._pending_calls))

        # Trigger close_sync() from another thread: _begin_owned_close() clears self._loop
        # and sets self._closing=True before _invoke executes on old_runner.loop.
        close_task = asyncio.create_task(asyncio.to_thread(ctrl.close_sync))
        await _wait_until(lambda: ctrl._loop is None and ctrl._closing)
        release_loop.set()
        assert await asyncio.to_thread(stop_entered.wait, 5.0)

        # Stale callback never ran, and _closing remains True until helper stops the runner.
        assert await asyncio.wait_for(stale_task, timeout=5.0) is None
        assert invoked is False
        assert ctrl._closing is True
        await ctrl.track_async("during-sync-stop", 90.0, "held", run_id="r2")
        assert "during-sync-stop" not in ctrl._entries

        release_stop.set()
        await asyncio.wait_for(close_task, timeout=5.0)
        await asyncio.to_thread(old_runner._thread.join, 5.0)
        assert not old_runner._thread.is_alive()
        assert client.closed is True
        assert ctrl._closing is False

        # Also verify on-loop-thread close_sync() keeps _closing=True until helper stops runner.
        await ctrl.track_async("seed2", 90.0, "held", run_id="r1")
        _wait_until_sync(lambda: ctrl._client is not None)
        runner2 = ctrl._runner
        assert runner2 is not None
        stop2_entered = threading.Event()
        release_stop2 = threading.Event()
        orig_stop2 = runner2.stop

        def _gated_stop2() -> None:
            stop2_entered.set()
            release_stop2.wait(timeout=5.0)
            orig_stop2()

        runner2.stop = _gated_stop2  # type: ignore[method-assign]
        close2_done = threading.Event()
        runner2.loop.call_soon_threadsafe(lambda: (ctrl.close_sync(), close2_done.set()))
        assert await asyncio.to_thread(close2_done.wait, 5.0)
        assert await asyncio.to_thread(stop2_entered.wait, 5.0)
        assert ctrl._closing is True
        await ctrl.track_async("during-on-loop-sync-stop", 90.0, "held", run_id="r2")
        assert "during-on-loop-sync-stop" not in ctrl._entries
        release_stop2.set()
        await asyncio.to_thread(runner2._thread.join, 5.0)
        assert not runner2._thread.is_alive()
        await _wait_until(lambda: not ctrl._closing)
    finally:
        release_stop.set()
        await ctrl.close_async()


async def test_ttl_controller_teardown_vs_close_preserves_fence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-48: teardown_gen is recorded both by close resolving a pending teardown and by cancelled teardown finally."""
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock, owns_client=True)
    runner = ctrl._ensure_owned_runner()
    assert runner is not None
    stub_futs: list[concurrent.futures.Future[Any]] = []

    def _never_run_rcts(
        coro: Any, _loop: asyncio.AbstractEventLoop
    ) -> concurrent.futures.Future[Any]:
        coro.close()
        fut: concurrent.futures.Future[Any] = concurrent.futures.Future()
        stub_futs.append(fut)
        return fut

    try:
        await ctrl.track_async("a1", 90.0, "held", run_id="r1", teardown_gen=1)
        monkeypatch.setattr(_ttl_mod, "_run_coroutine_threadsafe", _never_run_rcts)

        # Case 1: stop the runner before _remove_for_teardown_coro can run; verify close_sync()
        # itself records the fence before td_task resumes its finally block.
        td_task = asyncio.create_task(
            ctrl.remove_for_teardown_async(["a1"], run_id="r1", teardown_gen=5)
        )
        await _wait_until(lambda: bool(ctrl._pending_teardown_futs))
        assert not ctrl._is_stale_teardown("held", "r1", 4)

        ctrl.close_sync()
        assert not td_task.done()
        assert ctrl._is_stale_teardown("held", "r1", 4)
        assert ctrl._is_stale_teardown("pooled", None, 4)
        assert not ctrl._is_stale_teardown("held", "r1", 5)

        await asyncio.wait_for(td_task, timeout=5.0)
        await ctrl.track_async("stale-r1", 90.0, "held", run_id="r1", teardown_gen=4)
        await ctrl.track_async("stale-pool", 90.0, "pooled", teardown_gen=4)
        await ctrl.track_async("fresh-r1", 90.0, "held", run_id="r1", teardown_gen=5)
        assert "stale-r1" not in ctrl._entries
        assert "stale-pool" not in ctrl._entries
        assert "fresh-r1" in ctrl._entries

        # Case 2: cancel a queued teardown without closing the controller; verify the finally
        # block in remove_for_teardown_async records the fence on its own.
        await ctrl.track_async("a2", 90.0, "held", run_id="r2", teardown_gen=5)
        td_task2 = asyncio.create_task(
            ctrl.remove_for_teardown_async(["a2"], run_id="r2", teardown_gen=7)
        )
        await _wait_until(lambda: len(stub_futs) == 2 and bool(ctrl._pending_teardown_futs))
        assert not ctrl._is_stale_teardown("held", "r2", 6)

        td_task2.cancel()
        with pytest.raises(asyncio.CancelledError):
            await td_task2
        assert ctrl._is_stale_teardown("held", "r2", 6)
        assert ctrl._is_stale_teardown("pooled", None, 6)
        await ctrl.track_async("stale-r2", 90.0, "held", run_id="r2", teardown_gen=6)
        assert "stale-r2" not in ctrl._entries
    finally:
        await ctrl.close_async()


async def test_ttl_controller_closed_loop_runtime_error_closes_coroutines(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-48: RuntimeError from run_coroutine_threadsafe closes coroutines and handles closed-loop task cancel."""
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock, owns_client=False)
    runner = LoopRunner("ttl-rcts-err")
    await asyncio.to_thread(runner.run, ctrl.track_async("live", 90.0, "held", run_id="r1"))
    assert ctrl._task is not None

    def _boom_rcts(coro: Any, loop: asyncio.AbstractEventLoop) -> Any:
        raise RuntimeError("Event loop is closed")

    monkeypatch.setattr(_ttl_mod, "_run_coroutine_threadsafe", _boom_rcts)
    try:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", RuntimeWarning)
            await ctrl.remove_for_teardown_async(["x"], run_id="r1", teardown_gen=2)
            pending_fut: concurrent.futures.Future[Any] = concurrent.futures.Future()
            with ctrl._pending_calls_lock:
                ctrl._pending_calls[pending_fut] = runner.loop
            await ctrl.close_async()
            assert pending_fut.done() and pending_fut.result() is None

            # Also verify _close_reset(cancel_task=True) when the task's loop is already closed.
            def _make_closed_loop_ctrl() -> tuple[
                _TtlRenewalController, asyncio.AbstractEventLoop
            ]:
                closed_loop = asyncio.new_event_loop()
                ctrl2, _, _ = _controller(clock, owns_client=False)
                closed_loop.run_until_complete(
                    ctrl2.track_async("z1", 90.0, "held", run_id="r1")
                )
                assert ctrl2._task is not None
                closed_loop.close()
                return ctrl2, closed_loop

            ctrl2, closed_loop = await asyncio.to_thread(_make_closed_loop_ctrl)
            pending_fut2: concurrent.futures.Future[Any] = concurrent.futures.Future()
            with ctrl2._pending_calls_lock:
                ctrl2._pending_calls[pending_fut2] = closed_loop
            ctrl2._close_reset(cancel_task=True, target_loop=closed_loop)
            assert pending_fut2.done() and pending_fut2.result() is None
            assert ctrl2._task is None

            await asyncio.to_thread(
                runner.run, ctrl.track_async("live2", 90.0, "held", run_id="r1")
            )
            ctrl.close_sync()
            gc.collect()
        unawaited = [w for w in caught if "was never awaited" in str(w.message)]
        assert unawaited == []
    finally:
        ctrl._loop = None
        runner.stop()


async def test_ttl_controller_isolated_failing_actors_do_not_starve_healthy_ones() -> None:
    """FL-44, FL-46: isolated broken actors neither trigger fleet backoff nor monopolize outage probes."""
    # Part 1: 2 permanently failing actors + 98 healthy actors (no server outage) never trigger
    # fleet backoff and all 98 healthy actors renew normally.
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, rng_seed=3)
    try:
        for i in range(2):
            aid = f"bad-{i}"
            client.always_fail[aid] = FailedPreconditionError("broken actor")
            await ctrl.track_async(aid, 90.0, "held", run_id="r1", created_at=940.0)
        for i in range(98):
            await ctrl.track_async(f"ok-{i}", 90.0, "held", run_id="r1", created_at=1000.0)

        for _ in range(90):
            clock.advance(1.0)
            await asyncio.sleep(0.002)
            assert not ctrl._is_fleet_backoff_active()

        renewed_healthy = {aid for aid, _, _ in client.calls if aid.startswith("ok-")}
        assert len(renewed_healthy) == 98
    finally:
        await ctrl.close_async()

    # Part 2: after a transient full outage activates fleet backoff, 2 permanently failing actors
    # with earlier deadlines must not starve 98 healthy actors once the transient outage clears.
    clock2 = _FakeClock(1000.0)
    ctrl2, client2, _ = _controller(clock2, rng_seed=5)
    try:
        for i in range(2):
            aid = f"bad-{i}"
            client2.always_fail[aid] = FailedPreconditionError("broken actor")
            await ctrl2.track_async(aid, 90.0, "held", run_id="r1", created_at=940.0)
        for i in range(98):
            aid = f"ok-{i}"
            client2.always_fail[aid] = RuntimeError("transient outage")
            await ctrl2.track_async(aid, 90.0, "held", run_id="r1", created_at=1000.0)

        # Drive the transient outage until fleet backoff activates.
        for _ in range(35):
            clock2.advance(1.0)
            await asyncio.sleep(0.002)
            if ctrl2._is_fleet_backoff_active():
                break
        assert ctrl2._is_fleet_backoff_active()

        # Clear the transient outage for healthy actors; bad-0 and bad-1 stay permanently broken.
        for i in range(98):
            client2.always_fail.pop(f"ok-{i}", None)

        # Advance in 1 s steps: probe rotation must hit a healthy actor, clear fleet backoff,
        # and renew all 98 healthy actors before any expires.
        for _ in range(25):
            clock2.advance(1.0)
            await asyncio.sleep(0.003)
            renewed_ok = {aid for aid, _, _ in client2.calls if aid.startswith("ok-")}
            if len(renewed_ok) == 98 and not ctrl2._is_fleet_backoff_active():
                break

        renewed_ok = {aid for aid, _, _ in client2.calls if aid.startswith("ok-")}
        assert len(renewed_ok) == 98
        assert not ctrl2._is_fleet_backoff_active()
    finally:
        await ctrl2.close_async()


async def test_ttl_controller_injected_close_async_blocks_concurrent_track(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-48: standalone injected close_async sets _closing so concurrent track_async leaves no zombie task."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, owns_client=False)
    client.gate = asyncio.Event()
    client.started = asyncio.Event()
    try:
        await ctrl.track_async("active", 90.0, "held", run_id="r1")
        clock.advance(30.0)
        await asyncio.wait_for(client.started.wait(), timeout=2.0)

        close_task = asyncio.create_task(ctrl.close_async())
        await asyncio.sleep(0)
        assert ctrl._closing is True
        await ctrl.track_async("race-new", 90.0, "held", run_id="r2")
        await asyncio.wait_for(close_task, timeout=2.0)

        assert "race-new" not in ctrl._entries
        assert ctrl._task is None
        assert ctrl._closing is False
        assert any("controller is closing" in r.message for r in caplog.records)
    finally:
        await ctrl.close_async()


async def test_ttl_controller_cancelled_close_async_stops_runner_once() -> None:
    """FL-48: cancelling close_async while waiting for runner.stop invokes runner.stop only once."""
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, owns_client=True)
    runner = ctrl._ensure_owned_runner()
    assert runner is not None
    stop_calls = 0
    stop_entered = threading.Event()
    release_stop = threading.Event()
    orig_stop = runner.stop

    def _counting_stop() -> None:
        nonlocal stop_calls
        stop_calls += 1
        stop_entered.set()
        release_stop.wait(timeout=5.0)
        orig_stop()

    runner.stop = _counting_stop  # type: ignore[method-assign]
    try:
        await ctrl.track_async("e1", 90.0, "held", run_id="r1")
        _wait_until_sync(lambda: ctrl._client is not None)

        close_task = asyncio.create_task(ctrl.close_async())
        assert await asyncio.to_thread(stop_entered.wait, 5.0)
        close_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await close_task

        release_stop.set()
        await asyncio.to_thread(runner._thread.join, 5.0)
        assert not runner._thread.is_alive()
        await _wait_until(lambda: not ctrl._closing)
        assert stop_calls == 1
        assert client.closed is True
    finally:
        release_stop.set()
        await ctrl.close_async()


async def test_ttl_controller_fleet_shared_outage_backoff_caps_rpc_rate() -> None:
    """FL-44: fleet-wide shared outage backoff allows one first attempt per env then caps retry volume and clears on recovery."""
    for exc in (RuntimeError("UNAVAILABLE"), FailedPreconditionError("store disabled")):
        clock = _FakeClock(1000.0)
        ctrl, client, _ = _controller(clock, rng_seed=11)
        try:
            n_envs = 64
            for i in range(n_envs):
                aid = f"env-{i}"
                client.always_fail[aid] = exc
                await ctrl.track_async(aid, 90.0, "held", run_id="r1")

            # Advance across the first 40 s: each env makes 1 first attempt across [15, 30) plus
            # pre-detection retries before 16 distinct ids have failed, then retries are throttled
            # to 1 probe per backoff window (vs > 400 attempts without shared fleet backoff).
            for _ in range(80):
                clock.advance(0.5)
                await _settle(client)

            assert client.attempts < n_envs + 40
            assert ctrl._is_fleet_backoff_active()

            # Over the next 40 s (after every env has consecutive_failures >= 1), retry volume stays
            # below 0.4 RPC/s (vs > 600 attempts without shared fleet backoff).
            attempts_at_40s = client.attempts
            for _ in range(80):
                clock.advance(0.5)
                await _settle(client)
            assert client.attempts - attempts_at_40s < 16
            assert ctrl._is_fleet_backoff_active()

            # Server recovers: within RENEWAL_MAX_BACKOFF_S the probe succeeds and drains all envs.
            client.always_fail.clear()
            client.max_active = 0
            clock.advance(RENEWAL_MAX_BACKOFF_S + 0.1)
            await _wait_until(lambda: len(client.calls) == n_envs)
            assert not ctrl._is_fleet_backoff_active()
        finally:
            await ctrl.close_async()


async def test_ttl_controller_fleet_backoff_threshold_probe_order_and_reset() -> None:
    """FL-44, FL-46: backoff threshold, retry probe order, first-attempt bypass, NotFound/removal/close resets, and 2T/3 fallback."""
    # 1. Threshold boundary: 15 distinct failing ids out of 100 do not trip backoff; the 16th does.
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, max_inflight=16, rng_seed=1)
    try:
        for i in range(15):
            aid = f"fail-{i}"
            client.always_fail[aid] = RuntimeError("broken")
            await ctrl.track_async(aid, 90.0, "held", run_id="r1", created_at=940.0)
        for i in range(85):
            await ctrl.track_async(f"ok-{i}", 90.0, "held", run_id="r1", created_at=1000.0)

        await _settle(client)
        assert len(ctrl._fleet_outage_failing_ids) == 15
        assert not ctrl._is_fleet_backoff_active()

        clock.advance(5.0)
        await _settle(client)
        assert len(ctrl._fleet_outage_failing_ids) == 15
        assert not ctrl._is_fleet_backoff_active()

        client.always_fail["fail-15"] = RuntimeError("broken")
        await ctrl.track_async("fail-15", 90.0, "held", run_id="r1", created_at=940.0)
        await _settle(client)
        assert len(ctrl._fleet_outage_failing_ids) == 16
        assert ctrl._is_fleet_backoff_active()
    finally:
        await ctrl.close_async()

    # 2. First-attempt bypass, retry probe ordering, and partial-recovery reset:
    # - First attempts (consecutive_failures == 0) dispatch immediately even before _fleet_backoff_until.
    # - Among ready retries (consecutive_failures >= 1), _pick_outage_probe_on_loop prefers the
    #   fewest consecutive failures, breaking ties by still-live ahead of already-expired.
    # - A single probe succeeding clears fleet backoff counters even while other ids stay in _failing_ids.
    clock2 = _FakeClock(1000.0)
    ctrl2, client2, _ = _controller(clock2, max_inflight=4, rng_seed=2)
    try:
        for i in range(4):
            aid = f"early-{i}"
            client2.always_fail[aid] = RuntimeError("down")
            await ctrl2.track_async(aid, 90.0, "held", run_id="r1", created_at=940.0)

        await _settle(client2)
        assert ctrl2._is_fleet_backoff_active()
        # Drive all four early-* retries to consecutive_failures >= 2 while still live (deadline 1030.0).
        for _ in range(15):
            clock2.advance(1.0)
            await _settle(client2)
            if all(ctrl2._entries[f"early-{i}"].consecutive_failures >= 2 for i in range(4)):
                break
        assert all(ctrl2._entries[f"early-{i}"].consecutive_failures >= 2 for i in range(4))
        assert clock2.now() < 1020.0

        # Track an already-expired fresh id while backoff is active and before _fleet_backoff_until;
        # its first attempt (cf == 0) must bypass fleet backoff immediately and move to cf == 1.
        ctrl2._fleet_backoff_until = clock2.now() + 5.0
        client2.always_fail["expired-retry"] = RuntimeError("expired")
        await ctrl2.track_async("expired-retry", 90.0, "held", run_id="r1", created_at=900.0)
        await _settle(client2)
        assert ctrl2._entries["expired-retry"].consecutive_failures == 1

        # Track later-retry-ok so its first attempt fails once (cf == 1) and its retry succeeds.
        client2.fail_queue["later-retry-ok"] = [RuntimeError("transient")]
        await ctrl2.track_async("later-retry-ok", 90.0, "held", run_id="r1", created_at=990.0)
        while clock2.now() < 1020.0 and ctrl2._entries["later-retry-ok"].consecutive_failures == 0:
            clock2.advance(1.0)
            await _settle(client2)
        assert ctrl2._entries["later-retry-ok"].consecutive_failures == 1
        assert ctrl2._is_fleet_backoff_active()
        assert ctrl2._fleet_outage_probes >= 1
        assert ctrl2._fleet_backoff_until > clock2.now()

        # Gate early-* and expired-retry retries so we observe the exact probe pick and reset state.
        client2.gate = asyncio.Event()
        client2.gate_ids = {f"early-{i}" for i in range(4)} | {"expired-retry"}
        attempts_before = client2.attempts
        errors_before = len(client2.raised_errors)

        # At t = 1026.0, early-* (deadline 1030.0, cf >= 2, live), expired-retry (deadline 990.0,
        # cf == 1, expired), and later-retry-ok (deadline 1080.0, cf == 1, live) are all ready in
        # _retry_heap simultaneously.
        clock2.advance(1026.0 - clock2.now())
        await _wait_until(lambda: len(client2.calls) == 1)

        assert client2.calls[0][0] == "later-retry-ok"
        assert len(client2.raised_errors) == errors_before
        assert client2.attempts >= attempts_before + 1
        assert len(ctrl2._failing_ids) == 5
        assert not ctrl2._is_fleet_backoff_active()
        assert ctrl2._fleet_outage_failing_ids == set()
        assert ctrl2._fleet_outage_probes == 0
        assert ctrl2._fleet_backoff_until == 0.0
        client2.gate.set()
    finally:
        await ctrl2.close_async()

    # 3. Recovery blip fallback: if a single probe briefly succeeds and clears backoff while the
    # remaining environments already have consecutive_failures >= 1, backoff stays inactive past
    # T/3 (55 s) and re-engages only after 2T/3 (60 s) elapses without any renewal succeeding.
    clock3 = _FakeClock(1000.0)
    ctrl3, client3, _ = _controller(clock3, max_inflight=4, rng_seed=4)
    try:
        for i in range(4):
            aid = f"blip-{i}"
            client3.always_fail[aid] = RuntimeError("down")
            await ctrl3.track_async(aid, 90.0, "held", run_id="r1", created_at=940.0)
        await _settle(client3)
        assert ctrl3._is_fleet_backoff_active()
        assert all(ctrl3._entries[f"blip-{i}"].consecutive_failures >= 1 for i in range(4))

        # Let one probe succeed once, then fail every environment again.
        blip_id = min(
            ctrl3._entries,
            key=lambda aid: (
                ctrl3._entries[aid].consecutive_failures,
                ctrl3._entries[aid].last_renewed_at + ctrl3._entries[aid].ttl_s,
                ctrl3._entries[aid].next_due_at,
                aid,
            ),
        )
        client3.always_fail.pop(blip_id)
        for _ in range(10):
            clock3.advance(1.0)
            await _settle(client3)
            if client3.calls:
                break
        assert len(client3.calls) >= 1
        client3.always_fail[blip_id] = RuntimeError("down again")
        assert not ctrl3._is_fleet_backoff_active()

        # At 55 s (> T/3 = 30 s, < 2T/3 = 60 s), backoff must still be inactive.
        for _ in range(55):
            clock3.advance(1.0)
            await _settle(client3)
        assert not ctrl3._is_fleet_backoff_active()

        # After > 2T/3 (70 s total) with zero successes, no_recent_success re-engages fleet backoff.
        for _ in range(15):
            clock3.advance(1.0)
            await _settle(client3)
        assert ctrl3._is_fleet_backoff_active()
    finally:
        await ctrl3.close_async()

    # 4. NotFoundError during fleet backoff proves the server is reachable, clears backoff,
    # updates _last_success_at, and marks remaining tracked ids for post-recovery re-stagger.
    clock4 = _FakeClock(1000.0)
    ctrl4, client4, events4 = _controller(clock4, max_inflight=4, rng_seed=6)
    try:
        for i in range(5):
            aid = f"nf-{i}"
            client4.always_fail[aid] = RuntimeError("down")
            await ctrl4.track_async(aid, 90.0, "held", run_id="r1", created_at=940.0)
        await _settle(client4)
        assert ctrl4._is_fleet_backoff_active()

        next_nf = min(
            ctrl4._entries,
            key=lambda aid: (
                ctrl4._entries[aid].consecutive_failures,
                ctrl4._entries[aid].last_renewed_at + ctrl4._entries[aid].ttl_s <= clock4.now() + 10.0,
                ctrl4._entries[aid].last_renewed_at + ctrl4._entries[aid].ttl_s,
                ctrl4._entries[aid].next_due_at,
                aid,
            ),
        )
        client4.always_fail[next_nf] = NotFoundError("swept")
        client4.gate = asyncio.Event()
        client4.gate_ids = {aid for aid in ctrl4._entries if aid != next_nf}
        clock4.advance(10.0)
        await _wait_until(lambda: ("ttl_lost", "held") in events4)

        assert next_nf not in ctrl4._entries
        assert len(ctrl4._failing_ids) == 4
        assert not ctrl4._is_fleet_backoff_active()
        assert ctrl4._fleet_outage_failing_ids == set()
        assert ctrl4._fleet_outage_probes == 0
        assert ctrl4._fleet_backoff_until == 0.0
        assert ctrl4._last_success_at is not None
        assert ctrl4._restagger_ids == set(ctrl4._entries)
        assert next_nf not in ctrl4._restagger_ids
        client4.gate.set()
    finally:
        await ctrl4.close_async()

    # 5. Removing failing ids or re-tracking a failing id drops it from _fleet_outage_failing_ids
    # and stops backoff once remaining failing ids fall below the threshold.
    clock5 = _FakeClock(1000.0)
    ctrl5, client5, _ = _controller(clock5, max_inflight=16, rng_seed=8)
    try:
        for i in range(20):
            aid = f"rem-{i}"
            client5.always_fail[aid] = RuntimeError("broken")
            await ctrl5.track_async(aid, 90.0, "held", run_id="r1", created_at=940.0)
        for i in range(16):
            await ctrl5.track_async(f"idle-{i}", 90.0, "held", run_id="r1", created_at=1000.0)
        await _settle(client5)
        assert len(ctrl5._fleet_outage_failing_ids) == 20
        assert ctrl5._is_fleet_backoff_active()

        for i in range(16):
            await ctrl5.remove_for_delete_async(f"rem-{i}")
        assert len(ctrl5._failing_ids) == 4
        assert len(ctrl5._fleet_outage_failing_ids) == 4
        assert not ctrl5._is_fleet_backoff_active()
    finally:
        await ctrl5.close_async()

    clock5b = _FakeClock(1000.0)
    ctrl5b, client5b, _ = _controller(clock5b, max_inflight=16, rng_seed=9)
    try:
        for i in range(16):
            aid = f"tr-{i}"
            client5b.always_fail[aid] = RuntimeError("broken")
            await ctrl5b.track_async(aid, 90.0, "held", run_id="r1", created_at=940.0)
        for i in range(4):
            await ctrl5b.track_async(f"idle-{i}", 90.0, "held", run_id="r1", created_at=1000.0)
        await _settle(client5b)
        assert len(ctrl5b._fleet_outage_failing_ids) == 16
        assert ctrl5b._is_fleet_backoff_active()

        # Re-tracking tr-0 clears it from _fleet_outage_failing_ids and drops below threshold.
        client5b.always_fail.pop("tr-0", None)
        await ctrl5b.track_async("tr-0", 90.0, "held", run_id="r1", created_at=1000.0)
        assert "tr-0" not in ctrl5b._fleet_outage_failing_ids
        assert not ctrl5b._is_fleet_backoff_active()
    finally:
        await ctrl5b.close_async()

    # 6. Closing/resetting the controller clears _last_success_at and _restagger_ids.
    clock6 = _FakeClock(1000.0)
    ctrl6, client6, _ = _controller(clock6, max_inflight=4, rng_seed=10)
    try:
        for i in range(5):
            aid = f"rs-{i}"
            client6.always_fail[aid] = RuntimeError("down")
            await ctrl6.track_async(aid, 90.0, "held", run_id="r1", created_at=940.0)
        await _settle(client6)
        assert ctrl6._is_fleet_backoff_active()

        probe_id = min(
            ctrl6._entries,
            key=lambda aid: (
                ctrl6._entries[aid].consecutive_failures,
                ctrl6._entries[aid].last_renewed_at + ctrl6._entries[aid].ttl_s,
                ctrl6._entries[aid].next_due_at,
                aid,
            ),
        )
        client6.always_fail.pop(probe_id)
        client6.gate = asyncio.Event()
        client6.gate_ids = {aid for aid in ctrl6._entries if aid != probe_id}
        clock6.advance(10.0)
        await _wait_until(lambda: len(client6.calls) == 1)
        assert ctrl6._last_success_at is not None
        assert bool(ctrl6._restagger_ids)

        client6.gate.set()
        await ctrl6.close_async()
        assert ctrl6._last_success_at is None
        assert ctrl6._restagger_ids == set()
    finally:
        await ctrl6.close_async()


async def test_ttl_controller_staggered_permanent_failure_waves_do_not_starve_healthy_envs() -> None:
    """FL-44, FL-46: permanently failing environments tracked 2 s earlier or arriving in a later wave never starve healthy environments."""
    # Case 1: 200 permanently failing ids tracked 2 s before 800 healthy ids over 600 s.
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, max_inflight=16, rng_seed=17)
    try:
        n_bad = 200
        n_ok = 800
        for i in range(n_bad):
            aid = f"bad-{i}"
            client.always_fail[aid] = FailedPreconditionError("broken")
            await ctrl.track_async(aid, 90.0, "held", run_id="r1")
        clock.advance(2.0)
        for i in range(n_ok):
            await ctrl.track_async(f"ok-{i}", 90.0, "held", run_id="r1")

        max_healthy_age = 0.0
        for _ in range(600):
            clock.advance(1.0)
            await _settle(client)
            now = clock.now()
            step_max = max(now - ctrl._entries[f"ok-{i}"].last_renewed_at for i in range(n_ok))
            max_healthy_age = max(max_healthy_age, step_max)

        assert max_healthy_age <= 35.0
        ok_counts: dict[str, int] = {}
        for aid, _, _ in client.calls:
            ok_counts[aid] = ok_counts.get(aid, 0) + 1
        assert len(ok_counts) == n_ok
        assert min(ok_counts.values()) >= 19
    finally:
        await ctrl.close_async()

    # Case 2: 900 healthy ids in steady state, then 100 permanently failing ids arrive.
    clock2 = _FakeClock(1000.0)
    ctrl2, client2, _ = _controller(clock2, max_inflight=16, rng_seed=23)
    try:
        for i in range(900):
            await ctrl2.track_async(f"ok-{i}", 90.0, "held", run_id="r1")
        for _ in range(60):
            clock2.advance(1.0)
            await _settle(client2)

        for i in range(100):
            aid = f"late-bad-{i}"
            client2.always_fail[aid] = FailedPreconditionError("broken wave")
            await ctrl2.track_async(aid, 90.0, "held", run_id="r1")

        max_healthy_age2 = 0.0
        for _ in range(300):
            clock2.advance(1.0)
            await _settle(client2)
            now = clock2.now()
            step_max = max(now - ctrl2._entries[f"ok-{i}"].last_renewed_at for i in range(900))
            max_healthy_age2 = max(max_healthy_age2, step_max)

        assert max_healthy_age2 <= 35.0
    finally:
        await ctrl2.close_async()


async def test_ttl_controller_partial_permanent_failure_preserves_healthy_ages() -> None:
    """FL-44, FL-46: 10% permanently failing environments do not trigger fleet backoff or age out the healthy 90%."""
    clock = _FakeClock(1000.0)
    ctrl, client, events = _controller(clock, max_inflight=16, rng_seed=7)
    try:
        n_bad = 100
        n_ok = 900
        for i in range(n_bad):
            aid = f"bad-{i}"
            client.always_fail[aid] = FailedPreconditionError("broken env")
            await ctrl.track_async(aid, 90.0, "held", run_id="r1")
        for i in range(n_ok):
            await ctrl.track_async(f"ok-{i}", 90.0, "held", run_id="r1")

        max_healthy_age = 0.0
        for _ in range(600):
            clock.advance(1.0)
            await _settle(client)
            now = clock.now()
            step_max = max(now - ctrl._entries[f"ok-{i}"].last_renewed_at for i in range(n_ok))
            max_healthy_age = max(max_healthy_age, step_max)
            assert not ctrl._is_fleet_backoff_active()

        assert max_healthy_age <= 31.0
        assert sum(1 for e in events if e == ("ttl_late_renewal",)) == n_bad
        ok_counts: dict[str, int] = {}
        for aid, _, _ in client.calls:
            ok_counts[aid] = ok_counts.get(aid, 0) + 1
        assert len(ok_counts) == n_ok
        assert min(ok_counts.values()) >= 19
    finally:
        await ctrl.close_async()


async def test_ttl_controller_post_outage_recovery_restaggers_cadence() -> None:
    """FL-43, FL-44: after a fleet outage clears, renewals re-stagger across [T/6, T/3) instead of staying in lockstep."""
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, max_inflight=16, rng_seed=13)
    try:
        n_envs = 300
        for i in range(n_envs):
            await ctrl.track_async(f"e-{i}", 90.0, "held", run_id="r1")

        # Establish steady state, then trigger a 40 s full outage.
        for _ in range(30):
            clock.advance(1.0)
            await _settle(client)
        for i in range(n_envs):
            client.always_fail[f"e-{i}"] = RuntimeError("UNAVAILABLE")
        for _ in range(40):
            clock.advance(1.0)
            await _settle(client)
        assert ctrl._is_fleet_backoff_active()

        # Recover: wait for all environments to complete their recovery renewal.
        client.always_fail.clear()
        calls_before_recovery = len(client.calls)
        for _ in range(10):
            clock.advance(1.0)
            await _settle(client)
            if len(client.calls) - calls_before_recovery >= n_envs:
                break
        assert not ctrl._is_fleet_backoff_active()
        assert len(client.calls) - calls_before_recovery >= n_envs

        # Every environment's next post-recovery interval must be re-staggered across [T/6, T/3).
        intervals = [
            ctrl._entries[f"e-{i}"].next_due_at - ctrl._entries[f"e-{i}"].last_renewed_at
            for i in range(n_envs)
        ]
        assert all(15.0 <= iv < 30.0 for iv in intervals)
        assert len({int(iv) for iv in intervals}) >= 12

        # Run 150 s (5 steady-state periods) post-recovery and verify worst-second peak stays staggered.
        per_second: dict[int, int] = {}
        recovery_end = clock.now()
        for _ in range(150):
            before = len(client.calls)
            clock.advance(1.0)
            await _settle(client)
            sec = int(clock.now() - recovery_end)
            per_second[sec] = len(client.calls) - before

        assert max(per_second.values()) < n_envs // 4
        assert ctrl._restagger_ids == set()
        assert all(
            ctrl._entries[f"e-{i}"].next_due_at - ctrl._entries[f"e-{i}"].last_renewed_at
            == pytest.approx(30.0)
            for i in range(n_envs)
        )
    finally:
        await ctrl.close_async()


def test_ttl_controller_injected_asyncio_run_exit_no_error_or_pending_task(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-46, FL-49: asyncio.run() exit in injected mode logs no error and leaves no pending task."""
    gc.collect()
    caplog.clear()
    caplog.set_level(logging.ERROR)
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock, owns_client=False)

    async def _step1() -> None:
        await ctrl.track_async("x1", 90.0, "held", run_id="r1")

    asyncio.run(_step1())
    gc.collect()
    ttl_errors = [
        r
        for r in caplog.records
        if r.name == "ate_env_rl.backend.substrate.ttl" and r.levelno >= logging.ERROR
    ]
    asyncio_pending = [
        r for r in caplog.records if "Task was destroyed but it is pending" in r.message
    ]
    assert ttl_errors == []
    assert asyncio_pending == []

    # Also verify asyncio.run() stays quiet when shutdown_default_executor() waits longer
    # than _INJECTED_CANCEL_RESTART_DELAY_S (50 ms).
    caplog.clear()
    clock_slow = _FakeClock(1000.0)
    ctrl_slow, _, _ = _controller(clock_slow, owns_client=False)

    async def _step_slow_executor() -> None:
        await ctrl_slow.track_async("x-slow", 90.0, "held", run_id="r1")
        # Detached default-executor work forces shutdown_default_executor() to wait ~150 ms.
        asyncio.get_running_loop().run_in_executor(None, time.sleep, 0.15)
        await asyncio.sleep(0.01)

    asyncio.run(_step_slow_executor())
    gc.collect()
    ttl_errors_slow = [
        r
        for r in caplog.records
        if r.name == "ate_env_rl.backend.substrate.ttl" and r.levelno >= logging.ERROR
    ]
    asyncio_pending_slow = [
        r for r in caplog.records if "Task was destroyed but it is pending" in r.message
    ]
    assert ttl_errors_slow == []
    assert asyncio_pending_slow == []

    # Subsequent asyncio.run() recovers x1 onto loop 2 and logs the closed-loop error once.
    caplog.clear()

    async def _step2() -> None:
        await ctrl.track_async("x2", 90.0, "held", run_id="r1")
        clock.advance(30.0)
        await _wait_until(lambda: {c[0] for c in client.calls} == {"x1", "x2"})
        await ctrl.close_async()

    asyncio.run(_step2())
    ttl_errors2 = [
        r
        for r in caplog.records
        if r.name == "ate_env_rl.backend.substrate.ttl" and r.levelno >= logging.ERROR
    ]
    assert len(ttl_errors2) == 1
    assert "event loop closed" in ttl_errors2[0].message


def test_ttl_observability_counters_and_report() -> None:
    """AC-7, AC-8: TTL RunReport fields, distinct counts, Prometheus series, and post-run isolation."""
    from ate_env_rl.observability import Observer, RunReport

    try:
        from prometheus_client import CollectorRegistry

        reg: Any = CollectorRegistry()
    except ImportError:
        reg = None

    obs = Observer(ObservabilityConfig(enable_metrics=(reg is not None)), registry=reg)
    with pytest.raises(ValueError, match="state"):
        obs.ttl_lost("substrate", "invalid")
    with obs.run("none", backend="substrate") as report:
        for _ in range(2):
            obs.ttl_late_renewal("substrate")
        for _ in range(3):
            obs.ttl_lost("substrate", "held")
        for _ in range(5):
            obs.ttl_lost("substrate", "pooled")
        with pytest.raises(ValueError, match="state"):
            report.add_ttl_lost("bogus")

    # Events after Observer.run() exits move Prometheus counters only, not the finished report.
    obs.ttl_late_renewal("substrate")
    obs.ttl_lost("substrate", "held")
    obs.ttl_lost("substrate", "pooled")

    assert isinstance(report, RunReport)
    assert report.ttl_late_renewals == 2
    assert report.ttl_lost_held == 3
    assert report.ttl_lost_pooled == 5
    assert report.to_dict()["ttl"] == {
        "late_renewals": 2,
        "lost_held": 3,
        "lost_pooled": 5,
    }
    assert "ttl: late_renewals=2  lost_held=3  lost_pooled=5" in report.summary()
    if reg is not None:
        assert (
            reg.get_sample_value("ate_env_fleet_ttl_late_renewals_total", {"backend": "substrate"})
            == 3.0
        )
        assert (
            reg.get_sample_value(
                "ate_env_fleet_ttl_lost_environments_total",
                {"backend": "substrate", "state": "held"},
            )
            == 4.0
        )
        assert (
            reg.get_sample_value(
                "ate_env_fleet_ttl_lost_environments_total",
                {"backend": "substrate", "state": "pooled"},
            )
            == 6.0
        )


@pytest.mark.parametrize(
    "mode",
    ["non-empty", "empty", "emptied-by-teardown"],
)
def test_fl49_recover_if_loop_closed_clears_pending_calls(
    mode: str,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-49: recover_if_loop_closed resolves stale _pending_calls and _pending_teardown_futs."""
    caplog.set_level(logging.ERROR, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, client, _ = _controller(clock)
    stale_fut: concurrent.futures.Future[Any] = concurrent.futures.Future()
    stub_td_futs: list[concurrent.futures.Future[Any]] = []

    def _never_run_rcts(
        coro: Any, _loop: asyncio.AbstractEventLoop
    ) -> concurrent.futures.Future[Any]:
        coro.close()
        fut: concurrent.futures.Future[Any] = concurrent.futures.Future()
        stub_td_futs.append(fut)
        return fut

    runner1 = LoopRunner("fl49-recover-loop1")
    loop1 = runner1.loop
    try:
        runner1.run(ctrl.track_async("x1", 90.0, "held", run_id="r1"))
        if mode == "non-empty":
            runner1.run(ctrl.track_async("x-td", 90.0, "held", run_id="r-td"))
            td_ids = ("x-td",)
            td_run = "r-td"
        elif mode == "empty":
            runner1.run(ctrl.remove_for_delete_async("x1", cancel_if_empty=True))
            assert ctrl._entries == {}
            td_ids = ("x-td",)
            td_run = "r-td"
        else:
            # Emptied by the queued teardown itself: x1 is the only tracked actor.
            td_ids = ("x1",)
            td_run = "r1"
        assert ctrl._loop is loop1
    except BaseException:
        runner1.stop()
        raise

    monkeypatch.setattr(_ttl_mod, "_run_coroutine_threadsafe", _never_run_rcts)
    loop2 = asyncio.new_event_loop()
    try:
        async def _run_recovery() -> None:
            td_task = asyncio.create_task(
                ctrl.remove_for_teardown_async(list(td_ids), run_id=td_run, teardown_gen=7)
            )
            await _wait_until(
                lambda: len(stub_td_futs) == 1 and bool(ctrl._pending_teardown_futs)
            )
            with ctrl._pending_calls_lock:
                ctrl._pending_calls[stale_fut] = loop1
            await asyncio.to_thread(runner1.stop)
            assert loop1.is_closed()
            assert not td_task.done()

            ctrl.recover_if_loop_closed(asyncio.get_running_loop())
            await asyncio.wait_for(td_task, timeout=2.0)

        loop2.run_until_complete(_run_recovery())
        assert ctrl._loop is loop2
        assert stale_fut.done() and stale_fut.result() is None
        assert len(stub_td_futs) == 1
        assert stub_td_futs[0].done() and stub_td_futs[0].result() is False
        assert not ctrl._pending_calls
        assert not ctrl._pending_teardown_futs
        assert ctrl._is_stale_teardown("held", td_run, 6)
        assert not ctrl._is_stale_teardown("held", td_run, 7)
        for aid in td_ids:
            assert aid not in ctrl._entries
        ttl_errors = [
            r
            for r in caplog.records
            if r.name == "ate_env_rl.backend.substrate.ttl" and r.levelno >= logging.ERROR
        ]
        if mode == "non-empty":
            assert len(ttl_errors) == 1
            assert set(ctrl._entries) == {"x1"}
            assert ctrl._task is not None and not ctrl._task.done()
            clock.advance(30.0)
            loop2.run_until_complete(_wait_until(lambda: {c[0] for c in client.calls} == {"x1"}))
            assert all(c[0] != "x-td" for c in client.calls)
        else:
            assert ttl_errors == []
            assert ctrl._entries == {}
            assert ctrl._task is None
            clock.advance(30.0)
            loop2.run_until_complete(asyncio.sleep(0))
            assert client.calls == []
        loop2.run_until_complete(ctrl.close_async())
    finally:
        if not loop1.is_closed():
            runner1.stop()
        loop2.close()


async def test_fl48_fl49_injected_close_async_resolves_pending_calls() -> None:
    """FL-48, FL-49: injected-loop close_async resolves stale _pending_calls during _shutdown_on_loop."""
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock)
    await ctrl.track_async("inj-1", 90.0, "held", run_id="r1")
    loop = asyncio.get_running_loop()
    assert ctrl._loop is loop
    stale_fut: concurrent.futures.Future[Any] = concurrent.futures.Future()
    with ctrl._pending_calls_lock:
        ctrl._pending_calls[stale_fut] = loop

    await ctrl.close_async()
    assert stale_fut.done() and stale_fut.result() is None
    assert not ctrl._pending_calls
    assert ctrl._entries == {}
    assert ctrl._task is None


def test_fl42_commit_on_cancel_post_resolve_cancel_and_closed_caller_loop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """FL-42: commit_on_cancel handles pre/post-deliver cancel and closed caller loop cleanly."""
    caplog.set_level(logging.WARNING, logger="concurrent.futures")
    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock)
    ctrl_loop = asyncio.new_event_loop()
    ctrl_errors: list[dict[str, Any]] = []
    ctrl_loop.set_exception_handler(lambda _loop, ctx: ctrl_errors.append(ctx))
    ctrl._owns_client = True
    ctrl._loop = ctrl_loop
    ctrl_queue: list[tuple[Any, tuple[Any, ...]]] = []

    def _capture_cst(cb: Any, *args: Any) -> None:
        ctrl_queue.append((cb, args))

    ctrl_loop.call_soon_threadsafe = _capture_cst  # type: ignore[method-assign]

    def _drain_ctrl() -> None:
        while ctrl_queue:
            cb, args = ctrl_queue.pop(0)
            ctrl_loop.call_soon(cb, *args)
        ctrl_loop.run_until_complete(asyncio.sleep(0))

    try:
        # Cases 1 & 2 (pre-deliver and post-deliver cancel): controller resolves fut
        # (result and exception); caller cancels either before _deliver runs or right
        # after _deliver sets waiter's result/exception and before task.__wakeup runs.
        for cancel_after_deliver in (False, True):
            for raise_err in (False, True):
                caplog.clear()
                caller_loop = asyncio.new_event_loop()
                caller_errors: list[dict[str, Any]] = []
                caller_loop.set_exception_handler(
                    lambda _loop, ctx, errs=caller_errors: errs.append(ctx)
                )
                called = 0

                def _fn(should_raise: bool = raise_err) -> str:
                    nonlocal called
                    called += 1
                    if should_raise:
                        raise RuntimeError("boom")
                    return "ok"

                try:
                    task = caller_loop.create_task(ctrl._call_on_loop(_fn, commit_on_cancel=True))
                    caller_loop.run_until_complete(asyncio.sleep(0))
                    assert len(ctrl_queue) == 1
                    _drain_ctrl()
                    assert called == 1
                    assert not ctrl._pending_calls
                    if cancel_after_deliver:
                        # _drain_ctrl() already queued _deliver on caller_loop; queuing
                        # task.cancel() behind it cancels task after _deliver sets waiter
                        # and before task.__wakeup resumes.
                        caller_loop.call_soon(task.cancel)
                    else:
                        task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        caller_loop.run_until_complete(task)
                    caller_loop.run_until_complete(asyncio.sleep(0))
                    del task
                    gc.collect()
                    assert caller_errors == []
                    cf_records = [r for r in caplog.records if r.name == "concurrent.futures"]
                    assert cf_records == []
                    ttl_warnings = [
                        r
                        for r in caplog.records
                        if r.name == "ate_env_rl.backend.substrate.ttl"
                        and r.levelno == logging.WARNING
                    ]
                    if raise_err:
                        assert len(ttl_warnings) == 1
                        assert "boom" in ttl_warnings[0].getMessage()
                    else:
                        assert ttl_warnings == []
                finally:
                    caller_loop.close()

        # Cases 3 & 4: caller cancels and closes caller_loop before controller resolves fut
        # (both result and exception paths).
        for raise_err in (False, True):
            caplog.clear()
            caller_loop = asyncio.new_event_loop()
            called = 0

            def _fn_closed(should_raise: bool = raise_err) -> str:
                nonlocal called
                called += 1
                if should_raise:
                    raise RuntimeError("boom-closed")
                return "ok-closed"

            task = caller_loop.create_task(ctrl._call_on_loop(_fn_closed, commit_on_cancel=True))
            caller_loop.run_until_complete(asyncio.sleep(0))
            assert len(ctrl_queue) == 1
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                caller_loop.run_until_complete(task)
            caller_loop.close()

            _drain_ctrl()
            assert called == 1
            assert not ctrl._pending_calls
            cf_records = [r for r in caplog.records if r.name == "concurrent.futures"]
            assert cf_records == []
            ttl_warnings = [
                r
                for r in caplog.records
                if r.name == "ate_env_rl.backend.substrate.ttl"
                and r.levelno == logging.WARNING
            ]
            if raise_err:
                assert len(ttl_warnings) == 1
                assert "boom-closed" in ttl_warnings[0].getMessage()
            else:
                assert ttl_warnings == []
        gc.collect()
        assert ctrl_errors == []
    finally:
        ctrl._owns_client = False
        ctrl._loop = None
        ctrl_loop.close()


def test_fl41_is_tracked_async_dead_injected_loop_recovers_before_reading(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FL-41: dead injected-loop recovery evicts pending teardown ids before is_tracked_async reads."""
    clock = _FakeClock(1000.0)
    ctrl, _client, _ = _controller(clock)
    stub_td_futs: list[concurrent.futures.Future[Any]] = []

    def _never_run_rcts(
        coro: Any, _loop: asyncio.AbstractEventLoop
    ) -> concurrent.futures.Future[Any]:
        coro.close()
        fut: concurrent.futures.Future[Any] = concurrent.futures.Future()
        stub_td_futs.append(fut)
        return fut

    runner1 = LoopRunner("fl41-dead-loop1")
    loop1 = runner1.loop
    try:
        runner1.run(ctrl.track_async("evicted-1", 90.0, "held", run_id="r1"))
        runner1.run(ctrl.track_async("kept-1", 90.0, "held", run_id="r2"))
    except BaseException:
        runner1.stop()
        raise

    monkeypatch.setattr(_ttl_mod, "_run_coroutine_threadsafe", _never_run_rcts)
    loop2 = asyncio.new_event_loop()
    try:
        async def _check() -> None:
            td_task = asyncio.create_task(
                ctrl.remove_for_teardown_async(["evicted-1"], run_id="r1", teardown_gen=1)
            )
            await _wait_until(
                lambda: len(stub_td_futs) == 1 and bool(ctrl._pending_teardown_futs)
            )
            await asyncio.to_thread(runner1.stop)
            assert loop1.is_closed()

            assert await ctrl.is_tracked_async("evicted-1") is False
            assert "evicted-1" not in ctrl._entries
            assert ctrl._loop is loop2
            assert await ctrl.is_tracked_async("kept-1") is True
            await asyncio.wait_for(td_task, timeout=2.0)

        loop2.run_until_complete(_check())
        loop2.run_until_complete(ctrl.close_async())
    finally:
        if not loop1.is_closed():
            runner1.stop()
        loop2.close()


async def test_fl41_is_tracked_async_returns_false_while_closing() -> None:
    """FL-41: is_tracked_async returns False after begin_close() on live and dead loops."""
    # Injected live loop.
    clock1 = _FakeClock(1000.0)
    ctrl1, _, _ = _controller(clock1)
    try:
        await ctrl1.track_async("a1", 90.0, "held", run_id="r1")
        assert await ctrl1.is_tracked_async("a1") is True
        ctrl1.begin_close()
        try:
            assert await ctrl1.is_tracked_async("a1") is False
        finally:
            ctrl1.end_close()
    finally:
        await ctrl1.close_async()

    # Owned live loop (separate LoopRunner thread).
    clock2 = _FakeClock(1000.0)
    ctrl2, _, _ = _controller(clock2, owns_client=True)
    try:
        await ctrl2.track_async("a2", 90.0, "held", run_id="r1")
        assert await ctrl2.is_tracked_async("a2") is True
        ctrl2.begin_close()
        try:
            assert await ctrl2.is_tracked_async("a2") is False
        finally:
            ctrl2.end_close()
    finally:
        await ctrl2.close_async()

    # Dead injected loop after begin_close(): returns False and does not restart renewal task.
    def _run_dead_closing() -> None:
        clock3 = _FakeClock(1000.0)
        ctrl3, _, _ = _controller(clock3)
        loop1 = asyncio.new_event_loop()
        try:
            loop1.run_until_complete(ctrl3.track_async("a3", 90.0, "held", run_id="r1"))
        finally:
            loop1.close()
        loop2 = asyncio.new_event_loop()
        try:
            ctrl3.begin_close()
            try:
                assert loop2.run_until_complete(ctrl3.is_tracked_async("a3")) is False
                assert ctrl3._task is None
            finally:
                ctrl3.end_close()
            loop2.run_until_complete(ctrl3.close_async())
        finally:
            loop2.close()

    await asyncio.to_thread(_run_dead_closing)


async def test_fl41_is_tracked_async_observes_queued_remove_nowait_fifo() -> None:
    """FL-41: is_tracked_async runs on the controller loop behind queued remove_nowait calls."""
    clock = _FakeClock(1000.0)
    ctrl, _, _ = _controller(clock, owns_client=True)
    entered = threading.Event()
    release = threading.Event()
    try:
        await ctrl.track_async("a1", 90.0, "held", run_id="r1")
        await ctrl.track_async("a2", 90.0, "held", run_id="r1")
        loop = ctrl._loop
        assert loop is not None

        def _pause_loop() -> None:
            entered.set()
            release.wait(timeout=5.0)

        loop.call_soon_threadsafe(_pause_loop)
        assert await asyncio.to_thread(entered.wait, 2.0)

        ctrl.remove_nowait("a1")
        check_removed = asyncio.create_task(ctrl.is_tracked_async("a1"))
        check_kept = asyncio.create_task(ctrl.is_tracked_async("a2"))
        await asyncio.sleep(0)
        # While the controller loop is paused, the queued removal has not landed and
        # is_tracked_async must wait for the controller loop rather than reading _entries directly.
        assert not check_removed.done()
        assert not check_kept.done()
        assert "a1" in ctrl._entries

        release.set()
        assert await asyncio.wait_for(check_removed, timeout=2.0) is False
        assert await asyncio.wait_for(check_kept, timeout=2.0) is True
    finally:
        release.set()
        await ctrl.close_async()


@pytest.mark.parametrize("when", ["after_pop", "during_pop"])
@pytest.mark.parametrize("gate", ["none", "teardown", "closing", "not_requested"])
def test_fl42_remove_for_delete_cancel_after_pop_restores_entry(
    monkeypatch: pytest.MonkeyPatch, when: str, gate: str
) -> None:
    """FL-42 (#277): a caller cancelled during or after the controller loop took
    the entry gets it put back in renewal (via the controller-side or caller-side
    restore), except while closing, after a newer teardown, or without
    restore_on_cancel."""
    clock = _FakeClock(1000.0)
    ctrl, cli, _ = _controller(clock)
    ctrl_loop = asyncio.new_event_loop()
    ctrl._owns_client = True
    ctrl._loop = ctrl_loop
    ctrl_queue: list[tuple[Any, tuple[Any, ...]]] = []

    def _capture_cst(cb: Any, *args: Any) -> None:
        ctrl_queue.append((cb, args))

    ctrl_loop.call_soon_threadsafe = _capture_cst  # type: ignore[method-assign]

    def _drain_ctrl() -> None:
        while ctrl_queue:
            cb, args = ctrl_queue.pop(0)
            ctrl_loop.call_soon(cb, *args)
        ctrl_loop.run_until_complete(asyncio.sleep(0))

    async def _track() -> None:
        ctrl._track_on_loop("e", 90.0, "held", "r1", 3, None)

    caller_loop = asyncio.new_event_loop()
    try:
        ctrl_loop.run_until_complete(_track())
        task = caller_loop.create_task(
            ctrl.remove_for_delete_async(
                "e", restore_on_cancel=gate != "not_requested", teardown_gen=3
            )
        )
        caller_loop.run_until_complete(asyncio.sleep(0))
        assert len(ctrl_queue) == 1
        if when == "after_pop":
            _drain_ctrl()
            assert "e" not in ctrl._entries
            if gate == "teardown":
                ctrl._record_teardown_gen("r1", 4)
            elif gate == "closing":
                ctrl.begin_close()
            # The result is queued on the caller loop; the cancel lands first.
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                caller_loop.run_until_complete(task)
            _drain_ctrl()
        else:
            orig_remove = ctrl._remove_for_delete_on_loop

            def _remove_during_pop(actor_id: str, cancel_if_empty: bool) -> Any:
                entry = orig_remove(actor_id, cancel_if_empty)
                assert "e" not in ctrl._entries
                if gate == "teardown":
                    ctrl._record_teardown_gen("r1", 4)
                elif gate == "closing":
                    ctrl.begin_close()
                # Cancel while the removal is mid-flight on ctrl_loop so the
                # controller-side restore path (and its teardown/closing fence)
                # runs directly with ctrl_loop.is_running() == True.
                cancel_exc: list[BaseException] = []

                def _cancel_caller() -> None:
                    task.cancel()
                    try:
                        caller_loop.run_until_complete(task)
                    except BaseException as exc:
                        cancel_exc.append(exc)

                cancel_thread = threading.Thread(target=_cancel_caller)
                cancel_thread.start()
                cancel_thread.join(timeout=5.0)
                assert not cancel_thread.is_alive()
                assert len(cancel_exc) == 1
                assert isinstance(cancel_exc[0], asyncio.CancelledError)
                return entry

            monkeypatch.setattr(ctrl, "_remove_for_delete_on_loop", _remove_during_pop)
            _drain_ctrl()
            _drain_ctrl()
        if gate == "none":
            entry = ctrl._entries["e"]
            assert (entry.state, entry.run_id) == ("held", "r1")
            # Restored as due now, so the drain above renewed it at once.
            assert [call[0] for call in cli.calls] == ["e"]
        else:
            assert "e" not in ctrl._entries
            assert cli.calls == []
        assert not ctrl._pending_calls
    finally:
        if gate == "closing":
            ctrl.end_close()
        caller_loop.close()

        async def _stop() -> None:
            ctrl._entries.clear()
            task = ctrl._cancel_task_if_empty_on_loop()
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)

        ctrl_loop.run_until_complete(_stop())
        ctrl._owns_client = False
        ctrl._loop = None
        ctrl_loop.close()
