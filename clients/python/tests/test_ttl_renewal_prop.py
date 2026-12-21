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

"""Stateful property tests for Substrate runtime TTL renewal (FL-41, FL-42, FL-45, FL-48, FL-49).

Exercises ``SubstrateBackendDriver`` and ``_TtlRenewalController`` across both
single-loop mode (injected client) and deterministic two-loop mode (owned client
with a gated FIFO controller command queue, fake clock, seeded RNG, monotonic
deterministic actor IDs, and wall-clock-free ``wait_for`` so Hypothesis
shrinking and replay stay deterministic without spawning threads or sleeping).

Covers ``FL-41``, ``FL-42``, ``FL-45``, ``FL-48``, and ``FL-49``:
- Pre-delete removal ordering inside the fake ``delete()`` hook for mid-run and
  teardown deletes.
- Positive tracking, negative/stopped tracking after teardown/close/expiry,
  ownership, and ``state`` / ``run_id`` invariants across held, pooled, warming,
  claiming, abandoned warm, and failed-drain actors.
- Immediate ``next_due_at`` reschedule on failed mid-run delete without
  teardown, and no restore on failed teardown or background deletes.
- ``warm_pool_async(wait=True)`` and ``warm_pool_async(wait=False)``,
  ``unwarm_pool_async``, ``resize_pool_async``, concurrent reaps, failed
  creates, task cancellation across phases (including post-resolve cancels on
  the ``ctrl_loop -> driver_loop`` return path), busy ``close_async``, and reuse
  after ``reap_async`` and ``close_async``.
- ``NotFoundError`` accounting across ``RunReport``, ``WARNING`` logs, and an
  isolated Prometheus ``CollectorRegistry`` (clean no-op when absent), including
  exact label-set checks, silence for already-removed actors, post-run expiry
  (held, pooled, and warm-claim), and no double-count with warm-claim
  ``NotFoundError``.

Known exclusions:
- Cancelling ``_delete_unpooled_after_teardown(..., torn_down=True)`` during
  ``remove_for_delete_async(..., cancel_if_empty=True)`` or
  ``_delete_abandoned(..., torn_down=True)`` during
  ``remove_for_teardown_async`` before the renewal loop executes the queued
  removal leaves the torn-down actor renewing (tracked in #288). The state
  machine records only actors hit by that exact window in
  ``known_torn_rfd_cancel_kept``.
"""

from __future__ import annotations

import asyncio
import collections
import concurrent.futures
import contextlib
import contextvars
import dataclasses
import logging
import random
import sys
import threading
import time
import uuid
from collections.abc import Callable, Coroutine, Iterator
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    initialize,
    invariant,
    precondition,
    rule,
    run_state_machine_as_test,
)

import ate_env_rl.backend._ttl as _ttl_mod
import ate_env_rl.backend.substrate as _substrate_mod
from ate_env_rl.backend.substrate import SubstrateBackendDriver
from ate_env_rl.config import WARM_POOL_RUN_ID, ObservabilityConfig
from ate_env_rl.errors import InfrastructureError, NotFoundError, SandboxStartError
from ate_env_rl.observability import Observer, RunReport
from ate_env_rl.types import EnvironmentInfo, EnvironmentStatus, ServerInfo

DEFAULT_TTL_S = 90.0
TEMPLATES = ("tmpl-a", "tmpl-b")
TEMPLATE = TEMPLATES[0]
TTL_LOGGER_NAME = "ate_env_rl.backend.substrate.ttl"
RUN_IDS = st.sampled_from(("run-0", "run-1"))
OPTIONAL_RUN_IDS = st.sampled_from(("run-0", "run-1", None))
TEMPLATE_STRATEGY = st.sampled_from(TEMPLATES)

try:
    from prometheus_client import CollectorRegistry as _CollectorRegistry
except ImportError:
    _CollectorRegistry = None  # type: ignore[assignment,misc]

# ---------------------------------------------------------------------------
# Contextvars tagging in-flight driver operations
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class _AcquireGate:
    slot: int
    get_event: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)
    create_event: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)
    get_outcome: str = "ok"  # "ok" | "not_found" | "error"
    create_fail: bool = False
    create_started_at: float | None = None
    waiting: asyncio.Event | None = None
    waiting_kind: str | None = None  # "get" | "create"
    claiming: str | None = None
    torn_claim: bool = False
    in_track: bool = False
    track_actor_id: str | None = None
    track_seq: int | None = None


@dataclasses.dataclass
class _WarmGate:
    slot: int
    wait: bool
    template: str = TEMPLATE
    create_event: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)
    suspend_event: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)
    create_fail: bool = False
    suspend_fail: bool = False
    torn_by_reap: bool = False
    drained_by_pool_gen: bool = False
    in_create: set[str] = dataclasses.field(default_factory=set)
    in_suspend: set[str] = dataclasses.field(default_factory=set)
    started_ids: set[str] = dataclasses.field(default_factory=set)
    created_ids: set[str] = dataclasses.field(default_factory=set)
    track_expected_ids: set[str] = dataclasses.field(default_factory=set)
    bg_tasks: list[asyncio.Task[Any]] = dataclasses.field(default_factory=list)


@dataclasses.dataclass
class _ReapOp:
    slot: int
    run_id: str
    task: asyncio.Task[Any]
    targets: set[str]
    teardown_seq: int
    in_ttl_remove: bool = False
    ttl_remove_landed: bool = False


_current_acquire: contextvars.ContextVar[_AcquireGate | None] = contextvars.ContextVar(
    "fl41_acquire", default=None
)
_current_warm: contextvars.ContextVar[_WarmGate | None] = contextvars.ContextVar(
    "fl41_warm", default=None
)
_current_delete_kind: contextvars.ContextVar[str] = contextvars.ContextVar(
    "fl41_delete_kind", default="mid_run"
)
_current_release_suspend: contextvars.ContextVar[
    tuple[asyncio.Event, bool] | None
] = contextvars.ContextVar("fl41_release_suspend", default=None)
_current_reap: contextvars.ContextVar[_ReapOp | None] = contextvars.ContextVar(
    "fl41_reap", default=None
)


# ---------------------------------------------------------------------------
# Deterministic clock, module proxies, two-loop gated runner, logging, Prom
# ---------------------------------------------------------------------------


class _ModuleProxy:
    """Thin read-through proxy overriding selected attributes on a module reference."""

    def __init__(self, target: Any, **overrides: Any) -> None:
        self._target = target
        self._overrides = overrides

    def __getattr__(self, name: str) -> Any:
        if name in self._overrides:
            return self._overrides[name]
        return getattr(self._target, name)


class _InlineThread:
    """Runs a helper-thread target synchronously inside the deterministic test."""

    def __init__(self, *, target: Callable[[], None], **_kwargs: Any) -> None:
        self._target = target

    def start(self) -> None:
        self._target()


def _running_loop() -> asyncio.AbstractEventLoop | None:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


def _spin_loop(loop: asyncio.AbstractEventLoop, ticks: int = 16) -> None:
    if loop.is_closed():
        return

    async def _yield() -> None:
        for _ in range(ticks):
            await asyncio.sleep(0)

    loop.run_until_complete(_yield())


class _ManualClock:
    """Single-threaded deterministic monotonic clock."""

    def __init__(self, initial: float = 1000.0) -> None:
        self._now = initial

    def now(self) -> float:
        return self._now

    def advance(self, delta: float) -> float:
        self._now += delta
        return self._now


class _GatedLoopRunner:
    """Deterministic drop-in for ``LoopRunner`` that runs on the caller's thread.

    Cross-loop ``call_soon_threadsafe`` (and therefore ``run_coroutine_threadsafe``
    and ``submit``) appends callbacks to ``queue`` instead of running them on a
    background thread, so the state machine replays delivery step by step.
    """

    def __init__(
        self,
        queue: collections.deque[Callable[[], None]],
        *,
        name: str = "gated-ttl",
    ) -> None:
        self.name = name
        self.queue = queue
        self.stopped = False
        self._loop = asyncio.new_event_loop()
        real_cst = self._loop.call_soon_threadsafe

        def _gated_cst(
            callback: Callable[..., Any],
            *args: Any,
            context: contextvars.Context | None = None,
        ) -> Any:
            if self._loop.is_closed():
                raise RuntimeError("Event loop is closed")
            if _running_loop() is self._loop:
                return real_cst(callback, *args, context=context)

            def _run() -> None:
                if self._loop.is_closed():
                    return
                if context is None:
                    self._loop.call_soon(callback, *args)
                else:
                    self._loop.call_soon(callback, *args, context=context)

            self.queue.append(_run)
            return None

        self._loop.call_soon_threadsafe = _gated_cst  # type: ignore[method-assign]

    @property
    def loop(self) -> asyncio.AbstractEventLoop:
        return self._loop

    def on_loop_thread(self) -> bool:
        return _running_loop() is self._loop

    def submit(self, coro: Coroutine[Any, Any, Any]) -> concurrent.futures.Future[Any]:
        return asyncio.run_coroutine_threadsafe(coro, self._loop)

    def stop(self) -> None:
        if self.stopped:
            return
        self.stopped = True
        if self._loop.is_closed():
            return
        # Drain any already-queued callbacks while closing so unawaited
        # coroutines from cancelled run_coroutine_threadsafe calls close cleanly.
        while self.queue:
            self.queue.popleft()()
        for _ in range(4):
            tasks = [t for t in asyncio.all_tasks(self._loop) if not t.done()]
            if not tasks:
                break
            for t in tasks:
                t.cancel()
            self._loop.run_until_complete(asyncio.gather(*tasks, return_exceptions=True))
        self._loop.close()


def _make_inline_executor_loop() -> asyncio.AbstractEventLoop:
    """Create an event loop whose ``run_in_executor`` runs inline without threads."""
    loop = asyncio.new_event_loop()

    def _inline(executor: Any, func: Callable[..., Any], *args: Any) -> asyncio.Future[Any]:
        fut = loop.create_future()
        try:
            fut.set_result(func(*args))
        except BaseException as exc:
            fut.set_exception(exc)
        return fut

    loop.run_in_executor = _inline  # type: ignore[method-assign]
    return loop


@contextlib.contextmanager
def _deterministic_wait_for() -> Iterator[None]:
    """Disable real wall-clock timers in ``_ttl._wait_for`` and ``substrate.asyncio.wait_for``."""
    orig_ttl_wf = _ttl_mod._wait_for
    orig_sub_asyncio = _substrate_mod.asyncio

    async def _no_timer_wait_for(aw: Any, timeout: float | None = None) -> Any:
        return await aw

    _ttl_mod._wait_for = _no_timer_wait_for  # type: ignore[assignment]
    _substrate_mod.asyncio = _ModuleProxy(orig_sub_asyncio, wait_for=_no_timer_wait_for)  # type: ignore[assignment]
    try:
        yield
    finally:
        _ttl_mod._wait_for = orig_ttl_wf
        _substrate_mod.asyncio = orig_sub_asyncio


@contextlib.contextmanager
def _isolated_prometheus_globals() -> Iterator[None]:
    """Restore global client-metrics flags and default registry after tests."""
    if _CollectorRegistry is None:
        yield
        return

    import prometheus_client

    from ate_env_rl import observability as obs_mod
    from ate_env_rl.telemetry import metrics as client_metrics

    prev_enabled = client_metrics._ENABLED
    prev_hists = dict(client_metrics._HISTOGRAMS)
    prev_subhists = dict(client_metrics._SUBPHASE_HISTOGRAMS)
    prev_faults = client_metrics._CLIENT_FAULTS
    prev_extremes = dict(client_metrics._EXTREMES)
    prev_extreme_vals = dict(client_metrics._EXTREME_VALUES)
    prev_missing = client_metrics._MISSING_LOGGED
    prev_obs_missing = obs_mod._METRICS_OFF_LOGGED
    prev_collectors = set(prometheus_client.REGISTRY._collector_to_names)
    try:
        yield
    finally:
        for collector in list(prometheus_client.REGISTRY._collector_to_names):
            if collector not in prev_collectors:
                with contextlib.suppress(KeyError):
                    prometheus_client.REGISTRY.unregister(collector)
        client_metrics._ENABLED = prev_enabled
        client_metrics._HISTOGRAMS.clear()
        client_metrics._HISTOGRAMS.update(prev_hists)
        client_metrics._SUBPHASE_HISTOGRAMS.clear()
        client_metrics._SUBPHASE_HISTOGRAMS.update(prev_subhists)
        client_metrics._CLIENT_FAULTS = prev_faults
        client_metrics._EXTREMES.clear()
        client_metrics._EXTREMES.update(prev_extremes)
        client_metrics._EXTREME_VALUES.clear()
        client_metrics._EXTREME_VALUES.update(prev_extreme_vals)
        client_metrics._MISSING_LOGGED = prev_missing
        obs_mod._METRICS_OFF_LOGGED = prev_obs_missing


class _TtlWarningRecorder(logging.Handler):
    """Captures ``FL-45`` expiry ``WARNING`` logs on the TTL logger."""

    def __init__(self) -> None:
        super().__init__(level=logging.WARNING)
        self.held_ids: list[str] = []
        self.pooled_ids: list[str] = []
        self.errors: list[str] = []
        self.ambiguous: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        msg = record.getMessage()
        if record.levelno >= logging.ERROR:
            self.errors.append(msg)
            return
        if record.levelno != logging.WARNING:
            return
        if "expired on the server" not in msg:
            return
        is_held = "active rollout" in msg
        is_pooled = "warm-pool" in msg.lower()
        if is_held == is_pooled:
            self.ambiguous.append(f"ambiguous FL-45 warning: {msg!r}")
            return
        # Both _log_lost_env messages pass actor_id as args[0].
        actor_id = str(record.args[0]) if record.args else msg
        if is_held:
            self.held_ids.append(actor_id)
        else:
            self.pooled_ids.append(actor_id)


def _ttl_thread_names() -> list[str]:
    return [
        t.name
        for t in threading.enumerate()
        if t.is_alive() and t.name in ("ate-substrate-driver-ttl", "ate-ttl-runner-stop")
    ]


def _wait_until_sync(pred: Callable[[], bool], *, timeout_s: float = 2.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not pred():
        if time.monotonic() >= deadline:
            raise AssertionError("condition did not become true within timeout")
        time.sleep(0.002)


def _pool(driver: SubstrateBackendDriver) -> list[str]:
    return [aid for actors in driver._warm_paused_pool.values() for aid in actors]


# ---------------------------------------------------------------------------
# Gated fake server and clients
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class _PendingDelete:
    call_id: int
    actor_id: str
    kind: str  # "mid_run" | "background" | "reap"
    event: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)
    outcome: str = "ok"  # "ok" | "fail" | "not_found"
    removed_entry: Any = None
    torn_by_reap: bool = False


@dataclasses.dataclass
class _PendingRenewal:
    call_id: int
    actor_id: str
    ttl_s: float
    entry: Any
    event: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)
    outcome: str = "ok"  # "ok" | "not_found" | "error"


class _FakeServer:
    def __init__(
        self,
        *,
        gate_deletes: bool = True,
        gate_renewals: bool = True,
        expected_ttl_s: float | None = None,
    ) -> None:
        self.gate_deletes = gate_deletes
        self.gate_renewals = gate_renewals
        self.expected_ttl_s = expected_ttl_s
        self.live: set[str] = set()
        self.next_call_id = 0
        self.pending_deletes: dict[int, _PendingDelete] = {}
        self.pending_renewals: dict[int, _PendingRenewal] = {}
        self.ttl_attempts: collections.Counter[str] = collections.Counter()
        self.violations: list[str] = []
        self.on_delete_enter: Callable[[str, str], _PendingDelete | None] | None = None
        self.on_renewal_enter: Callable[[str], Any] | None = None
        self.on_acquire_create_start: Callable[[str, _AcquireGate], None] | None = None
        self.on_warm_create_start: Callable[[str, _WarmGate], None] | None = None

    def alloc_id(self) -> int:
        cid = self.next_call_id
        self.next_call_id += 1
        return cid


class _FakeClient:
    def __init__(self, server: _FakeServer) -> None:
        self.server = server
        self.closed = False
        self.close_calls = 0

    async def server_info(self, *, timeout: Any = None) -> ServerInfo:
        return ServerInfo(
            server="sandboxenv-rl",
            version="fake",
            substrate_version="fake",
            features=("time_to_live", "labels"),
        )

    async def create(self, actor_id: str, **kw: Any) -> None:
        agate = _current_acquire.get()
        if agate is not None:
            if self.server.on_acquire_create_start is not None:
                self.server.on_acquire_create_start(actor_id, agate)
            agate.waiting = agate.create_event
            agate.waiting_kind = "create"
            try:
                await agate.create_event.wait()
            finally:
                if agate.waiting is agate.create_event:
                    agate.waiting = None
                    agate.waiting_kind = None
            if agate.create_fail:
                # NotFoundError fails immediately without retry sleeps.
                raise NotFoundError(f"template for {actor_id} not found")
        wgate = _current_warm.get()
        if wgate is not None:
            wgate.started_ids.add(actor_id)
            if self.server.on_warm_create_start is not None:
                self.server.on_warm_create_start(actor_id, wgate)
            wgate.in_create.add(actor_id)
            try:
                await wgate.create_event.wait()
            finally:
                wgate.in_create.discard(actor_id)
            if wgate.create_fail:
                raise RuntimeError(f"warm create failed for {actor_id}")
            wgate.created_ids.add(actor_id)
            if not wgate.torn_by_reap and not wgate.drained_by_pool_gen:
                wgate.track_expected_ids.add(actor_id)
        self.server.live.add(actor_id)

    async def get(self, actor_id: str, **kw: Any) -> EnvironmentInfo:
        agate = _current_acquire.get()
        outcome = "ok"
        if agate is not None:
            agate.waiting = agate.get_event
            agate.waiting_kind = "get"
            agate.claiming = actor_id
            try:
                await agate.get_event.wait()
            finally:
                agate.claiming = None
                if agate.waiting is agate.get_event:
                    agate.waiting = None
                    agate.waiting_kind = None
            outcome = agate.get_outcome
            # Reset so a fallback warm claim defaults to "ok" unless changed.
            agate.get_outcome = "ok"
        if outcome == "not_found" or actor_id not in self.server.live:
            self.server.live.discard(actor_id)
            raise NotFoundError(f"environment {actor_id!r} not found")
        if outcome == "error":
            raise RuntimeError("transient get error")
        return EnvironmentInfo(
            id=actor_id,
            status=EnvironmentStatus.SUSPENDED,
            template=TEMPLATE,
            atespace="ate-env",
        )

    async def suspend(self, actor_id: str, **kw: Any) -> None:
        wgate = _current_warm.get()
        if wgate is not None:
            if not wgate.wait:
                cur_task = asyncio.current_task()
                if cur_task is not None and cur_task not in wgate.bg_tasks:
                    wgate.bg_tasks.append(cur_task)
            wgate.in_suspend.add(actor_id)
            try:
                await wgate.suspend_event.wait()
            finally:
                wgate.in_suspend.discard(actor_id)
            if wgate.suspend_fail:
                raise RuntimeError("warm suspend failed")
            return
        rel = _current_release_suspend.get()
        if rel is not None:
            event, should_fail = rel
            await event.wait()
            if should_fail:
                raise RuntimeError("release suspend failed")

    async def delete(self, actor_id: str, **kw: Any) -> None:
        kind = _current_delete_kind.get()
        if self.server.on_delete_enter is not None:
            pending = self.server.on_delete_enter(actor_id, kind)
        else:
            pending = None
        if pending is not None and self.server.gate_deletes:
            try:
                await pending.event.wait()
            finally:
                self.server.pending_deletes.pop(pending.call_id, None)
            if pending.outcome == "fail":
                raise RuntimeError("delete failed")
            if pending.outcome == "not_found":
                self.server.live.discard(actor_id)
                raise NotFoundError(f"environment {actor_id!r} not found")
        self.server.live.discard(actor_id)

    async def set_time_to_live(
        self, actor_id: str, time_to_live: float, *, atespace: str = "ate-env"
    ) -> None:
        self.server.ttl_attempts[actor_id] += 1
        if (
            self.server.expected_ttl_s is not None
            and time_to_live != self.server.expected_ttl_s
        ):
            self.server.violations.append(
                f"set_time_to_live({actor_id}) sent time_to_live={time_to_live} "
                f"expected={self.server.expected_ttl_s}"
            )
        entry = (
            self.server.on_renewal_enter(actor_id)
            if self.server.on_renewal_enter is not None
            else None
        )
        if self.server.gate_renewals:
            cid = self.server.alloc_id()
            pending = _PendingRenewal(
                call_id=cid, actor_id=actor_id, ttl_s=time_to_live, entry=entry
            )
            self.server.pending_renewals[cid] = pending
            try:
                await pending.event.wait()
            finally:
                self.server.pending_renewals.pop(cid, None)
            if pending.outcome == "not_found":
                self.server.live.discard(actor_id)
                raise NotFoundError(f"environment {actor_id!r} not found")
            if pending.outcome == "error":
                raise RuntimeError("transient renewal error")
        elif actor_id not in self.server.live:
            raise NotFoundError(f"environment {actor_id!r} not found")

    async def close(self) -> None:
        self.close_calls += 1
        self.closed = True


# ---------------------------------------------------------------------------
# Stateful driver harness
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class _AcquireOp:
    slot: int
    run_id: str
    task: asyncio.Task[Any]
    gate: _AcquireGate


@dataclasses.dataclass
class _WarmOp:
    slot: int
    task: asyncio.Task[Any]
    gate: _WarmGate


@dataclasses.dataclass
class _ReleaseOp:
    actor_id: str
    recycle: bool
    task: asyncio.Task[Any]
    suspend_event: asyncio.Event | None
    torn_by_reap: bool = False


@dataclasses.dataclass
class _DrainOp:
    slot: int
    kind: str  # "unwarm" | "resize"
    task: asyncio.Task[Any]
    actors: set[str] = dataclasses.field(default_factory=set)
    torn_by_reap: bool = False


class _DriverHarness:
    """Shared deterministic setup for TTL renewal property and regression tests."""

    def __init__(
        self,
        *,
        two_loop: bool,
        seed: int = 0,
        ttl_s: float = DEFAULT_TTL_S,
        max_inflight: int = 16,
        gate_deletes: bool = True,
        gate_renewals: bool = True,
        enable_metrics: bool | None = None,
    ) -> None:
        self.two_loop = two_loop
        self.ttl_s = ttl_s
        self.clock = _ManualClock(1000.0)
        self.driver_loop = _make_inline_executor_loop()
        self.ctrl_queue: collections.deque[Callable[[], None]] = collections.deque()
        self.runners: list[_GatedLoopRunner] = []
        self.data_clients: list[_FakeClient] = []
        self.renewal_clients: list[_FakeClient] = []
        self.server = _FakeServer(
            gate_deletes=gate_deletes,
            gate_renewals=gate_renewals,
            expected_ttl_s=ttl_s,
        )

        # Monotonic deterministic UUIDs so actor IDs and sorting stay replayable.
        self._uuid_counter = 0
        self._orig_sub_uuid = _substrate_mod.uuid

        def _next_uuid4() -> uuid.UUID:
            self._uuid_counter += 1
            return uuid.UUID(f"{self._uuid_counter:08x}-0000-4000-8000-000000000000")

        _substrate_mod.uuid = _ModuleProxy(self._orig_sub_uuid, uuid4=_next_uuid4)  # type: ignore[assignment]

        # Patch LoopRunner and helper-thread creation on _ttl_mod rather than
        # duplicating _ensure_owned_runner or _stop_runner_in_helper_thread.
        self._orig_ttl_runner = _ttl_mod.LoopRunner
        self._orig_ttl_threading = _ttl_mod.threading
        if two_loop:

            def _make_gated_runner(name: str = "ate-substrate-driver-ttl") -> _GatedLoopRunner:
                runner = _GatedLoopRunner(self.ctrl_queue, name=name)
                self.runners.append(runner)
                return runner

            _ttl_mod.LoopRunner = _make_gated_runner  # type: ignore[assignment]
            _ttl_mod.threading = _ModuleProxy(self._orig_ttl_threading, Thread=_InlineThread)  # type: ignore[assignment]

        self.registry = _CollectorRegistry() if _CollectorRegistry is not None else None
        if enable_metrics is None:
            want_metrics: bool | None = self.registry is not None
        else:
            want_metrics = enable_metrics
        self.obs = Observer(
            ObservabilityConfig(enable_metrics=want_metrics),
            registry=self.registry if want_metrics else None,
        )
        self._stack = contextlib.ExitStack()
        self.report: RunReport = self._stack.enter_context(
            self.obs.run("none", backend="substrate")
        )

        self.log_recorder = _TtlWarningRecorder()
        self._logger = logging.getLogger(TTL_LOGGER_NAME)
        self._prev_level = self._logger.level
        self._prev_propagate = self._logger.propagate
        self._logger.setLevel(logging.WARNING)
        self._logger.propagate = False
        self._logger.addHandler(self.log_recorder)

        if two_loop:
            self.injected_client: _FakeClient | None = None
            self.driver = SubstrateBackendDriver(
                api_endpoint="127.0.0.1:0",
                time_to_live_s=ttl_s,
                clock=self.clock.now,
                rng=random.Random(seed),
                renewal_concurrency=max_inflight,
                background_delete_timeout_s=0.0,
            )
            self.driver._new_client = self._make_data_client  # type: ignore[method-assign]
            self.driver._ttl._client_factory = self._make_renewal_client  # type: ignore[assignment]
        else:
            self.injected_client = self._make_data_client()
            self.driver = SubstrateBackendDriver(
                client=self.injected_client,  # type: ignore[arg-type]
                time_to_live_s=ttl_s,
                clock=self.clock.now,
                rng=random.Random(seed),
                renewal_concurrency=max_inflight,
                background_delete_timeout_s=0.0,
            )
        self.driver.observer = self.obs
        # Skip lazy GetServerInfo in tight loops while keeping _time_to_live_s enabled.
        self.driver._ttl_needs_lazy_check = False

        self._closed = False

    def _make_data_client(self) -> _FakeClient:
        cli = _FakeClient(self.server)
        self.data_clients.append(cli)
        return cli

    def _make_renewal_client(self) -> _FakeClient:
        cli = _FakeClient(self.server)
        self.renewal_clients.append(cli)
        return cli

    @property
    def ctrl_loop(self) -> asyncio.AbstractEventLoop | None:
        return self.driver._ttl._loop

    def spin_driver(self, ticks: int = 16) -> None:
        _spin_loop(self.driver_loop, ticks)

    def spin_ctrl(self, ticks: int = 16) -> None:
        if self.two_loop:
            for runner in self.runners:
                if not runner.loop.is_closed():
                    _spin_loop(runner.loop, ticks)
            return
        loop = self.ctrl_loop
        if loop is not None and not loop.is_closed():
            _spin_loop(loop, ticks)

    def deliver_one_ctrl_only(self) -> bool:
        """Deliver one controller callback on ``ctrl_loop`` without spinning ``driver_loop``."""
        if not self.ctrl_queue:
            return False
        cb = self.ctrl_queue.popleft()
        cb()
        self.spin_ctrl()
        return True

    def deliver_one(self) -> bool:
        if not self.deliver_one_ctrl_only():
            return False
        self.spin_driver()
        return True

    def deliver_all(self, *, max_steps: int = 200) -> int:
        delivered = 0
        while self.ctrl_queue and delivered < max_steps:
            self.deliver_one()
            delivered += 1
        self.spin_ctrl()
        self.spin_driver()
        return delivered

    def wake_ctrl(self) -> None:
        ctrl = self.driver._ttl
        loop = ctrl._loop
        if loop is None or loop.is_closed():
            return
        loop.call_soon(ctrl._wake_on_loop)
        self.spin_ctrl()
        if not self.two_loop:
            self.spin_driver()

    def advance_clock(self, delta: float) -> None:
        self.clock.advance(delta)
        self.wake_ctrl()

    def assert_prom_lost_exact(self, expected_held: int, expected_pooled: int) -> None:
        """Assert exact Prometheus lost-environment counts and zero stray label series."""
        if self.registry is None or not self.obs.metrics:
            return
        observed: dict[tuple[tuple[str, str], ...], float] = {}
        for metric in self.registry.collect():
            for sample in metric.samples:
                if sample.name == "ate_env_fleet_ttl_lost_environments_total":
                    key = tuple(sorted(sample.labels.items()))
                    observed[key] = float(sample.value)
        held_key = (("backend", "substrate"), ("state", "held"))
        pooled_key = (("backend", "substrate"), ("state", "pooled"))
        allowed = {held_key, pooled_key}
        stray = set(observed) - allowed
        assert not stray, f"stray Prometheus ttl_lost label series: {sorted(stray)}"
        assert observed.get(held_key, 0.0) == float(expected_held), (
            f"prom held={observed.get(held_key, 0.0)} expected={expected_held}"
        )
        assert observed.get(pooled_key, 0.0) == float(expected_pooled), (
            f"prom pooled={observed.get(pooled_key, 0.0)} expected={expected_pooled}"
        )

    def run_close_async(self) -> None:
        task = self.driver_loop.create_task(self.driver.close_async())
        for _ in range(32):
            self.spin_driver()
            self.deliver_all()
            if task.done():
                break
        assert task.done(), "close_async did not finish after draining controller queue"
        task.result()

    def exit_run(self) -> None:
        self._stack.close()

    def shutdown(self, extra_tasks: list[asyncio.Task[Any]] | None = None) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            # Release any gated deletes/renewals before cancelling so tasks unwind fast.
            for pd in list(self.server.pending_deletes.values()):
                pd.event.set()
            for pr in list(self.server.pending_renewals.values()):
                pr.event.set()
            tasks = list(extra_tasks or [])
            for t in tasks:
                if not t.done():
                    t.cancel()
            if not self.driver_loop.is_closed():
                for _ in range(8):
                    self.deliver_all()
                    pending = [t for t in asyncio.all_tasks(self.driver_loop) if not t.done()]
                    if not pending:
                        break
                    for t in pending:
                        t.cancel()
                    self.driver_loop.run_until_complete(
                        asyncio.gather(*pending, return_exceptions=True)
                    )
            for runner in self.runners:
                runner.stop()
            if not self.driver_loop.is_closed():
                self.driver_loop.close()
        finally:
            _ttl_mod.LoopRunner = self._orig_ttl_runner  # type: ignore[misc]
            _ttl_mod.threading = self._orig_ttl_threading
            _substrate_mod.uuid = self._orig_sub_uuid
            self._stack.close()
            self._logger.removeHandler(self.log_recorder)
            self._logger.setLevel(self._prev_level)
            self._logger.propagate = self._prev_propagate


# ---------------------------------------------------------------------------
# Stateful TTL renewal state machine (FL-41, FL-42, FL-45, FL-48, FL-49)
# ---------------------------------------------------------------------------


class TtlRenewalMachine(RuleBasedStateMachine):
    """Interleaves driver lifecycle ops, cancels, controller delivery, and renewals."""

    def __init__(self) -> None:
        super().__init__()
        self.h: _DriverHarness | None = None
        self.next_slot = 0
        self.acquires: dict[int, _AcquireOp] = {}
        self.warm_ops: dict[int, _WarmOp] = {}
        self.warm_suspends: dict[int, _WarmOp] = {}
        self.releases: dict[str, _ReleaseOp] = {}
        self.drains: dict[int, _DrainOp] = {}
        self.reap_ops: dict[int, _ReapOp] = {}

        # Independent ghost model sets.
        self.held: set[str] = set()
        self.untracked_held: set[str] = set()  # held actors whose TTL stopped in a cancelled reap
        self.pooled_origin: set[str] = set()  # unpooled abandoned/failed-drain/cancelled-reap
        self.expected_unpooled_restored: set[str] = set()
        self.torn: set[str] = set()
        self.expired_ids: set[str] = set()
        self.must_stay_untracked: set[str] = set()
        self.closed_out: set[str] = set()
        self.warm_claim_nf_seen: set[str] = set()
        self.warm_claim_nf_expected: set[str] = set()
        # Independent ghost renewal-entry generation and state (decouples
        # finish_renewal from reading private ctrl._entries).
        self._entry_gen_seq: int = 0
        self.model_entry_gen: dict[str, int] = {}
        self.model_state: dict[str, str] = {}
        self.model_track_at: dict[str, float] = {}
        self.model_attempts_at_track: dict[str, int] = {}
        self.create_started_at: dict[str, float] = {}
        # Known #288 exclusion: torn-down delete cancelled during TTL removal
        # before ctrl_loop popped the entry.
        self.known_torn_rfd_cancel_kept: set[str] = set()
        self.removed_for_delete: dict[str, Any] = {}
        # Queued track/restore calls: actor_id -> (state, run_id, teardown_gen)
        self.queued_tracks_and_restores: dict[str, tuple[str, str | None, int]] = {}
        self.model_min_pool_gen: int = 0
        self.model_min_run_gen: dict[str, int] = {}
        # actor_id -> (fail_now, attempts_before_restore)
        self.pending_immediate_restore: dict[str, tuple[float, int]] = {}
        self.restore_queued: set[str] = set()
        self.expected_lost_held: set[str] = set()
        self.expected_lost_pooled: set[str] = set()
        self.step_count = 0
        self.close_count = 0
        self._closing_now = False
        self._driver_spin_pending = False

    def _alloc(self) -> int:
        s = self.next_slot
        self.next_slot += 1
        return s

    def _model_is_stale_teardown(
        self, state: str, run_id: str | None, teardown_gen: int
    ) -> bool:
        if state == "pooled" or run_id is None:
            return teardown_gen < self.model_min_pool_gen
        return teardown_gen < self.model_min_run_gen.get(run_id, 0)

    def _model_record_teardown_gen(self, run_id: str | None, teardown_gen: int) -> None:
        assert self.h is not None
        self.model_min_pool_gen = max(self.model_min_pool_gen, teardown_gen)
        if run_id is not None:
            self.model_min_run_gen[run_id] = max(
                self.model_min_run_gen.get(run_id, 0), teardown_gen
            )
        for aid, (state, op_run_id, gen) in list(self.queued_tracks_and_restores.items()):
            if aid not in self.model_entry_gen and self._model_is_stale_teardown(
                state, op_run_id, gen
            ):
                self.must_stay_untracked.add(aid)
                self.held.discard(aid)
                self.pooled_origin.discard(aid)
                self.expected_unpooled_restored.discard(aid)
                self.pending_immediate_restore.pop(aid, None)

    @initialize(
        two_loop=st.booleans(),
        seed=st.integers(0, 10000),
        warm_first=st.booleans(),
        ttl_s=st.sampled_from((90.0, 120.0, 180.0)),
        max_inflight=st.sampled_from((1, 2, 16)),
    )
    def setup_driver(
        self,
        two_loop: bool,
        seed: int,
        warm_first: bool,
        ttl_s: float,
        max_inflight: int,
    ) -> None:
        self.h = _DriverHarness(
            two_loop=two_loop,
            seed=seed,
            ttl_s=ttl_s,
            max_inflight=max_inflight,
        )
        self._install_hooks()
        # Seed one held actor on run-1 and optionally one pooled actor so early
        # steps reach release, recycle, claim, unwarm, reap, and renewal.
        self._seed_acquire("run-1", TEMPLATES[0])
        if warm_first:
            self._seed_warm(TEMPLATES[0])

    def _install_hooks(self) -> None:
        assert self.h is not None
        h = self.h
        driver = h.driver
        ctrl = driver._ttl

        def _on_acquire_create_start(actor_id: str, agate: _AcquireGate) -> None:
            now = h.clock.now()
            agate.create_started_at = now
            self.create_started_at[actor_id] = now

        h.server.on_acquire_create_start = _on_acquire_create_start

        def _on_warm_create_start(actor_id: str, wgate: _WarmGate) -> None:
            self.create_started_at[actor_id] = h.clock.now()
            if wgate.torn_by_reap:
                self.torn.add(actor_id)

        h.server.on_warm_create_start = _on_warm_create_start

        # 1. Track deletion kind and assert pre-delete removal ordering inside delete().
        orig_bg_delete = driver._background_delete

        async def _spy_bg_delete(actor_id: str, why: str) -> None:
            tok = _current_delete_kind.set("background")
            try:
                await orig_bg_delete(actor_id, why)
            finally:
                _current_delete_kind.reset(tok)

        driver._background_delete = _spy_bg_delete  # type: ignore[method-assign]

        orig_reap_actors = driver._reap_actors

        async def _spy_reap_actors(run_id: str) -> int:
            tok = _current_delete_kind.set("reap")
            try:
                return await orig_reap_actors(run_id)
            finally:
                _current_delete_kind.reset(tok)

        driver._reap_actors = _spy_reap_actors  # type: ignore[method-assign]

        orig_rfd_on_loop = ctrl._remove_for_delete_on_loop

        def _spy_rfd_on_loop(actor_id: str, cancel_if_empty: bool) -> Any:
            removed = orig_rfd_on_loop(actor_id, cancel_if_empty)
            if removed is not None:
                self.model_entry_gen.pop(actor_id, None)
                self.model_state.pop(actor_id, None)
                self.model_track_at.pop(actor_id, None)
                self.model_attempts_at_track.pop(actor_id, None)
                self.known_torn_rfd_cancel_kept.discard(actor_id)
            return removed

        ctrl._remove_for_delete_on_loop = _spy_rfd_on_loop  # type: ignore[method-assign]

        orig_remove_for_delete = ctrl.remove_for_delete_async

        async def _spy_remove_for_delete(actor_id: str, *args: Any, **kwargs: Any) -> Any:
            cancel_if_empty = bool(kwargs.get("cancel_if_empty", False))
            try:
                removed = await orig_remove_for_delete(actor_id, *args, **kwargs)
            except BaseException:
                if cancel_if_empty and actor_id in self.model_entry_gen:
                    # Known #288 race: cancelling torn-down remove_for_delete_async
                    # before ctrl_loop pops the entry leaves the actor renewing.
                    self.known_torn_rfd_cancel_kept.add(actor_id)
                raise
            self.removed_for_delete[actor_id] = removed
            return removed

        ctrl.remove_for_delete_async = _spy_remove_for_delete  # type: ignore[method-assign]

        def _on_delete_enter(actor_id: str, kind: str) -> _PendingDelete:
            # During close_async(), _begin_owned_close() clears _loop before
            # _shutdown_on_loop drains ctrl_queue, so a queued remove_for_delete_async
            # returns None as stale right before _shutdown_on_loop clears _entries.
            if actor_id in ctrl._entries and not (self._closing_now and h.ctrl_queue):
                h.server.violations.append(
                    f"delete({actor_id}, kind={kind}) invoked while still in TTL renewal set"
                )
            removed_entry = self.removed_for_delete.pop(actor_id, None)
            # Any later delete cancels an older pending immediate-restore expectation.
            self.pending_immediate_restore.pop(actor_id, None)
            self.expected_unpooled_restored.discard(actor_id)
            cid = h.server.alloc_id()
            pd = _PendingDelete(
                call_id=cid,
                actor_id=actor_id,
                kind=kind,
                removed_entry=removed_entry,
                torn_by_reap=actor_id in self.torn or bool(self.reap_ops),
            )
            h.server.pending_deletes[cid] = pd
            return pd

        h.server.on_delete_enter = _on_delete_enter

        # 2. Track renewal entries & reject renewals of expired or closed-out actors.
        def _on_renewal_enter(actor_id: str) -> Any:
            if len(h.server.pending_renewals) >= ctrl._max_inflight:
                h.server.violations.append(
                    f"in-flight renewals exceeded max_inflight={ctrl._max_inflight} "
                    f"entering {actor_id} (already pending={len(h.server.pending_renewals)})"
                )
            if actor_id in self.expired_ids:
                h.server.violations.append(f"renewed already-expired actor {actor_id}")
            if not h.ctrl_queue and not self._closing_now:
                if actor_id in self.closed_out:
                    h.server.violations.append(f"renewed closed-out actor {actor_id}")
                if (
                    actor_id in self.must_stay_untracked
                    and actor_id not in self.known_torn_rfd_cancel_kept
                ):
                    h.server.violations.append(f"renewed must-stay-untracked actor {actor_id}")
            return self.model_entry_gen.get(actor_id, 0)

        h.server.on_renewal_enter = _on_renewal_enter

        orig_set_state_on_loop = ctrl._set_state_on_loop

        def _spy_set_state_on_loop(
            actor_id: str, state: str, run_id: str | None = None
        ) -> None:
            orig_set_state_on_loop(actor_id, state, run_id)  # type: ignore[arg-type]
            if actor_id in self.model_entry_gen:
                self.model_state[actor_id] = state

        ctrl._set_state_on_loop = _spy_set_state_on_loop  # type: ignore[method-assign]

        orig_wc_nf_on_loop = ctrl._report_warm_claim_not_found_on_loop

        def _spy_wc_nf_on_loop(actor_id: str) -> None:
            orig_wc_nf_on_loop(actor_id)
            if actor_id in self.model_entry_gen:
                self.model_entry_gen.pop(actor_id, None)
                self.model_state.pop(actor_id, None)
                self.model_track_at.pop(actor_id, None)
                self.model_attempts_at_track.pop(actor_id, None)
                self.expired_ids.add(actor_id)
                self.known_torn_rfd_cancel_kept.discard(actor_id)
                self.held.discard(actor_id)
                self.untracked_held.discard(actor_id)
                self.pooled_origin.discard(actor_id)
                self.expected_unpooled_restored.discard(actor_id)
                self.pending_immediate_restore.pop(actor_id, None)
                self.restore_queued.discard(actor_id)
                if actor_id in self.warm_claim_nf_expected:
                    self.warm_claim_nf_expected.discard(actor_id)
                    self.expected_lost_pooled.add(actor_id)

        ctrl._report_warm_claim_not_found_on_loop = _spy_wc_nf_on_loop  # type: ignore[method-assign]

        # 3. Observe track_async and _track_on_loop for cancel and teardown fencing.
        orig_track = ctrl.track_async

        async def _spy_track(
            actor_id: str,
            ttl_s: float,
            state: str,
            *,
            run_id: str | None = None,
            teardown_gen: int = 0,
            created_at: float | None = None,
        ) -> None:
            self.queued_tracks_and_restores[actor_id] = (state, run_id, teardown_gen)
            if actor_id not in self.model_entry_gen and self._model_is_stale_teardown(
                state, run_id, teardown_gen
            ):
                self.must_stay_untracked.add(actor_id)
            agate = _current_acquire.get()
            if agate is not None:
                agate.in_track = True
                agate.track_actor_id = actor_id
                agate.track_seq = teardown_gen
            try:
                await orig_track(
                    actor_id,
                    ttl_s,
                    state,  # type: ignore[arg-type]
                    run_id=run_id,
                    teardown_gen=teardown_gen,
                    created_at=created_at,
                )
            finally:
                if agate is not None:
                    agate.in_track = False
                    agate.track_actor_id = None
                    agate.track_seq = None

        ctrl.track_async = _spy_track  # type: ignore[method-assign]

        orig_track_on_loop = ctrl._track_on_loop

        def _spy_track_on_loop(
            actor_id: str,
            ttl_s: float,
            state: str,
            run_id: str | None,
            teardown_gen: int,
            created_at: float | None,
        ) -> bool:
            self.queued_tracks_and_restores.pop(actor_id, None)
            now = h.clock.now()
            model_stale = self._model_is_stale_teardown(state, run_id, teardown_gen)
            res = orig_track_on_loop(
                actor_id,
                ttl_s,
                state,  # type: ignore[arg-type]
                run_id,
                teardown_gen,
                created_at,
            )
            if not ctrl._closing and not model_stale:
                self._entry_gen_seq += 1
                self.model_entry_gen[actor_id] = self._entry_gen_seq
                self.model_state[actor_id] = state
                started_at = self.create_started_at.pop(actor_id, None)
                self.model_track_at[actor_id] = (
                    min(started_at, now) if started_at is not None else now
                )
                self.model_attempts_at_track[actor_id] = h.server.ttl_attempts[actor_id]
                if started_at is not None:
                    entry = ctrl._entries.get(actor_id)
                    max_due = max(now, started_at + ttl_s / 3.0)
                    if entry is not None and entry.next_due_at > max_due + 1e-9:
                        h.server.violations.append(
                            f"created {actor_id} ({state}) next_due_at={entry.next_due_at} > "
                            f"create-anchored bound {max_due} (created_at={started_at})"
                        )
            return res

        ctrl._track_on_loop = _spy_track_on_loop  # type: ignore[method-assign]

        # 4. Observe restore_after_failed_delete_async/nowait and _restore_on_loop.
        orig_restore_async = ctrl.restore_after_failed_delete_async

        async def _spy_restore_async(
            actor_id: str,
            entry: Any,
            *,
            run_id: str | None = None,
            teardown_gen: int = 0,
        ) -> None:
            self.queued_tracks_and_restores[actor_id] = (entry.state, run_id, teardown_gen)
            if actor_id not in self.model_entry_gen and self._model_is_stale_teardown(
                entry.state, run_id, teardown_gen
            ):
                self.must_stay_untracked.add(actor_id)
                self.pending_immediate_restore.pop(actor_id, None)
            await orig_restore_async(actor_id, entry, run_id=run_id, teardown_gen=teardown_gen)

        ctrl.restore_after_failed_delete_async = _spy_restore_async  # type: ignore[method-assign]

        orig_restore_nowait = ctrl.restore_after_failed_delete_nowait

        def _spy_restore_nowait(
            actor_id: str,
            entry: Any,
            *,
            run_id: str | None = None,
            teardown_gen: int = 0,
        ) -> None:
            self.queued_tracks_and_restores[actor_id] = (entry.state, run_id, teardown_gen)
            if actor_id not in self.model_entry_gen and self._model_is_stale_teardown(
                entry.state, run_id, teardown_gen
            ):
                self.must_stay_untracked.add(actor_id)
                self.pending_immediate_restore.pop(actor_id, None)
            orig_restore_nowait(actor_id, entry, run_id=run_id, teardown_gen=teardown_gen)

        ctrl.restore_after_failed_delete_nowait = _spy_restore_nowait  # type: ignore[method-assign]

        orig_restore_on_loop = ctrl._restore_on_loop

        def _spy_restore_on_loop(
            actor_id: str, entry: Any, run_id: str | None, teardown_gen: int
        ) -> bool:
            self.queued_tracks_and_restores.pop(actor_id, None)
            now = h.clock.now()
            model_stale = self._model_is_stale_teardown(entry.state, run_id, teardown_gen)
            res = orig_restore_on_loop(actor_id, entry, run_id, teardown_gen)
            if not ctrl._closing and not model_stale:
                self._entry_gen_seq += 1
                self.model_entry_gen[actor_id] = self._entry_gen_seq
                self.model_state[actor_id] = entry.state
                self.model_track_at[actor_id] = now
                self.model_attempts_at_track[actor_id] = h.server.ttl_attempts[actor_id]
            elif model_stale and actor_id not in self.model_entry_gen:
                self.must_stay_untracked.add(actor_id)
                self.held.discard(actor_id)
                self.expected_unpooled_restored.discard(actor_id)
            if ctrl._closing or model_stale:
                self.restore_queued.discard(actor_id)
            exp = self.pending_immediate_restore.pop(actor_id, None)
            if exp is not None and not ctrl._closing and not model_stale:
                restored = ctrl._entries.get(actor_id)
                if restored is None:
                    h.server.violations.append(
                        f"restore_on_loop did not re-insert non-stale {actor_id} "
                        f"(state={entry.state!r})"
                    )
                elif restored.next_due_at > now:
                    h.server.violations.append(
                        f"restored {actor_id} with next_due_at={restored.next_due_at} > now={now}"
                    )
            return res

        ctrl._restore_on_loop = _spy_restore_on_loop  # type: ignore[method-assign]

        # 5. Observe remove_for_teardown_async phases and teardown gen recording.
        orig_remove_td = ctrl.remove_for_teardown_async

        async def _spy_remove_td(
            actor_ids: Any, *, run_id: str | None = None, teardown_gen: int = 0
        ) -> None:
            ids = list(actor_ids)
            op = _current_reap.get()
            if op is not None and run_id is not None:
                op.in_ttl_remove = True
                op.teardown_seq = teardown_gen
            try:
                await orig_remove_td(ids, run_id=run_id, teardown_gen=teardown_gen)
            except BaseException:
                if op is None:
                    # Known #288 race: cancelling _delete_abandoned's
                    # remove_for_teardown_async before ctrl_loop pops the entries.
                    for aid in ids:
                        if aid in self.model_entry_gen:
                            self.known_torn_rfd_cancel_kept.add(aid)
                raise
            finally:
                if op is not None and run_id is not None:
                    op.in_ttl_remove = False

        ctrl.remove_for_teardown_async = _spy_remove_td  # type: ignore[method-assign]

        orig_remove_td_coro = ctrl._remove_for_teardown_coro

        async def _spy_remove_td_coro(
            actor_ids: Any, run_id: str | None, teardown_gen: int
        ) -> bool:
            ids = list(actor_ids)
            try:
                return await orig_remove_td_coro(ids, run_id, teardown_gen)
            finally:
                self._model_record_teardown_gen(run_id, teardown_gen)
                self.must_stay_untracked.update(ids)
                for aid in ids:
                    self.model_entry_gen.pop(aid, None)
                    self.model_state.pop(aid, None)
                    self.model_track_at.pop(aid, None)
                    self.model_attempts_at_track.pop(aid, None)
                    self.known_torn_rfd_cancel_kept.discard(aid)
                    self.pending_immediate_restore.pop(aid, None)
                    self.restore_queued.discard(aid)
                    self.expected_unpooled_restored.discard(aid)
                    if aid in self.held:
                        self.untracked_held.add(aid)
                    self.held.discard(aid)
                    self.pooled_origin.discard(aid)
                    self.warm_claim_nf_expected.discard(aid)
                if run_id is not None:
                    for rop in self.reap_ops.values():
                        if rop.run_id == run_id and rop.teardown_seq == teardown_gen:
                            rop.ttl_remove_landed = True

        ctrl._remove_for_teardown_coro = _spy_remove_td_coro  # type: ignore[method-assign]

        orig_apply_dead = ctrl._apply_dead_loop_teardown

        def _spy_apply_dead(actor_ids: Any, run_id: str | None, teardown_gen: int) -> None:
            ids = list(actor_ids)
            orig_apply_dead(ids, run_id, teardown_gen)
            self._model_record_teardown_gen(run_id, teardown_gen)
            self.must_stay_untracked.update(ids)
            for aid in ids:
                self.model_entry_gen.pop(aid, None)
                self.model_state.pop(aid, None)
                self.model_track_at.pop(aid, None)
                self.model_attempts_at_track.pop(aid, None)
                self.known_torn_rfd_cancel_kept.discard(aid)
                self.pending_immediate_restore.pop(aid, None)
                self.restore_queued.discard(aid)
                self.expected_unpooled_restored.discard(aid)
                if aid in self.held:
                    self.untracked_held.add(aid)
                self.held.discard(aid)
                self.pooled_origin.discard(aid)
                self.warm_claim_nf_expected.discard(aid)
            if run_id is not None:
                for rop in self.reap_ops.values():
                    if rop.run_id == run_id and rop.teardown_seq == teardown_gen:
                        rop.ttl_remove_landed = True

        ctrl._apply_dead_loop_teardown = _spy_apply_dead  # type: ignore[method-assign]

    def _seed_acquire(self, run_id: str, template: str) -> None:
        assert self.h is not None
        task = self.h.driver_loop.create_task(self.h.driver.acquire_async(template, run_id))
        self.h.spin_driver()
        self.h.deliver_all()
        inst = self.h.driver_loop.run_until_complete(task)
        self.held.add(inst.instance_id)

    def _seed_warm(self, template: str) -> None:
        assert self.h is not None
        task = self.h.driver_loop.create_task(self.h.driver.warm_pool_async(template, 1))
        self.h.spin_driver()
        self.h.deliver_all()
        self.h.driver_loop.run_until_complete(task)

    def _settle_and_collect(self) -> None:
        assert self.h is not None
        h = self.h
        self.step_count += 1
        self._driver_spin_pending = False
        h.spin_driver()
        if not h.two_loop:
            h.spin_ctrl()

        # Collect finished acquires.
        for slot, op in list(self.acquires.items()):
            if not op.task.done():
                continue
            del self.acquires[slot]
            if op.task.cancelled():
                continue
            exc = op.task.exception()
            if exc is not None:
                assert isinstance(exc, SandboxStartError), f"unexpected acquire error: {exc!r}"
                continue
            inst = op.task.result()
            aid = inst.instance_id
            if (
                aid not in self.must_stay_untracked
                and aid not in self.closed_out
                and aid not in self.expired_ids
                and aid in h.driver._owned_actors
            ):
                self.held.add(aid)

        # Collect finished warm_pool tasks.
        for slot, op in list(self.warm_ops.items()):
            if not op.task.done():
                continue
            del self.warm_ops[slot]
            if op.task.cancelled():
                for aid in op.gate.started_ids:
                    if (
                        aid not in self.must_stay_untracked
                        and aid not in self.closed_out
                        and aid not in self.torn
                    ):
                        self.pooled_origin.add(aid)
                continue
            exc = op.task.exception()
            if exc is not None:
                assert isinstance(exc, SandboxStartError), f"unexpected warm error: {exc!r}"
                for aid in op.gate.started_ids:
                    if (
                        aid not in self.must_stay_untracked
                        and aid not in self.closed_out
                        and aid not in self.torn
                    ):
                        self.pooled_origin.add(aid)
                continue
            if not op.gate.wait:
                bg = [t for t in op.gate.bg_tasks if not t.done()]
                if bg:
                    op.gate.bg_tasks = bg
                    self.warm_suspends[slot] = op

        # Prune finished wait=False background suspend groups.
        for slot, op in list(self.warm_suspends.items()):
            op.gate.bg_tasks = [t for t in op.gate.bg_tasks if not t.done()]
            if not op.gate.bg_tasks:
                del self.warm_suspends[slot]

        # Collect finished releases.
        for aid, op in list(self.releases.items()):
            if not op.task.done():
                continue
            del self.releases[aid]
            if op.task.cancelled():
                continue
            exc = op.task.exception()
            if exc is not None:
                raise exc
            if aid in _pool(h.driver):
                self.held.discard(aid)
                self.untracked_held.discard(aid)
                self.pooled_origin.discard(aid)
                self.expected_unpooled_restored.discard(aid)
            elif (
                aid in h.driver._owned_actors
                and aid not in self.must_stay_untracked
                and aid not in self.closed_out
                and aid not in self.expired_ids
            ):
                was_restored = aid in self.restore_queued
                self.restore_queued.discard(aid)
                if (not op.torn_by_reap and not self.reap_ops) or was_restored:
                    self.held.add(aid)
                else:
                    self.held.discard(aid)
                    self.pooled_origin.discard(aid)
                    self.must_stay_untracked.add(aid)
            else:
                self.restore_queued.discard(aid)
                self.held.discard(aid)
                if (
                    aid in h.driver._owned_actors
                    and aid in self.must_stay_untracked
                    and aid not in self.closed_out
                ):
                    self.untracked_held.add(aid)
                else:
                    self.untracked_held.discard(aid)

        # Collect finished drain (unwarm/resize) tasks.
        for slot, dop in list(self.drains.items()):
            if not dop.task.done():
                continue
            del self.drains[slot]
            for aid in dop.actors:
                self.restore_queued.discard(aid)
            if not dop.task.cancelled():
                exc = dop.task.exception()
                if exc is not None:
                    assert isinstance(exc, SandboxStartError), f"unexpected drain error: {exc!r}"

        # Collect finished reaps.
        for slot, rop in list(self.reap_ops.items()):
            if not rop.task.done():
                continue
            del self.reap_ops[slot]
            if not rop.task.cancelled():
                exc = rop.task.exception()
                if exc is not None:
                    assert isinstance(exc, InfrastructureError), f"unexpected reap error: {exc!r}"
                self.must_stay_untracked.update(rop.targets)
                self.held -= rop.targets
                self.pooled_origin -= rop.targets
                self.expected_unpooled_restored -= rop.targets

    def _actors_in_warming(self) -> set[str]:
        out: set[str] = set()
        for op in self.warm_ops.values():
            out |= op.gate.started_ids | op.gate.created_ids
        for op in self.warm_suspends.values():
            out |= op.gate.started_ids | op.gate.created_ids
        return out

    def _claiming_actors(self) -> set[str]:
        return {op.gate.claiming for op in self.acquires.values() if op.gate.claiming is not None}

    def _active_bg_delete_actors(self) -> set[str]:
        assert self.h is not None
        return {aid for t, aid in self.h.driver._background_deletes.items() if not t.done()}

    def _can_close(self) -> bool:
        assert self.h is not None
        # Allow busy close_driver (including queued _pending_calls / teardown futs)
        # while capping frequency so 4-6 step sequences develop before reset.
        return (
            self.close_count < 1
            and self.step_count >= 5
            and (
                bool(self.h.driver._ttl._entries)
                or bool(self.h.ctrl_queue)
                or bool(self.acquires)
                or bool(self.releases)
                or bool(self.drains)
                or bool(self.reap_ops)
            )
        )

    def _releasable_held(self) -> list[str]:
        assert self.h is not None
        pending_del_actors = {pd.actor_id for pd in self.h.server.pending_deletes.values()}
        bg_del_actors = self._active_bg_delete_actors()
        return sorted(
            aid
            for aid in (self.held | self.untracked_held)
            if aid in self.h.driver._owned_actors
            and aid not in self.releases
            and aid not in _pool(self.h.driver)
            and aid not in self.closed_out
            and aid not in pending_del_actors
            and aid not in bg_del_actors
        )

    def _tracked_releasable_held(self) -> list[str]:
        assert self.h is not None
        return sorted(
            aid
            for aid in self.held
            if aid in self.h.driver._owned_actors
            and aid not in self.releases
            and aid not in _pool(self.h.driver)
            and aid not in self.must_stay_untracked
            and aid not in self.closed_out
        )

    def _cancellable_warm_slots(self) -> list[int]:
        return sorted(set(self.warm_ops) | set(self.warm_suspends))

    def _waiting_warm_create_slots(self) -> list[int]:
        return sorted(
            s
            for s, op in self.warm_ops.items()
            if not op.gate.create_event.is_set() and op.gate.in_create
        )

    def _waiting_warm_suspend_slots(self) -> list[int]:
        slots: set[int] = set()
        for s, op in self.warm_ops.items():
            if not op.gate.suspend_event.is_set() and op.gate.in_suspend:
                slots.add(s)
        for s, op in self.warm_suspends.items():
            if not op.gate.suspend_event.is_set() and op.gate.in_suspend:
                slots.add(s)
        return sorted(slots)

    def _waiting_acquire_slots(self) -> list[int]:
        return sorted(s for s, op in self.acquires.items() if op.gate.waiting is not None)

    def _waiting_release_suspend_ids(self) -> list[str]:
        return sorted(
            aid
            for aid, op in self.releases.items()
            if op.suspend_event is not None and not op.suspend_event.is_set()
        )

    def _bg_pending_delete_ids(self) -> list[int]:
        assert self.h is not None
        return sorted(
            cid
            for cid, pd in self.h.server.pending_deletes.items()
            if pd.kind == "background"
        )

    # --- Rules ---

    @precondition(lambda self: self.h is not None and len(self.acquires) < 3)
    @rule(
        run_id=RUN_IDS,
        template=TEMPLATE_STRATEGY,
        get_outcome=st.sampled_from(("ok", "not_found", "error")),
        create_fail=st.sampled_from((False, False, False, True)),
    )
    def start_acquire(
        self, run_id: str, template: str, get_outcome: str, create_fail: bool
    ) -> None:
        assert self.h is not None
        slot = self._alloc()
        gate = _AcquireGate(slot=slot, get_outcome=get_outcome, create_fail=create_fail)

        async def _run() -> Any:
            _current_acquire.set(gate)
            return await self.h.driver.acquire_async(template, run_id)  # type: ignore[union-attr]

        task = self.h.driver_loop.create_task(_run())
        self.acquires[slot] = _AcquireOp(slot=slot, run_id=run_id, task=task, gate=gate)
        self._settle_and_collect()

    @precondition(lambda self: bool(self._waiting_acquire_slots()))
    @rule(data=st.data())
    def advance_acquire(self, data: st.DataObject) -> None:
        assert self.h is not None
        slot = data.draw(st.sampled_from(self._waiting_acquire_slots()))
        gate = self.acquires[slot].gate
        assert gate.waiting is not None
        if gate.waiting_kind == "get" and gate.claiming is not None:
            claiming = gate.claiming
            if gate.get_outcome == "not_found" or claiming not in self.h.server.live:
                self.warm_claim_nf_seen.add(claiming)
                if (
                    claiming not in self.expired_ids
                    and claiming not in self.must_stay_untracked
                    and claiming not in self.closed_out
                ):
                    self.warm_claim_nf_expected.add(claiming)
        gate.waiting.set()
        self._settle_and_collect()

    @precondition(lambda self: bool(self.acquires))
    @rule(data=st.data())
    def cancel_acquire(self, data: st.DataObject) -> None:
        assert self.h is not None
        slot = data.draw(st.sampled_from(sorted(self.acquires)))
        op = self.acquires[slot]
        gate = op.gate
        was_in_track = gate.in_track
        track_aid = gate.track_actor_id
        op.task.cancel()
        self._settle_and_collect()
        if was_in_track and track_aid is not None:
            # acquire_async calls remove_nowait(actor_id) and re-owns under WARM_POOL_RUN_ID.
            self.held.discard(track_aid)
            self.must_stay_untracked.add(track_aid)

    @precondition(
        lambda self: self.h is not None and len(self.warm_ops) + len(self.warm_suspends) < 3
    )
    @rule(
        template=TEMPLATE_STRATEGY,
        wait=st.booleans(),
        replicas=st.integers(1, 2),
        run_id=OPTIONAL_RUN_IDS,
        create_fail=st.sampled_from((False, False, False, True)),
        suspend_fail=st.booleans(),
    )
    def start_warm_pool(
        self,
        template: str,
        wait: bool,
        replicas: int,
        run_id: str | None,
        create_fail: bool,
        suspend_fail: bool,
    ) -> None:
        assert self.h is not None
        slot = self._alloc()
        gate = _WarmGate(
            slot=slot,
            wait=wait,
            template=template,
            create_fail=create_fail,
            suspend_fail=suspend_fail,
            torn_by_reap=bool(self.reap_ops),
        )

        async def _run() -> None:
            _current_warm.set(gate)
            await self.h.driver.warm_pool_async(  # type: ignore[union-attr]
                template, replicas, wait=wait, run_id=run_id
            )

        task = self.h.driver_loop.create_task(_run())
        self.warm_ops[slot] = _WarmOp(slot=slot, task=task, gate=gate)
        self._settle_and_collect()

    @precondition(lambda self: bool(self._waiting_warm_create_slots()))
    @rule(data=st.data())
    def advance_warm_create(self, data: st.DataObject) -> None:
        slot = data.draw(st.sampled_from(self._waiting_warm_create_slots()))
        self.warm_ops[slot].gate.create_event.set()
        self._settle_and_collect()

    @precondition(lambda self: bool(self._waiting_warm_suspend_slots()))
    @rule(data=st.data())
    def advance_warm_suspend(self, data: st.DataObject) -> None:
        slot = data.draw(st.sampled_from(self._waiting_warm_suspend_slots()))
        op = self.warm_ops.get(slot) or self.warm_suspends[slot]
        op.gate.suspend_event.set()
        self._settle_and_collect()

    @precondition(lambda self: bool(self._cancellable_warm_slots()))
    @rule(data=st.data())
    def cancel_warm_pool(self, data: st.DataObject) -> None:
        slot = data.draw(st.sampled_from(self._cancellable_warm_slots()))
        if slot in self.warm_ops:
            self.warm_ops[slot].task.cancel()
        else:
            op = self.warm_suspends[slot]
            for t in op.gate.bg_tasks:
                if not t.done():
                    t.cancel()
                    break
            for aid in op.gate.created_ids:
                if (
                    aid not in self.must_stay_untracked
                    and aid not in self.closed_out
                    and aid not in self.torn
                ):
                    self.pooled_origin.add(aid)
        self._settle_and_collect()

    @precondition(lambda self: bool(self._releasable_held()))
    @rule(
        data=st.data(),
        recycle=st.booleans(),
        suspend_fail=st.sampled_from((False, False, True)),
    )
    def start_release(self, data: st.DataObject, recycle: bool, suspend_fail: bool) -> None:
        assert self.h is not None
        aid = data.draw(st.sampled_from(self._releasable_held()))
        self.held.discard(aid)
        self.untracked_held.discard(aid)
        susp_ev = asyncio.Event() if recycle else None

        async def _run() -> None:
            if susp_ev is not None:
                _current_release_suspend.set((susp_ev, suspend_fail))
            await self.h.driver.release_async(aid, recycle=recycle)  # type: ignore[union-attr]

        task = self.h.driver_loop.create_task(_run())
        self.releases[aid] = _ReleaseOp(
            actor_id=aid,
            recycle=recycle,
            task=task,
            suspend_event=susp_ev,
            torn_by_reap=bool(self.reap_ops),
        )
        self._settle_and_collect()

    @precondition(lambda self: bool(self._waiting_release_suspend_ids()))
    @rule(data=st.data())
    def advance_release_suspend(self, data: st.DataObject) -> None:
        aid = data.draw(st.sampled_from(self._waiting_release_suspend_ids()))
        ev = self.releases[aid].suspend_event
        assert ev is not None
        ev.set()
        self._settle_and_collect()

    @precondition(lambda self: bool(self.releases))
    @rule(data=st.data())
    def cancel_release(self, data: st.DataObject) -> None:
        assert self.h is not None
        aid = data.draw(st.sampled_from(sorted(self.releases)))
        op = self.releases[aid]
        was_torn = op.torn_by_reap or bool(self.reap_ops) or self._closing_now
        was_restoring = aid in self.restore_queued
        op.task.cancel()
        self._settle_and_collect()
        self.restore_queued.discard(aid)
        if was_torn and not was_restoring:
            self.must_stay_untracked.add(aid)
            self.held.discard(aid)
        elif (
            aid in self.h.driver._owned_actors
            and aid not in self.expired_ids
            and aid not in self.must_stay_untracked
            and aid not in self.closed_out
        ):
            self.held.add(aid)
        elif (
            aid in self.h.driver._owned_actors
            and aid in self.must_stay_untracked
            and aid not in self.closed_out
        ):
            self.untracked_held.add(aid)

    @precondition(
        lambda self: self.h is not None
        and not self.reap_ops
        and not self.h.ctrl_queue
        and not self._driver_spin_pending
        and bool(self._tracked_releasable_held())
    )
    @rule(data=st.data())
    def recycle_held_to_pool(self, data: st.DataObject) -> None:
        assert self.h is not None
        h = self.h
        aid = data.draw(st.sampled_from(self._tracked_releasable_held()))
        self.held.discard(aid)
        task = h.driver_loop.create_task(h.driver.release_async(aid, recycle=True))
        h.spin_driver()
        h.deliver_all()
        assert task.done(), "recycle_held_to_pool did not finish"
        task.result()
        self._settle_and_collect()

    @precondition(
        lambda self: self.h is not None
        and not self.reap_ops
        and not self.h.ctrl_queue
        and not self._driver_spin_pending
        and bool(self._tracked_releasable_held())
    )
    @rule(data=st.data(), cancel_during_restore=st.booleans())
    def release_delete_fail_mid_run(
        self, data: st.DataObject, cancel_during_restore: bool
    ) -> None:
        assert self.h is not None
        h = self.h
        aid = data.draw(st.sampled_from(self._tracked_releasable_held()))
        self.held.discard(aid)
        task = h.driver_loop.create_task(h.driver.release_async(aid, recycle=False))
        h.spin_driver()
        h.deliver_all()
        matches = [pd for pd in h.server.pending_deletes.values() if pd.actor_id == aid]
        assert matches, f"expected pending delete for {aid}"
        pd = matches[-1]
        pd.outcome = "fail"
        if pd.removed_entry is not None:
            self.pending_immediate_restore[aid] = (h.clock.now(), h.server.ttl_attempts[aid])
            self.restore_queued.add(aid)
        pd.event.set()
        h.spin_driver()
        if h.two_loop and cancel_during_restore and pd.removed_entry is not None:
            # Cancel while restore_after_failed_delete_async is queued on ctrl_queue (#278).
            task.cancel()
            h.spin_driver()
            if not task.cancelled():
                detail = (
                    f"exc={task.exception()!r}"
                    if task.done() and task.exception() is not None
                    else (f"result={task.result()!r}" if task.done() else "still pending")
                )
                raise AssertionError(
                    f"expected release_async cancel while restore was queued "
                    f"(done={task.done()}, {detail}, ctrl_queue={len(h.ctrl_queue)}, "
                    f"loop={h.driver._ttl._loop!r})"
                )
            h.deliver_all()
        else:
            h.deliver_all()
            assert task.done(), "release_delete_fail_mid_run did not finish"
            task.result()
        self.restore_queued.discard(aid)
        if aid in h.driver._owned_actors and aid not in self.expired_ids:
            self.held.add(aid)
        self._settle_and_collect()

    @precondition(
        lambda self: self.h is not None
        and self.h.two_loop
        and self.h.driver._ttl._loop is not None
        and not self.h.driver._ttl._loop.is_closed()
        and not self.h.driver._ttl._closing
        and not self.reap_ops
        and not self.h.ctrl_queue
        and not self._driver_spin_pending
        and bool(_pool(self.h.driver))
    )
    @rule(data=st.data(), run_id=RUN_IDS)
    def cancel_warm_claim_during_not_found(self, data: st.DataObject, run_id: str) -> None:
        assert self.h is not None
        h = self.h
        templates = [t for t in TEMPLATES if h.driver._warm_paused_pool.get((t, None, None))]
        template = data.draw(st.sampled_from(templates))
        gate = _AcquireGate(slot=self._alloc(), get_outcome="not_found")

        async def _claim() -> Any:
            _current_acquire.set(gate)
            return await h.driver.acquire_async(template, run_id)

        task = h.driver_loop.create_task(_claim())
        h.spin_driver()
        claiming = gate.claiming
        assert claiming is not None, "expected warm claim to pause in get()"
        self.warm_claim_nf_seen.add(claiming)
        if (
            claiming not in self.expired_ids
            and claiming not in self.must_stay_untracked
            and claiming not in self.closed_out
        ):
            self.warm_claim_nf_expected.add(claiming)
        gate.get_event.set()
        h.spin_driver()
        # Cancel while report_warm_claim_not_found_async is queued on ctrl_queue (#278).
        task.cancel()
        h.spin_driver()
        if not task.cancelled():
            detail = (
                f"exc={task.exception()!r}"
                if task.done() and task.exception() is not None
                else (f"result={task.result()!r}" if task.done() else "still pending")
            )
            raise AssertionError(
                f"expected acquire_async cancel while warm-claim report was queued "
                f"(done={task.done()}, {detail}, ctrl_queue={len(h.ctrl_queue)}, "
                f"loop={h.driver._ttl._loop!r})"
            )
        h.deliver_all()
        self._settle_and_collect()

    @precondition(
        lambda self: self.h is not None
        and len(self.drains) < 2
        and (
            bool(_pool(self.h.driver))
            or bool(self.warm_ops)
            or bool(self.warm_suspends)
        )
    )
    @rule(template=TEMPLATE_STRATEGY)
    def start_unwarm(self, template: str) -> None:
        assert self.h is not None
        slot = self._alloc()
        for wop in self.warm_ops.values():
            if wop.gate.template == template:
                wop.gate.drained_by_pool_gen = True
        pool_before = set(_pool(self.h.driver))
        task = self.h.driver_loop.create_task(self.h.driver.unwarm_pool_async(template))
        dop = _DrainOp(slot=slot, kind="unwarm", task=task, torn_by_reap=bool(self.reap_ops))
        self.drains[slot] = dop
        self._settle_and_collect()
        drained = pool_before - set(_pool(self.h.driver))
        dop.actors.update(drained)
        self.pooled_origin.update(
            drained - self.must_stay_untracked - self.closed_out - self.expired_ids - self.torn
        )

    @precondition(
        lambda self: self.h is not None
        and len(self.drains) < 2
        and len(self.warm_ops) + len(self.warm_suspends) < 3
    )
    @rule(data=st.data(), template=TEMPLATE_STRATEGY, wait=st.booleans())
    def start_resize(self, data: st.DataObject, template: str, wait: bool) -> None:
        assert self.h is not None
        cur = len(self.h.driver._warm_paused_pool.get((template, None, None), []))
        targets = [r for r in (0, 1, 2) if r != cur or self.warm_ops or self.warm_suspends]
        replicas = data.draw(st.sampled_from(targets))
        slot = self._alloc()
        for wop in self.warm_ops.values():
            if wop.gate.template == template:
                wop.gate.drained_by_pool_gen = True
        gate = _WarmGate(
            slot=slot,
            wait=wait,
            template=template,
            suspend_fail=False,
            torn_by_reap=bool(self.reap_ops),
        )

        async def _run() -> None:
            _current_warm.set(gate)
            await self.h.driver.resize_pool_async(template, replicas, wait=wait)  # type: ignore[union-attr]

        pool_before = set(_pool(self.h.driver))
        task = self.h.driver_loop.create_task(_run())
        dop = _DrainOp(slot=slot, kind="resize", task=task, torn_by_reap=bool(self.reap_ops))
        self.drains[slot] = dop
        # Register gate so if resize grows into warm_pool_async, its gates are reachable.
        self.warm_ops[slot] = _WarmOp(slot=slot, task=task, gate=gate)
        self._settle_and_collect()
        drained = pool_before - set(_pool(self.h.driver))
        dop.actors.update(drained)
        self.pooled_origin.update(
            drained - self.must_stay_untracked - self.closed_out - self.expired_ids - self.torn
        )

    @precondition(lambda self: bool(self.drains))
    @rule(data=st.data())
    def cancel_drain(self, data: st.DataObject) -> None:
        assert self.h is not None
        slot = data.draw(st.sampled_from(sorted(self.drains)))
        dop = self.drains[slot]
        was_torn = dop.torn_by_reap or bool(self.reap_ops) or self._closing_now
        dop.task.cancel()
        self._settle_and_collect()
        for aid in dop.actors:
            was_restoring = aid in self.restore_queued
            self.restore_queued.discard(aid)
            if was_torn and not was_restoring:
                if aid not in self.model_entry_gen:
                    self.must_stay_untracked.add(aid)
                    self.pooled_origin.discard(aid)
                    self.expected_unpooled_restored.discard(aid)
                elif (
                    aid in self.h.driver._owned_actors
                    and aid not in self.expired_ids
                    and aid not in self.must_stay_untracked
                    and aid not in self.closed_out
                ):
                    self.pooled_origin.add(aid)
            elif (
                aid in self.h.driver._owned_actors
                and aid not in self.expired_ids
                and aid not in self.must_stay_untracked
                and aid not in self.closed_out
            ):
                self.pooled_origin.add(aid)
                if aid not in self.torn and not was_torn:
                    self.expected_unpooled_restored.add(aid)

    def _finish_delete_by_id(self, cid: int, outcome: str) -> None:
        assert self.h is not None
        h = self.h
        pd = h.server.pending_deletes[cid]
        pd.outcome = outcome
        if outcome == "fail":
            torn = (
                pd.actor_id in self.torn
                or pd.torn_by_reap
                or bool(self.reap_ops)
                or self._closing_now
                or pd.actor_id in self.closed_out
                or pd.actor_id in self.must_stay_untracked
            )
            if pd.kind != "mid_run" or torn:
                # Failed teardown, torn abandoned, or background delete MUST stay untracked.
                self.must_stay_untracked.add(pd.actor_id)
                self.held.discard(pd.actor_id)
                self.pooled_origin.discard(pd.actor_id)
                self.expected_unpooled_restored.discard(pd.actor_id)
                self.pending_immediate_restore.pop(pd.actor_id, None)
            elif pd.removed_entry is not None and pd.actor_id not in self.expired_ids:
                self.pending_immediate_restore[pd.actor_id] = (
                    h.clock.now(),
                    h.server.ttl_attempts[pd.actor_id],
                )
                self.restore_queued.add(pd.actor_id)
                if pd.removed_entry.state == "pooled":
                    self.pooled_origin.add(pd.actor_id)
                    self.expected_unpooled_restored.add(pd.actor_id)
        else:
            self.held.discard(pd.actor_id)
            self.untracked_held.discard(pd.actor_id)
            self.pooled_origin.discard(pd.actor_id)
            self.expected_unpooled_restored.discard(pd.actor_id)
            self.pending_immediate_restore.pop(pd.actor_id, None)
        pd.event.set()
        self._settle_and_collect()

    @precondition(lambda self: self.h is not None and bool(self.h.server.pending_deletes))
    @rule(data=st.data(), outcome=st.sampled_from(("ok", "fail", "not_found")))
    def finish_delete(self, data: st.DataObject, outcome: str) -> None:
        assert self.h is not None
        cid = data.draw(st.sampled_from(sorted(self.h.server.pending_deletes)))
        self._finish_delete_by_id(cid, outcome)

    @precondition(lambda self: self.h is not None and bool(self._bg_pending_delete_ids()))
    @rule(data=st.data(), outcome=st.sampled_from(("fail", "fail", "ok")))
    def finish_background_delete(self, data: st.DataObject, outcome: str) -> None:
        cid = data.draw(st.sampled_from(self._bg_pending_delete_ids()))
        self._finish_delete_by_id(cid, outcome)

    @precondition(lambda self: self.h is not None and len(self.reap_ops) < 2)
    @rule(run_id=RUN_IDS)
    def start_reap(self, run_id: str) -> None:
        assert self.h is not None
        h = self.h
        slot = self._alloc()
        with h.driver._lock:
            warm_now = set(_pool(h.driver))
            targets = {
                aid
                for aid, inst in h.driver._owned_actors.items()
                if inst.run_id == run_id or aid in warm_now or inst.run_id == WARM_POOL_RUN_ID
            } | warm_now
            next_seq = h.driver._ttl_reap_seq + 1
        # Mark all overlapping warm/claim/release/drain/delete ops torn in ghost model.
        for wop in (*self.warm_ops.values(), *self.warm_suspends.values()):
            wop.gate.torn_by_reap = True
            self.torn.update(wop.gate.started_ids | wop.gate.created_ids)
        for aop in self.acquires.values():
            if aop.gate.claiming is not None:
                aop.gate.torn_claim = True
                self.torn.add(aop.gate.claiming)
        for rop in self.releases.values():
            rop.torn_by_reap = True
            self.torn.add(rop.actor_id)
        for dop in self.drains.values():
            dop.torn_by_reap = True
            self.torn.update(dop.actors)
        for pd in h.server.pending_deletes.values():
            pd.torn_by_reap = True
            self.torn.add(pd.actor_id)
        # A teardown cancels any pending immediate-restore expectation for mid-run deletes.
        self.pending_immediate_restore.clear()
        self.expected_unpooled_restored -= self.torn | targets

        reap_holder: list[_ReapOp] = []

        async def _run() -> int:
            _current_reap.set(reap_holder[0])
            return await h.driver.reap_async(run_id)

        task = h.driver_loop.create_task(_run())
        op = _ReapOp(slot=slot, run_id=run_id, task=task, targets=targets, teardown_seq=next_seq)
        reap_holder.append(op)
        self.reap_ops[slot] = op
        self._settle_and_collect()

    @precondition(lambda self: bool(self.reap_ops))
    @rule(data=st.data())
    def cancel_reap(self, data: st.DataObject) -> None:
        assert self.h is not None
        slot = data.draw(st.sampled_from(sorted(self.reap_ops)))
        op = self.reap_ops[slot]
        was_in_ttl_remove = op.in_ttl_remove
        had_landed = op.ttl_remove_landed
        if was_in_ttl_remove and not had_landed:
            # Cancelling remove_for_teardown_async records teardown_gen synchronously
            # in finally, fencing any still-queued stale tracks or restores.
            self._model_record_teardown_gen(op.run_id, op.teardown_seq)
            for aid in op.targets:
                inst = self.h.driver._owned_actors.get(aid)
                if (
                    inst is not None
                    and aid not in self.held
                    and aid not in self.must_stay_untracked
                    and aid not in self.closed_out
                ):
                    self.pooled_origin.add(aid)
        op.task.cancel()
        self._settle_and_collect()
        if had_landed:
            self.untracked_held.update(
                aid
                for aid in op.targets
                if aid in self.h.driver._owned_actors and aid not in self.closed_out
            )
            self.must_stay_untracked.update(op.targets)
            self.held -= op.targets
            self.pooled_origin -= op.targets
            self.expected_unpooled_restored -= op.targets
        else:
            self.pending_immediate_restore.clear()

    @precondition(lambda self: self.h is not None and bool(self.h.ctrl_queue))
    @rule()
    def deliver_ctrl_one(self) -> None:
        """Deliver one controller callback without spinning driver_loop (opens return window)."""
        assert self.h is not None
        self.h.deliver_one_ctrl_only()
        self._driver_spin_pending = True

    @precondition(lambda self: self.h is not None and self._driver_spin_pending)
    @rule()
    def spin_driver_loop(self) -> None:
        assert self.h is not None
        self._settle_and_collect()

    @precondition(lambda self: self.h is not None and bool(self.h.ctrl_queue))
    @rule()
    def deliver_ctrl_all(self) -> None:
        assert self.h is not None
        self.h.deliver_all()
        self._settle_and_collect()

    @precondition(lambda self: self.h is not None and bool(self.h.driver._ttl._entries))
    @rule(delta=st.sampled_from((10.0, 30.0, 60.0)))
    def advance_clock(self, delta: float) -> None:
        assert self.h is not None
        self.h.advance_clock(delta)
        self._settle_and_collect()

    @precondition(lambda self: self.h is not None and bool(self.h.server.pending_renewals))
    @rule(data=st.data(), outcome=st.sampled_from(("ok", "not_found", "error")))
    def finish_renewal(self, data: st.DataObject, outcome: str) -> None:
        assert self.h is not None
        h = self.h
        cid = data.draw(st.sampled_from(sorted(h.server.pending_renewals)))
        pr = h.server.pending_renewals[cid]
        pr.outcome = outcome
        ok_aid: str | None = None
        ok_attempts_before = 0
        if outcome == "ok":
            cur_gen = self.model_entry_gen.get(pr.actor_id, 0)
            if cur_gen > 0 and cur_gen == pr.entry:
                ok_aid = pr.actor_id
                ok_attempts_before = h.server.ttl_attempts[pr.actor_id]
        elif outcome == "not_found":
            h.server.live.discard(pr.actor_id)
            cur_gen = self.model_entry_gen.get(pr.actor_id, 0)
            if (
                cur_gen > 0
                and cur_gen == pr.entry
                and pr.actor_id not in self.expired_ids
            ):
                state = self.model_state.get(pr.actor_id, "pooled")
                self.model_entry_gen.pop(pr.actor_id, None)
                self.model_state.pop(pr.actor_id, None)
                self.model_track_at.pop(pr.actor_id, None)
                self.model_attempts_at_track.pop(pr.actor_id, None)
                self.expired_ids.add(pr.actor_id)
                self.known_torn_rfd_cancel_kept.discard(pr.actor_id)
                self.held.discard(pr.actor_id)
                self.untracked_held.discard(pr.actor_id)
                self.pooled_origin.discard(pr.actor_id)
                self.expected_unpooled_restored.discard(pr.actor_id)
                self.pending_immediate_restore.pop(pr.actor_id, None)
                self.restore_queued.discard(pr.actor_id)
                self.warm_claim_nf_expected.discard(pr.actor_id)
                if state == "held":
                    self.expected_lost_held.add(pr.actor_id)
                else:
                    self.expected_lost_pooled.add(pr.actor_id)
        pr.event.set()
        h.spin_ctrl()
        if ok_aid is not None and self.model_entry_gen.get(ok_aid, 0) == pr.entry:
            self.model_track_at[ok_aid] = h.clock.now()
            self.model_attempts_at_track[ok_aid] = ok_attempts_before
        self._settle_and_collect()

    @precondition(lambda self: self.h is not None and self._can_close())
    @rule()
    def close_driver(self) -> None:
        assert self.h is not None
        h = self.h
        prev_runner = h.driver._ttl._runner
        prev_renewal_client = h.driver._ttl._client if h.two_loop else None
        prev_data_client = h.driver._client if h.two_loop else None
        self._closing_now = True
        try:
            in_flight_actors = (
                set(h.driver._owned_actors)
                | set(h.driver._ttl._entries)
                | set(self.releases)
                | self._actors_in_warming()
                | self._claiming_actors()
                | {pd.actor_id for pd in h.server.pending_deletes.values()}
            )
            self.closed_out.update(in_flight_actors)
            self.torn.update(in_flight_actors)
            for wop in (*self.warm_ops.values(), *self.warm_suspends.values()):
                wop.gate.torn_by_reap = True
            for rop in self.releases.values():
                rop.torn_by_reap = True
            for dop in self.drains.values():
                dop.torn_by_reap = True
            for pd in h.server.pending_deletes.values():
                pd.torn_by_reap = True
            self.held.clear()
            self.untracked_held.clear()
            self.pooled_origin.clear()
            self.expected_unpooled_restored.clear()
            self.pending_immediate_restore.clear()
            self.restore_queued.clear()
            self.model_entry_gen.clear()
            self.model_state.clear()
            self.model_track_at.clear()
            self.model_attempts_at_track.clear()
            self.known_torn_rfd_cancel_kept.clear()
            # Unlanded warm-claim NotFound reports queued in ctrl_queue are skipped
            # as stale once _begin_owned_close() clears _loop.
            self.warm_claim_nf_expected.clear()
            h.run_close_async()
            self.close_count += 1
        finally:
            self._closing_now = False
        ctrl = h.driver._ttl
        assert ctrl._entries == {}, f"entries remained after close_async: {ctrl._entries}"
        assert ctrl._task is None, "renewal task remained after close_async"
        assert not ctrl._pending_calls, f"pending calls remained after close_async: {ctrl._pending_calls}"
        assert not ctrl._pending_teardown_futs, (
            f"pending teardown futs remained after close_async: {ctrl._pending_teardown_futs}"
        )
        if h.two_loop:
            if prev_runner is not None:
                assert prev_runner.stopped, "owned runner not stopped by close_async"  # type: ignore[attr-defined]
            if prev_renewal_client is not None:
                assert prev_renewal_client.closed, "owned renewal client not closed"  # type: ignore[attr-defined]
            if prev_data_client is not None:
                assert prev_data_client.closed, "owned data client not closed"  # type: ignore[attr-defined]
        else:
            assert h.injected_client is not None
            assert h.injected_client.close_calls == 0, "injected client was closed"
        self._settle_and_collect()

    # --- Invariants ---

    @invariant()
    def no_hook_violations(self) -> None:
        if self.h is None:
            return
        assert not self.h.server.violations, "\n".join(self.h.server.violations)

    @invariant()
    def fl45_accounting_matches_oracle(self) -> None:
        if self.h is None:
            return
        h = self.h
        assert not h.log_recorder.ambiguous, "\n".join(h.log_recorder.ambiguous)
        all_logged = h.log_recorder.held_ids + h.log_recorder.pooled_ids
        assert len(all_logged) == len(set(all_logged)), f"double-counted ttl_lost: {all_logged}"

        settled = not h.ctrl_queue and not self._driver_spin_pending
        exp_h = len(self.expected_lost_held)
        assert h.report.ttl_lost_held == exp_h, (
            f"ttl_lost_held={h.report.ttl_lost_held} expected={exp_h}"
        )
        assert h.report.to_dict()["ttl"]["lost_held"] == exp_h
        assert set(h.log_recorder.held_ids) == self.expected_lost_held, (
            f"held warnings={h.log_recorder.held_ids} expected={sorted(self.expected_lost_held)}"
        )

        if settled:
            assert not self.warm_claim_nf_expected, (
                f"unlanded warm-claim NotFound reports after settle: "
                f"{sorted(self.warm_claim_nf_expected)}"
            )
            exp_p = len(self.expected_lost_pooled)
            assert h.report.ttl_lost_pooled == exp_p, (
                f"ttl_lost_pooled={h.report.ttl_lost_pooled} expected={exp_p}"
            )
            assert h.report.to_dict()["ttl"]["lost_pooled"] == exp_p
            assert set(h.log_recorder.pooled_ids) == self.expected_lost_pooled, (
                f"pooled warnings={h.log_recorder.pooled_ids} "
                f"expected={sorted(self.expected_lost_pooled)}"
            )
            h.assert_prom_lost_exact(exp_h, exp_p)
        else:
            min_p = len(self.expected_lost_pooled)
            max_p = len(self.expected_lost_pooled | self.warm_claim_nf_expected)
            assert min_p <= h.report.ttl_lost_pooled <= max_p, (
                f"ttl_lost_pooled={h.report.ttl_lost_pooled} not in [{min_p}, {max_p}]"
            )

    @invariant()
    def settled_membership_state_and_task(self) -> None:
        if self.h is None or self._closing_now or self.h.ctrl_queue or self._driver_spin_pending:
            return
        h = self.h
        ctrl = h.driver._ttl
        driver = h.driver
        entries = ctrl._entries
        pooled = set(_pool(driver))
        warming = self._actors_in_warming()
        claiming = self._claiming_actors()
        pending_del_actors = {pd.actor_id for pd in h.server.pending_deletes.values()}
        bg_del_actors = self._active_bg_delete_actors()

        # STOPPED: expired, torn/failed-teardown, closed-out, and warm-claim NotFound stay out.
        bad_expired = self.expired_ids & set(entries)
        assert not bad_expired, f"expired actors still tracked: {sorted(bad_expired)}"
        bad_stopped = (self.must_stay_untracked - self.known_torn_rfd_cancel_kept) & set(entries)
        assert not bad_stopped, f"stopped/torn actors still tracked: {sorted(bad_stopped)}"
        bad_closed = self.closed_out & set(entries)
        assert not bad_closed, f"closed-out actors still tracked: {sorted(bad_closed)}"
        bad_wc_entries = self.warm_claim_nf_seen & set(entries)
        assert not bad_wc_entries, f"warm-claim NotFound actors still tracked: {sorted(bad_wc_entries)}"
        bad_wc_owned = self.warm_claim_nf_seen & set(driver._owned_actors)
        assert not bad_wc_owned, (
            f"warm-claim NotFound actors still in _owned_actors: {sorted(bad_wc_owned)}"
        )
        bad_pooled_untracked = pooled & self.must_stay_untracked
        assert not bad_pooled_untracked, (
            f"untracked/torn actors pooled in _warm_paused_pool: {sorted(bad_pooled_untracked)}"
        )

        # OWNED: every tracked actor is owned, warming, or mid-release.
        valid_owners = set(driver._owned_actors) | warming | set(self.releases)
        orphans = set(entries) - valid_owners
        assert not orphans, f"tracked actors not owned/warming/releasing: {sorted(orphans)}"

        # POSITIVE: pooled actors and non-torn warming actors in suspend() are tracked (FL-41).
        reap_targets: set[str] = set()
        for rop in self.reap_ops.values():
            reap_targets.update(rop.targets)
        warming_in_suspend = {
            aid
            for wop in (*self.warm_ops.values(), *self.warm_suspends.values())
            if not wop.gate.torn_by_reap
            for aid in (wop.gate.in_suspend & wop.gate.track_expected_ids)
        }
        expected_pooled = (
            (pooled | warming_in_suspend)
            - self.expired_ids
            - self.closed_out
            - self.must_stay_untracked
            - reap_targets
            - pending_del_actors
            - bg_del_actors
        )
        missing_pooled = expected_pooled - set(entries)
        assert not missing_pooled, f"pooled actors missing from renewal: {sorted(missing_pooled)}"

        # POSITIVE: restored unpooled actors after failed mid-run delete stay tracked.
        expected_unpooled = (
            self.expected_unpooled_restored
            - self.expired_ids
            - self.closed_out
            - self.must_stay_untracked
            - reap_targets
            - pending_del_actors
            - bg_del_actors
        )
        missing_unpooled = expected_unpooled - set(entries)
        assert not missing_unpooled, (
            f"restored pooled actors missing from renewal: {sorted(missing_unpooled)}"
        )

        # POSITIVE: held actors (not mid-delete/expired/closed/stopped/reaping) stay owned and tracked.
        expected_held = (
            self.held
            - self.expired_ids
            - self.closed_out
            - self.must_stay_untracked
            - reap_targets
            - pending_del_actors
            - bg_del_actors
            - set(self.releases)
        )
        missing_owned = expected_held - set(driver._owned_actors)
        assert not missing_owned, (
            f"held actors missing from _owned_actors: {sorted(missing_owned)}"
        )
        missing_held = expected_held - set(entries)
        assert not missing_held, f"held actors missing from renewal: {sorted(missing_held)}"

        # STATE & RUN_ID:
        for aid, entry in entries.items():
            if aid in self.held or aid in self.releases:
                assert entry.state == "held", f"held actor {aid} has state={entry.state!r}"
                inst = driver._owned_actors.get(aid)
                if inst is not None:
                    exp_run = None if inst.run_id == WARM_POOL_RUN_ID else inst.run_id
                    assert entry.run_id == exp_run, (
                        f"held actor {aid} run_id={entry.run_id!r} expected={exp_run!r}"
                    )
            elif (
                aid in pooled
                or aid in warming
                or aid in claiming
                or aid in self.pooled_origin
                or aid in self.known_torn_rfd_cancel_kept
            ):
                assert entry.state == "pooled", f"pooled actor {aid} has state={entry.state!r}"
                assert entry.run_id is None, f"pooled actor {aid} has run_id={entry.run_id!r}"
            else:
                raise AssertionError(f"uncategorized tracked actor {aid}: {entry!r}")

        # Immediate reschedule check: no restore should have been skipped when idle.
        for aid, (fail_now, prev_attempts) in list(self.pending_immediate_restore.items()):
            if aid in pending_del_actors or aid in bg_del_actors:
                continue
            if aid in self.releases or self.drains or self.warm_ops or self.warm_suspends:
                continue
            assert aid in entries, f"failed mid-run delete did not restore {aid}"
            entry = entries[aid]
            assert (
                entry.next_due_at <= fail_now or h.server.ttl_attempts[aid] > prev_attempts
            ), (
                f"restored {aid} not scheduled immediately: "
                f"next_due_at={entry.next_due_at}, fail_now={fail_now}, "
                f"attempts={h.server.ttl_attempts[aid]} prev={prev_attempts}"
            )
            self.pending_immediate_restore.pop(aid, None)

        # Task lifecycle: empty -> cancelled/None; non-empty -> running.
        if not entries:
            assert ctrl._task is None, "renewal task still present with empty entry set"
        elif not ctrl._closing and ctrl._loop is not None and not ctrl._loop.is_closed():
            assert ctrl._task is not None and not ctrl._task.done(), (
                "renewal task not running while entries remain tracked"
            )
            # Due tracked entries with spare renewal concurrency must dispatch RPCs (FL-41).
            if len(h.server.pending_renewals) < ctrl._max_inflight:
                now = h.clock.now()
                for aid in self.model_entry_gen:
                    track_at = self.model_track_at.get(aid)
                    base_attempts = self.model_attempts_at_track.get(aid)
                    if (
                        track_at is not None
                        and base_attempts is not None
                        and now >= track_at + h.ttl_s / 3.0 + 1e-9
                    ):
                        assert h.server.ttl_attempts[aid] > base_attempts, (
                            f"due actor {aid} dispatched zero renewals after "
                            f"{now - track_at:.1f}s (ttl_s={h.ttl_s})"
                        )

    def teardown(self) -> None:
        if self.h is None:
            return
        h = self.h
        try:
            if sys.exc_info()[0] is None:
                # Drain controller queue and assert settled invariants BEFORE bulk-cancelling.
                h.deliver_all()
                self._settle_and_collect()
                self.no_hook_violations()
                self.fl45_accounting_matches_oracle()
                self.settled_membership_state_and_task()

                # Now unwind paused ops and verify clean close_async teardown.
                for op in self.acquires.values():
                    op.task.cancel()
                for op in self.warm_ops.values():
                    op.gate.create_event.set()
                    op.gate.suspend_event.set()
                    op.task.cancel()
                for op in self.warm_suspends.values():
                    op.gate.suspend_event.set()
                    for t in op.gate.bg_tasks:
                        t.cancel()
                for op in self.releases.values():
                    if op.suspend_event is not None:
                        op.suspend_event.set()
                    op.task.cancel()
                for dop in self.drains.values():
                    dop.task.cancel()
                for rop in self.reap_ops.values():
                    rop.task.cancel()
                for pd in list(h.server.pending_deletes.values()):
                    pd.outcome = "ok"
                    pd.event.set()
                h.deliver_all()
                self._settle_and_collect()
                self.no_hook_violations()
                self.fl45_accounting_matches_oracle()
                h.run_close_async()
                ctrl = h.driver._ttl
                assert ctrl._entries == {}
                assert ctrl._task is None
                assert not ctrl._pending_calls
                assert not ctrl._pending_teardown_futs
                if not h.two_loop and h.injected_client is not None:
                    assert h.injected_client.close_calls == 0
        finally:
            extra = [
                *[op.task for op in self.acquires.values()],
                *[op.task for op in self.warm_ops.values()],
                *[op.task for op in self.releases.values()],
                *[dop.task for dop in self.drains.values()],
                *[rop.task for rop in self.reap_ops.values()],
            ]
            h.shutdown(extra_tasks=extra)
            self.h = None


def test_fl41_prop_ttl_renewal_state_machine() -> None:
    """FL-41, FL-42, FL-45, FL-48, FL-49: stateful TTL renewal invariants in single- and two-loop modes.

    To replay a printed ``@reproduce_failure`` blob directly, decorate
    ``get_state_machine_test(TtlRenewalMachine)`` rather than this wrapper.
    """
    with _isolated_prometheus_globals(), _deterministic_wait_for():
        run_state_machine_as_test(
            TtlRenewalMachine,
            settings=settings(
                max_examples=400,
                stateful_step_count=18,
                deadline=None,
                print_blob=True,
            ),
        )
    assert _ttl_thread_names() == []


# ---------------------------------------------------------------------------
# Focused FL-45 NotFoundError accounting property (FL-42, FL-45)
# ---------------------------------------------------------------------------

_NF_SCENARIOS = st.sampled_from(
    (
        "held_renewal_not_found",
        "pooled_renewal_not_found",
        "removed_by_delete_before_not_found",
        "removed_by_reap_before_not_found",
        "warm_claim_then_renewal_not_found",
        "renewal_then_warm_claim_not_found",
        "restored_then_stale_renewal_not_found",
    )
)


@settings(max_examples=200, deadline=None, print_blob=True)
@given(
    two_loop=st.booleans(),
    seed=st.integers(0, 10000),
    scenarios=st.lists(_NF_SCENARIOS, min_size=1, max_size=5),
    include_post_run=st.booleans(),
    post_run_state=st.sampled_from(("held", "pooled", "warm_claim")),
)
def test_fl45_prop_ttl_lost_accounting(
    two_loop: bool,
    seed: int,
    scenarios: list[str],
    include_post_run: bool,
    post_run_state: str,
) -> None:
    """FL-42, FL-45: positive and negative NotFoundError counting, logs, and exact Prometheus series."""
    with _isolated_prometheus_globals(), _deterministic_wait_for():
        h = _DriverHarness(two_loop=two_loop, seed=seed, gate_deletes=True, gate_renewals=True)
        try:
            exp_held: list[str] = []
            exp_pooled: list[str] = []
            expired: set[str] = set()
            run_idx = 0

            def _acquire_held(run_id: str, template: str = TEMPLATE) -> str:
                task = h.driver_loop.create_task(h.driver.acquire_async(template, run_id))
                h.spin_driver()
                h.deliver_all()
                assert task.done(), "acquire_async did not finish"
                return str(task.result().instance_id)

            def _warm_one_actor(template: str = TEMPLATE) -> str:
                before = set(_pool(h.driver))
                task = h.driver_loop.create_task(
                    h.driver.warm_pool_async(template, len(before) + 1)
                )
                h.spin_driver()
                h.deliver_all()
                h.driver_loop.run_until_complete(task)
                added = set(_pool(h.driver)) - before
                assert len(added) == 1
                return next(iter(added))

            def _start_renewal(aid: str) -> _PendingRenewal:
                h.advance_clock(DEFAULT_TTL_S / 3.0)
                h.deliver_all()
                matches = [
                    pr for pr in h.server.pending_renewals.values() if pr.actor_id == aid
                ]
                assert matches, f"expected renewal to start for {aid}"
                return matches[-1]

            def _finish_all_deletes(outcome: str = "ok") -> None:
                for pd in list(h.server.pending_deletes.values()):
                    pd.outcome = outcome
                    pd.event.set()
                h.spin_driver()
                h.deliver_all()

            def _on_delete(actor_id: str, kind: str) -> _PendingDelete:
                if actor_id in h.driver._ttl._entries:
                    h.server.violations.append(
                        f"delete({actor_id}, kind={kind}) invoked while still in TTL renewal set"
                    )
                cid = h.server.alloc_id()
                pd = _PendingDelete(call_id=cid, actor_id=actor_id, kind=kind)
                h.server.pending_deletes[cid] = pd
                return pd

            h.server.on_delete_enter = _on_delete
            h.server.on_renewal_enter = lambda aid: h.driver._ttl._entries.get(aid)

            def _finish_other_renewals(keep_ids: set[int]) -> None:
                for cid, pr in list(h.server.pending_renewals.items()):
                    if cid not in keep_ids:
                        pr.outcome = "ok"
                        pr.event.set()
                h.spin_ctrl()

            # Keep a background sibling alive across scenarios so renewals overlap
            # across actors rather than running isolated single-actor scripts.
            bg_sibling = _acquire_held("bg-keep-alive", template="sibling-tmpl")

            for sc in scenarios:
                run_idx += 1
                run_id = f"run-{run_idx}"
                if sc == "held_renewal_not_found":
                    aid = _acquire_held(run_id)
                    pr = _start_renewal(aid)
                    _finish_other_renewals({pr.call_id})
                    pr.outcome = "not_found"
                    pr.event.set()
                    h.spin_ctrl()
                    exp_held.append(aid)
                    expired.add(aid)
                    assert aid not in h.driver._ttl._entries
                elif sc == "pooled_renewal_not_found":
                    aid = _warm_one_actor()
                    pr = _start_renewal(aid)
                    _finish_other_renewals({pr.call_id})
                    pr.outcome = "not_found"
                    pr.event.set()
                    h.spin_ctrl()
                    exp_pooled.append(aid)
                    expired.add(aid)
                    assert aid not in h.driver._ttl._entries
                    # Pop the dead warm entry so later warm claims pick fresh actors.
                    reap = h.driver_loop.create_task(h.driver.reap_async(run_id))
                    h.spin_driver()
                    h.deliver_all()
                    _finish_all_deletes("not_found")
                    h.driver_loop.run_until_complete(reap)
                elif sc == "removed_by_delete_before_not_found":
                    aid = _acquire_held(run_id)
                    pr = _start_renewal(aid)
                    _finish_other_renewals({pr.call_id})
                    rel = h.driver_loop.create_task(h.driver.release_async(aid, recycle=False))
                    h.spin_driver()
                    h.deliver_all()
                    _finish_all_deletes("ok")
                    h.driver_loop.run_until_complete(rel)
                    pr.outcome = "not_found"
                    pr.event.set()
                    h.spin_ctrl()
                elif sc == "removed_by_reap_before_not_found":
                    aid = _acquire_held(run_id)
                    pr = _start_renewal(aid)
                    _finish_other_renewals({pr.call_id})
                    reap = h.driver_loop.create_task(h.driver.reap_async(run_id))
                    h.spin_driver()
                    h.deliver_all()
                    _finish_all_deletes("ok")
                    h.driver_loop.run_until_complete(reap)
                    pr.outcome = "not_found"
                    pr.event.set()
                    h.spin_ctrl()
                elif sc == "warm_claim_then_renewal_not_found":
                    aid = _warm_one_actor()
                    pr = _start_renewal(aid)
                    _finish_other_renewals({pr.call_id})
                    gate = _AcquireGate(slot=run_idx, get_outcome="not_found")

                    async def _claim() -> Any:
                        _current_acquire.set(gate)
                        return await h.driver.acquire_async(TEMPLATE, run_id)

                    claim = h.driver_loop.create_task(_claim())
                    h.spin_driver()
                    gate.get_event.set()
                    h.spin_driver()
                    h.deliver_all()
                    pr.outcome = "not_found"
                    pr.event.set()
                    h.spin_ctrl()
                    claim.cancel()
                    h.spin_driver()
                    h.deliver_all()
                    exp_pooled.append(aid)
                    expired.add(aid)
                elif sc == "renewal_then_warm_claim_not_found":
                    aid = _warm_one_actor()
                    pr = _start_renewal(aid)
                    _finish_other_renewals({pr.call_id})
                    pr.outcome = "not_found"
                    pr.event.set()
                    h.spin_ctrl()
                    gate = _AcquireGate(slot=run_idx, get_outcome="not_found")

                    async def _claim2() -> Any:
                        _current_acquire.set(gate)
                        return await h.driver.acquire_async(TEMPLATE, run_id)

                    claim = h.driver_loop.create_task(_claim2())
                    h.spin_driver()
                    gate.get_event.set()
                    h.spin_driver()
                    h.deliver_all()
                    claim.cancel()
                    h.spin_driver()
                    h.deliver_all()
                    exp_pooled.append(aid)
                    expired.add(aid)
                elif sc == "restored_then_stale_renewal_not_found":
                    aid = _acquire_held(run_id)
                    stale_pr = _start_renewal(aid)
                    _finish_other_renewals({stale_pr.call_id})
                    rel = h.driver_loop.create_task(h.driver.release_async(aid, recycle=False))
                    h.spin_driver()
                    h.deliver_all()
                    _finish_all_deletes("fail")
                    h.driver_loop.run_until_complete(rel)
                    assert aid in h.driver._ttl._entries
                    # Stale NotFound from before restore must be silent and keep entry.
                    stale_pr.outcome = "not_found"
                    stale_pr.event.set()
                    h.spin_ctrl()
                    assert aid in h.driver._ttl._entries
                    h.server.live.add(aid)
                    t_rel = h.driver_loop.create_task(h.driver.release_async(aid, recycle=False))
                    h.spin_driver()
                    h.deliver_all()
                    _finish_all_deletes("ok")
                    h.driver_loop.run_until_complete(t_rel)
                _finish_other_renewals(set())

            # Clean up background sibling before final checks.
            rel_bg = h.driver_loop.create_task(h.driver.release_async(bg_sibling, recycle=False))
            h.spin_driver()
            h.deliver_all()
            _finish_all_deletes("ok")
            h.driver_loop.run_until_complete(rel_bg)

            # Advancing the clock sends no further renewal for any expired actor.
            before_expired = {aid: h.server.ttl_attempts[aid] for aid in expired}
            h.advance_clock(DEFAULT_TTL_S)
            _finish_other_renewals(set())
            after_expired = {aid: h.server.ttl_attempts[aid] for aid in expired}
            assert after_expired == before_expired

            report_held = len(exp_held)
            report_pooled = len(exp_pooled)
            assert h.report.ttl_lost_held == report_held
            assert h.report.ttl_lost_pooled == report_pooled
            assert h.report.to_dict()["ttl"] == {
                "late_renewals": 0,
                "lost_held": report_held,
                "lost_pooled": report_pooled,
            }

            if include_post_run:
                h.exit_run()
                if post_run_state == "held":
                    aid = _acquire_held("post-run", template="sibling-tmpl")
                    exp_held.append(aid)
                    pr = _start_renewal(aid)
                    _finish_other_renewals({pr.call_id})
                    pr.outcome = "not_found"
                    pr.event.set()
                    h.spin_ctrl()
                elif post_run_state == "pooled":
                    reap = h.driver_loop.create_task(h.driver.reap_async("clean-post"))
                    h.spin_driver()
                    h.deliver_all()
                    _finish_all_deletes("ok")
                    h.driver_loop.run_until_complete(reap)
                    aid = _warm_one_actor()
                    exp_pooled.append(aid)
                    pr = _start_renewal(aid)
                    _finish_other_renewals({pr.call_id})
                    pr.outcome = "not_found"
                    pr.event.set()
                    h.spin_ctrl()
                else:
                    # Post-run warm-claim NotFoundError: RunReport stays frozen; logs & Prom count.
                    reap = h.driver_loop.create_task(h.driver.reap_async("clean-post-wc"))
                    h.spin_driver()
                    h.deliver_all()
                    _finish_all_deletes("ok")
                    h.driver_loop.run_until_complete(reap)
                    aid = _warm_one_actor()
                    exp_pooled.append(aid)
                    gate = _AcquireGate(slot=999, get_outcome="not_found")

                    async def _post_wc() -> Any:
                        _current_acquire.set(gate)
                        return await h.driver.acquire_async(TEMPLATE, "post-run-wc")

                    claim = h.driver_loop.create_task(_post_wc())
                    h.spin_driver()
                    gate.get_event.set()
                    h.spin_driver()
                    h.deliver_all()
                    claim.cancel()
                    h.spin_driver()
                    h.deliver_all()
                    assert aid not in h.driver._owned_actors
                    assert aid not in h.driver._ttl._entries
                # All post-run expiry branches must remove the actor and send no further renewals.
                assert aid not in h.driver._ttl._entries
                post_attempts_before = h.server.ttl_attempts[aid]
                h.advance_clock(DEFAULT_TTL_S)
                _finish_other_renewals(set())
                assert h.server.ttl_attempts[aid] == post_attempts_before
                # Finished RunReport stays frozen; logs and Prometheus increment.
                assert h.report.ttl_lost_held == report_held
                assert h.report.ttl_lost_pooled == report_pooled

            assert not h.server.violations, "\n".join(h.server.violations)
            assert not h.log_recorder.ambiguous, "\n".join(h.log_recorder.ambiguous)
            assert h.log_recorder.held_ids == exp_held
            assert h.log_recorder.pooled_ids == exp_pooled
            if h.registry is not None:
                h.assert_prom_lost_exact(len(exp_held), len(exp_pooled))
            else:
                assert not h.obs.metrics

            h.run_close_async()
            assert not h.driver._ttl._pending_calls
            assert not h.driver._ttl._pending_teardown_futs
        finally:
            h.shutdown()
    assert _ttl_thread_names() == []


# ---------------------------------------------------------------------------
# Companion lifecycle checks and pinned return-path / background-delete tests
# ---------------------------------------------------------------------------


async def test_fl48_fl49_owned_and_injected_close_async_and_reuse() -> None:
    """FL-48, FL-49: real owned LoopRunner stops and closes its Client; injected Client stays open."""
    clock = _ManualClock(1000.0)
    server = _FakeServer(
        gate_deletes=False, gate_renewals=False, expected_ttl_s=DEFAULT_TTL_S
    )
    data_clients: list[_FakeClient] = []
    renewal_clients: list[_FakeClient] = []

    def _new_data() -> _FakeClient:
        c = _FakeClient(server)
        data_clients.append(c)
        return c

    def _new_renewal() -> _FakeClient:
        c = _FakeClient(server)
        renewal_clients.append(c)
        return c

    owned = SubstrateBackendDriver(
        api_endpoint="127.0.0.1:0",
        time_to_live_s=DEFAULT_TTL_S,
        clock=clock.now,
        rng=random.Random(1),
    )
    owned._new_client = _new_data  # type: ignore[method-assign]
    owned._ttl._client_factory = _new_renewal  # type: ignore[assignment]
    try:
        first = await owned.acquire_async(TEMPLATE, "run-1")
        _wait_until_sync(lambda: "ate-substrate-driver-ttl" in _ttl_thread_names())
        clock.advance(DEFAULT_TTL_S / 3.0)
        assert owned._ttl._loop is not None
        owned._ttl._loop.call_soon_threadsafe(owned._ttl._wake_on_loop)
        _wait_until_sync(lambda: server.ttl_attempts[first.instance_id] >= 1)

        await owned.close_async()
        _wait_until_sync(lambda: _ttl_thread_names() == [])
        assert owned._ttl._entries == {}
        assert owned._ttl._task is None
        assert not owned._ttl._pending_calls
        assert len(renewal_clients) == 1 and renewal_clients[0].closed
        assert len(data_clients) == 1 and data_clients[0].closed

        # Reuse after close_async starts a fresh thread/client for the new actor only.
        second = await owned.acquire_async(TEMPLATE, "run-2")
        _wait_until_sync(lambda: "ate-substrate-driver-ttl" in _ttl_thread_names())
        first_before = server.ttl_attempts[first.instance_id]
        clock.advance(DEFAULT_TTL_S / 3.0)
        assert owned._ttl._loop is not None
        owned._ttl._loop.call_soon_threadsafe(owned._ttl._wake_on_loop)
        _wait_until_sync(lambda: server.ttl_attempts[second.instance_id] >= 1)
        assert server.ttl_attempts[first.instance_id] == first_before

        await owned.close_async()
        _wait_until_sync(lambda: _ttl_thread_names() == [])
        assert len(renewal_clients) == 2 and renewal_clients[1].closed
        assert len(data_clients) == 2 and data_clients[1].closed
    finally:
        await owned.close_async()
        _wait_until_sync(lambda: _ttl_thread_names() == [])

    # Injected client: no owned TTL thread, close_async does not close the client,
    # and reuse after close_async tracks only the new actor.
    injected_cli = _FakeClient(server)
    injected = SubstrateBackendDriver(
        client=injected_cli,  # type: ignore[arg-type]
        time_to_live_s=DEFAULT_TTL_S,
        clock=clock.now,
        rng=random.Random(2),
    )
    try:
        a1 = await injected.acquire_async(TEMPLATE, "run-1")
        assert _ttl_thread_names() == []
        await injected.close_async()
        assert injected_cli.close_calls == 0
        assert not injected_cli.closed
        assert injected._ttl._entries == {}
        assert injected._ttl._task is None

        a2 = await injected.acquire_async(TEMPLATE, "run-2")
        assert list(injected._ttl._entries) == [a2.instance_id]
        assert a1.instance_id not in injected._ttl._entries
        await injected.close_async()
        assert injected_cli.close_calls == 0
        assert not server.violations, "\n".join(server.violations)
    finally:
        await injected.close_async()
    assert _ttl_thread_names() == []


@pytest.mark.parametrize("with_entries", [True, False], ids=["non-empty", "empty"])
def test_fl49_injected_closed_loop_recovery(with_entries: bool) -> None:
    """FL-49: injected-client driver recovers on a new loop and clears stale pending calls."""
    with _deterministic_wait_for():
        clock = _ManualClock(1000.0)
        server = _FakeServer(
            gate_deletes=False, gate_renewals=False, expected_ttl_s=DEFAULT_TTL_S
        )
        client = _FakeClient(server)
        driver = SubstrateBackendDriver(
            client=client,  # type: ignore[arg-type]
            time_to_live_s=DEFAULT_TTL_S,
            clock=clock.now,
            rng=random.Random(3),
        )
        recorder = _TtlWarningRecorder()
        ttl_logger = logging.getLogger(TTL_LOGGER_NAME)
        prev_level = ttl_logger.level
        prev_prop = ttl_logger.propagate
        ttl_logger.setLevel(logging.WARNING)
        ttl_logger.propagate = False
        ttl_logger.addHandler(recorder)
        try:
            loop1 = asyncio.new_event_loop()
            stale_fut: concurrent.futures.Future[Any] = concurrent.futures.Future()
            a1_id: str | None = None
            try:
                a1 = loop1.run_until_complete(driver.acquire_async(TEMPLATE, "run-1"))
                a1_id = a1.instance_id
                if not with_entries:
                    loop1.run_until_complete(driver.release_async(a1_id, recycle=False))
                    assert driver._ttl._entries == {}
                assert driver._ttl._loop is loop1
                assert _ttl_thread_names() == []
                with driver._ttl._pending_calls_lock:
                    driver._ttl._pending_calls[stale_fut] = loop1
                pending = asyncio.all_tasks(loop1)
                for t in pending:
                    t.cancel()
                if pending:

                    async def _drain() -> None:
                        await asyncio.gather(*pending, return_exceptions=True)

                    loop1.run_until_complete(_drain())
            finally:
                loop1.close()

            loop2 = asyncio.new_event_loop()
            try:
                a2 = loop2.run_until_complete(driver.acquire_async(TEMPLATE, "run-2"))
                assert driver._ttl._loop is loop2
                assert stale_fut.done() and stale_fut.result() is None
                assert not driver._ttl._pending_calls
                assert not recorder.ambiguous
                if with_entries:
                    assert a1_id is not None
                    assert set(driver._ttl._entries) == {a1_id, a2.instance_id}
                    assert any("event loop closed" in msg for msg in recorder.errors)
                else:
                    assert set(driver._ttl._entries) == {a2.instance_id}
                    assert recorder.errors == []
                clock.advance(DEFAULT_TTL_S / 3.0)
                loop2.call_soon(driver._ttl._wake_on_loop)
                _spin_loop(loop2)
                if with_entries:
                    assert a1_id is not None
                    assert server.ttl_attempts[a1_id] >= 1
                assert server.ttl_attempts[a2.instance_id] >= 1
                loop2.run_until_complete(driver.close_async())
                assert client.close_calls == 0
                assert driver._ttl._entries == {}
                assert driver._ttl._task is None
                assert not server.violations, "\n".join(server.violations)
            finally:
                loop2.close()
        finally:
            ttl_logger.removeHandler(recorder)
            ttl_logger.setLevel(prev_level)
            ttl_logger.propagate = prev_prop
    assert _ttl_thread_names() == []


def test_fl48_failed_background_delete_does_not_restore_ttl() -> None:
    """FL-48: a failed post-reap background delete never restores TTL renewal."""
    with _isolated_prometheus_globals(), _deterministic_wait_for():
        h = _DriverHarness(two_loop=True, seed=0)
        try:
            bg_del_gate = asyncio.Event()
            bg_entered = False

            def _on_del(aid: str, kind: str) -> _PendingDelete:
                nonlocal bg_entered
                if aid in h.driver._ttl._entries:
                    h.server.violations.append(
                        f"delete({aid}, kind={kind}) invoked while still in TTL renewal set"
                    )
                if kind == "background":
                    bg_entered = True
                    pd = _PendingDelete(
                        call_id=h.server.alloc_id(),
                        actor_id=aid,
                        kind=kind,
                        event=bg_del_gate,
                        outcome="fail",
                    )
                else:
                    ev = asyncio.Event()
                    ev.set()
                    pd = _PendingDelete(
                        call_id=h.server.alloc_id(),
                        actor_id=aid,
                        kind=kind,
                        event=ev,
                        outcome="ok",
                    )
                h.server.pending_deletes[pd.call_id] = pd
                return pd

            h.server.on_delete_enter = _on_del

            # Wrap _background_delete so _on_del tags it as background.
            orig_bg = h.driver._background_delete

            async def _spy_bg(actor_id: str, why: str) -> None:
                tok = _current_delete_kind.set("background")
                try:
                    await orig_bg(actor_id, why)
                finally:
                    _current_delete_kind.reset(tok)

            h.driver._background_delete = _spy_bg  # type: ignore[method-assign]

            # Warm one actor paused in suspend (already tracked in TTL), reap an
            # unrelated run so _teardowns advances, then cancel warm_pool_async.
            # Its cancel handler spawns a background delete while the TTL entry
            # is still tracked, so _delete_unpooled(..., background=True) sees
            # removed_ttl != None and must not restore on failure.
            wgate = _WarmGate(slot=0, wait=True)
            wgate.create_event.set()

            async def _warm() -> None:
                _current_warm.set(wgate)
                await h.driver.warm_pool_async(TEMPLATE, 1, wait=True, run_id="run-1")

            t_warm = h.driver_loop.create_task(_warm())
            h.spin_driver()
            h.deliver_all()
            assert len(wgate.created_ids) == 1
            aid = next(iter(wgate.created_ids))
            assert aid in h.driver._ttl._entries

            # Reap an unrelated run so _teardowns advances while aid is in suspend.
            t_reap = h.driver_loop.create_task(h.driver.reap_async("run-other"))
            h.spin_driver()
            h.deliver_all()
            t_reap.result()
            assert aid in h.driver._ttl._entries

            # Cancel warm_pool_async during suspend: spawns a background delete.
            t_warm.cancel()
            h.spin_driver()
            h.deliver_all()
            assert t_warm.cancelled()
            assert bg_entered, "expected background delete to start after post-reap cancel"
            assert aid not in h.driver._ttl._entries

            # Fail the background delete: actor stays owned for a later reap, never renewed.
            bg_del_gate.set()
            h.spin_driver()
            h.deliver_all()
            assert aid in h.driver._owned_actors
            assert aid not in h.driver._ttl._entries
            assert h.driver._ttl._task is None
            assert not h.server.violations, "\n".join(h.server.violations)
            h.run_close_async()
        finally:
            h.shutdown()
    assert _ttl_thread_names() == []


def test_fl48_cancel_acquire_after_track_resolves_removes_ttl() -> None:
    """FL-48: cancelling acquire_async after track_async resolves on ctrl_loop still drops TTL."""
    with _isolated_prometheus_globals(), _deterministic_wait_for():
        h = _DriverHarness(two_loop=True, seed=0)
        try:
            gate = _AcquireGate(slot=0)

            async def _acq() -> Any:
                _current_acquire.set(gate)
                return await h.driver.acquire_async(TEMPLATE, "run-1")

            t_acq = h.driver_loop.create_task(_acq())
            h.spin_driver()
            # Finish create(): acquire_async queues track_async on ctrl_queue.
            gate.create_event.set()
            h.spin_driver()
            assert len(h.ctrl_queue) == 1
            aid = next(iter(h.driver._owned_actors))

            # Run _track_on_loop on ctrl_loop WITHOUT spinning driver_loop yet.
            assert h.deliver_one_ctrl_only()
            assert aid in h.driver._ttl._entries
            assert not t_acq.done()

            # Cancel acquire_async in the return window after fut.set_result.
            t_acq.cancel()
            h.spin_driver()
            assert t_acq.cancelled()

            # Drain the remove_nowait queued by acquire_async's cancel handler.
            h.deliver_all()
            assert aid in h.driver._owned_actors
            assert h.driver._owned_actors[aid].run_id == WARM_POOL_RUN_ID
            assert aid not in h.driver._ttl._entries
            assert h.driver._ttl._task is None
            assert not h.driver._ttl._pending_calls
            h.run_close_async()
        finally:
            h.shutdown()
    assert _ttl_thread_names() == []


def test_fl42_cancel_unwarm_mid_delete_restores_ttl() -> None:
    """FL-42: cancelling unwarm_pool_async mid-delete restores pooled TTL renewal immediately."""
    with _isolated_prometheus_globals(), _deterministic_wait_for():
        h = _DriverHarness(two_loop=True, seed=0, gate_deletes=True)
        try:
            t_warm = h.driver_loop.create_task(h.driver.warm_pool_async(TEMPLATE, 1))
            h.spin_driver()
            h.deliver_all()
            h.driver_loop.run_until_complete(t_warm)
            pooled = _pool(h.driver)
            assert len(pooled) == 1
            aid = pooled[0]
            assert aid in h.driver._ttl._entries

            def _on_del(actor_id: str, kind: str) -> _PendingDelete:
                if actor_id in h.driver._ttl._entries:
                    h.server.violations.append(
                        f"delete({actor_id}, kind={kind}) invoked while still in TTL renewal set"
                    )
                pd = _PendingDelete(call_id=h.server.alloc_id(), actor_id=actor_id, kind=kind)
                h.server.pending_deletes[pd.call_id] = pd
                return pd

            h.server.on_delete_enter = _on_del

            t_unwarm = h.driver_loop.create_task(h.driver.unwarm_pool_async(TEMPLATE))
            h.spin_driver()
            h.deliver_all()
            assert aid not in h.driver._ttl._entries
            assert len(h.server.pending_deletes) == 1

            h.advance_clock(5.0)
            cancel_now = h.clock.now()
            t_unwarm.cancel()
            h.spin_driver()
            h.deliver_all()
            assert t_unwarm.cancelled()
            assert aid in h.driver._owned_actors
            assert aid in h.driver._ttl._entries
            entry = h.driver._ttl._entries[aid]
            assert entry.state == "pooled"
            assert entry.run_id is None
            assert entry.next_due_at <= cancel_now
            assert h.driver._ttl._task is not None and not h.driver._ttl._task.done()
            assert not h.server.violations, "\n".join(h.server.violations)
            h.run_close_async()
        finally:
            h.shutdown()
    assert _ttl_thread_names() == []


def test_fl48_stale_restore_fenced_after_cancelled_reap() -> None:
    """FL-48: a queued mid-run restore stays fenced after a cancelled reap records teardown_gen."""
    with _isolated_prometheus_globals(), _deterministic_wait_for():
        h = _DriverHarness(two_loop=True, seed=0, gate_deletes=True)
        try:
            t_acq = h.driver_loop.create_task(h.driver.acquire_async(TEMPLATE, "run-1"))
            h.spin_driver()
            h.deliver_all()
            aid = str(t_acq.result().instance_id)
            assert aid in h.driver._ttl._entries

            def _on_del(actor_id: str, kind: str) -> _PendingDelete:
                pd = _PendingDelete(call_id=h.server.alloc_id(), actor_id=actor_id, kind=kind)
                h.server.pending_deletes[pd.call_id] = pd
                return pd

            h.server.on_delete_enter = _on_del

            t_rel = h.driver_loop.create_task(h.driver.release_async(aid, recycle=False))
            h.spin_driver()
            h.deliver_all()
            assert aid not in h.driver._ttl._entries
            assert len(h.server.pending_deletes) == 1
            pd = next(iter(h.server.pending_deletes.values()))

            # Fail the mid-run delete so restore_after_failed_delete_async queues on ctrl_queue.
            pd.outcome = "fail"
            pd.event.set()
            h.spin_driver()
            assert len(h.ctrl_queue) == 1
            assert not t_rel.done()

            # Start and cancel reap_async while remove_for_teardown_async is queued:
            # finally records teardown_gen synchronously before the queued restore runs.
            t_reap = h.driver_loop.create_task(h.driver.reap_async("run-1"))
            h.spin_driver()
            assert len(h.ctrl_queue) == 2
            t_reap.cancel()
            h.spin_driver()
            assert t_reap.cancelled()

            # Deliver ONLY the queued restore first (ctrl_queue[0]) before the cancelled
            # reap's queued _remove_for_teardown_coro (ctrl_queue[1]): under CPython <= 3.12,
            # _chain_future still runs a cancelled coroutine's synchronous prefix, so asserting
            # right after deliver_one() verifies _is_stale_teardown fenced the restore itself.
            assert h.deliver_one()
            assert t_rel.done() and t_rel.exception() is None
            assert aid not in h.driver._ttl._entries
            assert h.driver._ttl._task is None
            h.deliver_all()
            assert aid not in h.driver._ttl._entries
            assert h.driver._ttl._task is None
            h.run_close_async()
        finally:
            h.shutdown()
    assert _ttl_thread_names() == []


def test_fl48_close_async_skips_queued_cancelled_warm_claim_not_found() -> None:
    """FL-48: close_async skips a queued cancelled warm-claim NotFound report via stale loop check."""
    with _isolated_prometheus_globals(), _deterministic_wait_for():
        h = _DriverHarness(two_loop=True, seed=0)
        try:
            t_warm = h.driver_loop.create_task(h.driver.warm_pool_async(TEMPLATE, 1))
            h.spin_driver()
            h.deliver_all()
            h.driver_loop.run_until_complete(t_warm)
            aid = _pool(h.driver)[0]
            assert aid in h.driver._ttl._entries

            gate = _AcquireGate(slot=0, get_outcome="not_found")

            async def _claim() -> Any:
                _current_acquire.set(gate)
                return await h.driver.acquire_async(TEMPLATE, "run-1")

            t_acq = h.driver_loop.create_task(_claim())
            h.spin_driver()
            gate.get_event.set()
            h.spin_driver()
            assert len(h.ctrl_queue) == 1

            # Cancel acquire_async while commit_on_cancel report_warm_claim_not_found_async
            # is still queued: fut remains in _pending_calls with allow_while_closing=True.
            t_acq.cancel()
            h.spin_driver()
            assert t_acq.cancelled()
            assert len(h.driver._ttl._pending_calls) == 1

            # close_async clears _loop before _shutdown_on_loop drains ctrl_queue, so _invoke
            # must see self._loop is not loop and skip the queued report.
            h.run_close_async()
            assert h.report.ttl_lost_pooled == 0
            assert h.log_recorder.pooled_ids == []
            assert h.log_recorder.held_ids == []
            if h.registry is not None:
                h.assert_prom_lost_exact(0, 0)
            assert h.driver._ttl._entries == {}
            assert h.driver._ttl._task is None
            assert not h.driver._ttl._pending_calls
        finally:
            h.shutdown()
    assert _ttl_thread_names() == []


@pytest.mark.parametrize("suspend_fail", [False, True], ids=["abandoned", "failed-suspend"])
def test_fl48_torn_warm_pool_failed_deletes_stay_untracked(suspend_fail: bool) -> None:
    """FL-48: torn warm_pool failed deletes stay untracked on both abandoned and failed-suspend paths."""
    with _isolated_prometheus_globals(), _deterministic_wait_for():
        h = _DriverHarness(two_loop=True, seed=0, gate_deletes=True)
        try:
            def _on_del(actor_id: str, kind: str) -> _PendingDelete:
                if actor_id in h.driver._ttl._entries:
                    h.server.violations.append(
                        f"delete({actor_id}, kind={kind}) invoked while still in TTL renewal set"
                    )
                ev = asyncio.Event()
                ev.set()
                pd = _PendingDelete(
                    call_id=h.server.alloc_id(),
                    actor_id=actor_id,
                    kind=kind,
                    event=ev,
                    outcome="fail",
                )
                h.server.pending_deletes[pd.call_id] = pd
                return pd

            h.server.on_delete_enter = _on_del

            wgate = _WarmGate(slot=0, wait=True, suspend_fail=suspend_fail)
            wgate.create_event.set()

            async def _warm() -> None:
                _current_warm.set(wgate)
                await h.driver.warm_pool_async(TEMPLATE, 1, wait=True, run_id="run-1")

            t_warm = h.driver_loop.create_task(_warm())
            h.spin_driver()
            h.deliver_all()
            assert len(wgate.created_ids) == 1
            aid = next(iter(wgate.created_ids))
            assert aid in h.driver._ttl._entries

            # Reap an unrelated run: advances _teardowns while aid is not yet owned,
            # leaving aid tracked until warm_pool's torn-down cleanup removes it.
            t_reap = h.driver_loop.create_task(h.driver.reap_async("run-other"))
            h.spin_driver()
            h.deliver_all()
            t_reap.result()
            assert aid in h.driver._ttl._entries

            # Release suspend() into either _delete_abandoned or _delete_unpooled_after_teardown
            # with a failing delete: TTL must be dropped beforehand and never restored.
            wgate.suspend_event.set()
            h.spin_driver()
            h.deliver_all()
            h.driver_loop.run_until_complete(t_warm)

            assert aid in h.driver._owned_actors
            assert h.driver._owned_actors[aid].run_id == WARM_POOL_RUN_ID
            assert aid not in h.driver._ttl._entries
            assert h.driver._ttl._task is None
            assert not h.server.violations, "\n".join(h.server.violations)
            h.run_close_async()
        finally:
            h.shutdown()
    assert _ttl_thread_names() == []


def test_fl48_cancel_recycle_suspend_after_teardown_drops_ttl_before_bg_delete() -> None:
    """FL-48: cancelling recycle suspend() after teardown drops TTL via remove_nowait before bg delete."""
    with _isolated_prometheus_globals(), _deterministic_wait_for():
        h = _DriverHarness(two_loop=True, seed=0, gate_deletes=False)
        try:
            bg_gate = asyncio.Event()
            bg_started = False
            orig_bg = h.driver._background_delete

            async def _gated_bg(actor_id: str, why: str) -> None:
                nonlocal bg_started
                bg_started = True
                await bg_gate.wait()
                await orig_bg(actor_id, why)

            h.driver._background_delete = _gated_bg  # type: ignore[method-assign]

            t_acq = h.driver_loop.create_task(h.driver.acquire_async(TEMPLATE, "run-1"))
            h.spin_driver()
            h.deliver_all()
            aid = str(t_acq.result().instance_id)
            assert aid in h.driver._ttl._entries

            susp_ev = asyncio.Event()

            async def _rel() -> None:
                _current_release_suspend.set((susp_ev, False))
                await h.driver.release_async(aid, recycle=True)

            t_rel = h.driver_loop.create_task(_rel())
            h.spin_driver()
            assert aid not in h.driver._owned_actors
            assert aid in h.driver._ttl._entries

            # Reap an unrelated run while aid is popped in recycle suspend().
            t_reap = h.driver_loop.create_task(h.driver.reap_async("run-other"))
            h.spin_driver()
            h.deliver_all()
            t_reap.result()
            assert aid in h.driver._ttl._entries

            # Cancel release_async before background delete progresses past entry.
            t_rel.cancel()
            h.spin_driver()
            h.deliver_all()
            assert t_rel.cancelled()
            assert bg_started
            assert aid in h.driver._owned_actors
            assert aid not in h.driver._ttl._entries
            assert h.driver._ttl._task is None

            # Let background delete finish and close cleanly.
            bg_gate.set()
            h.spin_driver()
            h.deliver_all()
            assert aid not in h.driver._owned_actors
            h.run_close_async()
        finally:
            h.shutdown()
    assert _ttl_thread_names() == []


@pytest.mark.parametrize("source", ["acquire", "warm_pool"])
def test_fl41_create_anchors_ttl_to_create_start(source: str) -> None:
    """FL-41: cold acquire_async and warm_pool_async anchor initial TTL to create_started_at."""
    with _isolated_prometheus_globals(), _deterministic_wait_for():
        h = _DriverHarness(two_loop=True, seed=0, gate_renewals=True)
        try:
            t0 = h.clock.now()
            if source == "acquire":
                agate = _AcquireGate(slot=0)

                async def _acq() -> Any:
                    _current_acquire.set(agate)
                    return await h.driver.acquire_async(TEMPLATE, "run-1")

                t_op = h.driver_loop.create_task(_acq())
                h.spin_driver()
                assert agate.waiting is agate.create_event

                # Advance clock by T/3 during create() so a create-anchored entry is due
                # immediately (<= now), whereas created_at=None schedules >= now + T/6.
                h.advance_clock(DEFAULT_TTL_S / 3.0)
                after_create_now = h.clock.now()
                agate.create_event.set()
                h.spin_driver()
                h.deliver_all()
                aid = str(t_op.result().instance_id)
            else:
                wgate = _WarmGate(slot=0, wait=True)

                async def _warm() -> None:
                    _current_warm.set(wgate)
                    await h.driver.warm_pool_async(TEMPLATE, 1, wait=True, run_id="run-1")

                t_op = h.driver_loop.create_task(_warm())
                h.spin_driver()
                assert len(wgate.in_create) == 1

                h.advance_clock(DEFAULT_TTL_S / 3.0)
                after_create_now = h.clock.now()
                wgate.create_event.set()
                wgate.suspend_event.set()
                h.spin_driver()
                h.deliver_all()
                t_op.result()
                assert len(wgate.created_ids) == 1
                aid = next(iter(wgate.created_ids))

            entry = h.driver._ttl._entries[aid]
            assert entry.last_renewed_at == t0
            assert entry.next_due_at <= after_create_now
            assert h.server.ttl_attempts[aid] == 1
            assert not h.server.violations, "\n".join(h.server.violations)
            h.run_close_async()
        finally:
            h.shutdown()
    assert _ttl_thread_names() == []


@pytest.mark.parametrize("two_loop", [False, True], ids=["injected", "owned"])
def test_fl41_recycle_after_cancelled_reap_deletes_instead_of_pooling(two_loop: bool) -> None:
    """FL-41: recycling an actor whose TTL left renewal in a cancelled reap deletes it."""
    with _isolated_prometheus_globals(), _deterministic_wait_for():
        h = _DriverHarness(two_loop=two_loop, seed=0, gate_deletes=True)
        try:
            def _on_del(actor_id: str, kind: str) -> _PendingDelete:
                pd = _PendingDelete(call_id=h.server.alloc_id(), actor_id=actor_id, kind=kind)
                h.server.pending_deletes[pd.call_id] = pd
                return pd

            h.server.on_delete_enter = _on_del

            t_acq = h.driver_loop.create_task(h.driver.acquire_async(TEMPLATE, "run-1"))
            h.spin_driver()
            h.deliver_all()
            aid = str(t_acq.result().instance_id)
            assert aid in h.driver._ttl._entries

            # Start reap, let TTL removal land, then cancel while delete() is paused.
            t_reap = h.driver_loop.create_task(h.driver.reap_async("run-1"))
            h.spin_driver()
            h.deliver_all()
            assert aid not in h.driver._ttl._entries
            assert len(h.server.pending_deletes) == 1
            t_reap.cancel()
            h.spin_driver()
            h.deliver_all()
            assert t_reap.cancelled()
            assert aid in h.driver._owned_actors
            assert aid not in h.driver._ttl._entries

            # Recycle the surviving untracked actor: must delete instead of pooling.
            t_rel = h.driver_loop.create_task(h.driver.release_async(aid, recycle=True))
            h.spin_driver()
            h.deliver_all()
            assert aid not in _pool(h.driver), "untracked actor was recycled into warm pool"
            matches = [pd for pd in h.server.pending_deletes.values() if pd.actor_id == aid]
            assert matches, "expected recycle of untracked actor to invoke delete()"
            matches[-1].outcome = "ok"
            matches[-1].event.set()
            h.spin_driver()
            h.deliver_all()
            h.driver_loop.run_until_complete(t_rel)
            assert aid not in _pool(h.driver)
            assert aid not in h.driver._owned_actors
            assert aid not in h.driver._ttl._entries
            assert h.driver._ttl._task is None
            h.run_close_async()
        finally:
            h.shutdown()
    assert _ttl_thread_names() == []


@pytest.mark.parametrize("kind", ["release", "unwarm"])
def test_fl42_cancel_after_remove_for_delete_pop_restores_ttl(kind: str) -> None:
    """FL-42: cancelling release/unwarm after controller pop restores TTL unless fenced."""
    with _isolated_prometheus_globals(), _deterministic_wait_for():
        h = _DriverHarness(two_loop=True, seed=0, gate_deletes=True)
        try:
            if kind == "release":
                t_acq = h.driver_loop.create_task(h.driver.acquire_async(TEMPLATE, "run-1"))
                h.spin_driver()
                h.deliver_all()
                aid = str(t_acq.result().instance_id)
                expected_state = "held"
                t_op = h.driver_loop.create_task(h.driver.release_async(aid, recycle=False))
            else:
                t_warm = h.driver_loop.create_task(h.driver.warm_pool_async(TEMPLATE, 1))
                h.spin_driver()
                h.deliver_all()
                h.driver_loop.run_until_complete(t_warm)
                aid = _pool(h.driver)[0]
                expected_state = "pooled"
                t_op = h.driver_loop.create_task(h.driver.unwarm_pool_async(TEMPLATE))

            h.spin_driver()
            assert aid in h.driver._ttl._entries
            # Deliver the controller pop without spinning driver_loop, then cancel caller.
            assert h.deliver_one_ctrl_only()
            assert aid not in h.driver._ttl._entries
            t_op.cancel()
            h.spin_driver()
            h.deliver_all()
            assert t_op.cancelled()
            assert aid in h.driver._owned_actors
            assert aid in h.driver._ttl._entries
            entry = h.driver._ttl._entries[aid]
            assert entry.state == expected_state
            assert entry.next_due_at <= h.clock.now()
            assert h.driver._ttl._task is not None and not h.driver._ttl._task.done()

            # A newer teardown queued before the pop/cancel must keep the actor untracked.
            if kind == "release":
                t_op2 = h.driver_loop.create_task(h.driver.release_async(aid, recycle=False))
            else:
                t_op2 = h.driver_loop.create_task(
                    h.driver._delete_unpooled(aid, "unwarming the pool")
                )
            h.spin_driver()
            t_reap = h.driver_loop.create_task(h.driver.reap_async("run-1"))
            h.spin_driver()
            assert h.deliver_one_ctrl_only()
            assert aid not in h.driver._ttl._entries
            t_op2.cancel()
            h.spin_driver()
            h.deliver_all()
            assert t_op2.cancelled()
            assert t_reap.done()
            reap_exc = t_reap.exception()
            if reap_exc is not None:
                # release_async spawns a background delete across teardown; with
                # background_delete_timeout_s=0.0, reap may report it late before
                # deliver_all finishes draining the background delete.
                assert isinstance(reap_exc, InfrastructureError)
            assert aid not in h.driver._ttl._entries
            assert h.driver._ttl._task is None
            h.run_close_async()
        finally:
            h.shutdown()
    assert _ttl_thread_names() == []


def test_fl48_warm_claim_retry_after_reap_and_refill_uses_unscoped_run_id() -> None:
    """FL-48: retrying a warm claim across its own run's reap owns the refill unscoped."""
    with _isolated_prometheus_globals(), _deterministic_wait_for():
        h = _DriverHarness(two_loop=True, seed=0, gate_deletes=False)
        try:
            t_warm1 = h.driver_loop.create_task(h.driver.warm_pool_async(TEMPLATE, 1))
            h.spin_driver()
            h.deliver_all()
            h.driver_loop.run_until_complete(t_warm1)
            w1 = _pool(h.driver)[0]

            agate = _AcquireGate(slot=0, get_outcome="not_found")

            async def _acq() -> Any:
                _current_acquire.set(agate)
                return await h.driver.acquire_async(TEMPLATE, "run-1")

            t_acq = h.driver_loop.create_task(_acq())
            h.spin_driver()
            assert agate.claiming == w1

            # Reap run-1 while acquire_async is paused in get(w1), then refill the pool.
            t_reap = h.driver_loop.create_task(h.driver.reap_async("run-1"))
            h.spin_driver()
            h.deliver_all()
            t_reap.result()

            t_warm2 = h.driver_loop.create_task(h.driver.warm_pool_async(TEMPLATE, 1))
            h.spin_driver()
            h.deliver_all()
            h.driver_loop.run_until_complete(t_warm2)
            w2 = _pool(h.driver)[0]
            assert w2 != w1

            # w1 returns NotFound; retry claims w2 under run_reaped fallback (WARM_POOL_RUN_ID).
            agate.get_event.set()
            h.spin_driver()
            h.deliver_all()
            inst = t_acq.result()
            assert str(inst.instance_id) == w2
            assert h.driver._owned_actors[w2].run_id == WARM_POOL_RUN_ID
            entry = h.driver._ttl._entries[w2]
            assert entry.state == "held"
            assert entry.run_id is None

            # Any later reap sees and stops renewing w2.
            t_reap2 = h.driver_loop.create_task(h.driver.reap_async("run-other"))
            h.spin_driver()
            h.deliver_all()
            assert t_reap2.result() == 1
            assert w2 not in h.driver._owned_actors
            assert w2 not in h.driver._ttl._entries
            assert h.driver._ttl._task is None
            h.run_close_async()
        finally:
            h.shutdown()
    assert _ttl_thread_names() == []
