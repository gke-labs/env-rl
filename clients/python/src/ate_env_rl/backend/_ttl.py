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

"""Background environment TTL renewal controller for Substrate drivers."""

from __future__ import annotations

import asyncio
import concurrent.futures
import dataclasses
import datetime
import functools
import heapq
import logging
import math
import random
import threading
import time
from collections.abc import Callable, Sequence
from typing import Any, Literal, TypeVar

from ..client import Client
from ..errors import NotFoundError
from ..loop_runner import LoopRunner

logger = logging.getLogger("ate_env_rl.backend.substrate.ttl")

RENEWAL_CALL_TIMEOUT_S: float = 10.0
RENEWAL_MAX_BACKOFF_S: float = 5.0
DEFAULT_RENEWAL_CONCURRENCY: int = 16
MIN_RENEWAL_TTL_S: float = 1.0
_MAX_TRACKED_RUN_TEARDOWN_GENS: int = 1024
_INJECTED_CANCEL_RESTART_DELAY_S: float = 0.05

_wait_for = asyncio.wait_for
_run_coroutine_threadsafe = asyncio.run_coroutine_threadsafe

_T = TypeVar("_T")


@dataclasses.dataclass
class _RenewalEntry:
    actor_id: str
    ttl_s: float
    state: Literal["held", "pooled"]
    last_renewed_at: float
    next_due_at: float
    run_id: str | None = None
    schedule_gen: int = 0
    consecutive_failures: int = 0
    in_flight: bool = False
    late_recorded: bool = False


def _current_running_loop() -> asyncio.AbstractEventLoop | None:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


def _running_on_loop(loop: asyncio.AbstractEventLoop) -> bool:
    return _current_running_loop() is loop


def _safe_cancel_task(task: asyncio.Task[Any]) -> None:
    if task.done():
        return
    if task.get_loop().is_closed():
        return
    try:
        task.cancel()
    except RuntimeError:
        pass


def _is_loop_shutting_down(loop: asyncio.AbstractEventLoop) -> bool:
    # _executor_shutdown_called is a private CPython BaseEventLoop attribute;
    # alternative event loop implementations without it fall back to the
    # _INJECTED_CANCEL_RESTART_DELAY_S (50 ms) deferred-restart timer.
    return loop.is_closed() or bool(getattr(loop, "_executor_shutdown_called", False))


def _validate_state(state: str) -> Literal["held", "pooled"]:
    if state not in ("held", "pooled"):
        raise ValueError(f"TTL state must be 'held' or 'pooled', got {state!r}")
    return state


def _format_renewal_error(exc: Exception, call_timeout: float) -> str:
    detail = str(exc)
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError)) and not detail:
        return f"TimeoutError: timed out after {call_timeout:g}s"
    if detail:
        return f"{type(exc).__name__}: {detail}"
    return type(exc).__name__


def _validate_ttl_s(ttl_s: float) -> float:
    if (
        isinstance(ttl_s, bool)
        or not isinstance(ttl_s, (int, float))
        or not math.isfinite(ttl_s)
        or ttl_s < MIN_RENEWAL_TTL_S
    ):
        raise ValueError(
            f"ttl_s must be a finite number >= {MIN_RENEWAL_TTL_S:g} seconds, got {ttl_s!r}"
        )
    val = float(ttl_s)
    try:
        datetime.timedelta(seconds=val)
    except OverflowError as exc:
        raise ValueError(f"ttl_s overflows timedelta: {ttl_s!r}") from exc
    return val


def _validate_created_at(created_at: float | None) -> float | None:
    if created_at is None:
        return None
    if (
        isinstance(created_at, bool)
        or not isinstance(created_at, (int, float))
        or not math.isfinite(created_at)
    ):
        raise ValueError(f"created_at must be a finite number or None, got {created_at!r}")
    return float(created_at)


class _TtlRenewalController:
    """Owns the background TTL renewal set and loop task for a driver."""

    def __init__(
        self,
        owns_client: bool,
        client_factory: Callable[[], Client],
        injected_client: Client | None,
        atespace: str,
        observe: Callable[..., None],
        *,
        clock: Callable[[], float] | None = None,
        rng: random.Random | None = None,
        max_inflight: int = DEFAULT_RENEWAL_CONCURRENCY,
    ) -> None:
        self._owns_client = owns_client
        self._client_factory = client_factory
        if not owns_client and injected_client is None:
            raise ValueError("injected_client is required when owns_client is False")
        self._client: Client | None = injected_client
        self._atespace = atespace
        self._observe = observe
        self._clock = clock if clock is not None else time.monotonic
        self._rng = rng if rng is not None else random.Random()
        if isinstance(max_inflight, bool) or not isinstance(max_inflight, int) or max_inflight < 1:
            raise ValueError(f"max_inflight must be an integer >= 1, got {max_inflight!r}")
        self._max_inflight = max_inflight

        # Guarded ONLY during lazy owned-runner creation and close transitions;
        # never acquired in teardown, remove, or signal handlers.
        self._runner_init_lock = threading.Lock()
        self._external_closing = False
        self._closing = False
        self._runner: LoopRunner | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._active_close_event: threading.Event | None = None
        self._active_close_runner: LoopRunner | None = None
        self._injected_active_closes: int = 0

        # Leaf lock guarding cross-thread pending _call_on_loop / teardown futures
        # (keyed by target loop so closing one runner never resolves a replacement loop's futures).
        self._pending_calls_lock = threading.Lock()
        self._pending_calls: dict[concurrent.futures.Future[Any], asyncio.AbstractEventLoop] = {}
        self._pending_teardown_futs: dict[
            concurrent.futures.Future[Any],
            tuple[asyncio.AbstractEventLoop, tuple[str, ...], str | None, int],
        ] = {}
        # Leaf lock guarding monotonic teardown generation fences across threads.
        self._teardown_gen_lock = threading.Lock()

        # Renewal state is owned exclusively by self._loop once started.
        self._entries: dict[str, _RenewalEntry] = {}
        self._due_heap: list[tuple[float, int, str]] = []
        self._ready_heap: list[tuple[float, float, str, int]] = []
        self._retry_heap: list[tuple[float, float, str, int]] = []
        self._schedule_seq: int = 0
        self._task: asyncio.Task[None] | None = None
        self._wake: asyncio.Event | None = None
        self._cancelled_tasks: set[asyncio.Task[None]] = set()
        self._close_tasks: set[asyncio.Task[Any]] = set()
        self._failing_ids: set[str] = set()
        self._last_failure_warn_at: float | None = None
        self._failures_since_warn: int = 0
        self._last_failure_error: str = ""
        self._last_late_warn_at: float | None = None
        self._late_since_warn: int = 0
        self._fleet_outage_failing_ids: set[str] = set()
        self._fleet_outage_probes: int = 0
        self._fleet_backoff_until: float = 0.0
        self._last_success_at: float | None = None
        self._restagger_ids: set[str] = set()
        self._min_pool_teardown_gen: int = 0
        self._min_run_teardown_gen: dict[str, int] = {}
        self._min_evicted_run_teardown_gen: int = 0
        self._consecutive_task_crashes: int = 0
        self._pending_restart_timer: asyncio.TimerHandle | None = None

    def _safe_observe(self, *args: Any) -> None:
        try:
            self._observe(*args)
        except Exception as exc:
            logger.warning("TTL observer callback %r failed: %s", args, exc)

    def now(self) -> float:
        return self._clock()

    def begin_close(self) -> None:
        """Mark the controller as closing across a driver-level shutdown bracket.

        Prevents new tracking or runner creation until ``end_close()`` is called.
        Callers that invoke ``begin_close()`` must pair it with ``end_close()`` in
        a ``finally`` block; standalone ``close_async()`` and ``close_sync()`` reset
        their own transient closing state automatically.
        """
        with self._runner_init_lock:
            with self._pending_calls_lock:
                self._external_closing = True
                self._closing = True

    def end_close(self) -> None:
        """End a ``begin_close()`` driver-level shutdown bracket."""
        with self._runner_init_lock:
            with self._pending_calls_lock:
                self._external_closing = False
                if self._active_close_event is None and self._injected_active_closes == 0:
                    self._closing = False

    def _enter_injected_close(self) -> None:
        with self._runner_init_lock:
            self._injected_active_closes += 1
            with self._pending_calls_lock:
                self._closing = True

    def _exit_injected_close(self) -> None:
        with self._runner_init_lock:
            self._injected_active_closes = max(0, self._injected_active_closes - 1)
            with self._pending_calls_lock:
                if self._injected_active_closes == 0 and self._active_close_event is None:
                    self._closing = self._external_closing

    def _ensure_owned_runner(self) -> LoopRunner | None:
        with self._runner_init_lock:
            if self._closing or self._active_close_event is not None:
                return None
            if self._runner is None:
                runner = LoopRunner(name="ate-substrate-driver-ttl")
                with self._pending_calls_lock:
                    self._loop = runner.loop
                self._runner = runner
            return self._runner

    def _reset_fleet_backoff_on_loop(self) -> None:
        self._fleet_outage_failing_ids.clear()
        self._fleet_outage_probes = 0
        self._fleet_backoff_until = 0.0

    def _on_server_reachable_on_loop(self, now: float) -> None:
        if self._is_fleet_backoff_active():
            self._restagger_ids.update(self._entries.keys())
        self._last_success_at = now
        self._reset_fleet_backoff_on_loop()

    def _is_fleet_backoff_active(self) -> bool:
        threshold = min(self._max_inflight, len(self._entries))
        return threshold >= 2 and len(self._fleet_outage_failing_ids) >= threshold

    def _pick_outage_probe_on_loop(self, now: float) -> _RenewalEntry | None:
        """Select one ready retry entry to probe while fleet outage backoff is active.

        Prefers retry entries with the fewest consecutive failures (breaking ties by
        still-live entries ahead of already-expired ones, then earliest
        expiration deadline, next due time, and actor id) so permanently broken
        actors cannot monopolize the single retry probe slot and starve healthy
        environments after a transient outage.
        """
        valid: list[tuple[float, float, str, int]] = []
        best_idx = -1
        best_key: tuple[int, bool, float, float, str] | None = None
        best_entry: _RenewalEntry | None = None
        for item in self._retry_heap:
            deadline, due_at, aid, gen = item
            entry = self._entries.get(aid)
            if entry is None or entry.in_flight or entry.schedule_gen != gen:
                continue
            idx = len(valid)
            valid.append(item)
            key = (entry.consecutive_failures, deadline <= now, deadline, due_at, aid)
            if best_key is None or key < best_key:
                best_key = key
                best_idx = idx
                best_entry = entry
        if best_entry is None:
            self._retry_heap.clear()
            return None
        valid[best_idx] = valid[-1]
        valid.pop()
        heapq.heapify(valid)
        self._retry_heap = valid
        return best_entry

    def _prune_ready_heap(self, heap: list[tuple[float, float, str, int]]) -> None:
        while heap:
            _deadline, _due_at, aid, gen = heap[0]
            entry = self._entries.get(aid)
            if entry is None or entry.in_flight or entry.schedule_gen != gen:
                heapq.heappop(heap)
                continue
            break

    def _clear_heaps_on_loop(self) -> None:
        self._due_heap.clear()
        self._ready_heap.clear()
        self._retry_heap.clear()

    def _reset_failure_log_if_clear(self) -> None:
        if not self._failing_ids:
            self._last_failure_warn_at = None
            self._failures_since_warn = 0
            self._last_failure_error = ""
            self._reset_fleet_backoff_on_loop()

    def _cancel_restart_timer(self) -> None:
        if self._pending_restart_timer is not None:
            self._pending_restart_timer.cancel()
            self._pending_restart_timer = None

    def _ensure_task_on_loop(self) -> None:
        self._cancel_restart_timer()
        loop = self._loop
        if loop is None or loop.is_closed() or self._closing or not self._entries:
            return
        if self._task is not None and not self._task.done():
            return
        wake = asyncio.Event()
        self._wake = wake
        task = loop.create_task(self._run_loop(wake), name="ate-ttl-renewal")
        self._task = task
        task.add_done_callback(self._on_task_done)

    def _schedule_entry_on_loop(self, entry: _RenewalEntry) -> None:
        self._schedule_seq += 1
        entry.schedule_gen = self._schedule_seq
        heapq.heappush(self._due_heap, (entry.next_due_at, entry.schedule_gen, entry.actor_id))
        if (
            len(self._due_heap) + len(self._ready_heap) + len(self._retry_heap)
            > max(64, 4 * len(self._entries))
        ):
            self._rebuild_heaps_on_loop()

    def _rebuild_heaps_on_loop(self) -> None:
        self._clear_heaps_on_loop()
        for entry in self._entries.values():
            if not entry.in_flight:
                self._schedule_seq += 1
                entry.schedule_gen = self._schedule_seq
                heapq.heappush(
                    self._due_heap, (entry.next_due_at, entry.schedule_gen, entry.actor_id)
                )

    def _wake_on_loop(self) -> None:
        loop = self._loop
        if (
            self._wake is not None
            and loop is not None
            and not loop.is_closed()
            and loop.is_running()
        ):
            self._wake.set()

    def _restart_after_injected_cancel_on_loop(
        self, loop: asyncio.AbstractEventLoop
    ) -> None:
        self._pending_restart_timer = None
        if (
            self._loop is not loop
            or _is_loop_shutting_down(loop)
            or not self._entries
            or self._closing
            or (self._task is not None and not self._task.done())
        ):
            return
        self._handle_unexpected_task_exit_on_loop(loop, "cancelled unexpectedly")

    def _handle_unexpected_task_exit_on_loop(
        self, loop: asyncio.AbstractEventLoop, reason: str
    ) -> None:
        self._consecutive_task_crashes += 1
        logger.error(
            "TTL renewal loop %s with %d environment(s) remaining, restarting renewal task",
            reason,
            len(self._entries),
        )
        for entry in self._entries.values():
            entry.in_flight = False
        self._rebuild_heaps_on_loop()
        self._task = None
        self._wake = None
        if self._consecutive_task_crashes == 1:
            self._ensure_task_on_loop()
        else:
            delay = min(0.1 * (1 << min(self._consecutive_task_crashes - 2, 6)), 5.0)
            self._cancel_restart_timer()
            self._pending_restart_timer = loop.call_later(delay, self._ensure_task_on_loop)

    def _on_task_done(self, task: asyncio.Task[None]) -> None:
        if task in self._cancelled_tasks:
            self._cancelled_tasks.discard(task)
            return
        if self._task is not task:
            return
        loop = task.get_loop()
        if _is_loop_shutting_down(loop) or not self._entries or self._closing:
            self._task = None
            self._wake = None
            return
        if task.cancelled():
            if not self._owns_client:
                # In injected mode, asyncio.run() cancels remaining tasks before
                # closing the loop. Defer logging and restart briefly so a
                # shutting-down loop closes cleanly without an error log or
                # orphaned pending task; recover_if_loop_closed() handles the
                # restart and log on the next loop.
                for entry in self._entries.values():
                    entry.in_flight = False
                self._rebuild_heaps_on_loop()
                self._task = None
                self._wake = None
                self._cancel_restart_timer()
                try:
                    self._pending_restart_timer = loop.call_later(
                        _INJECTED_CANCEL_RESTART_DELAY_S,
                        self._restart_after_injected_cancel_on_loop,
                        loop,
                    )
                except RuntimeError:
                    pass
                return
            reason = "cancelled unexpectedly"
        else:
            exc = task.exception()
            reason = f"{type(exc).__name__}: {exc}" if exc is not None else "exited unexpectedly"
        self._handle_unexpected_task_exit_on_loop(loop, reason)

    async def _run_loop(self, wake: asyncio.Event) -> None:
        if self._owns_client and self._client is None:
            self._client = self._client_factory()
        client = self._client
        if client is None:
            raise RuntimeError("TTL renewal client is not initialized")
        inflight: dict[asyncio.Task[None], _RenewalEntry] = {}
        loop = asyncio.get_running_loop()
        me = asyncio.current_task()
        try:
            while self._entries:
                wake.clear()
                now = self._clock()
                while self._due_heap and self._due_heap[0][0] <= now:
                    _due_at, gen, aid = heapq.heappop(self._due_heap)
                    entry = self._entries.get(aid)
                    if entry is None or entry.in_flight or entry.schedule_gen != gen:
                        continue
                    target = self._retry_heap if entry.consecutive_failures >= 1 else self._ready_heap
                    heapq.heappush(
                        target,
                        (entry.last_renewed_at + entry.ttl_s, entry.next_due_at, aid, gen),
                    )

                fleet_backoff_active = self._is_fleet_backoff_active()
                retry_inflight = sum(1 for e in inflight.values() if e.consecutive_failures >= 1)
                if fleet_backoff_active:
                    # First attempts (consecutive_failures == 0) are never held back by
                    # fleet outage backoff so staggered failing waves cannot starve healthy ids.
                    while self._ready_heap and len(inflight) < self._max_inflight:
                        _deadline, _due_at, aid, gen = heapq.heappop(self._ready_heap)
                        entry = self._entries.get(aid)
                        if entry is None or entry.in_flight or entry.schedule_gen != gen:
                            continue
                        entry.in_flight = True
                        t = loop.create_task(
                            self._renew_one(client, entry, inflight, wake),
                            name=f"ate-ttl-renew-{entry.actor_id}",
                        )
                        inflight[t] = entry
                    if (
                        now >= self._fleet_backoff_until
                        and retry_inflight == 0
                        and len(inflight) < self._max_inflight
                    ):
                        entry = self._pick_outage_probe_on_loop(now)
                        if entry is not None:
                            entry.in_flight = True
                            t = loop.create_task(
                                self._renew_one(client, entry, inflight, wake),
                                name=f"ate-ttl-renew-{entry.actor_id}",
                            )
                            inflight[t] = entry
                            retry_inflight = 1
                else:
                    while len(inflight) < self._max_inflight:
                        self._prune_ready_heap(self._ready_heap)
                        self._prune_ready_heap(self._retry_heap)
                        if self._ready_heap and self._retry_heap:
                            src = (
                                self._ready_heap
                                if self._ready_heap[0] <= self._retry_heap[0]
                                else self._retry_heap
                            )
                        elif self._ready_heap:
                            src = self._ready_heap
                        elif self._retry_heap:
                            src = self._retry_heap
                        else:
                            break
                        _deadline, _due_at, aid, gen = heapq.heappop(src)
                        entry = self._entries.get(aid)
                        if entry is None or entry.in_flight or entry.schedule_gen != gen:
                            continue
                        entry.in_flight = True
                        t = loop.create_task(
                            self._renew_one(client, entry, inflight, wake),
                            name=f"ate-ttl-renew-{entry.actor_id}",
                        )
                        inflight[t] = entry

                if not self._entries:
                    break

                if len(inflight) >= self._max_inflight:
                    await wake.wait()
                    self._consecutive_task_crashes = 0
                    continue

                self._prune_ready_heap(self._retry_heap)
                while self._due_heap:
                    _next_due, gen, aid = self._due_heap[0]
                    entry = self._entries.get(aid)
                    if entry is None or entry.in_flight or entry.schedule_gen != gen:
                        heapq.heappop(self._due_heap)
                        continue
                    break

                next_dispatch_at: float | None = self._due_heap[0][0] if self._due_heap else None
                if fleet_backoff_active and self._retry_heap and retry_inflight == 0:
                    if next_dispatch_at is None or self._fleet_backoff_until < next_dispatch_at:
                        next_dispatch_at = self._fleet_backoff_until

                if next_dispatch_at is None:
                    await wake.wait()
                    self._consecutive_task_crashes = 0
                    continue

                delay = next_dispatch_at - self._clock()
                if delay <= 0:
                    continue
                try:
                    await _wait_for(wake.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass
                self._consecutive_task_crashes = 0

            if self._task is me and not self._entries and me is not None:
                self._cancelled_tasks.add(me)
                self._task = None
                self._wake = None
        finally:
            try:
                tasks_to_cancel = [t for t in inflight if not t.done()]
                for t in tasks_to_cancel:
                    t.cancel()
                if tasks_to_cancel:
                    await asyncio.gather(*tasks_to_cancel, return_exceptions=True)
            finally:
                for entry in inflight.values():
                    if self._entries.get(entry.actor_id) is entry:
                        entry.in_flight = False
                        self._schedule_entry_on_loop(entry)
                inflight.clear()

    async def _renew_one(
        self,
        client: Client,
        entry: _RenewalEntry,
        inflight: dict[asyncio.Task[None], _RenewalEntry],
        wake: asyncio.Event,
    ) -> None:
        me = asyncio.current_task()
        try:
            if not math.isfinite(entry.ttl_s) or entry.ttl_s <= 0:
                logger.warning(
                    "Stopping TTL renewal for %s (%s) with invalid ttl_s=%r",
                    entry.actor_id,
                    entry.state,
                    entry.ttl_s,
                )
                self._entries.pop(entry.actor_id, None)
                self._failing_ids.discard(entry.actor_id)
                self._fleet_outage_failing_ids.discard(entry.actor_id)
                self._restagger_ids.discard(entry.actor_id)
                self._reset_failure_log_if_clear()
                return
            start_time = self._clock()
            threshold = 2.0 * entry.ttl_s / 3.0
            call_timeout = min(RENEWAL_CALL_TIMEOUT_S, entry.ttl_s / 3.0)
            started_late = (start_time - entry.last_renewed_at) > threshold
            try:
                await _wait_for(
                    client.set_time_to_live(entry.actor_id, entry.ttl_s, atespace=self._atespace),
                    timeout=call_timeout,
                )
            except asyncio.CancelledError:
                raise
            except NotFoundError:
                if self._entries.get(entry.actor_id) is not entry:
                    return
                self._on_server_reachable_on_loop(self._clock())
                self._entries.pop(entry.actor_id, None)
                self._failing_ids.discard(entry.actor_id)
                self._restagger_ids.discard(entry.actor_id)
                self._reset_failure_log_if_clear()
                self._log_lost_env(entry.actor_id, entry.state)
                self._safe_observe("ttl_lost", entry.state)
                return
            except Exception as exc:
                if self._entries.get(entry.actor_id) is not entry:
                    return
                end_time = self._clock()
                if (started_late or (end_time - entry.last_renewed_at) > threshold) and not entry.late_recorded:
                    entry.late_recorded = True
                    self._log_late_renewal(
                        entry,
                        now=end_time,
                        elapsed=end_time - entry.last_renewed_at,
                        threshold=threshold,
                        completed=False,
                    )
                    self._safe_observe("ttl_late_renewal")
                entry.consecutive_failures += 1
                base = min(float(1 << min(entry.consecutive_failures - 1, 10)), RENEWAL_MAX_BACKOFF_S)
                backoff = self._rng.uniform(0.5 * base, base)
                entry.next_due_at = end_time + backoff
                err_text = _format_renewal_error(exc, call_timeout)
                logger.debug(
                    "TTL renewal failed for %s (%s, attempt %d, retry in %.2fs): %s",
                    entry.actor_id,
                    entry.state,
                    entry.consecutive_failures,
                    backoff,
                    err_text,
                )
                self._failing_ids.add(entry.actor_id)
                no_recent_success = (
                    self._last_success_at is None
                    or (end_time - self._last_success_at) > threshold
                )
                if entry.consecutive_failures == 1 or no_recent_success:
                    self._fleet_outage_failing_ids.add(entry.actor_id)
                if self._is_fleet_backoff_active() and end_time >= self._fleet_backoff_until:
                    self._fleet_outage_probes += 1
                    fleet_base = min(
                        float(1 << min(self._fleet_outage_probes - 1, 10)),
                        RENEWAL_MAX_BACKOFF_S,
                    )
                    fleet_backoff = self._rng.uniform(0.5 * fleet_base, fleet_base)
                    self._fleet_backoff_until = end_time + fleet_backoff
                self._failures_since_warn += 1
                self._last_failure_error = err_text
                if self._last_failure_warn_at is None:
                    logger.warning(
                        "TTL renewal failed for %d environment(s) (representative error on %s: %s), retrying",
                        len(self._failing_ids),
                        entry.actor_id,
                        self._last_failure_error,
                    )
                    self._last_failure_warn_at = end_time
                    self._failures_since_warn = 0
                elif end_time - self._last_failure_warn_at >= entry.ttl_s / 3.0:
                    logger.warning(
                        "TTL renewal still failing for %d environment(s) (%d failed attempts since last warning, latest error: %s)",
                        len(self._failing_ids),
                        self._failures_since_warn,
                        self._last_failure_error,
                    )
                    self._last_failure_warn_at = end_time
                    self._failures_since_warn = 0
                return

            if self._entries.get(entry.actor_id) is not entry:
                return
            end_time = self._clock()
            elapsed = end_time - entry.last_renewed_at
            is_late = (started_late or elapsed > threshold) and not entry.late_recorded
            self._on_server_reachable_on_loop(end_time)
            entry.last_renewed_at = start_time
            if entry.actor_id in self._restagger_ids:
                self._restagger_ids.discard(entry.actor_id)
                next_delay = entry.ttl_s / 6.0 + self._rng.random() * (entry.ttl_s / 6.0)
            else:
                next_delay = entry.ttl_s / 3.0
            entry.next_due_at = max(end_time, start_time + next_delay)
            entry.consecutive_failures = 0
            self._consecutive_task_crashes = 0
            entry.late_recorded = False
            if entry.actor_id in self._failing_ids:
                self._failing_ids.discard(entry.actor_id)
                if not self._failing_ids and self._last_failure_warn_at is not None:
                    logger.info("TTL renewals recovered for all tracked environments")
                    self._reset_failure_log_if_clear()
            if is_late:
                self._log_late_renewal(
                    entry,
                    now=end_time,
                    elapsed=elapsed,
                    threshold=threshold,
                    completed=True,
                )
                self._safe_observe("ttl_late_renewal")
        finally:
            if me is not None:
                inflight.pop(me, None)
            if self._entries.get(entry.actor_id) is entry:
                entry.in_flight = False
                self._schedule_entry_on_loop(entry)
            wake.set()

    def _log_late_renewal(
        self,
        entry: _RenewalEntry,
        *,
        now: float,
        elapsed: float,
        threshold: float,
        completed: bool,
    ) -> None:
        verb = "completed past" if completed else "attempt exceeded"
        logger.debug(
            "TTL renewal %s 2T/3 for %s (%s) (elapsed %.2fs > %.2fs)",
            verb,
            entry.actor_id,
            entry.state,
            elapsed,
            threshold,
        )
        self._late_since_warn += 1
        if self._last_late_warn_at is None:
            logger.warning(
                "TTL renewal %s 2T/3 for %s (%s) (elapsed %.2fs > %.2fs)",
                verb,
                entry.actor_id,
                entry.state,
                elapsed,
                threshold,
            )
            self._last_late_warn_at = now
            self._late_since_warn = 0
        elif now - self._last_late_warn_at >= entry.ttl_s / 3.0:
            logger.warning(
                "TTL renewals still running past 2T/3 (%d late environment(s) since last warning, latest %s (%s): elapsed %.2fs > %.2fs)",
                self._late_since_warn,
                entry.actor_id,
                entry.state,
                elapsed,
                threshold,
            )
            self._last_late_warn_at = now
            self._late_since_warn = 0

    def _log_lost_env(self, actor_id: str, state: Literal["held", "pooled"]) -> None:
        if state == "held":
            logger.warning(
                "Environment %s expired on the server while held by an active rollout (NotFound)",
                actor_id,
            )
        else:
            logger.warning(
                "Warm-pool environment %s expired on the server while idle in pool (NotFound)",
                actor_id,
            )

    def _record_teardown_gen(self, run_id: str | None, teardown_gen: int) -> None:
        with self._teardown_gen_lock:
            self._min_pool_teardown_gen = max(self._min_pool_teardown_gen, teardown_gen)
            if run_id is not None:
                prev = self._min_run_teardown_gen.pop(
                    run_id, self._min_evicted_run_teardown_gen
                )
                self._min_run_teardown_gen[run_id] = max(prev, teardown_gen)
                while len(self._min_run_teardown_gen) > _MAX_TRACKED_RUN_TEARDOWN_GENS:
                    oldest_run = next(iter(self._min_run_teardown_gen))
                    evicted_gen = self._min_run_teardown_gen.pop(oldest_run)
                    self._min_evicted_run_teardown_gen = max(
                        self._min_evicted_run_teardown_gen, evicted_gen
                    )

    def _is_stale_teardown(
        self, state: Literal["held", "pooled"], run_id: str | None, teardown_gen: int
    ) -> bool:
        with self._teardown_gen_lock:
            if state == "pooled" or run_id is None:
                return teardown_gen < self._min_pool_teardown_gen
            return teardown_gen < self._min_run_teardown_gen.get(
                run_id, self._min_evicted_run_teardown_gen
            )

    def _resolve_pending_calls_on_close(
        self,
        *,
        loop_stopped: bool = False,
        target_loop: asyncio.AbstractEventLoop | None = None,
    ) -> list[str]:
        with self._pending_calls_lock:
            if target_loop is None:
                pending = list(self._pending_calls)
                self._pending_calls.clear()
            else:
                pending = [f for f, lp in self._pending_calls.items() if lp is target_loop]
                for f in pending:
                    self._pending_calls.pop(f, None)
            if not loop_stopped:
                teardown_items: list[
                    tuple[concurrent.futures.Future[Any], tuple[str, ...], str | None, int]
                ] = []
            elif target_loop is None:
                teardown_items = [
                    (f, actor_ids, run_id, teardown_gen)
                    for f, (
                        _lp,
                        actor_ids,
                        run_id,
                        teardown_gen,
                    ) in self._pending_teardown_futs.items()
                ]
                self._pending_teardown_futs.clear()
            else:
                teardown_items = [
                    (f, actor_ids, run_id, teardown_gen)
                    for f, (
                        lp,
                        actor_ids,
                        run_id,
                        teardown_gen,
                    ) in self._pending_teardown_futs.items()
                    if lp is target_loop
                ]
                for f, _actor_ids, _run_id, _teardown_gen in teardown_items:
                    self._pending_teardown_futs.pop(f, None)
        for fut in pending:
            if fut.set_running_or_notify_cancel():
                fut.set_result(None)
        dropped_teardown_ids: list[str] = []
        for cf_fut, actor_ids, run_id, teardown_gen in teardown_items:
            if not cf_fut.done() or cf_fut.cancelled():
                self._record_teardown_gen(run_id, teardown_gen)
                dropped_teardown_ids.extend(actor_ids)
                if not cf_fut.done():
                    try:
                        cf_fut.set_result(False)
                    except concurrent.futures.InvalidStateError:
                        pass
        return dropped_teardown_ids

    def _is_dead_injected_loop(self, loop: asyncio.AbstractEventLoop | None) -> bool:
        return not self._owns_client and (
            loop is None or loop.is_closed() or not loop.is_running()
        )

    def _maybe_recover_injected_loop(self) -> None:
        if self._owns_client:
            return
        running = _current_running_loop()
        if running is None:
            return
        if self._loop is None:
            self._loop = running
            return
        if self._loop is not running and (
            self._loop.is_closed() or not self._loop.is_running()
        ):
            self.recover_if_loop_closed(running)

    async def _call_on_loop(
        self,
        fn: Callable[[], _T],
        *,
        allow_while_closing: bool = False,
        commit_on_cancel: bool = False,
    ) -> _T | None:
        loop = self._loop
        if loop is None or loop.is_closed():
            return None
        if _running_on_loop(loop):
            with self._pending_calls_lock:
                if self._loop is not loop or (self._closing and not allow_while_closing):
                    return None
            return fn()
        # Owned LoopRunners may not have entered run_forever() yet; call_soon_threadsafe
        # queues safely on an open loop. Only drop non-running injected loops.
        if not self._owns_client and not loop.is_running():
            return None
        fut: concurrent.futures.Future[_T] = concurrent.futures.Future()
        with self._pending_calls_lock:
            if self._loop is not loop or (self._closing and not allow_while_closing):
                return None
            self._pending_calls[fut] = loop

        def _invoke() -> None:
            with self._pending_calls_lock:
                if fut not in self._pending_calls:
                    return
                self._pending_calls.pop(fut, None)
                stale = self._loop is not loop or (
                    self._closing and not allow_while_closing
                )
            if not fut.set_running_or_notify_cancel():
                return
            if stale:
                fut.set_result(None)  # type: ignore[arg-type]
                return
            try:
                result = fn()
            except BaseException as exc:
                fut.set_exception(exc)
            else:
                fut.set_result(result)

        try:
            loop.call_soon_threadsafe(_invoke)
        except RuntimeError:
            with self._pending_calls_lock:
                self._pending_calls.pop(fut, None)
            return None
        if not commit_on_cancel:
            try:
                return await asyncio.wrap_future(fut)
            finally:
                with self._pending_calls_lock:
                    self._pending_calls.pop(fut, None)

        # Keep fut queued in _pending_calls if the caller cancels while waiting so
        # _invoke still executes fn() once on the controller loop (and close_async
        # can still resolve/drop it if the controller shuts down first).
        caller_loop = asyncio.get_running_loop()
        waiter: asyncio.Future[_T] = caller_loop.create_future()

        def _deliver() -> None:
            if waiter.done():
                if not fut.cancelled():
                    exc = fut.exception()
                    if exc is not None:
                        logger.warning(
                            "Committed TTL controller call failed after caller cancelled: %s",
                            exc,
                        )
                return
            if fut.cancelled():
                waiter.cancel()
                return
            exc = fut.exception()
            if exc is not None:
                waiter.set_exception(exc)
            else:
                waiter.set_result(fut.result())

        def _on_done(done_fut: concurrent.futures.Future[_T]) -> None:
            try:
                caller_loop.call_soon_threadsafe(_deliver)
            except RuntimeError:
                if not done_fut.cancelled():
                    exc = done_fut.exception()
                    if exc is not None:
                        logger.warning(
                            "Committed TTL controller call failed after caller loop closed: %s",
                            exc,
                        )

        fut.add_done_callback(_on_done)
        try:
            return await waiter
        except BaseException as caught:
            if waiter.done() and not waiter.cancelled():
                exc = waiter.exception()
                if exc is not None and exc is not caught:
                    logger.warning(
                        "Committed TTL controller call failed after caller cancelled: %s",
                        exc,
                    )
            raise
        finally:
            if waiter.done() and not waiter.cancelled():
                with self._pending_calls_lock:
                    self._pending_calls.pop(fut, None)

    def _track_on_loop(
        self,
        actor_id: str,
        ttl_s: float,
        state: Literal["held", "pooled"],
        run_id: str | None,
        teardown_gen: int,
        created_at: float | None,
    ) -> bool:
        ttl_s = _validate_ttl_s(ttl_s)
        state = _validate_state(state)
        created_at = _validate_created_at(created_at)
        if self._closing or self._is_stale_teardown(state, run_id, teardown_gen):
            return True
        now = self._clock()
        base_time = now if created_at is None else min(created_at, now)
        initial_delay = ttl_s / 6.0 + self._rng.random() * (ttl_s / 6.0)
        entry = _RenewalEntry(
            actor_id=actor_id,
            ttl_s=ttl_s,
            state=state,
            last_renewed_at=base_time,
            next_due_at=max(now, base_time + initial_delay),
            run_id=run_id if state == "held" else None,
        )
        self._entries[actor_id] = entry
        self._fleet_outage_failing_ids.discard(actor_id)
        self._restagger_ids.discard(actor_id)
        self._schedule_entry_on_loop(entry)
        self._ensure_task_on_loop()
        self._wake_on_loop()
        return True

    async def track_async(
        self,
        actor_id: str,
        ttl_s: float,
        state: Literal["held", "pooled"],
        *,
        run_id: str | None = None,
        teardown_gen: int = 0,
        created_at: float | None = None,
    ) -> None:
        """Start renewing ``actor_id`` at ``ttl_s``.

        If provided, ``created_at`` must be a timestamp from ``self.now()`` (the
        controller's monotonic clock, not wall-clock epoch time).
        """
        ttl_s = _validate_ttl_s(ttl_s)
        state = _validate_state(state)
        created_at = _validate_created_at(created_at)
        if self._owns_client:
            if self._ensure_owned_runner() is None:
                logger.warning(
                    "TTL renewal skipped tracking %s because the controller is closing",
                    actor_id,
                )
                return
        else:
            running = asyncio.get_running_loop()
            self.recover_if_loop_closed(running)
            if self._loop is None:
                self._loop = running
        ran = await self._call_on_loop(
            lambda: self._track_on_loop(
                actor_id, ttl_s, state, run_id, teardown_gen, created_at
            )
        )
        if ran is None:
            if self._closing:
                logger.warning(
                    "TTL renewal skipped tracking %s because the controller is closing",
                    actor_id,
                )
            else:
                logger.warning(
                    "TTL renewal skipped tracking %s because the renewal event loop is closed or stopped",
                    actor_id,
                )

    def _set_state_on_loop(
        self, actor_id: str, state: Literal["held", "pooled"], run_id: str | None = None
    ) -> None:
        state = _validate_state(state)
        entry = self._entries.get(actor_id)
        if entry is None:
            if not self._closing:
                logger.warning(
                    "TTL renewal state update (%s) for untracked environment %s",
                    state,
                    actor_id,
                )
            return
        entry.state = state
        entry.run_id = run_id if state == "held" else None

    def set_state_nowait(
        self, actor_id: str, state: Literal["held", "pooled"], *, run_id: str | None = None
    ) -> None:
        state = _validate_state(state)
        loop = self._loop
        if self._is_dead_injected_loop(loop):
            self._set_state_on_loop(actor_id, state, run_id)
            self._maybe_recover_injected_loop()
            return
        if loop is None or loop.is_closed():
            return
        if _running_on_loop(loop):
            self._set_state_on_loop(actor_id, state, run_id)
            return
        try:
            loop.call_soon_threadsafe(self._set_state_on_loop, actor_id, state, run_id)
        except RuntimeError:
            if not self._owns_client and (loop.is_closed() or not loop.is_running()):
                self._set_state_on_loop(actor_id, state, run_id)
                self._maybe_recover_injected_loop()

    async def is_tracked_async(self, actor_id: str) -> bool:
        """Whether ``actor_id`` is renewed, after the calls queued before this one ran.

        Returns ``False`` once shutdown begins (``begin_close`` / ``close_async``).
        """
        loop = self._loop
        if self._is_dead_injected_loop(loop):
            self._maybe_recover_injected_loop()
            return not self._closing and actor_id in self._entries
        return bool(await self._call_on_loop(lambda: actor_id in self._entries))

    def _cancel_task_if_empty_on_loop(self) -> asyncio.Task[None] | None:
        if self._entries:
            return None
        self._cancel_restart_timer()
        if self._task is None:
            return None
        task = self._task
        self._cancelled_tasks.add(task)
        self._task = None
        self._wake = None
        _safe_cancel_task(task)
        return task

    def _remove_for_delete_on_loop(
        self, actor_id: str, cancel_if_empty: bool
    ) -> _RenewalEntry | None:
        entry = self._entries.pop(actor_id, None)
        self._failing_ids.discard(actor_id)
        self._fleet_outage_failing_ids.discard(actor_id)
        self._restagger_ids.discard(actor_id)
        self._reset_failure_log_if_clear()
        if cancel_if_empty:
            self._cancel_task_if_empty_on_loop()
        self._wake_on_loop()
        return entry

    async def remove_for_delete_async(
        self,
        actor_id: str,
        *,
        cancel_if_empty: bool = False,
        restore_on_cancel: bool = False,
        teardown_gen: int = 0,
    ) -> _RenewalEntry | None:
        """Stop renewing ``actor_id`` before a delete and return its entry.

        With ``restore_on_cancel``, a caller cancelled after the controller loop
        took the entry never receives it, so the entry goes back into renewal
        instead, refused while closing or after a teardown newer than
        ``teardown_gen`` (FL-42).
        """
        loop = self._loop
        if self._is_dead_injected_loop(loop):
            entry = self._remove_for_delete_on_loop(actor_id, cancel_if_empty)
            if not self._entries:
                self._clear_heaps_on_loop()
            self._maybe_recover_injected_loop()
            return entry
        if not restore_on_cancel:
            return await self._call_on_loop(
                lambda: self._remove_for_delete_on_loop(actor_id, cancel_if_empty),
                allow_while_closing=True,
            )
        # Whichever side sees the other first restores: the controller loop if
        # the caller was cancelled before the removal finished, else the caller.
        taken: list[_RenewalEntry | None] = []
        abandoned = False

        def _remove() -> _RenewalEntry | None:
            entry = self._remove_for_delete_on_loop(actor_id, cancel_if_empty)
            with self._pending_calls_lock:
                taken.append(entry)
                restore = abandoned
            if restore and entry is not None:
                self._restore_on_loop(actor_id, entry, entry.run_id, teardown_gen)
                return None
            return entry

        try:
            return await self._call_on_loop(_remove, allow_while_closing=True)
        except BaseException:
            with self._pending_calls_lock:
                abandoned = True
                entry = taken[0] if taken else None
            if entry is not None:
                self.restore_after_failed_delete_nowait(
                    actor_id, entry, run_id=entry.run_id, teardown_gen=teardown_gen
                )
            raise

    def remove_nowait(self, actor_id: str) -> None:
        loop = self._loop
        if self._is_dead_injected_loop(loop):
            self._remove_for_delete_on_loop(actor_id, True)
            if not self._entries:
                self._clear_heaps_on_loop()
            self._maybe_recover_injected_loop()
            return
        if loop is None or loop.is_closed():
            return
        if _running_on_loop(loop):
            self._remove_for_delete_on_loop(actor_id, True)
            return
        try:
            loop.call_soon_threadsafe(self._remove_for_delete_on_loop, actor_id, True)
        except RuntimeError:
            if not self._owns_client and (loop.is_closed() or not loop.is_running()):
                self._remove_for_delete_on_loop(actor_id, True)
                if not self._entries:
                    self._clear_heaps_on_loop()
                self._maybe_recover_injected_loop()

    def _restore_on_loop(
        self,
        actor_id: str,
        entry: _RenewalEntry,
        run_id: str | None,
        teardown_gen: int,
    ) -> bool:
        ttl_s = _validate_ttl_s(entry.ttl_s)
        state = _validate_state(entry.state)
        if self._closing or self._is_stale_teardown(state, run_id, teardown_gen):
            return True
        restored = _RenewalEntry(
            actor_id=actor_id,
            ttl_s=ttl_s,
            state=state,
            last_renewed_at=entry.last_renewed_at,
            next_due_at=self._clock(),
            run_id=run_id if state == "held" else None,
            consecutive_failures=entry.consecutive_failures,
            in_flight=False,
            late_recorded=entry.late_recorded,
        )
        self._entries[actor_id] = restored
        self._schedule_entry_on_loop(restored)
        self._ensure_task_on_loop()
        self._wake_on_loop()
        return True

    async def restore_after_failed_delete_async(
        self,
        actor_id: str,
        entry: _RenewalEntry,
        *,
        run_id: str | None = None,
        teardown_gen: int = 0,
    ) -> None:
        _validate_ttl_s(entry.ttl_s)
        _validate_state(entry.state)
        if not self._owns_client:
            running = asyncio.get_running_loop()
            self.recover_if_loop_closed(running)
            if self._loop is None:
                self._loop = running
        ran = await self._call_on_loop(
            lambda: self._restore_on_loop(actor_id, entry, run_id, teardown_gen),
            commit_on_cancel=True,
        )
        if ran is None and not self._closing:
            logger.warning(
                "TTL renewal skipped restoring %s after failed delete because the renewal event loop is closed or stopped",
                actor_id,
            )

    def restore_after_failed_delete_nowait(
        self,
        actor_id: str,
        entry: _RenewalEntry,
        *,
        run_id: str | None = None,
        teardown_gen: int = 0,
    ) -> None:
        _validate_ttl_s(entry.ttl_s)
        _validate_state(entry.state)
        loop = self._loop
        if self._is_dead_injected_loop(loop):
            running = _current_running_loop()
            if running is not None:
                self.recover_if_loop_closed(running)
                if self._loop is None:
                    self._loop = running
                self._restore_on_loop(actor_id, entry, run_id, teardown_gen)
                return
            if not self._closing:
                logger.warning(
                    "TTL renewal skipped restoring %s after failed delete because the renewal event loop is closed or stopped",
                    actor_id,
                )
            return
        if loop is None or loop.is_closed():
            if not self._closing:
                logger.warning(
                    "TTL renewal skipped restoring %s after failed delete because the renewal event loop is closed",
                    actor_id,
                )
            return
        if _running_on_loop(loop):
            self._restore_on_loop(actor_id, entry, run_id, teardown_gen)
            return
        try:
            loop.call_soon_threadsafe(
                self._restore_on_loop, actor_id, entry, run_id, teardown_gen
            )
        except RuntimeError:
            if not self._closing:
                logger.warning(
                    "TTL renewal skipped restoring %s after failed delete because the renewal event loop is closed",
                    actor_id,
                )

    def _report_warm_claim_not_found_on_loop(self, actor_id: str) -> None:
        entry = self._entries.pop(actor_id, None)
        if entry is None:
            return
        self._failing_ids.discard(actor_id)
        self._fleet_outage_failing_ids.discard(actor_id)
        self._restagger_ids.discard(actor_id)
        self._reset_failure_log_if_clear()
        self._log_lost_env(actor_id, "pooled")
        self._safe_observe("ttl_lost", "pooled")
        self._wake_on_loop()

    async def report_warm_claim_not_found_async(self, actor_id: str) -> None:
        loop = self._loop
        if self._is_dead_injected_loop(loop):
            self._report_warm_claim_not_found_on_loop(actor_id)
            if not self._entries:
                self._cancel_task_if_empty_on_loop()
                self._clear_heaps_on_loop()
            self._maybe_recover_injected_loop()
            return
        await self._call_on_loop(
            lambda: self._report_warm_claim_not_found_on_loop(actor_id),
            allow_while_closing=True,
            commit_on_cancel=True,
        )

    async def _remove_for_teardown_coro(
        self, actor_ids: Sequence[str], run_id: str | None, teardown_gen: int
    ) -> bool:
        self._record_teardown_gen(run_id, teardown_gen)
        for actor_id in actor_ids:
            self._entries.pop(actor_id, None)
            self._failing_ids.discard(actor_id)
            self._fleet_outage_failing_ids.discard(actor_id)
            self._restagger_ids.discard(actor_id)
        self._reset_failure_log_if_clear()
        task = self._cancel_task_if_empty_on_loop()
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
        return True

    def _apply_dead_loop_teardown(
        self, actor_ids: Sequence[str], run_id: str | None, teardown_gen: int
    ) -> None:
        self._record_teardown_gen(run_id, teardown_gen)
        for actor_id in actor_ids:
            self._entries.pop(actor_id, None)
            self._failing_ids.discard(actor_id)
            self._fleet_outage_failing_ids.discard(actor_id)
            self._restagger_ids.discard(actor_id)
        self._reset_failure_log_if_clear()
        if not self._entries:
            self._cancel_task_if_empty_on_loop()
            self._clear_heaps_on_loop()
        self._maybe_recover_injected_loop()

    async def remove_for_teardown_async(
        self,
        actor_ids: Sequence[str],
        *,
        run_id: str | None = None,
        teardown_gen: int = 0,
    ) -> None:
        loop = self._loop
        if self._is_dead_injected_loop(loop):
            self._apply_dead_loop_teardown(actor_ids, run_id, teardown_gen)
            return
        if loop is None or loop.is_closed():
            self._record_teardown_gen(run_id, teardown_gen)
            return
        if _running_on_loop(loop):
            await self._remove_for_teardown_coro(actor_ids, run_id, teardown_gen)
            return
        ids = list(actor_ids)
        coro = self._remove_for_teardown_coro(ids, run_id, teardown_gen)
        with self._pending_calls_lock:
            if self._loop is not loop:
                coro.close()
                self._record_teardown_gen(run_id, teardown_gen)
                return
            try:
                cf_fut = _run_coroutine_threadsafe(coro, loop)
            except RuntimeError:
                coro.close()
                if not self._owns_client and (loop.is_closed() or not loop.is_running()):
                    self._apply_dead_loop_teardown(actor_ids, run_id, teardown_gen)
                else:
                    self._record_teardown_gen(run_id, teardown_gen)
                return
            self._pending_teardown_futs[cf_fut] = (loop, tuple(ids), run_id, teardown_gen)
        ran = False
        try:
            ran = bool(await asyncio.wrap_future(cf_fut))
        except asyncio.CancelledError:
            me = asyncio.current_task()
            if me is not None and me.cancelling() > 0:
                raise
        finally:
            with self._pending_calls_lock:
                self._pending_teardown_futs.pop(cf_fut, None)
            if not ran:
                self._record_teardown_gen(run_id, teardown_gen)

    def recover_if_loop_closed(self, running_loop: asyncio.AbstractEventLoop) -> None:
        if self._owns_client or self._loop is None:
            return
        if self._loop is running_loop:
            return
        if not self._loop.is_closed() and self._loop.is_running():
            return
        old_loop = self._loop
        self._cancel_restart_timer()
        old_task = self._task
        if old_task is not None:
            self._cancelled_tasks.add(old_task)
            _safe_cancel_task(old_task)
        with self._pending_calls_lock:
            self._loop = running_loop
        self._task = None
        self._wake = None
        self._cancelled_tasks.clear()
        dropped_ids = self._resolve_pending_calls_on_close(
            loop_stopped=True, target_loop=old_loop
        )
        if dropped_ids:
            for actor_id in dropped_ids:
                self._entries.pop(actor_id, None)
                self._failing_ids.discard(actor_id)
                self._fleet_outage_failing_ids.discard(actor_id)
                self._restagger_ids.discard(actor_id)
            self._reset_failure_log_if_clear()
        restart_task = bool(self._entries and not self._closing)
        if restart_task:
            logger.error(
                "TTL renewal event loop closed with %d environment(s) remaining, restarting renewal task on new loop",
                len(self._entries),
            )
            for entry in self._entries.values():
                entry.in_flight = False
            self._rebuild_heaps_on_loop()
            self._ensure_task_on_loop()
        else:
            self._clear_heaps_on_loop()

    def _reset_state_on_loop(self, *, cancel_task: bool) -> asyncio.Task[None] | None:
        self._entries.clear()
        self._clear_heaps_on_loop()
        self._failing_ids.clear()
        self._restagger_ids.clear()
        self._last_success_at = None
        self._reset_failure_log_if_clear()
        self._last_late_warn_at = None
        self._late_since_warn = 0
        self._cancel_restart_timer()
        # Keep teardown generation fences monotonic across close/reuse (LRU-bounded
        # to _MAX_TRACKED_RUN_TEARDOWN_GENS) so stale pre-close tracks/restores
        # can never revive torn-down environments.
        task = self._task
        self._task = None
        self._wake = None
        if cancel_task and task is not None:
            if not task.get_loop().is_closed():
                self._cancelled_tasks.add(task)
                _safe_cancel_task(task)
            else:
                self._cancelled_tasks.discard(task)
        return task

    def _stop_runner_in_helper_thread(
        self, runner: LoopRunner, close_event: threading.Event
    ) -> None:
        def _stop() -> None:
            try:
                runner.stop()
            finally:
                try:
                    self._resolve_pending_calls_on_close(
                        loop_stopped=True, target_loop=runner.loop
                    )
                finally:
                    self._finish_owned_close(close_event)

        threading.Thread(target=_stop, name="ate-ttl-runner-stop", daemon=True).start()

    async def _shutdown_on_loop(self, *, close_client: bool) -> None:
        task = self._reset_state_on_loop(cancel_task=True)
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
        self._resolve_pending_calls_on_close(
            loop_stopped=False, target_loop=asyncio.get_running_loop()
        )
        if close_client and self._client is not None:
            client = self._client
            self._client = None
            await client.close()

    def _begin_owned_close(
        self,
    ) -> tuple[
        LoopRunner | None,
        asyncio.AbstractEventLoop | None,
        threading.Event | None,
        threading.Event | None,
        bool,
    ]:
        with self._runner_init_lock:
            if self._active_close_event is not None:
                on_active_thread = (
                    self._active_close_runner is not None
                    and self._active_close_runner.on_loop_thread()
                )
                return None, None, None, self._active_close_event, on_active_thread
            close_event = threading.Event()
            with self._pending_calls_lock:
                self._closing = True
                runner = self._runner
                loop = self._loop
                self._runner = None
                self._loop = None
            self._active_close_event = close_event
            self._active_close_runner = runner
            return runner, loop, close_event, None, False

    def _finish_owned_close(self, close_event: threading.Event) -> None:
        with self._runner_init_lock:
            if self._active_close_event is close_event:
                self._active_close_event = None
                self._active_close_runner = None
            with self._pending_calls_lock:
                if self._active_close_event is None and self._injected_active_closes == 0:
                    self._closing = self._external_closing
        close_event.set()

    def _close_reset(
        self,
        *,
        cancel_task: bool,
        clear_client: bool = False,
        loop_stopped: bool = True,
        target_loop: asyncio.AbstractEventLoop | None = None,
    ) -> None:
        try:
            self._reset_state_on_loop(cancel_task=cancel_task)
            if clear_client:
                self._client = None
        finally:
            self._resolve_pending_calls_on_close(
                loop_stopped=loop_stopped, target_loop=target_loop
            )

    async def close_async(self) -> None:
        """Stop renewal, clear tracked state, and shut down any owned runner/client.

        Standalone closes reset transient closing state when done so the controller
        can be reused for later ``track_async()`` calls unless enclosed inside a
        driver-level ``begin_close()`` / ``end_close()`` bracket.
        """
        if self._owns_client:
            runner, loop, close_event, wait_event, on_active_thread = (
                self._begin_owned_close()
            )
            if wait_event is not None:
                if not on_active_thread:
                    await asyncio.to_thread(wait_event.wait)
                return
            assert close_event is not None
            if runner is None or loop is None or loop.is_closed():
                try:
                    self._close_reset(
                        cancel_task=False, clear_client=True, target_loop=loop
                    )
                finally:
                    self._finish_owned_close(close_event)
                return
            if runner.on_loop_thread():
                try:
                    await self._shutdown_on_loop(close_client=True)
                finally:
                    self._stop_runner_in_helper_thread(runner, close_event)
            else:
                try:
                    coro = self._shutdown_on_loop(close_client=True)
                    try:
                        cf_fut = runner.submit(coro)
                    except RuntimeError:
                        coro.close()
                        self._close_reset(
                            cancel_task=False, clear_client=True, target_loop=loop
                        )
                    else:
                        await asyncio.wrap_future(cf_fut)
                finally:
                    self._stop_runner_in_helper_thread(runner, close_event)
                    await asyncio.to_thread(close_event.wait)
            return

        self._enter_injected_close()
        try:
            loop = self._loop
            if loop is None or loop.is_closed():
                self._close_reset(cancel_task=False, target_loop=loop)
                return
            if _running_on_loop(loop):
                await self._shutdown_on_loop(close_client=False)
            elif loop.is_running():
                coro = self._shutdown_on_loop(close_client=False)
                try:
                    cf_fut = _run_coroutine_threadsafe(coro, loop)
                except RuntimeError:
                    coro.close()
                    self._close_reset(cancel_task=True, target_loop=loop)
                    return
                await asyncio.wrap_future(cf_fut)
            else:
                self._close_reset(cancel_task=True, target_loop=loop)
        finally:
            self._exit_injected_close()

    def close_sync(self) -> None:
        """Synchronously stop renewal, clear tracked state, and shut down owned resources.

        Standalone closes reset transient closing state when done so the controller
        can be reused for later ``track_async()`` calls unless enclosed inside a
        driver-level ``begin_close()`` / ``end_close()`` bracket.
        """
        if self._owns_client:
            runner, loop, close_event, wait_event, on_active_thread = (
                self._begin_owned_close()
            )
            if wait_event is not None:
                if not on_active_thread:
                    wait_event.wait()
                return
            assert close_event is not None
            if runner is None or loop is None or loop.is_closed():
                try:
                    self._close_reset(
                        cancel_task=False, clear_client=True, target_loop=loop
                    )
                finally:
                    self._finish_owned_close(close_event)
                return
            if runner.on_loop_thread():
                handoff_done = False
                try:
                    self._close_reset(
                        cancel_task=True, loop_stopped=False, target_loop=loop
                    )
                    if self._client is not None and not loop.is_closed() and loop.is_running():
                        client = self._client
                        self._client = None
                        task = loop.create_task(client.close(), name="ate-ttl-client-close")
                        self._close_tasks.add(task)

                        def _done(done_task: asyncio.Task[Any]) -> None:
                            self._close_tasks.discard(done_task)
                            if not done_task.cancelled():
                                exc = done_task.exception()
                                if exc is not None:
                                    logger.warning(
                                        "TTL client close on runner thread failed: %s", exc
                                    )
                            self._stop_runner_in_helper_thread(runner, close_event)

                        task.add_done_callback(_done)
                        handoff_done = True
                    else:
                        self._stop_runner_in_helper_thread(runner, close_event)
                        handoff_done = True
                finally:
                    if not handoff_done:
                        self._stop_runner_in_helper_thread(runner, close_event)
                return
            try:
                coro = self._shutdown_on_loop(close_client=True)
                try:
                    cf_fut = runner.submit(coro)
                except RuntimeError:
                    coro.close()
                    self._close_reset(
                        cancel_task=False, clear_client=True, target_loop=loop
                    )
                else:
                    cf_fut.result()
            finally:
                try:
                    runner.stop()
                finally:
                    try:
                        self._resolve_pending_calls_on_close(
                            loop_stopped=True, target_loop=loop
                        )
                    finally:
                        self._finish_owned_close(close_event)
            return

        self._enter_injected_close()
        try:
            loop = self._loop
            if loop is None or loop.is_closed():
                self._close_reset(cancel_task=False, target_loop=loop)
                return
            if _running_on_loop(loop):
                self._close_reset(cancel_task=True, loop_stopped=False, target_loop=loop)
            elif loop.is_running():
                coro = self._shutdown_on_loop(close_client=False)
                try:
                    cf_fut = _run_coroutine_threadsafe(coro, loop)
                except RuntimeError:
                    coro.close()
                    self._close_reset(cancel_task=True, target_loop=loop)
                    return
                try:
                    cf_fut.result(timeout=5.0)
                except (concurrent.futures.TimeoutError, concurrent.futures.CancelledError) as exc:
                    logger.warning(
                        "Timed out or cancelled waiting for injected loop TTL shutdown (%s); scheduling reset on loop",
                        type(exc).__name__,
                    )
                    try:
                        loop.call_soon_threadsafe(
                            functools.partial(
                                self._close_reset, cancel_task=True, target_loop=loop
                            )
                        )
                    except RuntimeError:
                        self._resolve_pending_calls_on_close(
                            loop_stopped=True, target_loop=loop
                        )
            else:
                self._close_reset(cancel_task=True, target_loop=loop)
        finally:
            self._exit_injected_close()
