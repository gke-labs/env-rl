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

"""Per-placement-pool running-environment concurrency limiter for fleets (#295)."""

from __future__ import annotations

import asyncio
import collections
import math
import threading
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from .errors import START_FAILURE_NO_CAPACITY, SandboxStartError

DEFAULT_PLACEMENT_POOL = "default"


def format_placement_pool(selector: Mapping[str, str] | None) -> str:
    """Canonical placement pool key from a worker selector mapping."""
    if not selector:
        return DEFAULT_PLACEMENT_POOL
    return ",".join(f"{k}={v}" for k, v in sorted(selector.items()))


def resolve_pool_limit(
    max_running_per_pool: int | Mapping[str, int] | None,
    pool_key: str,
    selector: Mapping[str, str] | None,
) -> int | None:
    """Resolve the running-environment cap for a placement pool, or None if uncapped.

    Lookup order for mapping caps:
    1. Exact canonical ``pool_key`` (sorted ``k=v,...`` or ``"default"`` for an empty selector).
    2. Non-``"default"`` ``selector["ate-env/domain"]`` when present.
    3. Sole selector value when ``len(selector) == 1`` and that value is not ``"default"``
       (so ``{"default": N}`` applies only to empty selectors, not ``{"tier": "default"}``
       or ``{"ate-env/domain": "default"}``).
    """
    if max_running_per_pool is None:
        return None
    if isinstance(max_running_per_pool, int) and not isinstance(max_running_per_pool, bool):
        return max_running_per_pool
    if not isinstance(max_running_per_pool, Mapping):
        return None
    if pool_key in max_running_per_pool:
        return max_running_per_pool[pool_key]
    if selector:
        domain = selector.get("ate-env/domain")
        if domain is not None and domain != DEFAULT_PLACEMENT_POOL and domain in max_running_per_pool:
            return max_running_per_pool[domain]
        if len(selector) == 1:
            only_val = next(iter(selector.values()))
            if only_val != DEFAULT_PLACEMENT_POOL and only_val in max_running_per_pool:
                return max_running_per_pool[only_val]
    return None


@dataclass
class _SyncWaiter:
    cond: threading.Condition
    count: int = 1
    notified: bool = False
    granted: bool = False
    cancelled: bool = False
    lease_id: int = 0
    lease_ids: tuple[int, ...] = ()

    def wake(self) -> None:
        # Caller already holds cond's underlying lock (PoolRunningLimiter._lock).
        self.notified = True
        self.cond.notify_all()

    def wait(self, timeout: float | None) -> bool:
        with self.cond:
            if self.notified:
                return True
            self.cond.wait(timeout=timeout)
            return self.notified


@dataclass
class _AsyncWaiter:
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future[None]
    count: int = 1
    granted: bool = False
    cancelled: bool = False
    lease_id: int = 0
    lease_ids: tuple[int, ...] = ()


class _PoolState:
    __slots__ = ("limit", "running", "waiters", "pinned")

    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.running = 0
        self.waiters: collections.deque[_SyncWaiter | _AsyncWaiter] = collections.deque()
        self.pinned = 0


def _resolve_future(fut: asyncio.Future[None]) -> None:
    if not fut.done():
        fut.set_result(None)


def _normalize_wait_timeout(timeout_s: float) -> tuple[bool, float | None]:
    """Return ``(immediate_fail, wait_timeout)`` for sync/async wait calls.

    ``nan`` and ``<= 0`` fail immediately without waiting. Values above
    ``threading.TIMEOUT_MAX`` (including ``inf``) wait without a C timeout
    bound so sync and async behave identically.
    """
    if math.isnan(timeout_s) or timeout_s <= 0:
        return True, 0.0
    if math.isinf(timeout_s) or timeout_s > threading.TIMEOUT_MAX:
        return False, None
    return False, timeout_s


def _no_capacity_error(
    pool_key: str,
    limit: int,
    timeout_s: float,
    *,
    count: int = 1,
    running: int | None = None,
) -> SandboxStartError:
    if count > limit:
        msg = (
            f"Placement pool {pool_key!r} capacity ({limit}) cannot satisfy "
            f"a request for {count} slots"
        )
    elif count > 1:
        detail = (
            f"{running} of {limit} reserved" if running is not None else f"capacity {limit}"
        )
        msg = (
            f"Placement pool {pool_key!r} is at capacity ({detail}); "
            f"timed out after {timeout_s:g}s waiting for {count} slots"
        )
    else:
        msg = (
            f"Placement pool {pool_key!r} is at capacity ({limit} reserved); "
            f"timed out after {timeout_s:g}s waiting for a slot"
        )
    err = SandboxStartError(msg, reason=START_FAILURE_NO_CAPACITY)
    err.__cause__ = TimeoutError(msg)
    return err


class PoolRunningLimiter:
    """Tracks conservative per-placement-pool slot reservations across sync and async callers.

    Slots are reserved for in-flight acquires and checked-out handles (including
    warm-claimed handles before their first guest wake). Unclaimed warm-pool
    replicas, recycled handles, and deleted handles do not hold a slot.
    Slots are acquired before backend acquire and released idempotently via
    opaque integer lease IDs on release, recycle, acquire failure, cancellation
    cleanup completion, or fleet teardown (for pre-reap active handles).
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._pools: dict[str, _PoolState] = {}
        # lease_id -> (pool_key, active_handle). False while acquire is in flight,
        # True once attached to a handed-out SandboxHandle.
        self._leases: dict[int, tuple[str, bool]] = {}
        self._next_lease_id = 1

    def _new_lease_locked(self, pool_key: str) -> int:
        lease_id = self._next_lease_id
        self._next_lease_id += 1
        self._leases[lease_id] = (pool_key, False)
        return lease_id

    def _pool_state_locked(self, pool_key: str, limit: int) -> _PoolState:
        state = self._pools.get(pool_key)
        if state is None:
            state = _PoolState(limit)
            self._pools[pool_key] = state
        else:
            prev_limit = state.limit
            state.limit = limit
            if limit > prev_limit and state.waiters:
                self._grant_waiters_locked(pool_key, state)
        return state

    def _evict_if_idle_locked(self, pool_key: str, state: _PoolState) -> None:
        if (
            state.running == 0
            and not state.waiters
            and state.pinned == 0
            and self._pools.get(pool_key) is state
        ):
            self._pools.pop(pool_key, None)

    @staticmethod
    def _discard_waiter_locked(state: _PoolState, waiter: _SyncWaiter | _AsyncWaiter) -> None:
        try:
            state.waiters.remove(waiter)
        except ValueError:
            pass

    def _grant_waiters_locked(self, pool_key: str, state: _PoolState) -> None:
        while state.waiters and state.running < state.limit:
            waiter = state.waiters[0]
            if waiter.cancelled:
                state.waiters.popleft()
                continue
            if isinstance(waiter, _AsyncWaiter) and (
                waiter.loop.is_closed() or waiter.future.done()
            ):
                waiter.cancelled = True
                state.waiters.popleft()
                continue
            if state.running + waiter.count > state.limit:
                # Keep FIFO order so smaller callers do not starve a multi-slot waiter.
                break
            state.waiters.popleft()
            lease_ids = tuple(self._new_lease_locked(pool_key) for _ in range(waiter.count))
            state.running += waiter.count
            waiter.lease_ids = lease_ids
            waiter.lease_id = lease_ids[0]
            waiter.granted = True
            if isinstance(waiter, _SyncWaiter):
                waiter.wake()
            else:
                try:
                    waiter.loop.call_soon_threadsafe(_resolve_future, waiter.future)
                except RuntimeError:
                    waiter.granted = False
                    waiter.lease_id = 0
                    waiter.lease_ids = ()
                    for lid in lease_ids:
                        self._leases.pop(lid, None)
                    state.running = max(0, state.running - waiter.count)
                    waiter.cancelled = True
                    continue

    def _abort_waiter_locked(
        self, pool_key: str, state: _PoolState, waiter: _SyncWaiter | _AsyncWaiter
    ) -> None:
        if waiter.granted:
            for lid in waiter.lease_ids:
                self._release_lease_locked(lid)
        else:
            waiter.cancelled = True
            self._discard_waiter_locked(state, waiter)
            if waiter.count > 1 and state.waiters:
                self._grant_waiters_locked(pool_key, state)

    def _release_lease_locked(self, lease_id: int) -> None:
        entry = self._leases.pop(lease_id, None)
        if entry is None:
            return
        pool_key, _active = entry
        state = self._pools.get(pool_key)
        if state is None:
            return
        state.running = max(0, state.running - 1)
        self._grant_waiters_locked(pool_key, state)
        self._evict_if_idle_locked(pool_key, state)

    def _pin_pool_state_locked(self, pool_key: str, limit: int) -> _PoolState:
        """Return a registered ``_PoolState`` with ``pinned`` incremented.

        Re-checks registration after pinning so a re-entrant signal handler
        cannot evict ``state`` between lookup and ``pinned += 1``.
        """
        while True:
            state = self._pool_state_locked(pool_key, limit)
            state.pinned += 1
            if self._pools.get(pool_key) is state:
                return state
            state.pinned -= 1

    def acquire_sync(self, pool_key: str, limit: int, timeout_s: float) -> tuple[int, bool]:
        """Acquire a slot for ``pool_key`` synchronously, waiting up to ``timeout_s``.

        Returns ``(lease_id, waited)`` where ``waited`` is ``True`` if the caller
        queued behind full capacity.
        """
        leases, waited = self.acquire_many_sync(pool_key, limit, 1, timeout_s)
        return leases[0], waited

    def acquire_many_sync(
        self, pool_key: str, limit: int, count: int, timeout_s: float
    ) -> tuple[list[int], bool]:
        """Atomically acquire ``count`` slots for ``pool_key`` synchronously.

        Fails immediately when ``count > limit``. Returns ``(lease_ids, waited)``
        where ``waited`` is ``True`` if the caller queued behind capacity.
        """
        if count <= 0:
            return [], False
        if count > limit:
            raise _no_capacity_error(pool_key, limit, timeout_s, count=count)
        immediate_fail, wait_timeout = _normalize_wait_timeout(timeout_s)
        with self._lock:
            state = self._pin_pool_state_locked(pool_key, limit)
            waiter: _SyncWaiter | None = None
            try:
                if state.running + count <= state.limit and not state.waiters:
                    state.running += count
                    return [self._new_lease_locked(pool_key) for _ in range(count)], False
                if immediate_fail:
                    raise _no_capacity_error(
                        pool_key, limit, timeout_s, count=count, running=state.running
                    )
                waiter = _SyncWaiter(cond=threading.Condition(self._lock), count=count)
                state.waiters.append(waiter)
                self._grant_waiters_locked(pool_key, state)
                if waiter.granted:
                    return list(waiter.lease_ids), False
            except BaseException:
                if waiter is not None:
                    self._abort_waiter_locked(pool_key, state, waiter)
                raise
            finally:
                state.pinned -= 1
                self._evict_if_idle_locked(pool_key, state)

        try:
            waiter.wait(timeout=wait_timeout)
        except BaseException:
            with self._lock:
                self._abort_waiter_locked(pool_key, state, waiter)
                self._evict_if_idle_locked(pool_key, state)
            raise

        with self._lock:
            if waiter.granted:
                return list(waiter.lease_ids), True
            running = state.running
            self._abort_waiter_locked(pool_key, state, waiter)
            self._evict_if_idle_locked(pool_key, state)
        raise _no_capacity_error(pool_key, limit, timeout_s, count=count, running=running)

    async def acquire_async(self, pool_key: str, limit: int, timeout_s: float) -> tuple[int, bool]:
        """Acquire a slot for ``pool_key`` asynchronously, waiting up to ``timeout_s``.

        Returns ``(lease_id, waited)`` where ``waited`` is ``True`` if the caller
        queued behind full capacity.
        """
        leases, waited = await self.acquire_many_async(pool_key, limit, 1, timeout_s)
        return leases[0], waited

    async def acquire_many_async(
        self, pool_key: str, limit: int, count: int, timeout_s: float
    ) -> tuple[list[int], bool]:
        """Atomically acquire ``count`` slots for ``pool_key`` asynchronously.

        Fails immediately when ``count > limit``. Returns ``(lease_ids, waited)``
        where ``waited`` is ``True`` if the caller queued behind capacity.
        """
        if count <= 0:
            return [], False
        if count > limit:
            raise _no_capacity_error(pool_key, limit, timeout_s, count=count)
        loop = asyncio.get_running_loop()
        immediate_fail, wait_timeout = _normalize_wait_timeout(timeout_s)
        with self._lock:
            state = self._pin_pool_state_locked(pool_key, limit)
            waiter: _AsyncWaiter | None = None
            try:
                if state.running + count <= state.limit and not state.waiters:
                    state.running += count
                    return [self._new_lease_locked(pool_key) for _ in range(count)], False
                if immediate_fail:
                    raise _no_capacity_error(
                        pool_key, limit, timeout_s, count=count, running=state.running
                    )
                fut: asyncio.Future[None] = loop.create_future()
                waiter = _AsyncWaiter(loop=loop, future=fut, count=count)
                state.waiters.append(waiter)
                self._grant_waiters_locked(pool_key, state)
                if waiter.granted:
                    return list(waiter.lease_ids), False
            except BaseException:
                if waiter is not None:
                    self._abort_waiter_locked(pool_key, state, waiter)
                raise
            finally:
                state.pinned -= 1
                self._evict_if_idle_locked(pool_key, state)

        try:
            await asyncio.wait_for(fut, timeout=wait_timeout)
        except (TimeoutError, asyncio.TimeoutError):
            with self._lock:
                running = state.running - waiter.count if waiter.granted else state.running
                self._abort_waiter_locked(pool_key, state, waiter)
                self._evict_if_idle_locked(pool_key, state)
            raise _no_capacity_error(pool_key, limit, timeout_s, count=count, running=running)
        except BaseException:
            with self._lock:
                self._abort_waiter_locked(pool_key, state, waiter)
                self._evict_if_idle_locked(pool_key, state)
            raise

        with self._lock:
            if waiter.granted:
                return list(waiter.lease_ids), True
            running = state.running
            self._abort_waiter_locked(pool_key, state, waiter)
            self._evict_if_idle_locked(pool_key, state)
        raise _no_capacity_error(pool_key, limit, timeout_s, count=count, running=running)

    def mark_active(self, lease_id: int | None) -> None:
        """Promote an in-flight reservation to an active handed-out handle lease."""
        if lease_id is None:
            return
        with self._lock:
            entry = self._leases.get(lease_id)
            if entry is not None:
                self._leases[lease_id] = (entry[0], True)

    def release(self, lease_id: int | None) -> None:
        """Release a previously acquired slot idempotently."""
        if lease_id is None:
            return
        with self._lock:
            self._release_lease_locked(lease_id)

    def snapshot_active_leases(self) -> frozenset[int]:
        """Return the set of currently active handed-out handle lease IDs."""
        with self._lock:
            return frozenset(lid for lid, (_pool, active) in self._leases.items() if active)

    def release_active(self, lease_ids: Iterable[int] | None = None) -> None:
        """Release active handed-out handle leases (called on teardown after reap),
        preserving any still-in-flight acquire reservations and (when ``lease_ids``
        is given) any leases registered after the pre-reap snapshot."""
        with self._lock:
            if lease_ids is None:
                target_ids = [lid for lid, (_pool, active) in self._leases.items() if active]
            else:
                target_ids = [
                    lid for lid in lease_ids if lid in self._leases and self._leases[lid][1]
                ]
            for lid in target_ids:
                self._release_lease_locked(lid)

    def running_counts(self) -> dict[str, int]:
        """Snapshot of currently reserved and checked-out slot counts per pool."""
        with self._lock:
            return {k: s.running for k, s in self._pools.items() if s.running > 0}
