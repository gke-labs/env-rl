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
import threading
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field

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
    """Resolve the running-environment cap for a placement pool, or None if uncapped."""
    if max_running_per_pool is None:
        return None
    if isinstance(max_running_per_pool, int):
        return max_running_per_pool
    if pool_key in max_running_per_pool:
        return max_running_per_pool[pool_key]
    if selector:
        domain = selector.get("ate-env/domain")
        if domain is not None and domain in max_running_per_pool:
            return max_running_per_pool[domain]
        if len(selector) == 1:
            only_val = next(iter(selector.values()))
            if only_val in max_running_per_pool:
                return max_running_per_pool[only_val]
    return None


@dataclass
class _SyncWaiter:
    event: threading.Event = field(default_factory=threading.Event)
    granted: bool = False
    cancelled: bool = False
    lease_id: int = 0


@dataclass
class _AsyncWaiter:
    loop: asyncio.AbstractEventLoop
    future: asyncio.Future[None]
    granted: bool = False
    cancelled: bool = False
    lease_id: int = 0


class _PoolState:
    __slots__ = ("limit", "running", "waiters")

    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.running = 0
        self.waiters: collections.deque[_SyncWaiter | _AsyncWaiter] = collections.deque()


def _resolve_future(fut: asyncio.Future[None]) -> None:
    if not fut.done():
        fut.set_result(None)


def _no_capacity_error(pool_key: str, limit: int, timeout_s: float) -> SandboxStartError:
    return SandboxStartError(
        f"Placement pool {pool_key!r} is at capacity ({limit} running); "
        f"timed out after {timeout_s:g}s waiting for a slot",
        reason=START_FAILURE_NO_CAPACITY,
    )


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
            state.limit = limit
        return state

    @staticmethod
    def _discard_waiter_locked(state: _PoolState, waiter: _SyncWaiter | _AsyncWaiter) -> None:
        try:
            state.waiters.remove(waiter)
        except ValueError:
            pass

    def _grant_waiters_locked(self, pool_key: str, state: _PoolState) -> None:
        while state.waiters and state.running < state.limit:
            waiter = state.waiters.popleft()
            if waiter.cancelled:
                continue
            if isinstance(waiter, _SyncWaiter):
                state.running += 1
                waiter.lease_id = self._new_lease_locked(pool_key)
                waiter.granted = True
                waiter.event.set()
            else:
                if waiter.loop.is_closed() or waiter.future.done():
                    waiter.cancelled = True
                    continue
                state.running += 1
                lease_id = self._new_lease_locked(pool_key)
                waiter.lease_id = lease_id
                waiter.granted = True
                try:
                    waiter.loop.call_soon_threadsafe(_resolve_future, waiter.future)
                except RuntimeError:
                    waiter.granted = False
                    waiter.lease_id = 0
                    self._leases.pop(lease_id, None)
                    state.running = max(0, state.running - 1)
                    waiter.cancelled = True
                    continue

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

    def acquire_sync(self, pool_key: str, limit: int, timeout_s: float) -> int:
        """Acquire a running slot for ``pool_key`` synchronously, waiting up to ``timeout_s``."""
        with self._lock:
            state = self._pool_state_locked(pool_key, limit)
            if state.running < state.limit and not state.waiters:
                state.running += 1
                return self._new_lease_locked(pool_key)
            if timeout_s <= 0:
                raise _no_capacity_error(pool_key, limit, timeout_s)
            waiter = _SyncWaiter()
            state.waiters.append(waiter)

        try:
            waiter.event.wait(timeout=timeout_s)
        except BaseException:
            with self._lock:
                if waiter.granted:
                    self._release_lease_locked(waiter.lease_id)
                else:
                    waiter.cancelled = True
                    self._discard_waiter_locked(state, waiter)
            raise

        with self._lock:
            if waiter.granted:
                return waiter.lease_id
            waiter.cancelled = True
            self._discard_waiter_locked(state, waiter)
        raise _no_capacity_error(pool_key, limit, timeout_s)

    async def acquire_async(self, pool_key: str, limit: int, timeout_s: float) -> int:
        """Acquire a running slot for ``pool_key`` asynchronously, waiting up to ``timeout_s``."""
        loop = asyncio.get_running_loop()
        with self._lock:
            state = self._pool_state_locked(pool_key, limit)
            if state.running < state.limit and not state.waiters:
                state.running += 1
                return self._new_lease_locked(pool_key)
            if timeout_s <= 0:
                raise _no_capacity_error(pool_key, limit, timeout_s)
            fut: asyncio.Future[None] = loop.create_future()
            waiter = _AsyncWaiter(loop=loop, future=fut)
            state.waiters.append(waiter)

        try:
            await asyncio.wait_for(fut, timeout=timeout_s)
        except (TimeoutError, asyncio.TimeoutError) as err:
            with self._lock:
                if waiter.granted:
                    self._release_lease_locked(waiter.lease_id)
                else:
                    waiter.cancelled = True
                    self._discard_waiter_locked(state, waiter)
            raise _no_capacity_error(pool_key, limit, timeout_s) from err
        except BaseException:
            with self._lock:
                if waiter.granted:
                    self._release_lease_locked(waiter.lease_id)
                else:
                    waiter.cancelled = True
                    self._discard_waiter_locked(state, waiter)
            raise

        with self._lock:
            if waiter.granted:
                return waiter.lease_id
        raise _no_capacity_error(pool_key, limit, timeout_s)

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
        """Snapshot of currently active (running) environment counts per pool."""
        with self._lock:
            return {k: s.running for k, s in self._pools.items() if s.running > 0}
