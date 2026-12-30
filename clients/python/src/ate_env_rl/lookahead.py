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

"""`LookaheadWarmer`: warm pools that follow an RL trainer's batch stream.

A trainer owns its step loop. It knows the next batch or two before it
dispatches them, and with off-policy staleness it may still be claiming for a
batch it dispatched ``max_staleness`` steps ago. The warmer keeps each image's
pool sized for exactly the batches in flight::

    warmer = LookaheadWarmer(fleet, keep_finished=max_staleness)
    warmer.add(0, {img: n_prompts * G for img, n_prompts in batch0}, wait=True)
    warmer.add(1, counts_of(batch1))      # warms while step 0 runs
    ...                                   # dispatch, fleet.acquire(task) per episode
    warmer.add(2, counts_of(batch2))
    warmer.finish(0)                      # kept for keep_finished more finishes
    warmer.close()

Each step's demand is ``{image: claims}``. An image's target is the sum of the
*remaining* demand of live steps and of the last ``keep_finished`` finished
steps, capped at ``cap`` (default ``max_warmpool_replicas``), and is applied
to the pool as an absolute idle count.

Substrate has no controller that refills a pool after a claim: every claim
takes a paused actor out of the pool for good. So before each change the
warmer reads how many sandboxes the fleet acquired per image since its last
call (``fleet.acquired_count``), warm or cold, and takes them off the steps'
remaining demand, oldest step first. A rollout that was served, from the pool
or by a cold create, is then neither warmed for again nor kept for by a
finished step; and finishing a step drops only what its rollouts did not
acquire, never the replicas of steps that are still live.

A warmer sizes the pools of one egress policy (``egress_policy``; ``None`` uses
``FleetConfig.egress_policy`` when the fleet has one, or the pools of tasks
without a policy otherwise) and counts only the acquires of those pools. A
trainer with several policies runs at most one warmer for each policy key (FL-33).
"""

from __future__ import annotations

import asyncio
import collections
import contextvars
import inspect
import logging
import threading
import weakref
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any

from ate_env_rl.types import EgressPolicy, SnapshotPoolKey, _egress_policy_key

logger = logging.getLogger("ate_env_rl.lookahead")

PoolKey = str | SnapshotPoolKey


def _validate_counts(counts: Mapping[PoolKey, int]) -> dict[PoolKey, int]:
    demand: dict[PoolKey, int] = {}
    for key, n in counts.items():
        if not isinstance(key, (str, SnapshotPoolKey)):
            raise TypeError(
                f"pool key must be a str or SnapshotPoolKey, got {type(key).__name__}"
            )
        if not isinstance(n, int) or isinstance(n, bool) or n < 0:
            raise ValueError(f"count for {key!r} must be an int >= 0, got {n!r}")
        if n:
            demand[key] = n
    return demand


@dataclass
class WarmReport:
    """What one ``add`` / ``finish`` / ``close`` changed.

    Attributes:
        changes: pool key (image ``str`` or ``SnapshotPoolKey``) ->
            (previous target, new target), for the pools whose target was
            applied.
        errors: pool key -> the exception that kept its change from applying.
            The pool keeps its previous target, so the next call retries it.
    """

    changes: dict[PoolKey, tuple[int, int]] = field(default_factory=dict)
    errors: dict[PoolKey, BaseException] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not self.errors


class LookaheadWarmer:
    """Sizes a fleet's warm pools for the batches a trainer has in flight.

    Args:
        fleet: a ``SandboxFleet`` or ``AsyncSandboxFleet``.
        keep_finished: how many finished steps keep their pools (the
            trainer's ``max_staleness``: claims for them may still arrive).
        cap: per-image replica cap; None uses ``max_warmpool_replicas``.
        fail_fast: raise the first warm error after a call instead of only
            reporting it in ``WarmReport.errors``.
        egress_policy: the policy whose pools the warmer sizes and whose
            acquires it counts; None sizes and counts the pools of
            ``FleetConfig.egress_policy`` when the fleet has one, or of tasks
            without a policy otherwise (FL-33).

    Calls are serialized. On a ``SandboxFleet``, ``add_async`` /
    ``finish_async`` / ``close_async`` run off the event loop. On an
    ``AsyncSandboxFleet``, they await the fleet's async pool methods on the
    caller's event loop so gRPC channels stay on their owning loop (FL-87).
    Pass ``SnapshotPoolKey(source_snapshot)`` alongside image strings in
    ``counts`` to warm snapshot-keyed pools (FL-86).
    """

    def __init__(self, fleet: Any, *, keep_finished: int = 0, cap: int | None = None,
                 fail_fast: bool = False, egress_policy: EgressPolicy | None = None):
        if not isinstance(keep_finished, int) or isinstance(keep_finished, bool) or keep_finished < 0:
            raise ValueError(f"keep_finished must be an int >= 0, got {keep_finished!r}")
        if cap is not None and (not isinstance(cap, int) or isinstance(cap, bool) or cap < 0):
            raise ValueError(f"cap must be an int >= 0 or None, got {cap!r}")
        if egress_policy is not None and not isinstance(egress_policy, EgressPolicy):
            raise TypeError(
                f"egress_policy must be an EgressPolicy or None, got {type(egress_policy).__name__}"
            )
        # AsyncSandboxFleet wraps a SandboxFleet; sync calls drive the sync one,
        # and async calls drive the async fleet on the caller's loop.
        self._fleet = getattr(fleet, "_fleet", fleet)
        self._async_fleet = (
            fleet
            if inspect.iscoroutinefunction(getattr(fleet, "set_pool_replicas", None))
            and inspect.iscoroutinefunction(getattr(fleet, "unwarm_image", None))
            else None
        )
        self.keep_finished = keep_finished
        self.cap = self._fleet.config.max_warmpool_replicas if cap is None else cap
        self.fail_fast = fail_fast
        # The canonical key, computed once: it refuses a bad rule here, and a
        # later change to the caller's policy object does not move the warmer.
        self.egress_policy = _egress_policy_key(egress_policy)
        # Remaining (not yet claimed) demand per step, {pool_key: replicas}.
        self._live: dict[int, dict[PoolKey, int]] = {}
        self._finished: collections.deque[tuple[int, dict[PoolKey, int]]] = collections.deque()
        # Idle replicas per pool key this warmer last asked for, and the idle
        # count it saw right after (None: the driver cannot tell).
        self._target: dict[PoolKey, int] = {}
        self._expected_idle: dict[PoolKey, int | None] = {}
        # fleet.acquired_count(key) at the last observation, per key in demand.
        self._acquired_seen: dict[PoolKey, int] = {}
        # _op_lock serializes add/finish/close; _lock guards brief state reads
        # and writes and is never held across pool I/O or an await.
        self._op_lock = threading.Lock()
        self._lock = threading.Lock()
        self._async_locks: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop, asyncio.Lock
        ] = weakref.WeakKeyDictionary()
        self._closed = False

    @property
    def requested(self) -> dict[PoolKey, int]:
        """Idle replicas currently targeted per pool key (pools at 0 omitted)."""
        with self._lock:
            return dict(self._target)

    def remaining(self) -> dict[int, dict[PoolKey, int]]:
        """Unclaimed demand per live or kept step, as last observed."""
        with self._lock:
            out = {step: dict(d) for step, d in self._finished}
            out.update({step: dict(d) for step, d in self._live.items()})
            return out

    def _prepare_add_locked(
        self, step: int, demand: dict[PoolKey, int]
    ) -> dict[PoolKey, tuple[int, int]]:
        self._check_open()
        if step in self._live or any(s == step for s, _ in self._finished):
            raise ValueError(f"step {step} was already added")
        self._observe_claims_locked()
        for img in demand:
            # Acquires made before a pool's first step are not its claims.
            self._acquired_seen.setdefault(
                img, self._fleet.acquired_count(img, egress_policy=self.egress_policy)
            )
        self._live[step] = demand
        return self._plan_apply_locked()

    def _prepare_finish_locked(self, step: int) -> dict[PoolKey, tuple[int, int]]:
        self._check_open()
        if step not in self._live:
            raise ValueError(f"step {step} is not live")
        self._observe_claims_locked()
        demand = self._live.pop(step)
        if self.keep_finished:
            self._finished.append((step, demand))
            while len(self._finished) > self.keep_finished:
                self._finished.popleft()
        return self._plan_apply_locked()

    def _prepare_close_locked(self) -> dict[PoolKey, tuple[int, int]] | None:
        if self._closed:
            return None
        self._live.clear()
        self._finished.clear()
        return self._plan_apply_locked()

    def add(self, step: int, counts: Mapping[PoolKey, int], *, wait: bool = False) -> WarmReport:
        """Register step ``step``'s demand, ``{pool_key: claims}``, and apply it.

        Keys are image strings or ``SnapshotPoolKey`` instances (FL-86).
        ``wait=True`` waits for new warm replicas to be suspended (the
        start-up barrier before the first step); either way, the call returns
        once the environments are created.
        """
        demand = _validate_counts(counts)
        with self._op_lock:
            with self._lock:
                todo = self._prepare_add_locked(step, demand)
            return self._apply_sync(todo, wait)

    def finish(self, step: int) -> WarmReport:
        """Mark step ``step`` done; its pools stay for ``keep_finished`` more finishes."""
        with self._op_lock:
            with self._lock:
                todo = self._prepare_finish_locked(step)
            return self._apply_sync(todo, wait=False)

    def close(self) -> WarmReport:
        """Drop every request and drain the pools this warmer asked for."""
        with self._op_lock:
            with self._lock:
                todo = self._prepare_close_locked()
                if todo is None:
                    return WarmReport()
            report = self._apply_sync(todo, wait=False, raise_errors=False)
            with self._lock:
                self._closed = True
            return report

    def _async_lock_for(self, loop: asyncio.AbstractEventLoop) -> asyncio.Lock:
        with self._lock:
            lock = self._async_locks.get(loop)
            if lock is None:
                lock = asyncio.Lock()
                self._async_locks[loop] = lock
            return lock

    async def _acquire_op_lock_async(self) -> None:
        if self._op_lock.acquire(blocking=False):
            return
        # Guarded by self._lock: "waiting", "claimed", or "cancelled".
        state = ["waiting"]

        def _acquire() -> None:
            self._op_lock.acquire()
            with self._lock:
                if state[0] == "cancelled":
                    self._op_lock.release()
                else:
                    state[0] = "claimed"

        try:
            await asyncio.to_thread(_acquire)
        except BaseException:
            with self._lock:
                if state[0] == "claimed":
                    self._op_lock.release()
                else:
                    state[0] = "cancelled"
            raise

    async def add_async(self, step: int, counts: Mapping[PoolKey, int], *,
                        wait: bool = False) -> WarmReport:
        if self._async_fleet is None:
            return await asyncio.to_thread(self.add, step, counts, wait=wait)
        demand = _validate_counts(counts)
        async with self._async_lock_for(asyncio.get_running_loop()):
            await self._acquire_op_lock_async()
            try:
                with self._lock:
                    todo = self._prepare_add_locked(step, demand)
                return await self._apply_async(todo, wait)
            finally:
                self._op_lock.release()

    async def finish_async(self, step: int) -> WarmReport:
        if self._async_fleet is None:
            return await asyncio.to_thread(self.finish, step)
        async with self._async_lock_for(asyncio.get_running_loop()):
            await self._acquire_op_lock_async()
            try:
                with self._lock:
                    todo = self._prepare_finish_locked(step)
                return await self._apply_async(todo, wait=False)
            finally:
                self._op_lock.release()

    async def close_async(self) -> WarmReport:
        if self._async_fleet is None:
            return await asyncio.to_thread(self.close)
        async with self._async_lock_for(asyncio.get_running_loop()):
            await self._acquire_op_lock_async()
            try:
                with self._lock:
                    todo = self._prepare_close_locked()
                    if todo is None:
                        return WarmReport()
                report = await self._apply_async(todo, wait=False, raise_errors=False)
                with self._lock:
                    self._closed = True
                return report
            finally:
                self._op_lock.release()

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("LookaheadWarmer is closed")

    def _steps_oldest_first_locked(self) -> list[tuple[int, dict[PoolKey, int]]]:
        steps = list(self._finished) + list(self._live.items())
        return sorted(steps, key=lambda item: item[0])

    def _observe_claims_locked(self) -> None:
        """Take sandboxes acquired since the last call off the steps' demand.

        Claims are counted by the fleet (``acquired_count``), warm or cold, so
        rollouts served by cold creates (a pool smaller than the demand, or
        warming that fell behind) are counted too. They are attributed to the
        oldest steps first, which is how a trainer consumes them: earlier
        steps' rollouts are the ones in flight. The idle count is re-read
        only to trim a pool that grew beyond its target (recycled actors).
        """
        for img, seen in list(self._acquired_seen.items()):
            now = self._fleet.acquired_count(img, egress_policy=self.egress_policy)
            self._acquired_seen[img] = now
            claimed = now - seen
            for _step, demand in self._steps_oldest_first_locked():
                if claimed <= 0:
                    break
                take = min(claimed, demand.get(img, 0))
                if take:
                    demand[img] -= take
                    if not demand[img]:
                        del demand[img]
                    claimed -= take
        for img in list(self._expected_idle):
            idle = self._fleet.pool_size(img, egress_policy=self.egress_policy)
            if idle is not None:
                self._expected_idle[img] = idle

    def _desired_locked(self) -> dict[PoolKey, int]:
        total: collections.Counter[PoolKey] = collections.Counter()
        for _step, demand in self._steps_oldest_first_locked():
            total.update(demand)
        return {img: min(n, self.cap) for img, n in total.items() if n > 0}

    def _plan_apply_locked(self) -> dict[PoolKey, tuple[int, int]]:
        desired = self._desired_locked()
        todo: dict[PoolKey, tuple[int, int]] = {}
        for img in set(desired) | set(self._target):
            old, new = self._target.get(img, 0), desired.get(img, 0)
            idle = self._expected_idle.get(img)
            # A changed target, or idle replicas beyond it (recycled actors).
            if old != new or (idle is not None and idle > new):
                todo[img] = (old, new)
        return todo

    def _record_apply_locked(
        self,
        todo: dict[PoolKey, tuple[int, int]],
        outcomes: Mapping[PoolKey, BaseException | None],
        report: WarmReport,
    ) -> None:
        for img, err in outcomes.items():
            old, new = todo[img]
            # Measure the next call's claims against the current idle count.
            self._expected_idle[img] = self._fleet.pool_size(img, egress_policy=self.egress_policy)
            if err is None:
                if old != new:
                    report.changes[img] = (old, new)
                if new:
                    self._target[img] = new
                else:
                    self._target.pop(img, None)
                    self._expected_idle.pop(img, None)
            else:
                report.errors[img] = err
                logger.warning("Lookahead warm of %s (%d -> %d) failed: %s",
                               img, old, new, err)

    def _apply_sync(
        self, todo: dict[PoolKey, tuple[int, int]], wait: bool, raise_errors: bool = True
    ) -> WarmReport:
        report = WarmReport()
        if not todo:
            return report

        def _apply_one(img: PoolKey, new: int) -> None:
            if new == 0:
                self._fleet.unwarm_image(img, egress_policy=self.egress_policy)
            else:
                self._fleet.set_pool_replicas(img, new, wait=wait, egress_policy=self.egress_policy)

        workers = min(self._fleet.config.warm_parallelism, len(todo))
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="ate-env-lookahead") as ex:
            futures = {
                img: ex.submit(contextvars.copy_context().run, _apply_one, img, new)
                for img, (_old, new) in todo.items()
            }
            outcomes = {img: fut.exception() for img, fut in futures.items()}
        with self._lock:
            self._record_apply_locked(todo, outcomes, report)
        if report.errors and self.fail_fast and raise_errors:
            raise next(iter(report.errors.values()))
        return report

    async def _apply_async(
        self, todo: dict[PoolKey, tuple[int, int]], wait: bool, raise_errors: bool = True
    ) -> WarmReport:
        report = WarmReport()
        if not todo:
            return report
        assert self._async_fleet is not None
        async_fleet = self._async_fleet
        sem = asyncio.Semaphore(min(self._fleet.config.warm_parallelism, len(todo)))

        async def _apply_one(img: PoolKey, new: int) -> None:
            async with sem:
                if new == 0:
                    await async_fleet.unwarm_image(img, egress_policy=self.egress_policy)
                else:
                    await async_fleet.set_pool_replicas(
                        img, new, wait=wait, egress_policy=self.egress_policy
                    )

        tasks = {
            img: asyncio.create_task(_apply_one(img, new))
            for img, (_old, new) in todo.items()
        }
        try:
            raw = await asyncio.gather(*tasks.values(), return_exceptions=True)
        except BaseException:
            for t in tasks.values():
                if not t.done():
                    t.cancel()
            settled = await asyncio.gather(*tasks.values(), return_exceptions=True)
            done_outcomes = {
                img: (res if isinstance(res, BaseException) else None)
                for img, res in zip(tasks, settled)
                if not isinstance(res, BaseException) or isinstance(res, Exception)
            }
            with self._lock:
                self._record_apply_locked(todo, done_outcomes, report)
            raise
        outcomes: dict[PoolKey, BaseException | None] = {}
        fatal: BaseException | None = None
        for img, res in zip(tasks, raw):
            if isinstance(res, BaseException) and not isinstance(res, Exception):
                if fatal is None:
                    fatal = res
            else:
                outcomes[img] = res if isinstance(res, BaseException) else None
        with self._lock:
            self._record_apply_locked(todo, outcomes, report)
        if fatal is not None:
            raise fatal
        if report.errors and self.fail_fast and raise_errors:
            raise next(iter(report.errors.values()))
        return report
