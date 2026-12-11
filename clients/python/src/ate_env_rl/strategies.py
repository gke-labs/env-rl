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

from __future__ import annotations

import collections
import contextlib
import contextvars
import logging
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

from .faults import FAULT_PHASE_BEFORE_EPISODE, FAULT_PHASE_DURING_EPISODE
from .handle import SandboxHandle
from .observability import null_observer, repo_family
from .telemetry.metrics import status_of
from .telemetry.trace_recorder import current_slot_wait_s, task_context
from .types import EgressPolicy, Task, _egress_policy_key, _task_pools

logger = logging.getLogger("ate_env_rl.strategies")


def process_parallel(
    fleet: Any,
    tasks: list[Task],
    process_fn: Callable[[Task, SandboxHandle], Any],
    concurrency: int,
) -> list[Any]:
    """Execute acquire -> process_fn -> release across tasks up to concurrency.

    process_fn runs in the fleet observer's ``process`` phase; each task's
    acquire+process+release time is reported with ``task_done``.
    """
    results: list[Any] = [None] * len(tasks)
    obs = getattr(fleet, "observer", None) or null_observer()
    backend = getattr(fleet, "backend_label", "-")

    def _execute_single(task: Task, enqueued_at: float | None = None) -> Any:
        family = repo_family(task)
        start = time.monotonic()
        slot_wait = max(0.0, start - enqueued_at) if enqueued_at is not None else 0.0
        slot_token = current_slot_wait_s.set(slot_wait)
        status = "ok"
        task_exc: BaseException | None = None
        task_phase: str | None = None
        try:
            with task_context(
                run_id=getattr(fleet, "run_id", None),
                instance=task.id,
                image=task.image,
            ):
                try:
                    handle = fleet.acquire(task)
                except BaseException as e:
                    status = status_of(e)
                    task_exc = e
                    task_phase = FAULT_PHASE_BEFORE_EPISODE
                    raise
                try:
                    try:
                        with obs.phase("process", backend=backend, family=family):
                            return process_fn(task, handle)
                    except BaseException as e:
                        status = status_of(e)
                        task_exc = e
                        task_phase = FAULT_PHASE_DURING_EPISODE
                        raise
                finally:
                    try:
                        fleet.release(handle)
                    except Exception as rel_err:
                        obs.release_failed(backend)
                        logger.warning(
                            "Failed to release sandbox %s for task %s: %s",
                            getattr(handle, "sandbox_id", handle),
                            task.id,
                            rel_err,
                        )
        finally:
            current_slot_wait_s.reset(slot_token)
            dur = time.monotonic() - start
            try:
                obs.task_done(
                    backend,
                    family,
                    status,
                    dur,
                    exc=task_exc,
                    phase=task_phase,
                )
            except Exception as obs_err:
                if task_exc is None:
                    raise
                logger.warning(
                    "Failed to classify fault for task %s; recording unclassified: %s",
                    task.id,
                    obs_err,
                )
                obs.task_done(backend, family, status, dur)

    if concurrency <= 1:
        for i, t in enumerate(tasks):
            try:
                results[i] = _execute_single(t, time.monotonic())
            except Exception as e:
                logger.error("Task %s failed: %s", t.id, e)
                results[i] = e
        return results

    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        # Each worker runs in a copy of the caller's context, so spans started
        # per task nest under the caller's current span.
        futures = {
            executor.submit(
                contextvars.copy_context().run,
                _execute_single,
                t,
                time.monotonic(),
            ): i
            for i, t in enumerate(tasks)
        }
        for fut in as_completed(futures):
            i = futures[fut]
            try:
                results[i] = fut.result()
            except Exception as e:
                logger.error("Task %s failed: %s", tasks[i].id, e)
                results[i] = e

    return results


@contextlib.contextmanager
def _torn_down(fleet: Any, teardown: bool) -> Iterator[None]:
    """Tear the fleet down after the body, without losing the body's error.

    A teardown error after a failed body is logged and the body's error is
    raised: in its place it would hide the cause, and it would turn an
    interrupt (a BaseException) into a failed run. After a body that
    succeeded, a teardown error is raised. The same rule as
    SandboxFleet.__exit__.
    """
    try:
        yield
    except BaseException:
        if teardown:
            try:
                fleet.teardown()
            except Exception:
                logger.warning(
                    "Fleet teardown failed after a failed run; the run's error is raised",
                    exc_info=True,
                )
        raise
    if teardown:
        fleet.teardown()


def _window_pools(fleet: Any, tasks: list[Task]) -> list[tuple[str, EgressPolicy | None]]:
    """The pools of a window's tasks, in task order: one (image, policy) per
    image and effective policy key, with the effective policy of its first
    task: its own, else the fleet's default (FL-31, FL-34)."""
    default = fleet.config.egress_policy
    pools: dict[tuple[str, EgressPolicy | None], EgressPolicy | None] = {}
    for t, pool in zip(tasks, _task_pools(tasks, default)):
        pools.setdefault(pool, default if t.egress_policy is None else t.egress_policy)
    return [(img, policy) for (img, _key), policy in pools.items()]


def _warm_window(fleet: Any, tasks: list[Task]) -> None:
    """Warm the pool of each image and policy among a window's tasks, sized
    together, through the public ``fleet.warm_images`` (FL-34).

    A window of one policy key makes the one ``warm_images(images)`` call it
    made before pools per policy, so a caller that wraps ``warm_images`` (as
    the agent-sandbox-rl window test does) still sees every window. A window
    of several keys sizes its pools together, as one window of one key is
    sized, and makes one ``warm_images`` call per policy and replica count.
    Those calls run in parallel, with at most ``warm_parallelism`` pools
    warming at once, and the first error is raised after every call returned.
    """
    pools = _window_pools(fleet, tasks)
    by_policy: dict[Any, tuple[EgressPolicy | None, list[str]]] = {}
    for img, policy in pools:
        by_policy.setdefault(_egress_policy_key(policy), (policy, []))[1].append(img)
    if len(by_policy) == 1:
        [(policy, images)] = by_policy.values()
        _warm_images(fleet, images, policy)
        return
    sized = fleet._size_pools(
        fleet._pool_counts()[0], [(img, _egress_policy_key(p)) for img, p in pools]
    )
    groups: dict[tuple[Any, int], tuple[EgressPolicy | None, list[str]]] = {}
    for img, policy in pools:
        key = _egress_policy_key(policy)
        groups.setdefault((key, sized[(img, key)]), (policy, []))[1].append(img)
    calls = [(policy, images, replicas) for (_key, replicas), (policy, images) in groups.items()]
    # Each warm_images call warms up to warm_parallelism images at once, so
    # the calls that run together stay within warm_parallelism pools.
    parallelism = fleet.config.warm_parallelism
    per_call = max(min(parallelism, len(images)) for _, images, _ in calls)
    workers = max(1, min(len(calls), parallelism // per_call))
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="ate-env-window") as ex:
        # A copy of the caller's context, so each warm span nests under it.
        futures = [
            ex.submit(contextvars.copy_context().run, _warm_images, fleet, images, policy, replicas)
            for policy, images, replicas in calls
        ]
        errors = [e for e in (f.exception() for f in futures) if e is not None]
    if errors:
        if len(errors) > 1:
            logger.warning("%d of %d warm calls of a window failed; raising the first",
                           len(errors), len(calls))
        raise errors[0]


def _warm_images(
    fleet: Any, images: list[str], policy: EgressPolicy | None, replicas: int | None = None
) -> None:
    """``fleet.warm_images`` with ``egress_policy`` only when there is one, so
    a fleet whose ``warm_images`` has no such keyword keeps working."""
    kwargs: dict[str, Any] = {"wait": True}
    if replicas is not None:
        kwargs["replicas"] = replicas
    if policy is not None:
        kwargs["egress_policy"] = policy
    fleet.warm_images(images, **kwargs)


def _unwarm_window(fleet: Any, tasks: list[Task]) -> None:
    """Drain the pool of each image and policy among a window's tasks."""
    for img, policy in _window_pools(fleet, tasks):
        if policy is None:
            fleet.unwarm_image(img)
        else:
            fleet.unwarm_image(img, egress_policy=policy)


def _warn_ttl_capacity(fleet: Any, concurrency: int, plan: Any = None) -> None:
    warn = getattr(fleet, "_warn_ttl_capacity_for_plan", None)
    if warn is None or not fleet.tasks:
        return
    if plan is None:
        warn(concurrency)
    else:
        warn(concurrency, plan)


def run_none(
    fleet: Any,
    process_fn: Callable[[Task, SandboxHandle], Any],
    concurrency: int,
    teardown: bool = True,
) -> list[Any]:
    """No pre-warming: on-demand 1:1 acquisition per task."""
    with _torn_down(fleet, teardown):
        # fleet.tasks is a snapshot: tasks added during the run are not run.
        return process_parallel(fleet, fleet.tasks, process_fn, concurrency)


def run_naive(
    fleet: Any,
    process_fn: Callable[[Task, SandboxHandle], Any],
    concurrency: int,
    teardown: bool = True,
) -> list[Any]:
    """Pre-warm every image up front, process all tasks in parallel, tear down."""
    with _torn_down(fleet, teardown):
        fleet.setup()
        _warn_ttl_capacity(fleet, concurrency)
        # fleet.tasks is a snapshot: tasks added during the run are not run.
        return process_parallel(fleet, fleet.tasks, process_fn, concurrency)


def run_sliding(
    fleet: Any,
    process_fn: Callable[[Task, SandboxHandle], Any],
    concurrency: int,
    teardown: bool = True,
) -> list[Any]:
    """Keep only a sliding window of image pools warm at a time (bounded footprint)."""
    fleet.preflight()
    plan = fleet.plan()
    _warn_ttl_capacity(fleet, concurrency, plan)
    window = fleet.config.window_size or fleet.config.batch_size
    # One snapshot for the whole run: tasks added meanwhile are not run.
    tasks = fleet.tasks
    images = list(dict.fromkeys(t.image for t in tasks))

    by_image: dict[str, list[tuple[int, Task]]] = collections.defaultdict(list)
    for i, t in enumerate(tasks):
        by_image[t.image].append((i, t))

    results: list[Any] = [None] * len(tasks)
    with _torn_down(fleet, teardown):
        for start in range(0, len(images), window):
            batch = images[start : start + window]
            batch_pairs = [(i, t) for img in batch for (i, t) in by_image[img]]
            batch_tasks = [t for _i, t in batch_pairs]
            _warm_window(fleet, batch_tasks)

            logger.info(
                "Sliding window [%d..%d): %d image(s), %d task(s)",
                start,
                start + len(batch),
                len(batch),
                len(batch_tasks),
            )
            batch_results = process_parallel(fleet, batch_tasks, process_fn, concurrency)
            for (orig_idx, _t), r in zip(batch_pairs, batch_results):
                results[orig_idx] = r

            _unwarm_window(fleet, batch_tasks)

    return results


def run_pipelined(
    fleet: Any,
    process_fn: Callable[[Task, SandboxHandle], Any],
    concurrency: int,
    teardown: bool = True,
) -> list[Any]:
    """Double-buffered pipelined sliding window.

    While window N tasks run, prefetch window N+1 in the background to overlap
    image pull or snapshot restore with GPU rollout time.
    """
    fleet.preflight()
    plan = fleet.plan()
    _warn_ttl_capacity(fleet, concurrency, plan)
    window = fleet.config.window_size or fleet.config.batch_size
    # One snapshot for the whole run: tasks added meanwhile are not run.
    tasks = fleet.tasks
    images = list(dict.fromkeys(t.image for t in tasks))

    by_image: dict[str, list[tuple[int, Task]]] = collections.defaultdict(list)
    for i, t in enumerate(tasks):
        by_image[t.image].append((i, t))

    results: list[Any] = [None] * len(tasks)
    batches = [images[s:s + window] for s in range(0, len(images), window)]
    batch_tasks_of = [[t for img in batch for (_i, t) in by_image[img]] for batch in batches]

    prefetch_executor = ThreadPoolExecutor(max_workers=1)
    with _torn_down(fleet, teardown):
        try:
            if batches:
                _warm_window(fleet, batch_tasks_of[0])

            for n, batch in enumerate(batches):
                # Asynchronously prefetch window N+1
                nxt_future = (
                    prefetch_executor.submit(
                        contextvars.copy_context().run, _warm_window, fleet, batch_tasks_of[n + 1]
                    )
                    if n + 1 < len(batches)
                    else None
                )

                batch_pairs = [(i, t) for img in batch for (i, t) in by_image[img]]
                batch_tasks = [t for _i, t in batch_pairs]

                logger.info(
                    "Pipelined window [%d/%d]: %d image(s), %d task(s)",
                    n + 1,
                    len(batches),
                    len(batch),
                    len(batch_tasks),
                )
                batch_results = process_parallel(fleet, batch_tasks, process_fn, concurrency)
                for (orig_idx, _t), r in zip(batch_pairs, batch_results):
                    results[orig_idx] = r

                # Unwarm batch N before awaiting next batch to maintain <= 2 windows bound
                _unwarm_window(fleet, batch_tasks)

                if nxt_future is not None:
                    nxt_future.result()
        finally:
            prefetch_executor.shutdown(wait=True)

    return results


STRATEGIES: dict[str, Callable[..., list[Any]]] = {
    "none": run_none,
    "naive": run_naive,
    "sliding": run_sliding,
    "pipelined": run_pipelined,
}
