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

"""`AsyncSandboxFleet` — an awaitable, event-loop-native fleet.

Enables RL post-training frameworks (TorchRL, VeRL, SkyRL) to overlap LLM token
generation with background sandbox pre-warming and non-blocking batch acquisition.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import dataclasses
import inspect
import logging
import threading
import time
import weakref
from collections.abc import Callable, Coroutine, Iterable, Mapping, Sequence
from datetime import timedelta
from typing import Any, TypeVar

import grpc

from ._preflight_checks import (
    DEFAULT_UNPACK_FACTOR,
    build_disk_checks,
    build_pull_targets,
    capture_preflight_domains,
    filter_derived_images,
    validate_preflight_report_options,
)
from .backend.base import _accepts_kwarg, _validate_source_snapshot
from .config import FleetConfig
from .errors import (
    START_FAILURE_NO_CAPACITY,
    NotFoundError,
    PreflightError,
    RpcError,
    SandboxProtocolError,
    SandboxStartError,
)
from .faults import FAULT_PHASE_BEFORE_EPISODE, FAULT_PHASE_DURING_EPISODE
from .fleet import (
    SandboxFleet,
    _close_awaitable,
    _copy_snapshot_info,
    _default_task_snapshot_name,
    _egress_kwargs,
    _PoolKey,
    _reject_snapshot_pool_keys,
    _report,
    _require_snapshot_pool_resize_support,
    _require_source_snapshot_support,
    _skipped_checks,
    _snapshot_kwargs,
    _TaskSnapshotKey,
    _validate_fork_args,
    _wait_args,
)
from .handle import SandboxHandle
from .loop_runner import LoopRunner
from .observability import Observer, RunReport, repo_family
from .runtime.substrate_env_client import SubstrateEnvClientRuntime
from .sources import FieldSpec, TaskSource
from .telemetry import metrics
from .telemetry.metrics import status_of
from .telemetry.trace_recorder import (
    current_slot_wait_s,
    is_trace_mode,
    record_trace_event,
    register_env_meta,
    task_context,
)
from .types import (
    EgressPolicy,
    FleetForkResult,
    FleetPlan,
    PoolReadiness,
    PreflightCheck,
    PreflightReport,
    SnapshotInfo,
    SnapshotPage,
    SnapshotPoolKey,
    Task,
    TeardownReport,
    _egress_policy_key,
)

logger = logging.getLogger("sandbox_sdk.async_fleet")

_SNAPSHOT_OP_CONCURRENCY = 16
_T = TypeVar("_T")


class _CallerLoopRunner(LoopRunner):
    """LoopRunner view over an already-running caller event loop (FL-87).

    Spawns no thread and never stops or closes the caller loop. Tracks
    submitted futures and tasks so cancelling a synchronous setup hook
    unblocks a worker thread waiting in ``LoopRunner.run``, closes unstarted
    coroutines, and lets cancelled loop tasks settle before handle release.
    """

    def __init__(self, loop: asyncio.AbstractEventLoop, thread: threading.Thread) -> None:
        self._loop = loop
        self._thread = thread
        self._lock = threading.Lock()
        self._closed = False
        self._pending: set[concurrent.futures.Future[Any]] = set()
        self._tasks: set[asyncio.Task[Any]] = set()
        self._unstarted: dict[concurrent.futures.Future[Any], Coroutine[Any, Any, Any]] = {}

    def submit(self, coro: Coroutine[Any, Any, _T]) -> concurrent.futures.Future[_T]:
        if not asyncio.iscoroutine(coro):
            raise TypeError("A coroutine object is required")
        fut: concurrent.futures.Future[_T] = concurrent.futures.Future()

        def _start() -> None:
            with self._lock:
                if self._unstarted.pop(fut, None) is None:
                    return
                if self._closed or fut.done():
                    self._pending.discard(fut)
                    _close_awaitable(coro)
                    fut.cancel()
                    return
                task = self._loop.create_task(coro)
                self._tasks.add(task)

            def _on_task_done(t: asyncio.Task[_T]) -> None:
                with self._lock:
                    self._tasks.discard(t)
                    self._pending.discard(fut)
                if t.cancelled():
                    fut.cancel()
                    return
                exc = t.exception()
                if not fut.set_running_or_notify_cancel():
                    return
                if exc is not None:
                    fut.set_exception(exc)
                else:
                    fut.set_result(t.result())

            def _on_fut_done(f: concurrent.futures.Future[_T]) -> None:
                if f.cancelled() and not task.done() and not self._closed:
                    try:
                        self._loop.call_soon_threadsafe(task.cancel)
                    except RuntimeError:
                        pass

            task.add_done_callback(_on_task_done)
            fut.add_done_callback(_on_fut_done)

        with self._lock:
            if self._closed or self._loop.is_closed() or not self._loop.is_running():
                _close_awaitable(coro)
                raise concurrent.futures.CancelledError("setup hook loop bridge is closed")
            self._pending.add(fut)
            self._unstarted[fut] = coro
            try:
                # call_soon_threadsafe copies the caller's contextvars, matching
                # asyncio.run_coroutine_threadsafe while letting close() cancel
                # unstarted coroutines and return the created asyncio.Task objects.
                self._loop.call_soon_threadsafe(_start)
            except BaseException:
                self._pending.discard(fut)
                self._unstarted.pop(fut, None)
                _close_awaitable(coro)
                raise
        return fut

    def close(self) -> list[asyncio.Task[Any]]:
        """Reject future submissions, close unstarted coroutines, and cancel active work."""
        with self._lock:
            self._closed = True
            pending = list(self._pending)
            self._pending.clear()
            unstarted = list(self._unstarted.values())
            self._unstarted.clear()
            tasks = list(self._tasks)
        for coro in unstarted:
            _close_awaitable(coro)
        on_loop = self.on_loop_thread()
        for task in tasks:
            if not task.done():
                if on_loop:
                    task.cancel()
                else:
                    try:
                        self._loop.call_soon_threadsafe(task.cancel)
                    except RuntimeError:
                        pass
        for fut in pending:
            fut.cancel()
        return tasks

    def stop(self) -> None:
        # Never stop or close the caller's event loop.
        return


def _is_timeout_cause(cause: BaseException | None) -> bool:
    """True when ``cause`` represents a timeout or gRPC ``DEADLINE_EXCEEDED``."""
    return isinstance(
        cause,
        (TimeoutError, asyncio.TimeoutError, concurrent.futures.TimeoutError),
    ) or (isinstance(cause, RpcError) and cause.code == grpc.StatusCode.DEADLINE_EXCEEDED)


@dataclasses.dataclass
class _InFlightFeatureCheck:
    task: asyncio.Task[None]
    waiters: int = 0
    sync_timeout_s: float | None = None


@dataclasses.dataclass
class _AsyncInFlightTaskSnapshot:
    task: asyncio.Task[SnapshotInfo]
    waiters: int = 0


class AsyncSandboxFleet:
    """Awaitable, natively asynchronous wrapper over `SandboxFleet`.

    Enables asynchronous acquisition, batch claiming, and pipelining
    concurrency without blocking the asyncio event loop.
    """

    def __init__(
        self,
        config: FleetConfig | None = None,
        driver: Any | None = None,
        *,
        sync_fleet: SandboxFleet | None = None,
    ):
        cfg = sync_fleet.config if sync_fleet is not None else config
        if cfg is not None and cfg.exit_hooks:
            # The hooks call the sync teardown(), whose reap cannot reach
            # clients that belong to the caller's event loop.
            raise ValueError(
                "AsyncSandboxFleet does not support FleetConfig(exit_hooks=True) "
                "(https://github.com/gke-labs/env-rl/issues/31); await "
                "fleet.teardown() in a try/finally, or from a handler that "
                "loop.add_signal_handler installs"
            )
        self._fleet = sync_fleet or SandboxFleet(config, driver)
        self._feature_check_lock = threading.Lock()
        self._feature_check_inflight: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop, _InFlightFeatureCheck
        ] = weakref.WeakKeyDictionary()
        self._cleanup_lock = threading.Lock()
        self._cleanup_tasks: set[asyncio.Task[Any]] = set()
        self._task_snapshot_inflight: weakref.WeakKeyDictionary[
            asyncio.AbstractEventLoop, dict[_TaskSnapshotKey, _AsyncInFlightTaskSnapshot]
        ] = weakref.WeakKeyDictionary()

    def _register_cleanup_task(
        self,
        task: asyncio.Task[Any],
        *,
        leases_to_release: Sequence[int] = (),
    ) -> asyncio.Task[Any]:
        leases = tuple(leases_to_release)
        with self._cleanup_lock:
            self._cleanup_tasks.add(task)

        def _done(t: asyncio.Task[Any]) -> None:
            with self._cleanup_lock:
                self._cleanup_tasks.discard(t)
            for lid in leases:
                self._fleet._pool_limiter.release(lid)
            if not t.cancelled():
                t.exception()

        task.add_done_callback(_done)
        return task

    def _track_cleanup_task(
        self,
        coro: Any,
        *,
        lease_to_release: int | None = None,
        leases_to_release: Sequence[int] = (),
    ) -> asyncio.Task[Any]:
        """Schedule a background cleanup task with a strong reference and
        idempotent lease release on completion (even if cancelled before step 1)."""
        leases = (
            (lease_to_release, *leases_to_release)
            if lease_to_release is not None
            else tuple(leases_to_release)
        )
        return self._register_cleanup_task(
            asyncio.create_task(coro), leases_to_release=leases
        )

    async def _drain_cleanup_tasks(self, timeout_s: float = 5.0) -> None:
        """Wait up to ``timeout_s`` for same-loop background cleanup tasks to settle."""
        loop = asyncio.get_running_loop()
        deadline = time.monotonic() + timeout_s
        # Yield briefly (matching SubstrateBackendDriver._CANCEL_SETTLE_YIELDS = 8)
        # so recently cancelled acquires/batches can schedule their cleanup tasks.
        for _ in range(8):
            await asyncio.sleep(0)
        while True:
            with self._cleanup_lock:
                same_loop = [
                    t for t in self._cleanup_tasks if not t.done() and t.get_loop() is loop
                ]
            if not same_loop:
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                logger.warning(
                    "Timed out after %gs waiting for %d background cleanup task(s) to finish",
                    timeout_s,
                    len(same_loop),
                )
                return
            await asyncio.wait(same_loop, timeout=remaining)

    def close(self, *, wait: bool = True) -> None:
        """Close fleet resources; blocks the calling thread.

        From a coroutine, await ``close_async`` instead: a Substrate backend's
        ``close()`` waits for the deletes a cancelled ``acquire`` started, and
        a blocked event loop cannot serve them.
        """
        if hasattr(self.backend, "close"):
            self.backend.close()

    async def close_async(self) -> None:
        """Close fleet resources on the event loop: drains same-loop cleanup
        tasks, then awaits the backend's ``close_async`` (its ``close`` in a
        thread when it has none)."""
        await self._drain_cleanup_tasks()
        backend = self.backend
        if hasattr(backend, "close_async"):
            await backend.close_async()
        elif hasattr(backend, "close"):
            await asyncio.to_thread(backend.close)

    def __del__(self) -> None:
        try:
            self.close(wait=False)
        except Exception:
            pass

    # --- Synchronous passthroughs ---
    @property
    def run_id(self) -> str:
        """Run identifier for this fleet."""
        return self._fleet.run_id

    @property
    def owner(self) -> str | None:
        """Owner identity for this fleet instance when ``label_environments=True``.

        A child process created with ``os.fork()`` inherits the parent fleet's
        ``owner`` and must construct its own fleet instance.
        """
        return self._fleet.owner

    @property
    def config(self) -> FleetConfig:
        return self._fleet.config

    @property
    def backend(self) -> Any:
        return self._fleet.backend

    @property
    def tasks(self) -> list[Task]:
        return self._fleet.tasks

    @property
    def observer(self) -> Observer:
        return self._fleet.observer

    @property
    def report(self) -> RunReport | None:
        """The RunReport of the last run()."""
        return self._fleet.report

    @property
    def _backend_label(self) -> str:
        return self._fleet.backend_label

    def load_tasks(self, tasks: Iterable[Task | dict] | TaskSource, *, image_field: FieldSpec = None,
                   id_field: FieldSpec = None) -> None:
        """Load tasks, rows or a source (see ``SandboxFleet.load_tasks``).

        Synchronous: a source's ``load()`` runs on the calling thread, the
        event loop's when called from a coroutine.
        """
        self._fleet.load_tasks(tasks, image_field=image_field, id_field=id_field)

    def add_tasks(self, tasks: Iterable[Task | dict] | TaskSource, *, image_field: FieldSpec = None,
                  id_field: FieldSpec = None) -> list[Task]:
        """Append tasks and extend the plan (see ``SandboxFleet.add_tasks``)."""
        return self._fleet.add_tasks(tasks, image_field=image_field, id_field=id_field)

    def image_counts(self) -> dict[str, int]:
        return self._fleet.image_counts()

    @property
    def preflight_coverage(self) -> Any:
        """The image pre-flight's coverage (``FleetConfig.preflight``), set by ``setup()`` or ``run()``."""
        return self._fleet.preflight_coverage

    # --- Awaitable Lifecycle Methods ---
    def _backend_supports_labels(self) -> bool:
        has_check = hasattr(self.backend, "check_labels_async") or hasattr(
            self.backend, "check_labels"
        )
        return has_check and hasattr(self.backend, "configure_labels")

    def _backend_supports_ttl(self) -> bool:
        has_check = hasattr(self.backend, "check_time_to_live_async") or hasattr(
            self.backend, "check_time_to_live"
        )
        return has_check and hasattr(self.backend, "configure_time_to_live")

    def _backend_supports_verify_server_features(self) -> bool:
        return hasattr(self.backend, "verify_server_features_async") or hasattr(
            self.backend, "verify_server_features"
        )

    def _backend_supports_server_features(self) -> bool:
        return hasattr(self.backend, "check_server_features_async") or hasattr(
            self.backend, "check_server_features"
        )

    async def _call_backend_feature_async(
        self,
        async_name: str,
        sync_name: str,
        *args: Any,
        timeout_s: float | None = None,
    ) -> Any:
        if hasattr(self.backend, async_name):
            fn = getattr(self.backend, async_name)
            if timeout_s is not None and _accepts_kwarg(fn, "timeout_s"):
                return await fn(*args, timeout_s=timeout_s)
            return await fn(*args)
        fn = getattr(self.backend, sync_name)
        if timeout_s is not None and _accepts_kwarg(fn, "timeout_s"):
            return await asyncio.to_thread(fn, *args, timeout_s=timeout_s)
        return await asyncio.to_thread(fn, *args)

    async def _ensure_server_features_async(self, *, timeout_s: float | None = None) -> None:
        """Verify server support for enabled features (labels / TTL) in one RPC (FL-49, FL-63, FL-74)."""
        need_labels = self.config.label_environments
        ttl = self.config.time_to_live_s
        need_ttl = ttl is not None
        if not need_labels and not need_ttl:
            return
        if need_labels and not self._backend_supports_labels():
            raise PreflightError(
                f"{type(self.backend).__name__} does not support label_environments"
            )
        if need_ttl and not self._backend_supports_ttl():
            raise PreflightError(
                f"{type(self.backend).__name__} does not support time_to_live_s"
            )
        start = time.monotonic()
        loop = asyncio.get_running_loop()
        attempt = 0
        try:
            while True:
                check_labels_now = need_labels and not self._fleet._labels_checked
                check_ttl_now = need_ttl and not self._fleet._ttl_ready
                if not check_labels_now and not check_ttl_now:
                    if need_ttl:
                        assert ttl is not None
                        self.backend.configure_time_to_live(ttl)
                    return

                rem_timeout: float | None = None
                if timeout_s is not None:
                    rem_timeout = (
                        timeout_s if attempt == 0 else timeout_s - (time.monotonic() - start)
                    )
                    if rem_timeout <= 0:
                        msg = SandboxFleet._feature_timeout_message(
                            check_labels_now, check_ttl_now, timeout_s
                        )
                        raise SandboxStartError(msg) from TimeoutError(msg)
                attempt += 1

                # Async backend checks pass timeout_s=None and are bounded per-waiter via
                # asyncio.wait_for + cancel-on-last-waiter, avoiding timeout poisoning and
                # matching SandboxFleet's timeout_s=None semantics on preflight()/setup().
                # Sync-only fallbacks run in a worker thread that cancel() cannot abort, so
                # pass the creating caller's remaining timeout_s to bound the thread.
                use_shared_async = check_labels_now and check_ttl_now and (
                    hasattr(self.backend, "verify_server_features_async")
                    or (
                        not hasattr(self.backend, "verify_server_features")
                        and hasattr(self.backend, "check_server_features_async")
                    )
                )
                uses_sync_thread = not use_shared_async and (
                    (
                        check_labels_now
                        and check_ttl_now
                        and (
                            hasattr(self.backend, "verify_server_features")
                            or hasattr(self.backend, "check_server_features")
                        )
                    )
                    or (check_labels_now and not hasattr(self.backend, "check_labels_async"))
                    or (check_ttl_now and not hasattr(self.backend, "check_time_to_live_async"))
                )
                sync_budget = rem_timeout if uses_sync_thread else None

                created_by_me = False
                with self._feature_check_lock:
                    inflight = self._feature_check_inflight.get(loop)
                    if inflight is None or inflight.task.done():
                        created_by_me = True
                        task_sync_timeout = sync_budget

                        async def _run_check() -> None:
                            do_labels = need_labels and not self._fleet._labels_checked
                            do_ttl = need_ttl and not self._fleet._ttl_ready
                            run_start = time.monotonic()

                            def _sync_rem(for_labels: bool, for_ttl: bool) -> float | None:
                                if task_sync_timeout is None:
                                    return None
                                left = task_sync_timeout - (time.monotonic() - run_start)
                                if left <= 0:
                                    msg = SandboxFleet._feature_timeout_message(
                                        for_labels, for_ttl, task_sync_timeout
                                    )
                                    raise PreflightError(msg) from TimeoutError(msg)
                                return left

                            try:
                                if (
                                    do_labels
                                    and do_ttl
                                    and self._backend_supports_verify_server_features()
                                ):
                                    call_to = (
                                        None
                                        if hasattr(self.backend, "verify_server_features_async")
                                        else _sync_rem(True, True)
                                    )
                                    await self._call_backend_feature_async(
                                        "verify_server_features_async",
                                        "verify_server_features",
                                        ("labels", "time_to_live"),
                                        timeout_s=call_to,
                                    )
                                elif (
                                    do_labels
                                    and do_ttl
                                    and self._backend_supports_server_features()
                                ):
                                    call_to = (
                                        None
                                        if hasattr(self.backend, "check_server_features_async")
                                        else _sync_rem(True, True)
                                    )
                                    results = await self._call_backend_feature_async(
                                        "check_server_features_async",
                                        "check_server_features",
                                        ("labels", "time_to_live"),
                                        timeout_s=call_to,
                                    )
                                    details: list[str] = []
                                    for name in ("labels", "time_to_live"):
                                        if not isinstance(results, Mapping) or name not in results:
                                            details.append(
                                                f"{type(self.backend).__name__}."
                                                f"check_server_features omitted {name!r}"
                                            )
                                        elif results[name].status != "ok":
                                            details.append(
                                                results[name].detail
                                                or f"{name} check failed ({results[name].status})"
                                            )
                                    if details:
                                        raise PreflightError("; ".join(dict.fromkeys(details)))
                                else:
                                    if do_labels:
                                        call_to = (
                                            None
                                            if hasattr(self.backend, "check_labels_async")
                                            else _sync_rem(True, False)
                                        )
                                        await self._call_backend_feature_async(
                                            "check_labels_async",
                                            "check_labels",
                                            timeout_s=call_to,
                                        )
                                    if do_ttl:
                                        call_to = (
                                            None
                                            if hasattr(self.backend, "check_time_to_live_async")
                                            else _sync_rem(False, True)
                                        )
                                        await self._call_backend_feature_async(
                                            "check_time_to_live_async",
                                            "check_time_to_live",
                                            timeout_s=call_to,
                                        )
                            except NotImplementedError as e:
                                raise PreflightError(str(e)) from e

                            if do_ttl:
                                self._fleet._ttl_ready = True
                            if need_ttl:
                                assert ttl is not None
                                try:
                                    self.backend.configure_time_to_live(ttl)
                                except NotImplementedError as e:
                                    raise PreflightError(str(e)) from e
                            if do_labels:
                                assert self.owner is not None
                                try:
                                    self.backend.configure_labels(
                                        self.run_id, self.owner, self.config.labels
                                    )
                                except NotImplementedError as e:
                                    raise PreflightError(
                                        f"{type(self.backend).__name__} does not support "
                                        f"label_environments: {e}"
                                    ) from e
                                self._fleet._labels_checked = True

                        def _on_check_done(done_task: asyncio.Task[None]) -> None:
                            with self._feature_check_lock:
                                cur = self._feature_check_inflight.get(loop)
                                if cur is not None and cur.task is done_task:
                                    self._feature_check_inflight.pop(loop, None)
                            if not done_task.cancelled():
                                done_task.exception()

                        task = loop.create_task(
                            _run_check(), name="ate-server-feature-check"
                        )
                        task.add_done_callback(_on_check_done)
                        inflight = _InFlightFeatureCheck(
                            task=task, sync_timeout_s=task_sync_timeout
                        )
                        if not task.done():
                            self._feature_check_inflight[loop] = inflight
                    inflight.waiters += 1
                try:
                    if rem_timeout is not None:
                        try:
                            await asyncio.wait_for(
                                asyncio.shield(inflight.task), timeout=rem_timeout
                            )
                        except asyncio.TimeoutError as e:
                            if (
                                inflight.task.done()
                                and not inflight.task.cancelled()
                                and inflight.task.exception() is e
                            ):
                                raise
                            assert timeout_s is not None
                            msg = SandboxFleet._feature_timeout_message(
                                check_labels_now, check_ttl_now, timeout_s
                            )
                            raise SandboxStartError(msg) from e
                    else:
                        await asyncio.shield(inflight.task)
                    return
                except (
                    PreflightError,
                    TimeoutError,
                    asyncio.TimeoutError,
                    concurrent.futures.TimeoutError,
                ) as e:
                    is_timeout_err = isinstance(
                        e, (TimeoutError, asyncio.TimeoutError, concurrent.futures.TimeoutError)
                    )
                    timeout_cause = e if is_timeout_err else e.__cause__
                    # If we joined a sync-thread check whose shorter sync_timeout_s expired
                    # before our own remaining budget, retry with our remaining budget.
                    if (
                        not created_by_me
                        and inflight.sync_timeout_s is not None
                        and (
                            timeout_s is None
                            or inflight.sync_timeout_s < (timeout_s - (time.monotonic() - start))
                        )
                        and inflight.task.done()
                        and not inflight.task.cancelled()
                        and _is_timeout_cause(timeout_cause)
                    ):
                        continue
                    if timeout_s is not None and _is_timeout_cause(timeout_cause):
                        msg = str(e) or SandboxFleet._feature_timeout_message(
                            check_labels_now, check_ttl_now, timeout_s
                        )
                        raise SandboxStartError(msg) from timeout_cause
                    raise
                finally:
                    with self._feature_check_lock:
                        inflight.waiters -= 1
                        should_cancel = inflight.waiters == 0 and not inflight.task.done()
                        if should_cancel and self._feature_check_inflight.get(loop) is inflight:
                            self._feature_check_inflight.pop(loop, None)
                    if should_cancel:
                        inflight.task.cancel()
        except NotImplementedError as e:
            raise PreflightError(str(e)) from e

    async def _labels_preflight_check_async(self) -> PreflightCheck:
        """Read-only ``labels`` check for ``preflight_report()`` (never mutates driver state)."""
        if not self._backend_supports_labels():
            return PreflightCheck(
                "labels",
                "failed",
                f"{type(self.backend).__name__} does not support label_environments",
            )
        try:
            await self._call_backend_feature_async("check_labels_async", "check_labels")
        except Exception as e:  # noqa: BLE001 - reported, not raised unless strict=True
            return PreflightCheck("labels", "failed", f"{type(e).__name__}: {e}")
        return PreflightCheck("labels", "ok")

    async def _ttl_preflight_check_async(self) -> PreflightCheck:
        """Read-only ``time_to_live`` check for ``preflight_report()`` (never mutates driver state)."""
        if not self._backend_supports_ttl():
            return PreflightCheck(
                "time_to_live",
                "failed",
                f"{type(self.backend).__name__} does not support time_to_live_s",
            )
        try:
            await self._call_backend_feature_async(
                "check_time_to_live_async", "check_time_to_live"
            )
        except Exception as e:  # noqa: BLE001 - reported, not raised unless strict=True
            return PreflightCheck("time_to_live", "failed", str(e))
        return PreflightCheck("time_to_live", "ok")

    async def _server_feature_preflight_checks_async(
        self, *, connectivity_ok: bool
    ) -> list[PreflightCheck]:
        """Read-only ``labels`` and ``time_to_live`` checks, sharing one ``GetServerInfo`` (FL-63)."""
        need_labels = self.config.label_environments
        need_ttl = self.config.time_to_live_s is not None
        if not need_labels and not need_ttl:
            return []
        if not connectivity_ok:
            skipped: list[PreflightCheck] = []
            if need_labels:
                skipped.append(
                    PreflightCheck("labels", "skipped", "the connectivity check failed")
                )
            if need_ttl:
                skipped.append(
                    PreflightCheck("time_to_live", "skipped", "the connectivity check failed")
                )
            return skipped
        if (
            need_labels
            and need_ttl
            and self._backend_supports_labels()
            and self._backend_supports_ttl()
            and self._backend_supports_server_features()
        ):
            try:
                res = await self._call_backend_feature_async(
                    "check_server_features_async",
                    "check_server_features",
                    ("labels", "time_to_live"),
                )
                return [
                    res[name]
                    if name in res
                    else PreflightCheck(
                        name,
                        "failed",
                        f"{type(self.backend).__name__}.check_server_features omitted {name!r}",
                    )
                    for name in ("labels", "time_to_live")
                ]
            except Exception as e:  # noqa: BLE001 - reported, not raised unless strict=True
                detail = f"{type(e).__name__}: {e}"
                return [
                    PreflightCheck("labels", "failed", detail),
                    PreflightCheck("time_to_live", "failed", detail),
                ]
        out: list[PreflightCheck] = []
        if need_labels:
            out.append(await self._labels_preflight_check_async())
        if need_ttl:
            out.append(await self._ttl_preflight_check_async())
        return out

    async def preflight(self) -> None:
        with self.observer.phase("preflight", backend=self._backend_label):
            if hasattr(self.backend, "preflight_async"):
                await self.backend.preflight_async()
            else:
                await asyncio.to_thread(self.backend.preflight)
            await self._ensure_server_features_async()

    async def preflight_report(
        self,
        strict: bool = False,
        *,
        check_pull: bool = False,
        node_disk_budget_bytes: int | Mapping[str, int] | None = None,
        image_sizes: Mapping[str, int] | None = None,
        unpack_factor: int | float = DEFAULT_UNPACK_FACTOR,
        disk_headroom_fraction: int | float | None = None,
    ) -> PreflightReport:
        """As SandboxFleet.preflight_report, on the event loop (FL-4, FL-108).

        Uses ``preflight_checks_async`` and ``preflight_pull_checks_async``
        when defined on the backend, falling back to ``preflight_checks`` and
        ``preflight_pull_checks`` in a worker thread.
        """
        opts = validate_preflight_report_options(
            check_pull=check_pull,
            node_disk_budget_bytes=node_disk_budget_bytes,
            image_sizes=image_sizes,
            unpack_factor=unpack_factor,
            disk_headroom_fraction=disk_headroom_fraction,
        )
        tasks = self._fleet.tasks
        images = list(dict.fromkeys(t.image for t in tasks if not t.template))
        derived_images = filter_derived_images(images, self.backend)
        with self.observer.phase("preflight_report", backend=self._backend_label):
            try:
                if hasattr(self.backend, "preflight_async"):
                    await self.backend.preflight_async()
                else:
                    await asyncio.to_thread(self.backend.preflight)
                checks = [PreflightCheck("connectivity", "ok")]
            except Exception as e:  # noqa: BLE001 - reported; strict=True raises
                checks = [PreflightCheck("connectivity", "failed", f"{type(e).__name__}: {e}")]
            connectivity_ok = checks[0].status == "ok"
            domains = None
            if not connectivity_ok:
                checks += _skipped_checks(images, "the connectivity check failed")
            elif hasattr(self.backend, "preflight_checks_async"):
                with capture_preflight_domains(self.backend) as captured:
                    checks += await self.backend.preflight_checks_async(images)
                domains = captured.domains
            elif hasattr(self.backend, "preflight_checks"):
                with capture_preflight_domains(self.backend) as captured:
                    checks += await asyncio.to_thread(self.backend.preflight_checks, images)
                domains = captured.domains
            checks += await self._server_feature_preflight_checks_async(
                connectivity_ok=connectivity_ok
            )
            checks += build_disk_checks(
                derived_images,
                tasks,
                self.backend,
                domains,
                connectivity_ok=connectivity_ok,
                options=opts,
            )
            if opts.check_pull and derived_images:
                has_pull_async = hasattr(self.backend, "preflight_pull_checks_async")
                has_pull_sync = hasattr(self.backend, "preflight_pull_checks")
                if not has_pull_async and not has_pull_sync:
                    checks.append(
                        PreflightCheck(
                            "pull",
                            "skipped",
                            f"{type(self.backend).__name__} does not support pull checks",
                        )
                    )
                else:
                    pull_targets = build_pull_targets(derived_images, self.backend)
                    if not connectivity_ok:
                        checks += [
                            PreflightCheck(t.name, "skipped", "the connectivity check failed")
                            for t in pull_targets
                        ]
                    elif has_pull_async:
                        checks += await self.backend.preflight_pull_checks_async(pull_targets)
                    else:
                        checks += await asyncio.to_thread(
                            self.backend.preflight_pull_checks, pull_targets
                        )
            return _report(checks, strict)

    async def plan(self) -> FleetPlan:
        return await asyncio.to_thread(self._fleet.plan)

    async def _preflight_images(self, report: Any) -> None:
        """``FleetConfig.preflight`` for the async fleet (see
        ``SandboxFleet._preflight_images``), on this loop when the backend
        has ``preflight_images_async``; a pass ``setup()`` made for the same
        images is not repeated by ``run()``."""
        if not hasattr(self.backend, "preflight_images_async"):
            await asyncio.to_thread(self._fleet._preflight_images, report)
            return
        fleet = self._fleet
        images = fleet._preflight_image_list()
        if fleet._preflight_reused(images, report):
            return
        fleet.preflight_coverage = None
        fleet._preflight_for = None
        try:
            with self.observer.phase("preflight_images", backend=self._backend_label):
                coverage = await self.backend.preflight_images_async(
                    images, observer=self.observer, **fleet._preflight_knobs()
                )
        except PreflightError as e:
            # As SandboxFleet._preflight_images: record the refused pass.
            fleet._record_preflight(report, e.coverage)
            raise
        fleet._preflight_for = frozenset(images)
        fleet._record_preflight(report, coverage)

    async def setup(self, tasks: list[Any] | None = None) -> AsyncSandboxFleet:
        if tasks is not None:
            self._fleet.load_tasks(tasks)
        await self.preflight()
        if self.config.label_environments:
            logger.info(
                "Fleet labeling enabled (run_id=%s, owner=%s, atespace=%s)",
                self.run_id,
                self.owner,
                self.config.tenancy,
            )
        # The image pre-flight comes before the pools: a pool filled first
        # would boot on cold nodes.
        if self.config.preflight and self._fleet.tasks:
            await self._preflight_images(None)
        plan = await self.plan()
        self._fleet._warn_ttl_capacity_for_plan(self.config.max_concurrent, plan)
        await self._warm_many(
            [(e.image, e.egress_policy, e.template_id, e.rootfs_image, e.replicas)
             for e in plan.entries],
            wait=True,
        )
        return self

    async def _ensure_template_for_image_async(self, image: str) -> tuple[str, str | None]:
        cached = self._fleet._image_to_template.get(image)
        if cached is not None:
            return cached
        return await asyncio.to_thread(self._fleet._ensure_template_for_image, image)

    async def _warm_pool_for_template(
        self,
        template_id: str,
        replicas: int,
        wait: bool = True,
        rootfs_image: str | None = None,
        family: str = "-",
        egress_policy: EgressPolicy | None = None,
        source_snapshot: str | None = None,
    ) -> None:
        extra = {**_egress_kwargs(egress_policy), **_snapshot_kwargs(source_snapshot)}
        with self.observer.phase("warm_pool", backend=self._backend_label, family=family):
            if hasattr(self.backend, "warm_pool_async"):
                _require_source_snapshot_support(
                    self.backend, self.backend.warm_pool_async, source_snapshot
                )
                await self.backend.warm_pool_async(
                    template_id, replicas, wait=wait, run_id=self._fleet.run_id,
                    rootfs_image=rootfs_image, **extra,
                )
            else:
                _require_source_snapshot_support(
                    self.backend, self.backend.warm_pool, source_snapshot
                )
                await asyncio.to_thread(
                    self.backend.warm_pool,
                    template_id,
                    replicas,
                    wait=wait,
                    run_id=self._fleet.run_id,
                    rootfs_image=rootfs_image,
                    **extra,
                )

    async def warm_images(
        self, images: list[str], replicas: int | None = None, wait: bool = True,
        *, egress_policy: EgressPolicy | None = None,
    ) -> None:
        """Warm each image's pool of ``egress_policy``, sized as
        ``SandboxFleet.warm_images``.

        Up to ``warm_parallelism`` images warm at once; the first error is
        raised after every image was tried. ``wait=False`` backgrounds only
        each actor's ``suspend()`` on the Substrate backend: the call still
        blocks until every ``create()`` returns. Rejects ``SnapshotPoolKey``
        with ``ValidationError``; use ``set_pool_replicas`` instead (FL-86).
        """
        image_list = _reject_snapshot_pool_keys(images)
        egress_policy = self._fleet._effective_policy(egress_policy)
        key = _egress_policy_key(egress_policy)
        pools = [(img, key) for img in dict.fromkeys(image_list)]
        if replicas is not None:
            sized = {pool: replicas for pool in pools}
        else:
            sized = self._fleet._size_pools(self._fleet._pool_counts()[0], pools)
        if any(rep > 0 for rep in sized.values()):
            await self._ensure_server_features_async()
        self._fleet._set_warm_targets(sized)
        work = []
        for pool in pools:
            template_id, rootfs_image = await self._ensure_template_for_image_async(pool[0])
            work.append((pool[0], egress_policy, template_id, rootfs_image, sized[pool]))
        await self._warm_many(work, wait=wait)

    async def _warm_many(
        self, work: list[tuple[str, EgressPolicy | None, str, str | None, int]], wait: bool
    ) -> None:
        if any(w[4] > 0 for w in work):
            await self._ensure_server_features_async()
        self._fleet._set_warm_targets(
            {(img, _egress_policy_key(policy)): rep for img, policy, _, _, rep in work}
        )
        work = [w for w in work if w[4] > 0]
        if not work:
            return
        sem = asyncio.Semaphore(self.config.warm_parallelism)

        async def _warm_one(item: tuple[str, EgressPolicy | None, str, str | None, int]) -> None:
            img, policy, template_id, rootfs_image, rep = item
            async with sem:
                await self._warm_pool_for_template(
                    template_id, rep, wait=wait, rootfs_image=rootfs_image,
                    family=repo_family(img), egress_policy=policy,
                )

        results = await asyncio.gather(*(_warm_one(w) for w in work), return_exceptions=True)
        errors = [r for r in results if isinstance(r, BaseException)]
        for r in errors:
            if not isinstance(r, Exception):  # CancelledError, KeyboardInterrupt
                raise r
        if errors:
            if len(errors) > 1:
                logger.warning("%d of %d images failed to warm; raising the first",
                               len(errors), len(work))
            raise errors[0]

    async def warm_image(
        self, image: str, replicas: int | None = None, wait: bool = True,
        *, egress_policy: EgressPolicy | None = None,
    ) -> None:
        """Warm one image's pool of ``egress_policy`` (agent-sandbox-rl's
        ``warm_image``).

        ``wait=False`` backgrounds only each actor's ``suspend()`` on the
        Substrate backend: the call still blocks until every ``create()``
        returns.
        """
        await self.warm_images([image], replicas=replicas, wait=wait, egress_policy=egress_policy)

    async def set_pool_replicas(
        self, image: _PoolKey, replicas: int, wait: bool = True,
        *, egress_policy: EgressPolicy | None = None,
    ) -> None:
        """Size one image or snapshot warm pool of ``egress_policy`` to exactly
        ``replicas``, up or down; see ``SandboxFleet.set_pool_replicas``.
        ``wait=False`` backgrounds only each actor's ``suspend()`` on the
        Substrate backend, and the call still blocks until every ``create()``
        returns."""
        replicas = max(0, int(replicas))
        source_snapshot: str | None = (
            image.source_snapshot if isinstance(image, SnapshotPoolKey) else None
        )
        if source_snapshot is not None:
            resize_fn = (
                self.backend.resize_pool_async
                if hasattr(self.backend, "resize_pool_async")
                else self.backend.resize_pool
            )
            if replicas == 0:
                fallback_fn = (
                    self.backend.unwarm_pool_async
                    if hasattr(self.backend, "unwarm_pool_async")
                    else self.backend.unwarm_pool
                )
            else:
                fallback_fn = (
                    self.backend.warm_pool_async
                    if hasattr(self.backend, "warm_pool_async")
                    else self.backend.warm_pool
                )
            _require_snapshot_pool_resize_support(
                self.backend, resize_fn, fallback_fn, source_snapshot
            )
        if replicas > 0:
            await self._ensure_server_features_async()
        egress_policy = self._fleet._effective_policy(egress_policy)
        pool: tuple[_PoolKey, EgressPolicy | None] = (image, _egress_policy_key(egress_policy))
        prev_target = self._fleet._set_warm_target(pool, replicas)
        egress = _egress_kwargs(egress_policy)
        if source_snapshot is not None:
            template_id, rootfs_image = "", None
            family = "unknown"
        else:
            assert not isinstance(image, SnapshotPoolKey)
            template_id, rootfs_image = await self._ensure_template_for_image_async(image)
            family = repo_family(image)
        extra = {**egress, **_snapshot_kwargs(source_snapshot)}
        try:
            with self.observer.phase("warm_pool", backend=self._backend_label, family=family):
                if hasattr(self.backend, "resize_pool_async"):
                    _require_source_snapshot_support(
                        self.backend, self.backend.resize_pool_async, source_snapshot
                    )
                    await self.backend.resize_pool_async(
                        template_id, replicas, wait=wait, rootfs_image=rootfs_image, **extra
                    )
                else:
                    _require_source_snapshot_support(
                        self.backend, self.backend.resize_pool, source_snapshot
                    )
                    await asyncio.to_thread(
                        self.backend.resize_pool,
                        template_id,
                        replicas,
                        wait=wait,
                        rootfs_image=rootfs_image,
                        **extra,
                    )
        except NotImplementedError:
            try:
                if replicas == 0:
                    await self.unwarm_image(image, egress_policy=egress_policy)
                else:
                    warm_fn = (
                        self.backend.warm_pool_async
                        if hasattr(self.backend, "warm_pool_async")
                        else self.backend.warm_pool
                    )
                    _require_source_snapshot_support(self.backend, warm_fn, source_snapshot)
                    logger.warning(
                        "backend %s has no resize_pool: set_pool_replicas(%s, %d) can grow the "
                        "pool but cannot shrink it below its current size",
                        self._backend_label, image, replicas,
                    )
                    await self._warm_pool_for_template(
                        template_id, replicas, wait=wait, rootfs_image=rootfs_image, family=family,
                        egress_policy=egress_policy, source_snapshot=source_snapshot,
                    )
            except NotImplementedError:
                if source_snapshot is not None:
                    self._fleet._restore_warm_target(
                        pool, expected=replicas, previous=prev_target
                    )
                raise

    async def unwarm_image(
        self, image: _PoolKey, *, egress_policy: EgressPolicy | None = None
    ) -> None:
        """Drain the image or snapshot warm pool of ``egress_policy``; see ``SandboxFleet.unwarm_image``."""
        egress_policy = self._fleet._effective_policy(egress_policy)
        pool: tuple[_PoolKey, EgressPolicy | None] = (image, _egress_policy_key(egress_policy))
        egress = _egress_kwargs(egress_policy)
        if isinstance(image, SnapshotPoolKey):
            has_async = hasattr(self.backend, "unwarm_pool_async")
            unwarm_fn = (
                self.backend.unwarm_pool_async if has_async else self.backend.unwarm_pool
            )
            _require_source_snapshot_support(self.backend, unwarm_fn, image.source_snapshot)
            prev_target = self._fleet._set_warm_target(pool, 0)
            try:
                if has_async:
                    await unwarm_fn(
                        "", rootfs_image=None, source_snapshot=image.source_snapshot, **egress
                    )
                else:
                    await asyncio.to_thread(
                        unwarm_fn,
                        "",
                        rootfs_image=None,
                        source_snapshot=image.source_snapshot,
                        **egress,
                    )
            except NotImplementedError:
                self._fleet._restore_warm_target(pool, expected=0, previous=prev_target)
                raise
            return
        self._fleet._set_warm_targets({pool: 0})
        entry = self._fleet._image_to_template.get(image)
        if entry:
            template_id, rootfs_image = entry
            if hasattr(self.backend, "unwarm_pool_async"):
                await self.backend.unwarm_pool_async(
                    template_id, rootfs_image=rootfs_image, **egress
                )
            else:
                await asyncio.to_thread(
                    self.backend.unwarm_pool, template_id, rootfs_image=rootfs_image, **egress
                )

    def acquired_count(self, image: _PoolKey, *, egress_policy: EgressPolicy | None = None) -> int:
        """Sandboxes acquired for ``image`` and ``egress_policy``, warm or cold
        (see ``SandboxFleet.acquired_count``)."""
        return self._fleet.acquired_count(image, egress_policy=egress_policy)

    def pool_size(self, image: _PoolKey, *, egress_policy: EgressPolicy | None = None) -> int | None:
        """Idle warm replicas in the image or snapshot pool of ``egress_policy``
        (see ``SandboxFleet.pool_size``)."""
        return self._fleet.pool_size(image, egress_policy=egress_policy)

    async def wait_pools_ready(
        self, timeout_s: float, poll_s: float = 0.5
    ) -> dict[_PoolKey, PoolReadiness]:
        """Wait until each pool of each warmed image holds its target
        replicas, or ``timeout_s``; see ``SandboxFleet.wait_pools_ready``."""
        timeout_s, poll_s = _wait_args(timeout_s, poll_s)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, timeout_s)
        while True:
            readiness = self._fleet._pool_readiness()
            remaining = deadline - loop.time()
            if remaining <= 0 or all(r.met or r.ready is None for r in readiness.values()):
                return readiness
            await asyncio.sleep(min(poll_s, remaining))

    async def acquire(
        self,
        task: Task | str,
        timeout_s: float | None = None,
        *,
        source_snapshot: str | None = None,
    ) -> SandboxHandle:
        """Asynchronously acquire a single sandbox (see ``SandboxFleet.acquire``)."""
        _validate_source_snapshot(source_snapshot)
        task_obj: Task
        if isinstance(task, str):
            found = next((t for t in self.tasks if t.id == task), None)
            if found:
                task_obj = found
            else:
                task_obj = Task(id=task, image="default")
        else:
            task_obj = task

        with (
            self.observer.phase(
                "acquire", backend=self._backend_label, family=repo_family(task_obj)
            ),
            metrics.fault_phase_scope(FAULT_PHASE_BEFORE_EPISODE),
            metrics.track_fault_operation("acquire") as outer_acquire,
        ):
            try:
                return await self._acquire_task(
                    task_obj, timeout_s, **_snapshot_kwargs(source_snapshot)
                )
            except BaseException as exc:
                if outer_acquire:
                    try:
                        metrics.record_client_fault("acquire", exc, FAULT_PHASE_BEFORE_EPISODE)
                    except Exception:
                        logger.debug(
                            "Failed to record fault telemetry for acquire", exc_info=True
                        )
                raise

    def running_per_pool(self) -> dict[str, int]:
        """Snapshot of currently reserved/checked-out slot counts per placement pool.

        Lists only capped, non-zero pools keyed by canonical sorted selector
        (or ``"default"`` for an empty selector). Returns ``{}`` when
        ``max_running_per_pool`` is ``None`` or no capped pool has reservations.
        """
        return self._fleet.running_per_pool()

    async def _acquire_task(
        self,
        task_obj: Task,
        timeout_s: float | None,
        *,
        source_snapshot: str | None = None,
    ) -> SandboxHandle:
        to_s = timeout_s or self.config.acquire_timeout_s
        need_features = self.config.time_to_live_s is not None or self.config.label_environments
        feature_check_start = time.monotonic()
        await self._ensure_server_features_async(timeout_s=to_s)
        remaining_to_s = to_s
        if need_features:
            remaining_to_s = to_s - (time.monotonic() - feature_check_start)
            if remaining_to_s <= 0:
                msg = f"Timed out acquiring sandbox for task {task_obj.id} after {to_s:g}s"
                raise SandboxStartError(msg) from TimeoutError(msg)
        # ttfi starts when the caller asked for a sandbox: before the slot
        # wait, which ran already and left its length in the context.
        acquire_started_at = time.monotonic() - (current_slot_wait_s.get() or 0.0)
        egress = _egress_kwargs(self._fleet._effective_policy(task_obj.egress_policy))
        if source_snapshot is not None:
            acquire_fn = (
                self.backend.acquire_async
                if hasattr(self.backend, "acquire_async")
                else self.backend.acquire
            )
            _require_source_snapshot_support(self.backend, acquire_fn, source_snapshot)
            template_id = ""
            rootfs_image = None
        elif task_obj.template:
            template_id = task_obj.template
            rootfs_image = None
        else:
            template_id, rootfs_image = await self._ensure_template_for_image_async(task_obj.image)
        extra = {**egress, **_snapshot_kwargs(source_snapshot)}

        pool_lease: int | None = None
        pool_key: str | None = None
        pool_limit: int | None = None
        handle_selector: dict[str, str] | None = None
        waited_for_slot = False
        slot_wait_start = 0.0
        if self.config.max_running_per_pool is not None:
            resolved = self._fleet._resolve_worker_selector(rootfs_image)
            handle_selector = resolved if resolved is not None else {}
            pool_key, pool_limit = self._fleet._placement_for_selector(resolved)
            if pool_limit is not None:
                slot_wait_start = time.monotonic()
                pool_lease, waited_for_slot = await self._fleet._pool_limiter.acquire_async(
                    pool_key, pool_limit, remaining_to_s
                )

        try:
            if pool_lease is not None:
                remaining_to_s = remaining_to_s - (time.monotonic() - slot_wait_start)
                if remaining_to_s <= 0:
                    if waited_for_slot:
                        msg = (
                            f"Placement pool {pool_key!r} is at capacity ({pool_limit} reserved); "
                            f"timed out after {to_s:g}s waiting for a slot"
                        )
                        raise SandboxStartError(
                            msg, reason=START_FAILURE_NO_CAPACITY
                        ) from TimeoutError(msg)
                    msg = f"Timed out acquiring sandbox for task {task_obj.id} after {to_s:g}s"
                    raise SandboxStartError(msg) from TimeoutError(msg)
            if hasattr(self.backend, "acquire_async"):
                with task_context(
                    run_id=self._fleet.run_id,
                    instance=task_obj.id,
                    image=task_obj.image,
                ):
                    raw_inst = await self.backend.acquire_async(
                        template_id,
                        self._fleet.run_id,
                        timeout_s=remaining_to_s,
                        rootfs_image=rootfs_image,
                        **extra,
                    )
            else:
                with task_context(
                    run_id=self._fleet.run_id,
                    instance=task_obj.id,
                    image=task_obj.image,
                ):
                    dispatched = False
                    parent_cancelled = False

                    async def _dispatch_acquire() -> Any:
                        nonlocal dispatched
                        # Yield once before submitting to the threadpool so a
                        # same-tick parent cancellation aborts without calling
                        # backend.acquire (Python 3.10 compatible).
                        await asyncio.sleep(0)
                        if parent_cancelled:
                            raise asyncio.CancelledError
                        dispatched = True
                        return await asyncio.to_thread(
                            self.backend.acquire,
                            template_id,
                            self._fleet.run_id,
                            timeout_s=remaining_to_s,
                            rootfs_image=rootfs_image,
                            **extra,
                        )

                    acquire_task = asyncio.create_task(_dispatch_acquire())
                    try:
                        raw_inst = await asyncio.shield(acquire_task)
                    except BaseException:
                        parent_cancelled = True
                        if acquire_task.done() and (
                            acquire_task.cancelled() or acquire_task.exception() is not None
                        ):
                            self._fleet._pool_limiter.release(pool_lease)
                            pool_lease = None
                            raise
                        if not dispatched:
                            acquire_task.cancel()
                            self._fleet._pool_limiter.release(pool_lease)
                            pool_lease = None
                            raise
                        # Transfer pool_lease ownership so the slot stays held until
                        # the worker thread settles and any orphaned sandbox is released.
                        lease_to_release = pool_lease
                        pool_lease = None

                        async def _cleanup_in_flight_thread() -> None:
                            try:
                                try:
                                    orphan = await acquire_task
                                except BaseException:
                                    return
                                try:
                                    if hasattr(self.backend, "release_async"):
                                        await self.backend.release_async(
                                            orphan.instance_id, recycle=False
                                        )
                                    else:
                                        await asyncio.to_thread(
                                            self.backend.release,
                                            orphan.instance_id,
                                            recycle=False,
                                        )
                                except Exception:
                                    logger.warning(
                                        "Failed to release orphaned sandbox %s after cancelled acquire",
                                        orphan.instance_id,
                                        exc_info=True,
                                    )
                            finally:
                                self._fleet._pool_limiter.release(lease_to_release)

                        self._track_cleanup_task(
                            _cleanup_in_flight_thread(), lease_to_release=lease_to_release
                        )
                        raise
        except BaseException:
            self._fleet._pool_limiter.release(pool_lease)
            raise

        runtime = None
        handle = None
        try:
            register_env_meta(
                raw_inst.instance_id,
                instance=task_obj.id,
                image=task_obj.image,
                run_id=self._fleet.run_id,
            )
            if self._backend_label == "mock" and is_trace_mode():
                record_trace_event(
                    "create",
                    env=raw_inst.instance_id,
                    dur_ms=0.0,
                    ok=True,
                    run=self._fleet.run_id,
                    instance=task_obj.id,
                    image=task_obj.image,
                )
            self._fleet._count_acquire(task_obj, source_snapshot=source_snapshot)
            runtime, data_plane = self._fleet._build_runtime(raw_inst)
            if isinstance(runtime, SubstrateEnvClientRuntime):
                await runtime._probe_initial_async()
            claim_source = str(raw_inst.metadata.get("claim_source", "direct"))
            recyclable = (
                True
                if source_snapshot is None
                else bool(raw_inst.metadata.get("recyclable", claim_source == "warm_pool"))
            )
            handle = self._fleet._make_handle(
                raw_inst,
                task_obj,
                runtime,
                data_plane,
                claim_source=claim_source,
                pool_lease=pool_lease,
                acquire_started_at=acquire_started_at,
                recyclable=recyclable,
                worker_selector=handle_selector,
            )

            with self._fleet._pool_limiter._lock:
                self._fleet._pool_limiter.mark_active(pool_lease)
                self._fleet._active_handles[id(handle)] = handle
        except BaseException:
            if handle is not None:
                with self._fleet._pool_limiter._lock:
                    if self._fleet._active_handles.get(id(handle)) is handle:
                        self._fleet._active_handles.pop(id(handle), None)
            lease_to_release = pool_lease
            pool_lease = None

            async def _cleanup_setup_error() -> None:
                try:
                    if runtime is not None:
                        try:
                            if hasattr(runtime, "close_async"):
                                await runtime.close_async()
                            else:
                                runtime.close()
                        except Exception:
                            logger.warning(
                                "Failed to close runtime for %s after acquire setup error",
                                raw_inst.instance_id,
                                exc_info=True,
                            )
                    try:
                        if hasattr(self.backend, "release_async"):
                            await self.backend.release_async(raw_inst.instance_id, recycle=False)
                        else:
                            await asyncio.to_thread(
                                self.backend.release, raw_inst.instance_id, recycle=False
                            )
                    except Exception:
                        logger.warning(
                            "Failed to release sandbox %s after runtime setup error",
                            raw_inst.instance_id,
                            exc_info=True,
                        )
                finally:
                    self._fleet._pool_limiter.release(lease_to_release)

            cleanup_task = self._track_cleanup_task(
                _cleanup_setup_error(), lease_to_release=lease_to_release
            )
            await asyncio.shield(cleanup_task)
            raise
        return handle

    async def acquire_batch(
        self,
        tasks: Iterable[Task | str],
        timeout_s: float | None = None,
        *,
        source_snapshot: str | None = None,
    ) -> list[SandboxHandle]:
        """Asynchronously acquire a batch of sandboxes in parallel.

        All-or-nothing (regardless of whether ``max_running_per_pool`` is set):
        if any acquisition fails or is cancelled, the sandboxes that were
        acquired are released in a tracked shielded cleanup task (if the caller
        is cancelled mid-rollback, ``CancelledError`` propagates while cleanup
        finishes in the background and is drained by ``teardown()`` /
        ``close_async()``). A batch larger than a pool's ``max_running_per_pool``
        cap will time out waiting for a slot and roll back.
        """
        _validate_source_snapshot(source_snapshot)
        task_list = list(tasks)
        snap_kw = _snapshot_kwargs(source_snapshot)
        coro_tasks = [
            asyncio.create_task(self.acquire(t, timeout_s=timeout_s, **snap_kw))
            for t in task_list
        ]

        async def _rollback_batch(
            pending_tasks: list[asyncio.Task[SandboxHandle]],
            already_acquired: list[SandboxHandle] | None = None,
        ) -> None:
            for ct in pending_tasks:
                if not ct.done():
                    ct.cancel()
            settled = (
                await asyncio.gather(*pending_tasks, return_exceptions=True)
                if pending_tasks
                else []
            )
            handles = list(already_acquired or ())
            handles.extend(r for r in settled if isinstance(r, SandboxHandle))
            if handles:
                released = await asyncio.gather(
                    *(self.release(h) for h in handles), return_exceptions=True
                )
                for h, rel in zip(handles, released):
                    if isinstance(rel, BaseException):
                        logger.warning(
                            "Failed to release sandbox %s after batch acquire error",
                            h.sandbox_id,
                            exc_info=rel,
                        )

        try:
            results = await asyncio.shield(asyncio.gather(*coro_tasks, return_exceptions=True))
        except BaseException:
            cleanup = self._track_cleanup_task(_rollback_batch(coro_tasks))
            await asyncio.shield(cleanup)
            raise
        errors = [r for r in results if isinstance(r, BaseException)]
        if not errors:
            return list(results)  # type: ignore[arg-type]
        acquired = [r for r in results if isinstance(r, SandboxHandle)]
        # Shield rollback so caller cancellation during release_async cannot leak handles/slots.
        cleanup = self._track_cleanup_task(_rollback_batch([], acquired))
        await asyncio.shield(cleanup)
        raise errors[0]

    async def _release_raw_instance(self, instance_id: str, why: str) -> None:
        try:
            if hasattr(self.backend, "release_async"):
                await self.backend.release_async(instance_id, recycle=False)
            else:
                await asyncio.to_thread(self.backend.release, instance_id, recycle=False)
        except Exception:
            logger.warning("Failed to release sandbox %s %s", instance_id, why, exc_info=True)

    async def fork(
        self,
        source: SandboxHandle | str,
        count: int = 0,
        *,
        ids: Sequence[str] | None = None,
        id_prefix: str | None = None,
        snapshot_id: str | None = None,
        snapshot_time_to_live: float | timedelta | None = None,
        worker_selector: Mapping[str, str] | None = None,
    ) -> list[SandboxHandle]:
        """Asynchronously fork a live ``SandboxHandle`` or snapshot name (FL-82, FL-87)."""
        result = await self.fork_with_snapshot(
            source,
            count,
            ids=ids,
            id_prefix=id_prefix,
            snapshot_id=snapshot_id,
            snapshot_time_to_live=snapshot_time_to_live,
            worker_selector=worker_selector,
        )
        return result.handles

    async def fork_with_snapshot(
        self,
        source: SandboxHandle | str,
        count: int = 0,
        *,
        ids: Sequence[str] | None = None,
        id_prefix: str | None = None,
        snapshot_id: str | None = None,
        snapshot_time_to_live: float | timedelta | None = None,
        worker_selector: Mapping[str, str] | None = None,
    ) -> FleetForkResult:
        """Asynchronously fork and return ``FleetForkResult`` (FL-82, FL-87).

        See :meth:`SandboxFleet.fork_with_snapshot` for ownership, label, and
        time-to-live semantics.
        """
        (
            source_env_id,
            source_snapshot,
            id_list,
            selector_copy,
            expected_count,
            valid_count,
            family,
        ) = _validate_fork_args(
            source,
            count,
            ids,
            worker_selector,
            id_prefix=id_prefix,
            snapshot_id=snapshot_id,
        )
        fork_async = getattr(self.backend, "fork_async", None)
        fork_sync = getattr(self.backend, "fork", None)
        if fork_async is None and fork_sync is None:
            raise NotImplementedError(f"{type(self.backend).__name__} does not support fork")

        with self.observer.phase("fork", backend=self._backend_label, family=family):
            to_s = self.config.acquire_timeout_s
            remaining_to_s = to_s
            if self.config.time_to_live_s is not None:
                # Configure TTL on a caller-passed driver before fork owns a copy
                # so a later or concurrent acquire can still enable TTL.
                feature_check_start = time.monotonic()
                await self._ensure_server_features_async(timeout_s=to_s)
                remaining_to_s = to_s - (time.monotonic() - feature_check_start)
                if remaining_to_s <= 0:
                    msg = f"Timed out forking sandbox after {to_s:g}s"
                    raise SandboxStartError(msg) from TimeoutError(msg)
            fork_started_at = time.monotonic()
            pool_leases: list[int] = []
            pool_limit: int | None = None
            fork_selector: dict[str, str] | None = None
            raw_list: list[Any] = []
            built_runtimes: list[tuple[str, Any]] = []
            handles: list[SandboxHandle] = []
            fork_kwargs: dict[str, Any] = {
                "source_environment_id": source_env_id,
                "source_snapshot": source_snapshot,
                "ids": id_list,
                "id_prefix": id_prefix,
                "snapshot_id": snapshot_id,
                "snapshot_time_to_live": snapshot_time_to_live,
                "worker_selector": selector_copy,
            }
            if self.config.max_running_per_pool is not None:
                fork_selector = self._fleet._fork_worker_selector(source, selector_copy)
                pool_key, pool_limit = self._fleet._placement_for_selector(fork_selector or None)
                if pool_limit is not None and valid_count:
                    pool_leases, _ = await self._fleet._pool_limiter.acquire_many_async(
                        pool_key, pool_limit, expected_count, remaining_to_s
                    )
            try:
                if fork_async is not None:
                    raw_insts, source_tag = await fork_async(
                        self._fleet.run_id, count, **fork_kwargs
                    )
                else:
                    assert fork_sync is not None
                    dispatched = False
                    parent_cancelled = False

                    async def _dispatch_fork() -> Any:
                        nonlocal dispatched
                        # Yield once before submitting to the threadpool so a
                        # same-tick cancellation aborts without calling backend.fork.
                        await asyncio.sleep(0)
                        if parent_cancelled:
                            raise asyncio.CancelledError
                        dispatched = True
                        return await asyncio.to_thread(
                            fork_sync, self._fleet.run_id, count, **fork_kwargs
                        )

                    fork_task = asyncio.create_task(_dispatch_fork())
                    try:
                        raw_insts, source_tag = await asyncio.shield(fork_task)
                    except BaseException:
                        parent_cancelled = True
                        if fork_task.done() and (
                            fork_task.cancelled() or fork_task.exception() is not None
                        ):
                            for lid in pool_leases:
                                self._fleet._pool_limiter.release(lid)
                            pool_leases = []
                            raise
                        if not dispatched:
                            fork_task.cancel()
                            for lid in pool_leases:
                                self._fleet._pool_limiter.release(lid)
                            pool_leases = []
                            raise
                        leases_to_release = tuple(pool_leases)
                        pool_leases = []

                        async def _cleanup_in_flight_fork() -> None:
                            orphan_list: list[Any] = []
                            try:
                                try:
                                    orphans, orphan_tag = await fork_task
                                except BaseException:
                                    return
                                try:
                                    for inst in orphans:
                                        orphan_list.append(inst)
                                    if snapshot_id:
                                        self._fleet._record_snapshot(orphan_tag, shared=True)
                                        if snapshot_id != orphan_tag:
                                            self._fleet._record_snapshot(snapshot_id, shared=True)
                                finally:
                                    if orphan_list:
                                        await asyncio.gather(
                                            *(
                                                self._release_raw_instance(
                                                    inst.instance_id, "after cancelled fork"
                                                )
                                                for inst in orphan_list
                                                if getattr(inst, "instance_id", None) is not None
                                            ),
                                            return_exceptions=True,
                                        )
                            finally:
                                for lid in leases_to_release:
                                    self._fleet._pool_limiter.release(lid)

                        self._track_cleanup_task(
                            _cleanup_in_flight_fork(), leases_to_release=leases_to_release
                        )
                        raise
            except BaseException:
                for lid in pool_leases:
                    self._fleet._pool_limiter.release(lid)
                raise

            try:
                for raw_inst in raw_insts:
                    raw_list.append(raw_inst)
                if snapshot_id:
                    self._fleet._record_snapshot(source_tag, shared=True)
                    if snapshot_id != source_tag:
                        self._fleet._record_snapshot(snapshot_id, shared=True)
                if pool_limit is not None:
                    if len(raw_list) > len(pool_leases):
                        raise SandboxProtocolError(
                            f"fork returned {len(raw_list)} sandboxes with "
                            f"{len(pool_leases)} reserved pool slots"
                        )
                    if len(raw_list) < len(pool_leases):
                        for lid in pool_leases[len(raw_list) :]:
                            self._fleet._pool_limiter.release(lid)
                        pool_leases = pool_leases[: len(raw_list)]
                to_probe: list[SubstrateEnvClientRuntime] = []
                for idx, raw_inst in enumerate(raw_list):
                    copy_task = (
                        source.task
                        if isinstance(source, SandboxHandle)
                        else Task(id=raw_inst.instance_id, image="")
                    )
                    register_env_meta(
                        raw_inst.instance_id,
                        instance=copy_task.id,
                        image=copy_task.image,
                        run_id=self._fleet.run_id,
                    )
                    if self._backend_label == "mock" and is_trace_mode():
                        record_trace_event(
                            "create",
                            env=raw_inst.instance_id,
                            dur_ms=0.0,
                            ok=True,
                            run=self._fleet.run_id,
                            instance=copy_task.id,
                            image=copy_task.image,
                        )
                    runtime, data_plane = self._fleet._build_runtime(raw_inst)
                    built_runtimes.append((raw_inst.instance_id, runtime))
                    if isinstance(runtime, SubstrateEnvClientRuntime):
                        to_probe.append(runtime)
                    claim_source = str(raw_inst.metadata.get("claim_source", "direct"))
                    lease = pool_leases[idx] if pool_leases else None
                    handles.append(
                        self._fleet._make_handle(
                            raw_inst,
                            copy_task,
                            runtime,
                            data_plane,
                            claim_source=claim_source,
                            pool_lease=lease,
                            acquire_started_at=fork_started_at,
                            recyclable=False,
                            worker_selector=(
                                dict(fork_selector) if fork_selector is not None else None
                            ),
                        )
                    )
                if to_probe:
                    sem = asyncio.Semaphore(_SNAPSHOT_OP_CONCURRENCY)

                    async def _probe_one(rt: SubstrateEnvClientRuntime) -> None:
                        async with sem:
                            await rt._probe_initial_async()

                    probe_tasks = [asyncio.create_task(_probe_one(rt)) for rt in to_probe]
                    try:
                        await asyncio.gather(*probe_tasks)
                    except BaseException:
                        for pt in probe_tasks:
                            if not pt.done():
                                pt.cancel()
                        await asyncio.gather(*probe_tasks, return_exceptions=True)
                        raise
                with self._fleet._pool_limiter._lock:
                    for idx, h in enumerate(handles):
                        if pool_leases:
                            self._fleet._pool_limiter.mark_active(pool_leases[idx])
                        self._fleet._active_handles[id(h)] = h
            except BaseException:
                if handles:
                    with self._fleet._pool_limiter._lock:
                        for h in handles:
                            if self._fleet._active_handles.get(id(h)) is h:
                                self._fleet._active_handles.pop(id(h), None)
                leases_to_release = tuple(pool_leases)
                pool_leases = []

                async def _cleanup_fork_setup_error() -> None:
                    try:
                        for inst_id, rt in built_runtimes:
                            try:
                                if hasattr(rt, "close_async"):
                                    await rt.close_async()
                                else:
                                    rt.close()
                            except Exception:
                                logger.warning(
                                    "Failed to close runtime for %s after fork setup error",
                                    inst_id,
                                    exc_info=True,
                                )
                        await asyncio.gather(
                            *(
                                self._release_raw_instance(
                                    inst.instance_id, "after fork setup error"
                                )
                                for inst in raw_list
                                if getattr(inst, "instance_id", None) is not None
                            ),
                            return_exceptions=True,
                        )
                    finally:
                        for lid in leases_to_release:
                            self._fleet._pool_limiter.release(lid)

                cleanup_task = self._track_cleanup_task(
                    _cleanup_fork_setup_error(), leases_to_release=leases_to_release
                )
                await asyncio.shield(cleanup_task)
                raise
            return FleetForkResult(handles=handles, source_tag=source_tag)

    async def list_snapshots(
        self,
        *,
        label_selector: Mapping[str, str] | None = None,
        include_internal: bool = False,
        page_size: int = 0,
        page_token: str = "",
    ) -> SnapshotPage:
        """Asynchronously return one page of snapshots (FL-83, FL-87)."""
        list_async = getattr(self.backend, "list_snapshots_async", None)
        if list_async is not None:
            return await list_async(
                label_selector=label_selector,
                include_internal=include_internal,
                page_size=page_size,
                page_token=page_token,
            )
        list_sync = getattr(self.backend, "list_snapshots", None)
        if list_sync is None:
            raise NotImplementedError(f"{type(self.backend).__name__} does not support snapshots")
        return await asyncio.to_thread(
            list_sync,
            label_selector=label_selector,
            include_internal=include_internal,
            page_size=page_size,
            page_token=page_token,
        )

    async def _delete_snapshot_backend(self, name: str, *, force: bool) -> None:
        delete_async = getattr(self.backend, "delete_snapshot_async", None)
        if delete_async is not None:
            await delete_async(name, force=force)
            return
        delete_sync = getattr(self.backend, "delete_snapshot", None)
        if delete_sync is None:
            raise NotImplementedError(f"{type(self.backend).__name__} does not support snapshots")
        await asyncio.to_thread(delete_sync, name, force=force)

    async def delete_snapshot(self, name: str, *, force: bool = False) -> None:
        """Asynchronously delete snapshot ``name`` (FL-83, FL-87)."""
        if (
            getattr(self.backend, "delete_snapshot_async", None) is None
            and getattr(self.backend, "delete_snapshot", None) is None
        ):
            raise NotImplementedError(f"{type(self.backend).__name__} does not support snapshots")
        expected_gen = self._fleet._snapshot_gen(name)
        try:
            await self._delete_snapshot_backend(name, force=force)
        except NotFoundError:
            self._fleet._forget_snapshot(name, expected_gen=expected_gen)
            raise
        self._fleet._forget_snapshot(name, expected_gen=expected_gen)

    async def _call_setup_hook(
        self, hook: Callable[..., Any], task: Task, handle: SandboxHandle
    ) -> None:
        if inspect.iscoroutinefunction(hook) or inspect.iscoroutinefunction(
            getattr(hook, "__call__", None)
        ):
            await hook(task, handle)
            return
        loop = asyncio.get_running_loop()
        bridge = _CallerLoopRunner(loop, threading.current_thread())
        rt = handle.runtime
        prev_owned_runner: LoopRunner | None = None
        if isinstance(rt, SubstrateEnvClientRuntime):
            with rt._lock:
                if rt._owns_loop_runner and rt._loop_runner is not None:
                    prev_owned_runner = rt._loop_runner
                rt._loop_runner = bridge
                rt._owns_loop_runner = False
        handle._sync_loop_runner = bridge
        lock = threading.Lock()
        state: dict[str, Any] = {"cancelled": False, "result": None}

        def _invoke() -> Any:
            res = hook(task, handle)
            with lock:
                if state["cancelled"]:
                    if inspect.isawaitable(res):
                        _close_awaitable(res)
                    return None
                state["result"] = res
            return res

        try:
            if prev_owned_runner is not None:
                await asyncio.to_thread(prev_owned_runner.stop)
            try:
                result = await asyncio.to_thread(_invoke)
            except BaseException:
                with lock:
                    state["cancelled"] = True
                    res = state["result"]
                    state["result"] = None
                if inspect.isawaitable(res):
                    _close_awaitable(res)
                raise
            if inspect.isawaitable(result):
                await result
        finally:
            # Keep the closed bridge attached to the ephemeral setup handle so
            # an exiting worker thread cannot fall back to a different loop.
            tasks = bridge.close()
            if tasks:
                for t in tasks:
                    if not t.done():
                        self._register_cleanup_task(t)
                await asyncio.shield(asyncio.gather(*tasks, return_exceptions=True))

    async def ensure_task_snapshot(
        self,
        task: Task,
        *,
        name: str | None = None,
        labels: Mapping[str, str] | None = None,
        time_to_live: float | timedelta | None = None,
    ) -> SnapshotInfo:
        """Asynchronously run ``FleetConfig.task_setup_snapshot`` once per task key (FL-87, FL-110).

        Awaits an async hook, or runs a synchronous hook in a worker thread
        with the setup handle's sync calls bridged onto the caller's event loop.
        Cancelling one waiter leaves sibling waiters running; cancelling the
        last waiter cancels setup and releases the setup handle in a tracked
        shielded cleanup task. See :meth:`SandboxFleet.ensure_task_snapshot`
        for key, default name, TTL, and caching rules.
        """
        hook, key, caller_labels, effective_ttl = self._fleet._prepare_ensure_task_snapshot(
            task, name, labels, time_to_live
        )
        loop = asyncio.get_running_loop()

        async def _run_setup() -> SnapshotInfo:
            snap_name = name if name is not None else _default_task_snapshot_name(task)
            handle = await self.acquire(task)
            body_failed = False
            stored: SnapshotInfo | None = None
            created_gen: int | None = None
            try:
                await self._call_setup_hook(hook, task, handle)
                info = await handle.snapshot_async(
                    snap_name,
                    time_to_live=effective_ttl,
                    labels=caller_labels,
                    shared=False,
                )
                created_gen = self._fleet._snapshot_gen(info.id)
                stored = _copy_snapshot_info(info)
            except BaseException:
                body_failed = True
                raise
            finally:
                async def _release_setup() -> None:
                    await self.release(handle)
                    while True:
                        with handle._release_lock:
                            if handle._released:
                                return
                            releasing = handle._releasing
                        if releasing:
                            await asyncio.sleep(0.001)
                            continue
                        if await self._release_one(handle, recycle=False):
                            return

                cleanup = self._track_cleanup_task(_release_setup())
                try:
                    await asyncio.shield(cleanup)
                except Exception:
                    if body_failed:
                        logger.warning(
                            "Failed to release setup sandbox %s for task %s",
                            handle.sandbox_id,
                            task.id,
                            exc_info=True,
                        )
                    else:
                        raise
            assert stored is not None
            with self._fleet._snapshot_lock:
                if (
                    created_gen is not None
                    and isinstance(stored.id, str)
                    and self._fleet._owned_snapshots.get(stored.id) == created_gen
                ):
                    self._fleet._task_snapshot_cache[key] = stored
            return stored

        with self._fleet._snapshot_lock:
            cached = self._fleet._task_snapshot_cache.get(key)
            if cached is not None:
                return _copy_snapshot_info(cached)
            by_key = self._task_snapshot_inflight.setdefault(loop, {})
            inflight = by_key.get(key)
            if inflight is None or inflight.task.done():
                setup_task = asyncio.create_task(_run_setup())
                inflight = _AsyncInFlightTaskSnapshot(task=setup_task, waiters=1)
                by_key[key] = inflight

                def _on_done(
                    t: asyncio.Task[SnapshotInfo],
                    entry: _AsyncInFlightTaskSnapshot = inflight,
                ) -> None:
                    with self._fleet._snapshot_lock:
                        if by_key.get(key) is entry:
                            by_key.pop(key, None)
                    if not t.cancelled():
                        t.exception()

                setup_task.add_done_callback(_on_done)
            else:
                inflight.waiters += 1

        try:
            info = await asyncio.shield(inflight.task)
        except BaseException:
            cancel_task = False
            with self._fleet._snapshot_lock:
                inflight.waiters -= 1
                if inflight.task.done():
                    if by_key.get(key) is inflight:
                        by_key.pop(key, None)
                elif inflight.waiters == 0:
                    if by_key.get(key) is inflight:
                        by_key.pop(key, None)
                    cancel_task = True
            if cancel_task:
                self._register_cleanup_task(inflight.task)
                inflight.task.cancel()
                try:
                    await asyncio.shield(inflight.task)
                except (Exception, asyncio.CancelledError):
                    pass
            raise
        else:
            with self._fleet._snapshot_lock:
                inflight.waiters -= 1
        return _copy_snapshot_info(info)

    async def _delete_owned_snapshots_async(self) -> dict[str, str]:
        """Delete tracked run-owned snapshots with ``force=False`` (FL-84, FL-87)."""
        with self._fleet._snapshot_lock:
            targets = list(self._fleet._owned_snapshots.items())
        if not targets:
            return {}
        sem = asyncio.Semaphore(_SNAPSHOT_OP_CONCURRENCY)
        errors: dict[str, str] = {}

        async def _delete_one(snap_id: str, gen: int) -> None:
            async with sem:
                if self._fleet._snapshot_gen(snap_id) != gen:
                    return
                with metrics.suppress_client_faults():
                    try:
                        await self._delete_snapshot_backend(snap_id, force=False)
                    except NotFoundError:
                        self._fleet._forget_snapshot(snap_id, expected_gen=gen)
                    except Exception as e:
                        msg = f"{type(e).__name__}: {e}"
                        errors[snap_id] = msg
                        logger.warning(
                            "Failed to delete run-owned snapshot %s during teardown: %s",
                            snap_id,
                            msg,
                        )
                    else:
                        self._fleet._forget_snapshot(snap_id, expected_gen=gen)

        tasks = [asyncio.create_task(_delete_one(sid, gen)) for sid, gen in targets]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        return {sid: errors[sid] for sid, _gen in targets if sid in errors}

    async def release(self, handle: SandboxHandle) -> None:
        await self._release_one(handle, recycle=False)

    async def _release_one(self, h: SandboxHandle, recycle: bool) -> bool:
        """Release or recycle one handle; returns whether this call did it.

        A handle that is released already, or being released, records no
        phase and no trace event.
        """
        if h._release_started():
            return False
        # Delete instead of pooling after a policy change (FL-28) or sandbox-loss error (FL-58).
        recycle = recycle and h._can_recycle
        phase, event = ("recycle", "suspend") if recycle else ("release", "delete")
        with self.observer.phase(phase, backend=self._backend_label, family=repo_family(h.task)):
            if not await h._release_async(recycle=recycle):
                return False
            if self._backend_label == "mock" and is_trace_mode():
                record_trace_event(
                    event,
                    env=h.sandbox_id,
                    dur_ms=0.0,
                    ok=True,
                    run=self._fleet.run_id,
                    instance=h.task.id if h.task else None,
                    image=h.task.image if h.task else None,
                )
        return True

    async def teardown(self, verify: bool = False) -> TeardownReport | None:
        """Tear down as SandboxFleet.teardown, with the same ``verify``."""
        await self._drain_cleanup_tasks()
        with self._fleet._pool_limiter._lock:
            pre_reap_handles = dict(self._fleet._active_handles)
            pre_reap_leases = self._fleet._pool_limiter.snapshot_active_leases()
        snapshot_failures: dict[str, str] = {}
        reaped = False
        try:
            with self.observer.phase("teardown", backend=self._backend_label):
                if hasattr(self.backend, "reap_async"):
                    await self.backend.reap_async(self._fleet.run_id)
                else:
                    await asyncio.to_thread(self.backend.reap, self._fleet.run_id)
                reaped = True
                # Remove only handles and leases present before reap started,
                # holding strong references across reap to prevent id(h) reuse.
                with self._fleet._pool_limiter._lock:
                    for hid, h in pre_reap_handles.items():
                        if self._fleet._active_handles.get(hid) is h:
                            self._fleet._active_handles.pop(hid, None)
                    self._fleet._pool_limiter.release_active(pre_reap_leases)
                snapshot_failures = await self._delete_owned_snapshots_async()
        except Exception as e:
            if not reaped and verify:
                try:
                    e.teardown_report = await self._verify_teardown()  # type: ignore[attr-defined]
                except Exception as verify_error:
                    e.teardown_report_error = verify_error  # type: ignore[attr-defined]
            raise
        finally:
            self.observer.warm_reset()
            # The next setup() or run() warms again.
            self._fleet._preflight_for = None
            self._fleet._warm_targets = {}
        if verify:
            report = await self._verify_teardown()
            if snapshot_failures:
                return dataclasses.replace(report, snapshot_delete_failures=snapshot_failures)
            return report
        return None

    async def _verify_teardown(self) -> TeardownReport:
        if hasattr(self.backend, "verify_teardown_async"):
            return await self.backend.verify_teardown_async(self._fleet.run_id)
        return await asyncio.to_thread(self.backend.verify_teardown, self._fleet.run_id)

    # --- Async Context Manager ---
    async def __aenter__(self) -> AsyncSandboxFleet:
        await self.setup()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        # Like SandboxFleet.__exit__: a teardown or close error is raised only
        # when the body succeeded, so it never replaces the body's exception
        # (for example the InfrastructureError of a reap that cannot delete).
        try:
            try:
                await self.teardown()
            finally:
                await self.close_async()
        except Exception:
            if exc_type is None:
                raise
            logger.warning("Fleet teardown failed after an error in the body", exc_info=True)

    # --- Parallel Processing ---
    async def _call_process_fn(
        self, process_fn: Callable[..., Any], task: Task, handle: SandboxHandle
    ) -> Any:
        if inspect.iscoroutinefunction(process_fn) or inspect.iscoroutinefunction(
            getattr(process_fn, "__call__", None)
        ):
            return await process_fn(task, handle)
        result = await asyncio.to_thread(process_fn, task, handle)
        if inspect.isawaitable(result):
            return await result
        return result

    async def run(
        self,
        process_fn: Callable[[Task, SandboxHandle], Any],
        concurrency: int | None = None,
    ) -> list[Any]:
        """Execute tasks asynchronously with bounded concurrency.

        The run's RunReport is available as ``fleet.report`` afterwards;
        ``fleet.report.summary()`` gives the table (logged only at DEBUG). It
        holds the phases that run inside ``run()`` (``acquire``, ``process``,
        ``release``, ``ensure_template`` on first use of an image, and with
        ``FleetConfig(preflight=True)`` the image pre-flight's
        ``preflight_images``, ``preflight_golden`` and ``preflight_probe``
        when ``setup()`` did not run it first).
        ``setup()`` and ``teardown()`` (``async with fleet:``) run outside
        it: their phases go to the Prometheus series and spans, not to the
        report.
        """
        # One snapshot for the whole run: tasks added meanwhile are not run.
        tasks = self.tasks
        c = concurrency or min(self.config.max_concurrent, len(tasks) or 1)
        sem = asyncio.Semaphore(max(1, c))
        results: list[Any] = [None] * len(tasks)
        obs = self.observer
        backend = self._backend_label

        async def _release(handle: SandboxHandle) -> None:
            # release_async keeps the delete RPC off the event loop thread, so
            # one release does not stall (and inflate) the other tasks' phases.
            with obs.phase("release", backend=backend, family=repo_family(handle.task)):
                await handle.release_async()
                if backend == "mock" and is_trace_mode():
                    record_trace_event(
                        "delete",
                        env=handle.sandbox_id,
                        dur_ms=0.0,
                        ok=True,
                        run=self._fleet.run_id,
                        instance=handle.task.id if handle.task else None,
                        image=handle.task.image if handle.task else None,
                    )

        async def _worker(idx: int, task: Task) -> None:
            wait_start = time.monotonic()
            async with sem:
                family = repo_family(task)
                start = time.monotonic()
                slot_token = current_slot_wait_s.set(max(0.0, start - wait_start))
                status = "ok"
                task_exc: BaseException | None = None
                task_phase: str | None = None
                try:
                    with task_context(
                        run_id=self._fleet.run_id,
                        instance=task.id,
                        image=task.image,
                    ):
                        try:
                            handle = await self.acquire(task)
                        except BaseException as e:
                            status = status_of(e)
                            task_exc = e
                            task_phase = FAULT_PHASE_BEFORE_EPISODE
                            raise
                        try:
                            try:
                                with obs.phase("process", backend=backend, family=family):
                                    res = await self._call_process_fn(process_fn, task, handle)
                                results[idx] = res
                            except Exception as e:
                                status = status_of(e)
                                task_exc = e
                                task_phase = FAULT_PHASE_DURING_EPISODE
                                logger.error("Async execution failed for task %s: %s", task.id, e)
                                results[idx] = e
                            except BaseException as e:
                                status = status_of(e)
                                task_exc = e
                                task_phase = FAULT_PHASE_DURING_EPISODE
                                raise
                        finally:
                            try:
                                await _release(handle)
                            except Exception as rel_err:
                                obs.release_failed(backend)
                                logger.warning(
                                    "Failed to release sandbox %s for task %s: %s",
                                    handle.sandbox_id,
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

        strategy = self.config.strategy
        with obs.run(strategy, backend=backend) as report:
            self._fleet.report = report
            report.environment = self._fleet.describe_environment(concurrency=max(1, c))
            try:
                if tasks:
                    await self._ensure_server_features_async()
                if self.config.preflight:
                    await self._preflight_images(report)
                if tasks:
                    with self._fleet._lock:
                        warm = sum(self._fleet._warm_targets.values())
                    self._fleet._warn_ttl_capacity(max(max(1, c), warm))
                await asyncio.gather(*(_worker(i, t) for i, t in enumerate(tasks)))
            finally:
                # As in SandboxFleet.run(): the pass is spent when the run ends.
                if self.config.preflight:
                    self._fleet._preflight_spent()
        logger.debug("\n%s", report.summary())
        return results

    async def recycle(self, handle: SandboxHandle | Sequence[SandboxHandle]) -> None:
        """Return sandbox instance(s) to the warm pool."""
        for h in handle if isinstance(handle, (list, tuple)) else (handle,):
            await self._release_one(h, recycle=True)

    async def release_all(self) -> int:
        """Release each handed-out handle that is not yet released or recycled.

        Returns how many this call released. Every handle is tried; the first
        release error is raised after the others ran. A handle stays in the
        fleet until its release succeeds, so a later call retries the ones
        that failed or that a cancellation stopped.
        """
        with self._fleet._pool_limiter._lock:
            handles = list(self._fleet._active_handles.values())
        results = await asyncio.gather(
            *(self._release_one(h, recycle=False) for h in handles), return_exceptions=True
        )
        errors = [r for r in results if isinstance(r, BaseException)]
        if errors:
            raise errors[0]
        return sum(1 for r in results if r is True)
