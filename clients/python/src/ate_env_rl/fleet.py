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

import asyncio
import atexit
import collections
import concurrent.futures
import contextvars
import dataclasses
import hashlib
import inspect
import logging
import os
import secrets
import signal
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import grpc

from ._pool_limiter import PoolRunningLimiter, format_placement_pool, resolve_pool_limit
from ._preflight_checks import (
    DEFAULT_UNPACK_FACTOR,
    build_disk_checks,
    build_pull_targets,
    capture_preflight_domains,
    filter_derived_images,
    validate_preflight_report_options,
)
from .backend.base import BackendDriver, _accepts_kwarg, _validate_source_snapshot
from .backend.mock import MockBackendDriver
from .backend.substrate import SubstrateBackendDriver
from .client import _snapshot_ttl_timedelta
from .config import (
    _DNS1123_LABEL,
    ALLOWED_BACKENDS,
    FLEET_OWNER_LABEL,
    FLEET_RUN_ID_LABEL,
    MAX_TIME_TO_LIVE_S,
    FleetConfig,
    TracerConfig,
    ValidationError,
    _validate_server_labels,
    validate_custom_fleet_labels,
)
from .errors import (
    START_FAILURE_NO_CAPACITY,
    NotFoundError,
    PreflightError,
    RpcError,
    SandboxProtocolError,
    SandboxStartError,
)
from .faults import FAULT_PHASE_BEFORE_EPISODE
from .handle import SandboxHandle
from .observability import Observer, RunReport, repo_family
from .preflight import PreflightCoverage
from .runtime.base import RuntimeGuestHook
from .runtime.substrate_env_client import SubstrateEnvClientRuntime
from .sizing import plan_replicas
from .sources import FieldSpec, TaskSource, to_tasks
from .strategies import STRATEGIES
from .telemetry import metrics
from .telemetry.trace_recorder import (
    current_slot_wait_s,
    is_trace_mode,
    record_trace_event,
    register_env_meta,
    should_auto_enable_tracing,
    task_context,
)
from .types import (
    DataPlaneEndpoint,
    EgressPolicy,
    FleetForkResult,
    FleetPlan,
    PlanEntry,
    PoolReadiness,
    PreflightCheck,
    PreflightReport,
    RawSandboxInstance,
    SnapshotInfo,
    SnapshotPage,
    SnapshotPoolKey,
    Task,
    TeardownReport,
    _egress_policy_key,
    _task_pools,
)

logger = logging.getLogger("ate_env_rl.fleet")

# Warn when 3 * N / time_to_live_s exceeds half the default single-replica 50 QPS store limit.
TTL_WARN_WRITES_PER_SECOND: float = 25.0

# Matches internal/apiservice.MaxForkCount for pre-RPC pool-slot reservation.
_MAX_FORK_COUNT = 64

# A warm pool of the fleet: an image or SnapshotPoolKey and an egress policy key (FL-22, FL-86).
_PoolKey = str | SnapshotPoolKey
_Pool = tuple[_PoolKey, "EgressPolicy | None"]
_TaskSnapshotKey = tuple[str, str, "str | None"]


class _InFlightTaskSnapshot:
    __slots__ = ("event", "result", "error")

    def __init__(self) -> None:
        self.event = threading.Event()
        self.result: SnapshotInfo | None = None
        self.error: BaseException | None = None


class _ExitHooks:
    """The process-wide teardown of every fleet with ``exit_hooks=True``.

    One ``atexit`` hook and one ``SIGINT``/``SIGTERM`` handler serve all live
    fleets. The handlers are installed when a fleet registers on the main
    thread and none is installed yet, and restored when the last fleet
    unregisters on the main thread; off the main thread they stay installed
    and find no fleet. The hooks act only in the process that registered the
    fleets: a forked child does not tear down its parent's run.
    """

    _SIGNALS = (signal.SIGINT, signal.SIGTERM)

    def __init__(self) -> None:
        # Reentrant: a signal handler runs on the main thread between
        # bytecodes, possibly while that thread holds this lock.
        self._lock = threading.RLock()
        self._fleets: dict[int, SandboxFleet] = {}
        self._pid = os.getpid()
        self._atexit_registered = False
        # The handler that each signal had before ours, while ours is installed.
        self._prev: dict[int, Any] = {}

    def register(self, fleet: SandboxFleet) -> None:
        with self._lock:
            if self._pid != os.getpid():
                # A forked child: the fleets of the parent are not its own.
                self._fleets.clear()
                self._pid = os.getpid()
            self._fleets[id(fleet)] = fleet
            if not self._atexit_registered:
                atexit.register(self._at_exit)
                self._atexit_registered = True
            if threading.current_thread() is threading.main_thread():
                for signum in self._SIGNALS:
                    current = signal.getsignal(signum)
                    if current == signal.SIG_IGN:
                        continue
                    # An earlier unregister keeps the saved handler of a
                    # signal whose handler it did not restore, or other code
                    # restored the saved disposition while a fleet was live.
                    # Install ours again when that saved handler is current
                    # once more.
                    if signum in self._prev and current != self._prev[signum]:
                        continue
                    self._prev[signum] = signal.signal(signum, self._on_signal)

    def unregister(self, fleet: SandboxFleet) -> None:
        with self._lock:
            self._fleets.pop(id(fleet), None)
            if self._fleets:
                return
            if self._atexit_registered:
                atexit.unregister(self._at_exit)
                self._atexit_registered = False
            if self._prev and threading.current_thread() is threading.main_thread():
                restored = []
                for signum, prev in self._prev.items():
                    # Leave a handler that was installed after ours.
                    if signal.getsignal(signum) == self._on_signal:
                        signal.signal(signum, signal.SIG_DFL if prev is None else prev)
                        restored.append(signum)
                for signum in restored:
                    self._prev.pop(signum, None)

    def _live_fleets(self) -> list[SandboxFleet]:
        with self._lock:
            if self._pid != os.getpid():
                return []
            return list(self._fleets.values())

    def _teardown_all(self, why: str) -> None:
        for fleet in self._live_fleets():
            try:
                fleet.teardown()
            except Exception:
                logger.exception("Fleet %s: teardown at %s failed", fleet.run_id, why)

    def _at_exit(self) -> None:
        self._teardown_all("interpreter exit")

    def _on_signal(self, signum: int, frame: Any) -> None:
        # A second signal during a teardown runs this handler again, and its
        # reap runs inside the first one. The mock and Substrate drivers
        # tolerate that; a driver whose reap is not reentrant can fail here.
        with self._lock:
            prev = self._prev.get(signum, signal.SIG_DFL)
        try:
            self._teardown_all(f"signal {signal.Signals(signum).name}")
        finally:
            if prev is None or prev == signal.SIG_DFL:
                # The default disposition: deliver the signal again with it.
                with self._lock:
                    self._prev.pop(signum, None)
                signal.signal(signum, signal.SIG_DFL)
                os.kill(os.getpid(), signum)
            elif prev != signal.SIG_IGN:
                prev(signum, frame)  # default_int_handler raises KeyboardInterrupt


_EXIT_HOOKS = _ExitHooks()


def _connectivity_check(probe: Callable[[], Any]) -> PreflightCheck:
    """Run a backend's preflight as the report's ``connectivity`` check."""
    try:
        probe()
    except Exception as e:  # noqa: BLE001 - reported; strict=True raises
        return PreflightCheck("connectivity", "failed", f"{type(e).__name__}: {e}")
    return PreflightCheck("connectivity", "ok")


def _skipped_checks(images: Sequence[str], why: str) -> list[PreflightCheck]:
    return [
        *(PreflightCheck(f"image:{image}", "skipped", why) for image in images),
        PreflightCheck("placement", "skipped", why),
    ]


def _egress_kwargs(policy: EgressPolicy | None) -> dict[str, Any]:
    """The ``egress_policy`` keyword of a driver call on both fleets (FL-20, FL-22).

    Empty without a policy, so a driver without the keyword keeps working.
    Building the key refuses a rule with two protocols before any create
    (FL-21).
    """
    if _egress_policy_key(policy) is None:
        return {}
    return {"egress_policy": policy}


def _snapshot_kwargs(source_snapshot: str | None) -> dict[str, Any]:
    """The ``source_snapshot`` keyword of a driver call, omitted when None (FL-81, FL-86)."""
    if source_snapshot is None:
        return {}
    return {"source_snapshot": source_snapshot}


_MAX_SNAPSHOT_TTL = timedelta(seconds=MAX_TIME_TO_LIVE_S)


def _require_source_snapshot_support(
    backend: Any, fn: Any, source_snapshot: str | None
) -> None:
    if source_snapshot is not None and not _accepts_kwarg(fn, "source_snapshot"):
        raise NotImplementedError(
            f"{type(backend).__name__} does not support source_snapshot"
        )


def _require_snapshot_pool_resize_support(
    backend: Any, resize_fn: Any, fallback_fn: Any, source_snapshot: str
) -> None:
    if (
        getattr(resize_fn, "__func__", None) is not BackendDriver.resize_pool
        and _accepts_kwarg(resize_fn, "source_snapshot")
    ):
        return
    _require_source_snapshot_support(backend, fallback_fn, source_snapshot)


def _reject_snapshot_pool_keys(images: Iterable[Any]) -> list[Any]:
    items = list(images)
    for img in items:
        if isinstance(img, SnapshotPoolKey):
            raise ValidationError(
                f"warm_images does not accept SnapshotPoolKey ({img!r}); "
                "use set_pool_replicas instead"
            )
    return items


def _validate_snapshot_ttl(value: Any) -> None:
    if value is None:
        return
    try:
        delta = _snapshot_ttl_timedelta("time_to_live", value)
    except (TypeError, ValueError) as e:
        raise ValidationError(f"invalid time_to_live: {e}") from e
    if delta < timedelta(0):
        raise ValidationError(f"time_to_live must be >= 0, got {delta}")
    if delta > _MAX_SNAPSHOT_TTL:
        raise ValidationError(
            f"time_to_live must be at most {MAX_TIME_TO_LIVE_S:g} seconds, got {delta}"
        )


def _copy_snapshot_info(info: SnapshotInfo) -> SnapshotInfo:
    """Return a copy of ``info`` with an unaliased ``labels`` dict."""
    return dataclasses.replace(info, labels=dict(info.labels))


def _snapshot_is_expired(info: SnapshotInfo) -> bool:
    """Return True when ``info.expire_time`` is at or before now (UTC)."""
    expire_time = info.expire_time
    if expire_time is None:
        return False
    if expire_time.tzinfo is None:
        expire_time = expire_time.replace(tzinfo=timezone.utc)
    return expire_time <= datetime.now(timezone.utc)


def _default_task_snapshot_name(task: Task) -> str:
    """Build the default DNS-1123 snapshot name for ``ensure_task_snapshot`` (FL-110)."""
    raw = f"{task.id}\0{task.image}\0{task.template or ''}".encode()
    digest = hashlib.sha256(raw).hexdigest()[:12]
    return f"task-{digest}-{secrets.token_hex(4)}"


def _close_awaitable(value: Any) -> None:
    close = getattr(value, "close", None)
    if callable(close):
        try:
            close()
        except Exception:
            logger.warning("Failed to close unawaited return value", exc_info=True)


def _validate_fork_args(
    source: Any,
    count: Any,
    ids: Any,
    worker_selector: Any,
    *,
    id_prefix: Any = None,
    snapshot_id: Any = None,
) -> tuple[str | None, str | None, list[str] | None, dict[str, str] | None, int, bool, str]:
    """Validate and normalize ``fork`` / ``fork_with_snapshot`` arguments (FL-82)."""
    source_env_id: str | None = None
    source_snapshot: str | None = None
    if isinstance(source, SandboxHandle):
        if source._release_started():
            raise RuntimeError(
                f"SandboxHandle {source.sandbox_id!r} is released or releasing"
            )
        source_env_id = source.sandbox_id
        family = repo_family(source.task)
    elif isinstance(source, str):
        if not source:
            raise ValidationError("source snapshot must be a non-empty str")
        source_snapshot = source
        family = "unknown"
    else:
        raise ValidationError(
            f"source must be a SandboxHandle or non-empty str, got {type(source).__name__}"
        )
    if isinstance(count, bool) or not isinstance(count, int):
        raise ValidationError(f"count must be an int, got {type(count).__name__}")
    id_list: list[str] | None = None
    if ids is not None:
        if isinstance(ids, (str, bytes, bytearray, memoryview)) or not isinstance(ids, Sequence):
            raise ValidationError(
                f"ids must be a sequence of strings or None, got {type(ids).__name__}"
            )
        id_list = []
        for item in ids:
            if not isinstance(item, str):
                raise ValidationError(
                    f"ids elements must be str, got {type(item).__name__}"
                )
            id_list.append(item)
    selector_copy: dict[str, str] | None = None
    if worker_selector is not None:
        if not isinstance(worker_selector, Mapping):
            raise ValidationError(
                "worker_selector must map string keys to string values, or be None"
            )
        selector_copy = dict(worker_selector)
        if not all(
            isinstance(k, str) and isinstance(v, str) for k, v in selector_copy.items()
        ):
            raise ValidationError(
                "worker_selector must map string keys to string values, or be None"
            )
    expected_count = len(id_list) if count == 0 and id_list else count
    valid_count = (
        1 <= expected_count <= _MAX_FORK_COUNT
        and (
            not id_list
            or (
                not id_prefix
                and len(id_list) == expected_count
                and len(set(id_list)) == expected_count
            )
        )
        and not (source_snapshot is not None and snapshot_id)
    )
    return (
        source_env_id,
        source_snapshot,
        id_list,
        selector_copy,
        expected_count,
        valid_count,
        family,
    )


def _tally_pools(
    tasks: Sequence[Task], tally: dict[_Pool, int], policies: dict[_Pool, EgressPolicy | None],
    default: EgressPolicy | None,
) -> None:
    """Add each task to the count of its pool (image, effective policy key),
    and set a new pool's policy to the effective policy of its first task.
    ``default`` is the fleet's default policy (FL-31)."""
    for t, pool in zip(tasks, _task_pools(tasks, default)):
        tally[pool] = tally.get(pool, 0) + 1
        policies.setdefault(pool, default if t.egress_policy is None else t.egress_policy)


def _readiness_per_image(
    pools: dict[_Pool, tuple[int | None, int]],
) -> dict[_PoolKey, PoolReadiness]:
    """One PoolReadiness per pool key from the (ready, target) of each of its pools.

    ``ready`` sums each pool's ready count capped at its target, None when
    any pool cannot tell, and ``target`` sums the targets, so ``met`` holds
    only when each pool is met (FL-26).
    """
    per_image: dict[_PoolKey, list[tuple[int | None, int]]] = collections.defaultdict(list)
    for (img, _key), counts in pools.items():
        per_image[img].append(counts)
    out = {}
    for img, counts in per_image.items():
        ready = None if any(r is None for r, _t in counts) else sum(min(r, t) for r, t in counts)
        out[img] = PoolReadiness(ready=ready, target=sum(t for _r, t in counts))
    return out


def _wait_args(timeout_s: Any, poll_s: Any) -> tuple[float, float]:
    """Check the arguments of wait_pools_ready on both fleets."""
    for name, value in (("timeout_s", timeout_s), ("poll_s", poll_s)):
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value != value:
            raise ValidationError(f"{name} must be a number, got {value!r}")
    if poll_s <= 0:
        raise ValidationError(f"poll_s must be > 0, got {poll_s!r}")
    return float(timeout_s), float(poll_s)


def _report(checks: list[PreflightCheck], strict: bool) -> PreflightReport:
    """The report of ``checks``; with ``strict``, PreflightError on a failure (FL-2)."""
    report = PreflightReport(tuple(checks))
    if strict and report.failed:
        raise PreflightError(
            "preflight failed: " + "; ".join(f"{c.name}: {c.detail}" for c in report.failed)
        )
    return report


class SandboxFleet:
    """Unified Sandbox Fleet Orchestrator.

    Coordinates preflight, planning, warm-pool sizing, lifecycle management,
    task acquisition, and execution strategies across any backend driver.
    """

    def __init__(self, config: FleetConfig | None = None, driver: BackendDriver | None = None):
        self.config = config or FleetConfig()
        self._run_id = self.config.run_id or uuid.uuid4().hex[:12]
        self._owner: str | None = (
            (
                self.config.owner
                if self.config.owner is not None
                else f"owner-{uuid.uuid4().hex[:12]}"
            )
            if self.config.label_environments
            else None
        )
        self._labels_checked = False
        self._tasks: list[Task] = []
        # Task count per pool (image, policy key) of self._tasks, and each
        # pool's policy (the policy of its first task), kept by load_tasks
        # and add_tasks, so a warm call does not build the key of each task
        # again (FL-24, FL-34).
        self._pool_tally: dict[_Pool, int] = {}
        self._pool_policies: dict[_Pool, EgressPolicy | None] = {}
        self._task_ids: set[str] = set()
        self._image_to_template: dict[str, tuple[str, str | None]] = {}
        self._plan: FleetPlan | None = None
        self._lock = threading.Lock()
        # Sandboxes acquired per pool (image, policy key), warm or cold
        # (acquired_count).
        self._acquired: collections.Counter[_Pool] = collections.Counter()
        # Serializes plan recomputation, so concurrent add_tasks calls leave
        # the plan of the last call, which saw every task added before it.
        self._plan_lock = threading.Lock()
        # Warm replicas last asked for per pool (wait_pools_ready's targets),
        # plus per-pool write tokens scoped to the current _warm_targets dict
        # so _restore_warm_target skips concurrent teardown and ABA writes.
        self._warm_targets: dict[_Pool, int] = {}
        self._warm_target_tokens: dict[_Pool, object] = {}
        self._warm_target_tokens_owner: dict[_Pool, int] = self._warm_targets

        # Telemetry. Either FleetConfig.tracing or observability.enable_tracing
        # turns on tracing for the whole fleet under one service name, so
        # ate_env_fleet.* spans parent ate_env_client.* spans in one trace.
        obs_cfg = self.config.observability
        tracing_on = (
            self.config.tracing.enable_tracing
            or obs_cfg.enable_tracing
            or should_auto_enable_tracing(self.config.tracing)
        )
        service = (obs_cfg.trace_service_name if obs_cfg.enable_tracing
                   else self.config.tracing.trace_service_name)
        if (obs_cfg.enable_tracing and self.config.tracing.enable_tracing
                and self.config.tracing.trace_service_name != service):
            logger.debug(
                "Both tracing switches are on: service name %r from "
                "ObservabilityConfig.trace_service_name replaces %r from "
                "TracerConfig.trace_service_name", service,
                self.config.tracing.trace_service_name)
        self._tracer_config = TracerConfig(enable_tracing=tracing_on, trace_service_name=service)
        self._obs = Observer(dataclasses.replace(
            obs_cfg, enable_tracing=tracing_on, trace_service_name=service
        ))
        # The Observer was built from the same switch and service name, so its
        # tracer (None when tracing is off) is the fleet's; no second tracer.
        self._tracer = self._obs.tracer
        self.report: RunReport | None = None  # set by run()
        # The image pre-flight's coverage (FleetConfig.preflight), set by
        # setup() or run(); None when the backend had nothing to warm.
        # _preflight_for is the image set the last pass covered, so run()
        # does not repeat a pass setup() made for the same tasks, whatever
        # the pass returned. A run() keeps it for the next run() only when
        # the coverage is complete, and teardown() clears it.
        self.preflight_coverage: PreflightCoverage | None = None
        self._preflight_for: frozenset[str] | None = None

        self._active_handles: dict[int, SandboxHandle] = {}
        self._pool_limiter = PoolRunningLimiter()
        # Reentrant so teardown() in a signal handler cannot deadlock when the
        # main thread already holds this lock (FL-6, FL-80, FL-84, FL-110).
        self._snapshot_lock = threading.RLock()
        self._owned_snapshots: dict[str, int] = {}
        self._snapshot_seq = 0
        self._task_snapshot_cache: dict[_TaskSnapshotKey, SnapshotInfo] = {}
        self._task_snapshot_inflight: dict[_TaskSnapshotKey, _InFlightTaskSnapshot] = {}
        self._ttl_ready = False
        self._feature_lock = threading.Lock()
        self._in_run_ttl_scope = False
        self._ttl_warned_in_run = False

        # Initialize Backend Driver
        if driver is not None:
            self.backend = driver
        elif self.config.backend == "mock":
            self.backend = MockBackendDriver(
                time_to_live_s=self.config.time_to_live_s,
                atespace=self.config.tenancy,
            )
        elif self.config.backend == "substrate":
            token = self.config.auth_token
            self.backend = SubstrateBackendDriver(
                api_endpoint=self.config.endpoint,
                atespace=self.config.tenancy,
                worker_family=self.config.worker_family or "c2",
                auth_token=token.get_secret_value() if token is not None else None,
                auth_token_file=self.config.auth_token_file,
                image_templates=self.config.image_templates,
                default_template=self.config.template if self.config.template is not None else "default-template",
                labels=self.config.labels,
                acquire_timeout_s=self.config.acquire_timeout_s,
                ready_timeout_s=self.config.ready_timeout_s,
                tracer_config=self._tracer_config,
                connections=self.config.connections or -(-self.config.max_concurrent // 200),
                worker_selector=self.config.node_selector,
                placement=self.config.placement,
                time_to_live_s=self.config.time_to_live_s,
            )
        else:
            raise NotImplementedError(f"Backend '{self.config.backend}' is not yet supported or requires extras")

        if self.config.warm_create_budget is not None:
            if hasattr(self.backend, "warm_create_budget"):
                self.backend.warm_create_budget = self.config.warm_create_budget
            else:
                logger.warning(
                    "FleetConfig.warm_create_budget=%d is ignored: %s does not cap warm creates",
                    self.config.warm_create_budget,
                    type(self.backend).__name__,
                )
        name = getattr(self.backend, "backend_name", None)
        self.backend_label = name if name in ALLOWED_BACKENDS else self.config.backend
        # A driver belongs to one fleet: its claim and warm events go to the
        # observer of the fleet that set it last.
        previous = getattr(self.backend, "observer", None)
        if previous is not None and previous is not self._obs:
            logger.warning(
                "Backend driver %r already belongs to another fleet; its claim and "
                "warm-replica events now go to this fleet's report and series. "
                "Use one driver per fleet.", type(self.backend).__name__)
        try:
            self.backend.observer = self._obs
        except AttributeError:  # a driver that refuses new attributes
            pass

        self._register_hooks()

    @property
    def run_id(self) -> str:
        """Run identifier for this fleet."""
        return self._run_id

    @property
    def owner(self) -> str | None:
        """Owner identity for this fleet instance when ``label_environments=True``.

        A child process created with ``os.fork()`` inherits the parent fleet's
        ``owner`` and must construct its own fleet instance.
        """
        return self._owner

    @property
    def observer(self) -> Observer:
        """The fleet's Observer (phases, tasks, claims, warm replicas)."""
        return self._obs

    def _register_hooks(self) -> None:
        if self.config.exit_hooks:
            _EXIT_HOOKS.register(self)

    def _unregister_hooks(self) -> None:
        if self.config.exit_hooks:
            _EXIT_HOOKS.unregister(self)

    def __enter__(self) -> SandboxFleet:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        # A teardown or close error is raised only when the body succeeded, so
        # it never replaces the body's exception; after a failed body it is
        # logged, the only place it shows.
        try:
            self.close()
        except Exception:
            if exc_type is None:
                raise
            logger.warning("Fleet teardown failed after an error in the body", exc_info=True)

    def close(self) -> None:
        """Tear the fleet down, then close the backend, also after a teardown error.

        Raises one error: the teardown's, or the backend close's when the
        teardown succeeded. A backend close error after a failed teardown is
        logged.
        """
        teardown_err: Exception | None = None
        try:
            self.teardown()
        except Exception as e:
            teardown_err = e
        finally:
            if hasattr(self.backend, "close"):
                try:
                    self.backend.close()
                except Exception as be:
                    if teardown_err is None:
                        teardown_err = be
                    else:
                        logger.warning(
                            "Backend close failed after a failed teardown; "
                            "the teardown error is raised",
                            exc_info=True,
                        )
        if teardown_err is not None:
            raise teardown_err

    @property
    def tasks(self) -> list[Task]:
        """A snapshot of the fleet's tasks.

        A copy, so a ``run()`` (or any caller) that iterates it is not
        affected by ``add_tasks`` calls made meanwhile: tasks added during a
        ``run()`` are not run by that run.
        """
        with self._lock:
            return list(self._tasks)

    def load_tasks(self, tasks: Iterable[Task | dict] | TaskSource, *, image_field: FieldSpec = None,
                   id_field: FieldSpec = None) -> None:
        """Load tasks into the fleet: ``Task`` objects, dataset rows, or a
        ``TaskSource`` such as ``JsonlSource``.

        Replaces the tasks loaded before; ``add_tasks`` appends instead. If
        ``plan()`` has run, the plan is recomputed for the new tasks.

        The fleet reads each task's ``image`` and ``egress_policy`` here, and
        ``plan()``, ``setup()`` and the strategies size the pools from what it
        read. A later change to a loaded task (an assignment, or a change of a
        list in its policy) is not seen by that sizing, while an acquire uses
        the task as it is then: call ``load_tasks`` again after such a change
        (FL-24).

        A row (a dict) gives its image and id from ``image_field`` and
        ``id_field``: one dotted path (``"metadata.docker_image"``), several
        tried in order, or a callable ``row -> value``. By default the image
        is read from ``image``, then the R2E-Gym and SWE-bench keys
        (``sources.DEFAULT_IMAGE_FIELDS``), and the id from ``task_id``,
        ``id`` or ``instance_id``. The whole row becomes ``Task.metadata``.

        Raises ValueError, and keeps the tasks loaded before, if a task id
        repeats within ``tasks``, a row has no image or no id, or a callable
        field raises (the error names the row): like
        ``add_tasks``, ``acquire`` by id must resolve to one task, and an id
        is never made up from a row's position.
        """
        normalized = to_tasks(tasks, image_field=image_field, id_field=id_field)
        repeated = self._repeated_ids(normalized)
        if repeated:
            raise ValueError(f"Task ids repeated: {repeated}")
        tally: dict[_Pool, int] = {}
        policies: dict[_Pool, EgressPolicy | None] = {}
        _tally_pools(normalized, tally, policies, self.config.egress_policy)
        with self._lock:
            self._tasks = normalized
            self._task_ids = {t.id for t in normalized}
            self._pool_tally, self._pool_policies = tally, policies
        self._replan_if_planned()
        logger.info("Fleet loaded %d tasks (%d unique images)",
                    len(normalized), len(self.image_counts()))

    def add_tasks(self, tasks: Iterable[Task | dict] | TaskSource, *, image_field: FieldSpec = None,
                  id_field: FieldSpec = None) -> list[Task]:
        """Append tasks to the fleet and extend the plan with their images.

        For a job whose task list grows while it runs: a worker that is handed
        an episode the orchestrator did not plan, or a trainer that streams
        batches from a prompt source. Takes the same items, sources and field
        options as ``load_tasks`` and returns them as ``Task`` objects. If ``plan()`` has run, the plan
        is recomputed so ``plan.for_image()`` covers the new images; nothing
        is warmed, call ``warm_images`` for that. A ``run()`` in progress
        does not run the added tasks. Safe to call from several threads.
        Like ``load_tasks``, it reads each task's ``image`` and
        ``egress_policy`` once, here (FL-24).

        Raises ValueError, and adds nothing, if a task id is already in the
        fleet or repeats within ``tasks``: ``acquire`` by id must resolve to
        one task.
        """
        new = to_tasks(tasks, image_field=image_field, id_field=id_field)
        if not new:
            return new
        ids = [t.id for t in new]
        tally: dict[_Pool, int] = {}
        policies: dict[_Pool, EgressPolicy | None] = {}
        _tally_pools(new, tally, policies, self.config.egress_policy)
        with self._lock:
            dupes = sorted(set(self._repeated_ids(new)) | (set(ids) & self._task_ids))
            if dupes:
                raise ValueError(f"Task ids already in the fleet or repeated: {dupes}")
            self._tasks.extend(new)
            self._task_ids.update(ids)
            for pool, n in tally.items():
                self._pool_tally[pool] = self._pool_tally.get(pool, 0) + n
                self._pool_policies.setdefault(pool, policies[pool])
            total = len(self._tasks)
        self._replan_if_planned()
        logger.debug("Fleet added %d tasks (%d total)", len(new), total)
        return new

    @staticmethod
    def _repeated_ids(tasks: list[Task]) -> list[str]:
        counts = collections.Counter(t.id for t in tasks)
        return sorted(i for i, n in counts.items() if n > 1)

    def _replan_if_planned(self) -> None:
        """Recompute the plan if ``plan()`` has run, after a task change.

        The decision reads ``_plan`` under ``_plan_lock``, which is the lock
        that writes it: a ``plan()`` that took its snapshot of the tasks
        before the change finishes first, and then this recomputes it with
        the change. ``_lock`` is not held here, so the lock order is the one
        of ``plan()`` (``_plan_lock``, then ``_lock`` inside
        ``image_counts``).
        """
        with self._plan_lock:
            if self._plan is not None:
                self._plan_entries_locked()

    def image_counts(self) -> dict[str, int]:
        """Return task count per unique image."""
        counts: dict[str, int] = collections.defaultdict(int)
        with self._lock:
            tasks = list(self._tasks)
        for t in tasks:
            counts[t.image] += 1
        return dict(counts)

    def _pool_counts(self) -> tuple[dict[_Pool, int], dict[_Pool, EgressPolicy | None]]:
        """Task count per pool (image, policy key), and each pool's policy:
        the policy of its first task (FL-24). Kept by load_tasks and
        add_tasks, so no key is built here."""
        with self._lock:
            return dict(self._pool_tally), dict(self._pool_policies)

    @staticmethod
    def _call_with_timeout(fn: Any, *args: Any, timeout_s: float | None = None) -> Any:
        if timeout_s is not None and _accepts_kwarg(fn, "timeout_s"):
            return fn(*args, timeout_s=timeout_s)
        return fn(*args)

    @staticmethod
    def _feature_timeout_message(need_labels: bool, need_ttl: bool, timeout_s: float) -> str:
        if need_ttl and need_labels:
            what = "environment TTL and labels"
        elif need_ttl:
            what = "environment TTL"
        else:
            what = "environment labels"
        return f"Timed out checking {what} support after {timeout_s:g}s"

    def _backend_supports_labels(self) -> bool:
        return hasattr(self.backend, "check_labels") and hasattr(self.backend, "configure_labels")

    def _backend_supports_ttl(self) -> bool:
        return hasattr(self.backend, "check_time_to_live") and hasattr(
            self.backend, "configure_time_to_live"
        )

    def _ensure_server_features(self, *, timeout_s: float | None = None) -> None:
        """Verify server support for enabled features (labels / TTL) in one RPC (FL-38, FL-61, FL-63)."""
        need_labels = self.config.label_environments
        ttl = self.config.time_to_live_s
        need_ttl = ttl is not None
        if not need_labels and not need_ttl:
            return
        start = time.monotonic()
        if timeout_s is not None:
            if timeout_s <= 0 or not self._feature_lock.acquire(timeout=timeout_s):
                msg = self._feature_timeout_message(need_labels, need_ttl, timeout_s)
                raise SandboxStartError(msg) from TimeoutError(msg)
        else:
            self._feature_lock.acquire()
        try:
            if need_labels and not self._backend_supports_labels():
                raise PreflightError(
                    f"{type(self.backend).__name__} does not support label_environments"
                )
            if need_ttl and not self._backend_supports_ttl():
                raise PreflightError(
                    f"{type(self.backend).__name__} does not support time_to_live_s"
                )

            check_labels_now = need_labels and not self._labels_checked
            check_ttl_now = need_ttl and not self._ttl_ready

            def _remaining_budget(for_labels: bool, for_ttl: bool) -> float | None:
                if timeout_s is None:
                    return None
                rem = timeout_s - (time.monotonic() - start)
                if rem <= 0:
                    msg = self._feature_timeout_message(for_labels, for_ttl, timeout_s)
                    raise SandboxStartError(msg) from TimeoutError(msg)
                return rem

            try:
                if check_labels_now and check_ttl_now and hasattr(
                    self.backend, "verify_server_features"
                ):
                    rem = _remaining_budget(True, True)
                    self._call_with_timeout(
                        self.backend.verify_server_features,
                        ("labels", "time_to_live"),
                        timeout_s=rem,
                    )
                elif (
                    check_labels_now
                    and check_ttl_now
                    and hasattr(self.backend, "check_server_features")
                ):
                    rem = _remaining_budget(True, True)
                    results = self._call_with_timeout(
                        self.backend.check_server_features,
                        ("labels", "time_to_live"),
                        timeout_s=rem,
                    )
                    details: list[str] = []
                    for name in ("labels", "time_to_live"):
                        if name not in results:
                            details.append(
                                f"{type(self.backend).__name__}.check_server_features "
                                f"omitted {name!r}"
                            )
                        elif results[name].status != "ok":
                            details.append(
                                results[name].detail
                                or f"{name} check failed ({results[name].status})"
                            )
                    if details:
                        raise PreflightError("; ".join(dict.fromkeys(details)))
                else:
                    if check_labels_now:
                        rem = _remaining_budget(True, False)
                        self._call_with_timeout(self.backend.check_labels, timeout_s=rem)
                    if check_ttl_now:
                        rem = _remaining_budget(False, True)
                        self._call_with_timeout(self.backend.check_time_to_live, timeout_s=rem)
            except NotImplementedError as e:
                raise PreflightError(str(e)) from e
            except PreflightError as e:
                if timeout_s is not None and (
                    isinstance(
                        e.__cause__,
                        (TimeoutError, asyncio.TimeoutError, concurrent.futures.TimeoutError),
                    )
                    or (
                        isinstance(e.__cause__, RpcError)
                        and e.__cause__.code == grpc.StatusCode.DEADLINE_EXCEEDED
                    )
                ):
                    raise SandboxStartError(str(e)) from e.__cause__
                raise

            if check_ttl_now:
                self._ttl_ready = True
            if need_ttl:
                assert ttl is not None
                try:
                    self.backend.configure_time_to_live(ttl)
                except NotImplementedError as e:
                    raise PreflightError(str(e)) from e
            if check_labels_now:
                assert self._owner is not None
                try:
                    self.backend.configure_labels(self._run_id, self._owner, self.config.labels)
                except NotImplementedError as e:
                    raise PreflightError(
                        f"{type(self.backend).__name__} does not support label_environments: {e}"
                    ) from e
                self._labels_checked = True
        finally:
            self._feature_lock.release()

    def _labels_preflight_check(self) -> PreflightCheck:
        """Read-only ``labels`` check for ``preflight_report()`` (never mutates driver state)."""
        if not self._backend_supports_labels():
            return PreflightCheck(
                "labels",
                "failed",
                f"{type(self.backend).__name__} does not support label_environments",
            )
        try:
            self.backend.check_labels()
        except Exception as e:  # noqa: BLE001 - reported, not raised unless strict=True
            return PreflightCheck("labels", "failed", f"{type(e).__name__}: {e}")
        return PreflightCheck("labels", "ok")

    def _ttl_preflight_check(self) -> PreflightCheck:
        """Read-only ``time_to_live`` check for ``preflight_report()`` (never mutates driver state)."""
        if not self._backend_supports_ttl():
            return PreflightCheck(
                "time_to_live",
                "failed",
                f"{type(self.backend).__name__} does not support time_to_live_s",
            )
        try:
            self.backend.check_time_to_live()
        except Exception as e:  # noqa: BLE001 - reported, not raised unless strict=True
            return PreflightCheck("time_to_live", "failed", str(e))
        return PreflightCheck("time_to_live", "ok")

    def _server_feature_preflight_checks(self, *, connectivity_ok: bool) -> list[PreflightCheck]:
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
            and hasattr(self.backend, "check_server_features")
        ):
            try:
                res = self.backend.check_server_features(("labels", "time_to_live"))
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
            out.append(self._labels_preflight_check())
        if need_ttl:
            out.append(self._ttl_preflight_check())
        return out

    def _warn_ttl_capacity(self, n: int) -> None:
        ttl = self.config.time_to_live_s
        if ttl is None or n <= 0:
            return
        if self._in_run_ttl_scope and self._ttl_warned_in_run:
            return
        rate = 3.0 * n / ttl
        if rate > TTL_WARN_WRITES_PER_SECOND:
            if self._in_run_ttl_scope:
                self._ttl_warned_in_run = True
            logger.warning(
                "Configured time_to_live_s=%.1fs across %d environments implies ~%.1f "
                "renewal writes/s, exceeding the %.0f writes/s target (assuming one "
                "default ate-env-api replica at 50 QPS). Increase time_to_live_s, "
                "reduce concurrency/warm replicas, or scale ate-env-api",
                ttl,
                n,
                rate,
                TTL_WARN_WRITES_PER_SECOND,
            )

    def _warn_ttl_capacity_for_plan(
        self, concurrency: int, plan: FleetPlan | None = None
    ) -> None:
        warm = sum(e.replicas for e in plan.entries) if plan is not None else 0
        self._warn_ttl_capacity(max(concurrency, warm))

    def preflight(self) -> None:
        """Run backend connectivity, permissions, and capacity checks."""
        with self._obs.phase("preflight", backend=self.backend_label):
            self.backend.preflight()
            self._ensure_server_features()

    def preflight_report(
        self,
        strict: bool = False,
        *,
        check_pull: bool = False,
        node_disk_budget_bytes: int | Mapping[str, int] | None = None,
        image_sizes: Mapping[str, int] | None = None,
        unpack_factor: int | float = DEFAULT_UNPACK_FACTOR,
        disk_headroom_fraction: int | float | None = None,
    ) -> PreflightReport:
        """Check the backend and return a PreflightReport (FL-1, FL-2, FL-101..FL-107).

        The ``connectivity`` check is the backend's own preflight (for
        Substrate: ate-env-api answers, accepts the token and answers a get
        in the atespace). When it passes and the backend offers them, the
        checks of each loaded image's derived template and golden, and of
        the placement domains, follow; when ``label_environments=True`` or
        ``time_to_live_s`` is set, ``labels`` and/or ``time_to_live`` checks
        verify ``GetServerInfo`` support as well (sharing one RPC when both
        are enabled, FL-63). For loaded digest-pinned derived images,
        ``disk`` / ``disk:*`` headroom checks follow, and with
        ``check_pull=True`` bounded per-repository ``pull`` / ``pull:*``
        probes run last. A failed check is reported, not raised;
        ``strict=True`` raises PreflightError naming the failed checks.
        ``preflight()``, which ``setup()`` and ``run()`` call, runs the
        connectivity check and any configured server feature checks, raising
        on failure.

        Arguments are validated before entering the ``preflight_report``
        observer phase or issuing any RPC. ``SandboxFleet`` calls only the
        synchronous backend hooks (``preflight_checks`` and
        ``preflight_pull_checks``); drivers that define only the async hooks
        (``preflight_checks_async`` or ``preflight_pull_checks_async``) need
        ``AsyncSandboxFleet``. The observer records the call as the phase
        ``preflight_report``, apart from ``preflight()``'s ``preflight``:
        ``error`` when ``strict=True`` raises, else ``ok`` (the report
        carries the failed checks).
        """
        opts = validate_preflight_report_options(
            check_pull=check_pull,
            node_disk_budget_bytes=node_disk_budget_bytes,
            image_sizes=image_sizes,
            unpack_factor=unpack_factor,
            disk_headroom_fraction=disk_headroom_fraction,
        )
        tasks = self.tasks
        images = list(dict.fromkeys(t.image for t in tasks if not t.template))
        derived_images = filter_derived_images(images, self.backend)
        with self._obs.phase("preflight_report", backend=self.backend_label):
            checks = [_connectivity_check(self.backend.preflight)]
            connectivity_ok = checks[0].status == "ok"
            domains = None
            if connectivity_ok and hasattr(self.backend, "preflight_checks"):
                with capture_preflight_domains(self.backend) as captured:
                    checks += self.backend.preflight_checks(images)
                domains = captured.domains
            elif not connectivity_ok:
                checks += _skipped_checks(images, "the connectivity check failed")
            checks += self._server_feature_preflight_checks(connectivity_ok=connectivity_ok)
            checks += build_disk_checks(
                derived_images,
                tasks,
                self.backend,
                domains,
                connectivity_ok=connectivity_ok,
                options=opts,
            )
            if opts.check_pull and derived_images:
                if not hasattr(self.backend, "preflight_pull_checks"):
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
                    else:
                        checks += self.backend.preflight_pull_checks(pull_targets)
            return _report(checks, strict)

    def plan(self) -> FleetPlan:
        """Compute provisioning sizing for all tasks."""
        with self._obs.phase("plan", backend=self.backend_label):
            return self._plan_entries()

    def _plan_entries(self) -> FleetPlan:
        with self._plan_lock:
            return self._plan_entries_locked()

    def _plan_entries_locked(self) -> FleetPlan:
        entries: list[PlanEntry] = []
        counts, policies = self._pool_counts()
        sized = self._size_pools(counts)
        for pool, task_count in counts.items():
            img = pool[0]
            template_id, rootfs_image = self._ensure_template_for_image(img)
            entries.append(PlanEntry(
                image=img,
                template_id=template_id,
                replicas=sized[pool],
                tasks=task_count,
                rootfs_image=rootfs_image,
                egress_policy=policies[pool],
            ))
        self._plan = FleetPlan(entries, default_egress_policy=self.config.egress_policy)
        return self._plan

    def _size_pools(
        self, counts: dict[_Pool, int], pools: Sequence[_Pool] | None = None
    ) -> dict[_Pool, int]:
        """Warm replicas per pool: its share of max_concurrent (see ate_env_rl.sizing).

        ``pools`` limits the share to those pools (a strategy's window). A
        pool with no loaded task has nothing to size by and gets
        ``max_warmpool_replicas``.
        """
        cfg = self.config
        selected = list(counts) if pools is None else list(dict.fromkeys(pools))
        sized = plan_replicas(
            counts, cfg.max_concurrent, cfg.max_warmpool_replicas,
            per_task=cfg.warm_per_task, images=[p for p in selected if p in counts],
        )
        for pool in selected:
            sized.setdefault(pool, cfg.max_warmpool_replicas)
        return sized

    def setup(self, tasks: list[Any] | None = None) -> None:
        """Run preflight, plan, and pre-warm all planned pools, each with its
        entry's egress policy (FL-24)."""
        if tasks is not None:
            self.load_tasks(tasks)
        self._register_hooks()
        self.preflight()
        if self.config.label_environments:
            logger.info(
                "Fleet labeling enabled (run_id=%s, owner=%s, atespace=%s)",
                self.run_id,
                self.owner,
                self.config.tenancy,
            )
        # The image pre-flight comes before the pools: a pool filled first
        # would boot on cold nodes.
        if self.config.preflight and self._tasks:
            self._preflight_images(None)
        plan = self.plan()
        self._warn_ttl_capacity_for_plan(self.config.max_concurrent, plan)
        self._warm_many(
            [(e.image, e.egress_policy, e.template_id, e.rootfs_image, e.replicas)
             for e in plan.entries],
            wait=True,
        )

    def warm_images(self, images: list[str], replicas: int | None = None, wait: bool = True,
                    *, egress_policy: EgressPolicy | None = None) -> None:
        """Warm up pools for specific images (used by windowed strategies).

        Each image's pool of ``egress_policy`` is warmed, and each create
        sends that policy (FL-22, FL-25). None warms the pools of
        ``FleetConfig.egress_policy``, or of tasks without a policy when the
        fleet has none (FL-31). Without ``replicas``, each pool gets its
        share of ``max_concurrent`` among the pools of ``images`` for that
        policy (``warm_per_task``: one replica per task), capped by
        ``max_warmpool_replicas``. Up to ``warm_parallelism`` images warm at
        once; the first error is raised after every image was tried.
        ``wait=False`` backgrounds only each actor's ``suspend()`` on the
        Substrate backend: the call still blocks until every ``create()``
        returns. Rejects ``SnapshotPoolKey`` with ``ValidationError``; use
        ``set_pool_replicas`` for snapshot-keyed pools (FL-86).
        """
        image_list = _reject_snapshot_pool_keys(images)
        self._warm_pools([(img, self._effective_policy(egress_policy)) for img in image_list],
                         replicas=replicas, wait=wait)

    def _effective_policy(self, policy: EgressPolicy | None) -> EgressPolicy | None:
        """``policy``, or ``FleetConfig.egress_policy`` when it is None (FL-31)."""
        return self.config.egress_policy if policy is None else policy

    def _warm_pools(self, pools: list[tuple[str, EgressPolicy | None]], replicas: int | None = None,
                    wait: bool = True) -> None:
        """Warm (image, egress policy) pools. Without ``replicas``, they share
        ``max_concurrent`` among them, so a strategy's window with several
        policies is sized as one (FL-34)."""
        policies = {(img, _egress_policy_key(p)): p for img, p in pools}
        keys = list(policies)
        if replicas is not None:
            sized = {pool: replicas for pool in keys}
        else:
            sized = self._size_pools(self._pool_counts()[0], keys)
        if any(rep > 0 for rep in sized.values()):
            self._ensure_server_features()
        self._set_warm_targets(sized)
        work = []
        for pool in keys:
            template_id, rootfs_image = self._ensure_template_for_image(pool[0])
            work.append((pool[0], policies[pool], template_id, rootfs_image, sized[pool]))
        self._warm_many(work, wait=wait)

    def _warm_many(
        self, work: list[tuple[str, EgressPolicy | None, str, str | None, int]], wait: bool
    ) -> None:
        """Warm (image, egress policy, template, rootfs_image, replicas) items,
        warm_parallelism at a time."""
        if any(w[4] > 0 for w in work):
            self._ensure_server_features()
        self._set_warm_targets(
            {(img, _egress_policy_key(policy)): rep for img, policy, _, _, rep in work}
        )
        work = [w for w in work if w[4] > 0]
        if not work:
            return

        def _warm_one(item: tuple[str, EgressPolicy | None, str, str | None, int]) -> None:
            img, policy, template_id, rootfs_image, rep = item
            with self._obs.phase("warm_pool", backend=self.backend_label, family=repo_family(img)):
                self.backend.warm_pool(template_id, rep, wait=wait, run_id=self.run_id,
                                       rootfs_image=rootfs_image, **_egress_kwargs(policy))

        if len(work) == 1 or self.config.warm_parallelism == 1:
            errors: list[BaseException] = []
            for item in work:
                try:
                    _warm_one(item)
                except Exception as e:
                    errors.append(e)
        else:
            workers = min(self.config.warm_parallelism, len(work))
            with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="ate-env-warm") as ex:
                # Each warm runs in a copy of the caller's context, so its
                # span nests under the caller's current span.
                futures = [ex.submit(contextvars.copy_context().run, _warm_one, item)
                           for item in work]
                errors = [e for e in (f.exception() for f in futures) if e is not None]
        if errors:
            if len(errors) > 1:
                logger.warning("%d of %d images failed to warm; raising the first",
                               len(errors), len(work))
            raise errors[0]

    def warm_image(self, image: str, replicas: int | None = None, wait: bool = True,
                   *, egress_policy: EgressPolicy | None = None) -> None:
        """Warm one image's pool of ``egress_policy`` (agent-sandbox-rl's
        ``warm_image``); see ``warm_images``.

        ``wait=False`` backgrounds only each actor's ``suspend()`` on the
        Substrate backend: the call still blocks until every ``create()``
        returns.
        """
        self.warm_images([image], replicas=replicas, wait=wait, egress_policy=egress_policy)

    def set_pool_replicas(self, image: _PoolKey, replicas: int, wait: bool = True,
                          *, egress_policy: EgressPolicy | None = None) -> None:
        """Size one image or snapshot warm pool to exactly ``replicas`` idle
        sandboxes, up or down, without dropping it (agent-sandbox-rl's
        ``set_pool_replicas``). Pass ``SnapshotPoolKey(source_snapshot)`` to
        size a snapshot-keyed pool (FL-86). Claimed sandboxes are not counted
        and never touched, so a caller can keep ``held + warm == K`` per pool
        as it acquires. A backend without ``resize_pool`` grows through
        ``warm_pool`` and drains through ``unwarm_pool`` when ``replicas`` is 0.
        ``wait`` applies when the pool grows: ``wait=False`` backgrounds only
        each actor's ``suspend()`` on the Substrate backend, and the call still
        blocks until every ``create()`` returns. ``egress_policy`` picks the
        pool of that policy, None the pool of the fleet's default policy or of
        tasks without one (FL-25, FL-31).
        """
        replicas = max(0, int(replicas))
        source_snapshot: str | None = (
            image.source_snapshot if isinstance(image, SnapshotPoolKey) else None
        )
        if source_snapshot is not None:
            fallback_fn = self.backend.unwarm_pool if replicas == 0 else self.backend.warm_pool
            _require_snapshot_pool_resize_support(
                self.backend, self.backend.resize_pool, fallback_fn, source_snapshot
            )
        if replicas > 0:
            self._ensure_server_features()
        egress_policy = self._effective_policy(egress_policy)
        pool: _Pool = (image, _egress_policy_key(egress_policy))
        prev_target = self._set_warm_target(pool, replicas)
        egress = _egress_kwargs(egress_policy)
        if source_snapshot is not None:
            template_id, rootfs_image = "", None
            family = "unknown"
        else:
            assert not isinstance(image, SnapshotPoolKey)
            template_id, rootfs_image = self._ensure_template_for_image(image)
            family = repo_family(image)
        extra = {**egress, **_snapshot_kwargs(source_snapshot)}
        with self._obs.phase("warm_pool", backend=self.backend_label, family=family):
            try:
                _require_source_snapshot_support(
                    self.backend, self.backend.resize_pool, source_snapshot
                )
                self.backend.resize_pool(template_id, replicas, wait=wait, rootfs_image=rootfs_image,
                                         **extra)
            except NotImplementedError:
                try:
                    if replicas == 0:
                        _require_source_snapshot_support(
                            self.backend, self.backend.unwarm_pool, source_snapshot
                        )
                        self.backend.unwarm_pool(template_id, rootfs_image=rootfs_image, **extra)
                    else:
                        _require_source_snapshot_support(
                            self.backend, self.backend.warm_pool, source_snapshot
                        )
                        logger.warning(
                            "backend %s has no resize_pool: set_pool_replicas(%s, %d) can grow the "
                            "pool but cannot shrink it below its current size",
                            self.backend_label, image, replicas,
                        )
                        self.backend.warm_pool(
                            template_id, replicas, wait=wait, rootfs_image=rootfs_image, **extra
                        )
                except NotImplementedError:
                    if source_snapshot is not None:
                        self._restore_warm_target(pool, expected=replicas, previous=prev_target)
                    raise

    def unwarm_image(self, image: _PoolKey, *, egress_policy: EgressPolicy | None = None) -> None:
        """Drain the image or snapshot warm pool of ``egress_policy``, and leave
        its other pools; None drains the pool of the fleet's default policy or
        of tasks without one (FL-25, FL-31, FL-86)."""
        egress_policy = self._effective_policy(egress_policy)
        pool: _Pool = (image, _egress_policy_key(egress_policy))
        if isinstance(image, SnapshotPoolKey):
            _require_source_snapshot_support(
                self.backend, self.backend.unwarm_pool, image.source_snapshot
            )
            prev_target = self._set_warm_target(pool, 0)
            try:
                self.backend.unwarm_pool(
                    "",
                    rootfs_image=None,
                    source_snapshot=image.source_snapshot,
                    **_egress_kwargs(egress_policy),
                )
            except NotImplementedError:
                self._restore_warm_target(pool, expected=0, previous=prev_target)
                raise
            return
        self._set_warm_targets({pool: 0})
        entry = self._image_to_template.get(image)
        if entry:
            template_id, rootfs_image = entry
            self.backend.unwarm_pool(template_id, rootfs_image=rootfs_image,
                                     **_egress_kwargs(egress_policy))

    def _set_warm_target(
        self, pool: _Pool, replicas: int
    ) -> tuple[dict[_Pool, int], int | None, object | None, object]:
        """Record one pool's target and return a rollback token for ``_restore_warm_target``."""
        with self._lock:
            targets = self._warm_targets
            if self._warm_target_tokens_owner is not targets:
                self._warm_target_tokens = {}
                self._warm_target_tokens_owner = targets
            prev = targets.get(pool)
            prev_token = self._warm_target_tokens.get(pool)
            token = object()
            if replicas > 0:
                targets[pool] = replicas
            else:
                targets.pop(pool, None)
            self._warm_target_tokens[pool] = token
            return targets, prev, prev_token, token

    def _restore_warm_target(
        self,
        pool: _Pool,
        *,
        expected: int,
        previous: tuple[dict[_Pool, int], int | None, object | None, object],
    ) -> None:
        """Restore ``pool`` if no teardown or newer write replaced this update."""
        owner, prev, prev_token, token = previous
        wanted = expected if expected > 0 else None
        with self._lock:
            if (
                self._warm_targets is not owner
                or self._warm_target_tokens_owner is not owner
                or self._warm_target_tokens.get(pool) is not token
                or owner.get(pool) != wanted
            ):
                return
            if prev is not None:
                owner[pool] = prev
            else:
                owner.pop(pool, None)
            if prev_token is not None:
                self._warm_target_tokens[pool] = prev_token
            else:
                self._warm_target_tokens.pop(pool, None)

    def _set_warm_targets(self, targets: dict[_Pool, int]) -> None:
        """Record the warm replicas asked for per pool; 0 drops the pool."""
        with self._lock:
            cur = self._warm_targets
            if self._warm_target_tokens_owner is not cur:
                self._warm_target_tokens = {}
                self._warm_target_tokens_owner = cur
            for pool, rep in targets.items():
                if rep > 0:
                    cur[pool] = rep
                    self._warm_target_tokens[pool] = object()
                else:
                    cur.pop(pool, None)
                    self._warm_target_tokens.pop(pool, None)

    def _pool_readiness(self) -> dict[_PoolKey, PoolReadiness]:
        """Ready and target counts of every pool key warmed since the last
        teardown, summed over its egress-policy pools (FL-26, FL-86)."""
        with self._lock:
            targets = dict(self._warm_targets)
        return _readiness_per_image({
            (img, key): (self.pool_size(img, egress_policy=key), t)
            for (img, key), t in targets.items()
        })

    def wait_pools_ready(
        self, timeout_s: float, poll_s: float = 0.5
    ) -> dict[_PoolKey, PoolReadiness]:
        """Wait until each pool of each warmed image holds its target replicas (FL-14, FL-26).

        The targets are the replicas the last ``setup``, ``warm_images``,
        ``warm_image`` or ``set_pool_replicas`` asked for per pool (an image
        and an egress policy). Returns once every pool is ready, or at
        ``timeout_s``, with the ready and target counts per image (FL-15): an
        image's ``ready`` sums each pool's ready count capped at its target,
        and its ``target`` sums the targets. It raises nothing at the timeout
        and starts no warm-up. An image whose backend cannot count a pool
        (``ready`` is None) does not hold the wait.
        An acquire takes its sandbox out of the pool, so call it before
        acquiring.
        """
        timeout_s, poll_s = _wait_args(timeout_s, poll_s)
        deadline = time.monotonic() + max(0.0, timeout_s)
        while True:
            readiness = self._pool_readiness()
            remaining = deadline - time.monotonic()
            if remaining <= 0 or all(r.met or r.ready is None for r in readiness.values()):
                return readiness
            time.sleep(min(poll_s, remaining))

    def acquired_count(self, image: _PoolKey, *, egress_policy: EgressPolicy | None = None) -> int:
        """Sandboxes this fleet has acquired for ``image`` (or a
        ``SnapshotPoolKey``) so far, warm or cold, for tasks of
        ``egress_policy``'s key (None: the fleet's default policy, or tasks
        without a policy) (FL-25, FL-31, FL-86).

        A monotonic counter: callers take differences between two reads.
        """
        key = _egress_policy_key(self._effective_policy(egress_policy))
        with self._lock:
            return self._acquired[(image, key)]

    def _count_acquire(self, task: Task, *, source_snapshot: str | None = None) -> None:
        pool_id: _PoolKey = (
            SnapshotPoolKey(source_snapshot) if source_snapshot is not None else task.image
        )
        pool = (pool_id, _egress_policy_key(self._effective_policy(task.egress_policy)))
        with self._lock:
            self._acquired[pool] += 1

    def pool_size(self, image: _PoolKey, *, egress_policy: EgressPolicy | None = None) -> int | None:
        """Idle warm replicas in the image or snapshot pool of ``egress_policy``
        (None: the pool of the fleet's default policy, or of tasks without a
        policy); None when the driver cannot tell (FL-86)."""
        if isinstance(image, SnapshotPoolKey):
            pool_size_fn = getattr(self.backend, "pool_size", None)
            if pool_size_fn is None or not _accepts_kwarg(pool_size_fn, "source_snapshot"):
                return None
            return pool_size_fn(
                "",
                rootfs_image=None,
                source_snapshot=image.source_snapshot,
                **_egress_kwargs(self._effective_policy(egress_policy)),
            )
        entry = self._image_to_template.get(image)
        if entry is None:
            return 0
        template_id, rootfs_image = entry
        return self.backend.pool_size(template_id, rootfs_image=rootfs_image,
                                      **_egress_kwargs(self._effective_policy(egress_policy)))

    def acquire(
        self,
        task: Task | str | Sequence[Task | str],
        timeout_s: float | None = None,
        *,
        source_snapshot: str | None = None,
    ) -> SandboxHandle | list[SandboxHandle]:
        """Acquire one or more live sandboxes bound to tasks.

        If a list or tuple of tasks is given, returns a list of SandboxHandle.
        Otherwise returns a single SandboxHandle. Sequence acquires are
        all-or-nothing (regardless of whether ``max_running_per_pool`` is set):
        if any acquisition fails or is interrupted, already-acquired handles are
        released before re-raising. A sequence larger than a pool's
        ``max_running_per_pool`` cap will time out waiting for a slot and roll
        back.

        When ``source_snapshot`` is set, each sandbox is created from that
        snapshot or claimed from its matching snapshot-keyed warm pool,
        bypassing image-template derivation and image warm pools (FL-81).
        """
        _validate_source_snapshot(source_snapshot)
        if isinstance(task, (list, tuple)):
            acquired: list[SandboxHandle] = []
            try:
                for t in task:
                    acquired.append(
                        self._acquire_one(
                            t, timeout_s=timeout_s, **_snapshot_kwargs(source_snapshot)
                        )
                    )
            except BaseException:
                pending_interrupt: BaseException | None = None
                for h in acquired:
                    try:
                        self.release(h)
                    except Exception:
                        logger.warning(
                            "Failed to release sandbox %s after batch acquire error",
                            h.sandbox_id,
                            exc_info=True,
                        )
                    except BaseException as interrupt:
                        if pending_interrupt is None:
                            pending_interrupt = interrupt
                if pending_interrupt is not None:
                    raise pending_interrupt
                raise
            return acquired
        return self._acquire_one(task, timeout_s=timeout_s, **_snapshot_kwargs(source_snapshot))

    def _acquire_one(
        self,
        task: Task | str,
        timeout_s: float | None = None,
        *,
        source_snapshot: str | None = None,
    ) -> SandboxHandle:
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
            self._obs.phase("acquire", backend=self.backend_label, family=repo_family(task_obj)),
            metrics.fault_phase_scope(FAULT_PHASE_BEFORE_EPISODE),
            metrics.track_fault_operation("acquire") as outer_acquire,
        ):
            try:
                return self._acquire_task(task_obj, timeout_s, **_snapshot_kwargs(source_snapshot))
            except BaseException as exc:
                if outer_acquire:
                    try:
                        metrics.record_client_fault("acquire", exc, FAULT_PHASE_BEFORE_EPISODE)
                    except Exception:
                        logger.debug(
                            "Failed to record fault telemetry for acquire", exc_info=True
                        )
                raise

    def _resolve_worker_selector(self, rootfs_image: str | None) -> dict[str, str] | None:
        """Resolve the effective worker selector for ``rootfs_image``."""
        if hasattr(self.backend, "worker_selector_for"):
            selector = self.backend.worker_selector_for(rootfs_image)
            return dict(selector) if selector else None
        merged = dict(self.config.node_selector)
        if rootfs_image:
            merged.update(self.config.placement.get(rootfs_image, {}))
        return merged or None

    def _placement_for_selector(
        self, selector: Mapping[str, str] | None
    ) -> tuple[str, int | None]:
        """Resolve canonical placement pool key and effective running cap for ``selector``."""
        pool_key = format_placement_pool(selector)
        limit = resolve_pool_limit(self.config.max_running_per_pool, pool_key, selector)
        return pool_key, limit

    def _placement_pool_and_limit(self, rootfs_image: str | None) -> tuple[str, int | None]:
        """Resolve canonical placement pool key and effective running cap for ``rootfs_image``."""
        return self._placement_for_selector(self._resolve_worker_selector(rootfs_image))

    def _fork_worker_selector(
        self,
        source: SandboxHandle | str,
        worker_selector: dict[str, str] | None,
    ) -> dict[str, str]:
        """Resolve the placement selector of forked copies when pool limits are enabled."""
        if worker_selector:
            return dict(worker_selector)
        if isinstance(source, SandboxHandle):
            if source._worker_selector is not None:
                return dict(source._worker_selector)
            rootfs = (
                None
                if source.task.template or source.task.image in self.config.image_templates
                else (source.task.image or None)
            )
            return self._resolve_worker_selector(rootfs) or {}
        # ForkEnvironment from source_snapshot uses an empty selector when unset.
        return {}

    def _make_handle(
        self,
        raw_inst: RawSandboxInstance,
        task_obj: Task,
        runtime: RuntimeGuestHook,
        data_plane: DataPlaneEndpoint | None,
        *,
        claim_source: str,
        pool_lease: int | None,
        acquire_started_at: float | None,
        recyclable: bool,
        worker_selector: dict[str, str] | None,
    ) -> SandboxHandle:
        def _on_release(h: SandboxHandle) -> None:
            with self._pool_limiter._lock:
                if self._active_handles.get(id(h)) is h:
                    self._active_handles.pop(id(h), None)
                self._pool_limiter.release(pool_lease)

        return SandboxHandle(
            sandbox_id=raw_inst.instance_id,
            endpoint=data_plane.address if data_plane else raw_inst.endpoint,
            task=task_obj,
            run_id=self.run_id,
            backend=self.backend,
            runtime=runtime,
            data_plane=data_plane,
            default_timeout_s=self.config.step_timeout_s,
            tracer=self._tracer,
            claim_source=claim_source,
            _on_release=_on_release,
            _acquire_started_at=acquire_started_at,
            _recyclable=recyclable,
            _fleet_config=self.config,
            _recycle_count=raw_inst.recycle_count,
            _claimed_instance=raw_inst,
            _prepare_snapshot_labels=self._prepare_snapshot_labels,
            _on_snapshot=self._record_snapshot,
            _worker_selector=worker_selector,
        )

    def _prepare_snapshot_labels(
        self, labels: Mapping[str, str] | None, shared: bool
    ) -> dict[str, str] | None:
        if labels is not None and not isinstance(labels, Mapping):
            raise ValidationError(
                f"labels must be a mapping or None, got {type(labels).__name__}"
            )
        copied = dict(labels) if labels is not None else None
        if self.config.label_environments and not shared:
            base = copied if copied is not None else {}
            validate_custom_fleet_labels(base, check_limits=True)
            assert self._owner is not None
            return {
                **base,
                FLEET_RUN_ID_LABEL: self._run_id,
                FLEET_OWNER_LABEL: self._owner,
            }
        return copied

    def _evict_cached_snapshot_locked(self, name: Any) -> None:
        if not isinstance(name, str):
            return
        stale_keys = [
            key for key, info in list(self._task_snapshot_cache.items()) if info.id == name
        ]
        for key in stale_keys:
            self._task_snapshot_cache.pop(key, None)

    def _get_cached_task_snapshot_locked(self, key: _TaskSnapshotKey) -> SnapshotInfo | None:
        """Return an unaliased live cached snapshot, evicting an expired entry.

        Caller must hold ``_snapshot_lock``. Keeps ``_owned_snapshots`` intact
        so ``teardown()`` still deletes an expired tag the server has not swept.
        """
        cached = self._task_snapshot_cache.get(key)
        if cached is None:
            return None
        if _snapshot_is_expired(cached):
            if self._task_snapshot_cache.get(key) is cached:
                self._task_snapshot_cache.pop(key, None)
            return None
        return _copy_snapshot_info(cached)

    def _cache_task_snapshot_locked(
        self,
        key: _TaskSnapshotKey,
        stored: SnapshotInfo,
        created_gen: int | None,
    ) -> None:
        """Cache ``stored`` while unexpired and still tracked at ``created_gen``."""
        if (
            created_gen is not None
            and isinstance(stored.id, str)
            and not _snapshot_is_expired(stored)
            and self._owned_snapshots.get(stored.id) == created_gen
        ):
            self._task_snapshot_cache[key] = stored

    def _record_snapshot(self, name: Any, shared: bool) -> None:
        if not isinstance(name, str):
            return
        with self._snapshot_lock:
            if shared:
                self._owned_snapshots.pop(name, None)
            else:
                self._snapshot_seq += 1
                self._owned_snapshots[name] = self._snapshot_seq
            self._evict_cached_snapshot_locked(name)

    def _snapshot_gen(self, name: Any) -> int | None:
        if not isinstance(name, str):
            return None
        with self._snapshot_lock:
            return self._owned_snapshots.get(name)

    def _forget_snapshot(self, name: Any, *, expected_gen: int | None) -> None:
        if not isinstance(name, str):
            return
        with self._snapshot_lock:
            if self._owned_snapshots.get(name) != expected_gen:
                return
            self._owned_snapshots.pop(name, None)
            self._evict_cached_snapshot_locked(name)

    def _prepare_ensure_task_snapshot(
        self,
        task: Any,
        name: Any,
        labels: Mapping[str, str] | None,
        time_to_live: float | timedelta | None,
    ) -> tuple[
        Callable[..., Any],
        _TaskSnapshotKey,
        dict[str, str] | None,
        float | timedelta | None,
    ]:
        hook = self.config.task_setup_snapshot
        if hook is None:
            raise ValidationError("FleetConfig.task_setup_snapshot is not configured")
        if not isinstance(task, Task):
            raise ValidationError(f"task must be a Task, got {type(task).__name__}")
        if name is not None:
            if not isinstance(name, str) or not name:
                raise ValidationError(f"name must be a non-empty str or None, got {name!r}")
            if not _DNS1123_LABEL.fullmatch(name):
                raise ValidationError(f"name {name!r} must be a DNS-1123 label")
            if name.startswith("fork-"):
                raise ValidationError(
                    f"name {name!r} must not start with 'fork-' (reserved for internal fork tags)"
                )
        caller_labels: dict[str, str] | None = None
        if labels is not None:
            if not isinstance(labels, Mapping):
                raise ValidationError(
                    f"labels must be a mapping or None, got {type(labels).__name__}"
                )
            try:
                caller_labels = dict(labels)
            except TypeError as e:
                raise ValidationError(f"labels must be a mapping of string keys: {e}") from e
        # Validate the copied labels before acquiring. Pass the unmerged copy to
        # handle.snapshot so it merges run labels once.
        if self.config.label_environments:
            self._prepare_snapshot_labels(caller_labels, shared=False)
        elif caller_labels is not None:
            _validate_server_labels(caller_labels)
        effective_ttl = (
            self.config.task_setup_snapshot_ttl_s if time_to_live is None else time_to_live
        )
        _validate_snapshot_ttl(effective_ttl)
        key: _TaskSnapshotKey = (task.id, task.image, task.template)
        return hook, key, caller_labels, effective_ttl

    def running_per_pool(self) -> dict[str, int]:
        """Snapshot of currently reserved/checked-out slot counts per placement pool.

        Lists only capped, non-zero pools keyed by canonical sorted selector
        (or ``"default"`` for an empty selector). Returns ``{}`` when
        ``max_running_per_pool`` is ``None`` or no capped pool has reservations.
        """
        return self._pool_limiter.running_counts()

    def _acquire_task(
        self,
        task_obj: Task,
        timeout_s: float | None,
        *,
        source_snapshot: str | None = None,
    ) -> SandboxHandle:
        to_s = timeout_s or self.config.acquire_timeout_s
        need_features = self.config.time_to_live_s is not None or self.config.label_environments
        feature_check_start = time.monotonic()
        self._ensure_server_features(timeout_s=to_s)
        remaining_to_s = to_s
        if need_features:
            remaining_to_s = to_s - (time.monotonic() - feature_check_start)
            if remaining_to_s <= 0:
                msg = f"Timed out acquiring sandbox for task {task_obj.id} after {to_s:g}s"
                raise SandboxStartError(msg) from TimeoutError(msg)
        # ttfi starts when the caller asked for a sandbox: before the strategy's
        # slot wait, which ran already and left its length in the context.
        acquire_started_at = time.monotonic() - (current_slot_wait_s.get() or 0.0)
        egress = _egress_kwargs(self._effective_policy(task_obj.egress_policy))
        if source_snapshot is not None:
            _require_source_snapshot_support(self.backend, self.backend.acquire, source_snapshot)
            template_id = ""
            rootfs_image = None
        elif task_obj.template:
            template_id = task_obj.template
            rootfs_image = None
        else:
            template_id, rootfs_image = self._ensure_template_for_image(task_obj.image)
        extra = {**egress, **_snapshot_kwargs(source_snapshot)}

        pool_lease: int | None = None
        pool_key: str | None = None
        pool_limit: int | None = None
        handle_selector: dict[str, str] | None = None
        waited_for_slot = False
        slot_wait_start = 0.0
        if self.config.max_running_per_pool is not None:
            resolved = self._resolve_worker_selector(rootfs_image)
            handle_selector = resolved if resolved is not None else {}
            pool_key, pool_limit = self._placement_for_selector(resolved)
            if pool_limit is not None:
                slot_wait_start = time.monotonic()
                pool_lease, waited_for_slot = self._pool_limiter.acquire_sync(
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
            with task_context(
                run_id=self.run_id, instance=task_obj.id, image=task_obj.image
            ):
                raw_inst = self.backend.acquire(
                    template_id, self.run_id, timeout_s=remaining_to_s, rootfs_image=rootfs_image, **extra
                )
        except BaseException:
            self._pool_limiter.release(pool_lease)
            raise

        runtime = None
        handle = None
        try:
            register_env_meta(
                raw_inst.instance_id,
                instance=task_obj.id,
                image=task_obj.image,
                run_id=self.run_id,
            )
            if self.backend_label == "mock" and is_trace_mode():
                record_trace_event(
                    "create",
                    env=raw_inst.instance_id,
                    dur_ms=0.0,
                    ok=True,
                    run=self.run_id,
                    instance=task_obj.id,
                    image=task_obj.image,
                )
            self._count_acquire(task_obj, source_snapshot=source_snapshot)
            runtime, data_plane = self._build_runtime(raw_inst)
            if isinstance(runtime, SubstrateEnvClientRuntime):
                runtime._probe_initial()
            claim_source = str(raw_inst.metadata.get("claim_source", "direct"))
            recyclable = (
                True
                if source_snapshot is None
                else bool(raw_inst.metadata.get("recyclable", claim_source == "warm_pool"))
            )
            handle = self._make_handle(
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

            with self._pool_limiter._lock:
                self._pool_limiter.mark_active(pool_lease)
                self._active_handles[id(handle)] = handle
        except BaseException:
            if handle is not None:
                with self._pool_limiter._lock:
                    if self._active_handles.get(id(handle)) is handle:
                        self._active_handles.pop(id(handle), None)
            try:
                if runtime is not None:
                    try:
                        runtime.close()
                    except Exception:
                        logger.warning(
                            "Failed to close runtime for %s after acquire setup error",
                            raw_inst.instance_id,
                            exc_info=True,
                        )
                try:
                    self.backend.release(raw_inst.instance_id, recycle=False)
                except Exception:
                    logger.warning(
                        "Failed to release sandbox %s after runtime setup error",
                        raw_inst.instance_id,
                        exc_info=True,
                    )
            finally:
                self._pool_limiter.release(pool_lease)
            raise
        return handle

    def fork(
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
        """Fork a live ``SandboxHandle`` or snapshot name into registered handles (FL-82).

        See :meth:`fork_with_snapshot` for full semantics, including
        ``snapshot_id`` ownership, labels, and time-to-live behavior.
        """
        return self.fork_with_snapshot(
            source,
            count,
            ids=ids,
            id_prefix=id_prefix,
            snapshot_id=snapshot_id,
            snapshot_time_to_live=snapshot_time_to_live,
            worker_selector=worker_selector,
        ).handles

    def fork_with_snapshot(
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
        """Fork a live ``SandboxHandle`` or snapshot name and return ``FleetForkResult`` (FL-82).

        Registers every returned handle for ``release``, ``release_all``,
        ``teardown``, and ``RunReport``, and records a ``fork`` phase on
        ``Observer``. Calling ``recycle`` on a forked handle deletes it instead
        of pooling it. ``ForkEnvironment`` creates copies with no labels and no
        environment deadline, so copies do not enter TTL renewal and are
        invisible to ``reap_by_label``. A named snapshot created via
        ``snapshot_id`` is caller-managed and spared by ``teardown``; set
        ``snapshot_time_to_live`` or call ``delete_snapshot`` to remove it.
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
        fork_fn = getattr(self.backend, "fork", None)
        if fork_fn is None:
            raise NotImplementedError(f"{type(self.backend).__name__} does not support fork")

        with self._obs.phase("fork", backend=self.backend_label, family=family):
            to_s = self.config.acquire_timeout_s
            remaining_to_s = to_s
            if self.config.time_to_live_s is not None:
                # Configure TTL on a caller-passed driver before fork owns a copy
                # so a later or concurrent acquire can still enable TTL.
                feature_check_start = time.monotonic()
                self._ensure_server_features(timeout_s=to_s)
                remaining_to_s = to_s - (time.monotonic() - feature_check_start)
                if remaining_to_s <= 0:
                    msg = f"Timed out forking sandbox after {to_s:g}s"
                    raise SandboxStartError(msg) from TimeoutError(msg)
            fork_started_at = time.monotonic()
            pool_leases: list[int] = []
            pool_limit: int | None = None
            fork_selector: dict[str, str] | None = None
            raw_list: list[RawSandboxInstance] = []
            built_runtimes: list[tuple[str, RuntimeGuestHook]] = []
            handles: list[SandboxHandle] = []
            if self.config.max_running_per_pool is not None:
                fork_selector = self._fork_worker_selector(source, selector_copy)
                pool_key, pool_limit = self._placement_for_selector(fork_selector or None)
                if pool_limit is not None and valid_count:
                    pool_leases, _ = self._pool_limiter.acquire_many_sync(
                        pool_key, pool_limit, expected_count, remaining_to_s
                    )
            try:
                raw_insts, source_tag = fork_fn(
                    self.run_id,
                    count,
                    source_environment_id=source_env_id,
                    source_snapshot=source_snapshot,
                    ids=id_list,
                    id_prefix=id_prefix,
                    snapshot_id=snapshot_id,
                    snapshot_time_to_live=snapshot_time_to_live,
                    worker_selector=selector_copy,
                )
            except BaseException:
                for lid in pool_leases:
                    self._pool_limiter.release(lid)
                raise

            try:
                for raw_inst in raw_insts:
                    raw_list.append(raw_inst)
                if snapshot_id:
                    self._record_snapshot(source_tag, shared=True)
                    if snapshot_id != source_tag:
                        self._record_snapshot(snapshot_id, shared=True)
                if pool_limit is not None:
                    if len(raw_list) > len(pool_leases):
                        raise SandboxProtocolError(
                            f"fork returned {len(raw_list)} sandboxes with "
                            f"{len(pool_leases)} reserved pool slots"
                        )
                    if len(raw_list) < len(pool_leases):
                        for lid in pool_leases[len(raw_list) :]:
                            self._pool_limiter.release(lid)
                        pool_leases = pool_leases[: len(raw_list)]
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
                        run_id=self.run_id,
                    )
                    if self.backend_label == "mock" and is_trace_mode():
                        record_trace_event(
                            "create",
                            env=raw_inst.instance_id,
                            dur_ms=0.0,
                            ok=True,
                            run=self.run_id,
                            instance=copy_task.id,
                            image=copy_task.image,
                        )
                    runtime, data_plane = self._build_runtime(raw_inst)
                    built_runtimes.append((raw_inst.instance_id, runtime))
                    if isinstance(runtime, SubstrateEnvClientRuntime):
                        runtime._probe_initial()
                    claim_source = str(raw_inst.metadata.get("claim_source", "direct"))
                    lease = pool_leases[idx] if pool_leases else None
                    handles.append(
                        self._make_handle(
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
                with self._pool_limiter._lock:
                    for idx, h in enumerate(handles):
                        if pool_leases:
                            self._pool_limiter.mark_active(pool_leases[idx])
                        self._active_handles[id(h)] = h
            except BaseException:
                if handles:
                    with self._pool_limiter._lock:
                        for h in handles:
                            if self._active_handles.get(id(h)) is h:
                                self._active_handles.pop(id(h), None)
                pending_interrupt: BaseException | None = None
                try:
                    for inst_id, rt in built_runtimes:
                        try:
                            rt.close()
                        except Exception:
                            logger.warning(
                                "Failed to close runtime for %s after fork setup error",
                                inst_id,
                                exc_info=True,
                            )
                        except BaseException as interrupt:
                            if pending_interrupt is None:
                                pending_interrupt = interrupt
                    for raw_inst in raw_list:
                        inst_id = getattr(raw_inst, "instance_id", None)
                        if inst_id is None:
                            continue
                        try:
                            self.backend.release(inst_id, recycle=False)
                        except Exception:
                            logger.warning(
                                "Failed to release sandbox %s after fork setup error",
                                inst_id,
                                exc_info=True,
                            )
                        except BaseException as interrupt:
                            if pending_interrupt is None:
                                pending_interrupt = interrupt
                finally:
                    for lid in pool_leases:
                        self._pool_limiter.release(lid)
                if pending_interrupt is not None:
                    raise pending_interrupt
                raise
            return FleetForkResult(handles=handles, source_tag=source_tag)

    def list_snapshots(
        self,
        *,
        label_selector: Mapping[str, str] | None = None,
        include_internal: bool = False,
        page_size: int = 0,
        page_token: str = "",
    ) -> SnapshotPage:
        """Return one page of snapshots through ``BackendDriver`` (FL-83)."""
        list_fn = getattr(self.backend, "list_snapshots", None)
        if list_fn is None:
            raise NotImplementedError(f"{type(self.backend).__name__} does not support snapshots")
        return list_fn(
            label_selector=label_selector,
            include_internal=include_internal,
            page_size=page_size,
            page_token=page_token,
        )

    def delete_snapshot(self, name: str, *, force: bool = False) -> None:
        """Delete snapshot ``name`` through ``BackendDriver`` (FL-83).

        Propagates ``FailedPreconditionError`` and ``NotFoundError``. On
        success or ``NotFoundError``, drops ``name`` from run-owned teardown
        tracking and evicts any matching ``ensure_task_snapshot`` cache entry.
        """
        delete_fn = getattr(self.backend, "delete_snapshot", None)
        if delete_fn is None:
            raise NotImplementedError(f"{type(self.backend).__name__} does not support snapshots")
        expected_gen = self._snapshot_gen(name)
        try:
            delete_fn(name, force=force)
        except NotFoundError:
            self._forget_snapshot(name, expected_gen=expected_gen)
            raise
        self._forget_snapshot(name, expected_gen=expected_gen)

    def ensure_task_snapshot(
        self,
        task: Task,
        *,
        name: str | None = None,
        labels: Mapping[str, str] | None = None,
        time_to_live: float | timedelta | None = None,
    ) -> SnapshotInfo:
        """Run ``FleetConfig.task_setup_snapshot`` once per task key and cache the snapshot (FL-110).

        Deduplicates concurrent callers by ``(task.id, task.image, task.template)``.
        Runs the synchronous hook on the caller thread, saves the snapshot with
        ``handle.snapshot(..., shared=False)``, and releases the setup handle
        before returning. Raises ``TypeError`` (after closing the coroutine) if
        the hook returns an awaitable. Validates ``task``, ``name`` (DNS-1123
        label without ``fork-`` prefix), ``labels`` (EM-4 limits: at most 30
        non-reserved entries with ``label_environments=True``, or 32 without),
        and ``time_to_live`` (``0`` or ``[1e-6, MAX_TIME_TO_LIVE_S]`` seconds)
        with ``ValidationError`` before acquiring. An explicit ``time_to_live``
        (including ``0``) overrides ``FleetConfig.task_setup_snapshot_ttl_s``.
        A snapshot whose ``expire_time`` is at or before the current UTC time
        (naive datetimes treated as UTC) skips caching, or is evicted on lookup
        and recreated through the per-key setup path. Its old ID stays tracked
        for ``teardown()`` in case the server has not swept it yet.
        """
        hook, key, caller_labels, effective_ttl = self._prepare_ensure_task_snapshot(
            task, name, labels, time_to_live
        )
        with self._snapshot_lock:
            cached = self._get_cached_task_snapshot_locked(key)
            if cached is not None:
                return cached
            inflight = self._task_snapshot_inflight.get(key)
            if inflight is None:
                inflight = _InFlightTaskSnapshot()
                self._task_snapshot_inflight[key] = inflight
                is_leader = True
            else:
                is_leader = False

        if not is_leader:
            inflight.event.wait()
            if inflight.error is not None:
                raise inflight.error
            assert inflight.result is not None
            return _copy_snapshot_info(inflight.result)

        stored: SnapshotInfo | None = None
        created_gen: int | None = None
        err: BaseException | None = None
        try:
            snap_name = name if name is not None else _default_task_snapshot_name(task)
            handle = self.acquire(task)
            assert isinstance(handle, SandboxHandle)
            body_failed = False
            try:
                result = hook(task, handle)
                if inspect.isawaitable(result):
                    _close_awaitable(result)
                    raise TypeError(
                        "FleetConfig.task_setup_snapshot returned an awaitable on "
                        "SandboxFleet; use AsyncSandboxFleet for async hooks"
                    )
                info = handle.snapshot(
                    snap_name,
                    time_to_live=effective_ttl,
                    labels=caller_labels,
                    shared=False,
                )
                created_gen = self._snapshot_gen(info.id)
                stored = _copy_snapshot_info(info)
            except BaseException:
                body_failed = True
                raise
            finally:
                try:
                    self.release(handle)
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
        except BaseException as exc:
            err = exc
            raise
        finally:
            with self._snapshot_lock:
                try:
                    if err is None and stored is not None:
                        self._cache_task_snapshot_locked(key, stored, created_gen)
                        inflight.result = stored
                    else:
                        inflight.error = err
                except BaseException as fin_exc:
                    if inflight.result is None and inflight.error is None:
                        inflight.error = fin_exc
                    raise
                finally:
                    if self._task_snapshot_inflight.get(key) is inflight:
                        self._task_snapshot_inflight.pop(key, None)
                    inflight.event.set()
        assert stored is not None
        return _copy_snapshot_info(stored)

    def _delete_owned_snapshots(self) -> dict[str, str]:
        """Delete tracked run-owned snapshots with ``force=False`` (FL-84)."""
        with self._snapshot_lock:
            targets = list(self._owned_snapshots.items())
        if not targets:
            return {}
        failures: dict[str, str] = {}
        delete_fn = getattr(self.backend, "delete_snapshot", None)
        with metrics.suppress_client_faults():
            for snap_id, gen in targets:
                if self._snapshot_gen(snap_id) != gen:
                    continue
                try:
                    if delete_fn is None:
                        raise NotImplementedError(
                            f"{type(self.backend).__name__} does not support snapshots"
                        )
                    delete_fn(snap_id, force=False)
                except NotFoundError:
                    self._forget_snapshot(snap_id, expected_gen=gen)
                except Exception as e:
                    msg = f"{type(e).__name__}: {e}"
                    failures[snap_id] = msg
                    logger.warning(
                        "Failed to delete run-owned snapshot %s during teardown: %s",
                        snap_id,
                        msg,
                    )
                else:
                    self._forget_snapshot(snap_id, expected_gen=gen)
        return failures

    def _build_runtime(
        self, raw_inst: RawSandboxInstance
    ) -> tuple[RuntimeGuestHook, DataPlaneEndpoint | None]:
        """Build the RuntimeGuestHook from this sandbox's own data-plane coordinates."""
        if hasattr(self.backend, "build_runtime"):
            return self.backend.build_runtime(raw_inst, data_plane=self.config.data_plane)

        name = self.config.data_plane
        ep = raw_inst.data_planes.get(name) or raw_inst.data_planes.get("ate_env")
        client = getattr(self.backend, "client", None)
        loop_runner = getattr(self.backend, "_loop_runner", None)
        return SubstrateEnvClientRuntime(
            env_id=raw_inst.instance_id,
            endpoint=ep.address if ep else raw_inst.endpoint,
            atespace=self.config.tenancy or "ate-env",
            client=client,
            loop_runner=loop_runner,
            tracer_config=self._tracer_config,
        ), ep

    def release(self, handle: SandboxHandle | Sequence[SandboxHandle]) -> None:
        """Release sandbox instance(s) back to backend and close runtime(s)."""
        for h in handle if isinstance(handle, (list, tuple)) else (handle,):
            self._release_one(h, recycle=False)

    def recycle(self, handle: SandboxHandle | Sequence[SandboxHandle]) -> None:
        """Return sandbox instance(s) to the warm pool (see SandboxHandle.recycle)."""
        for h in handle if isinstance(handle, (list, tuple)) else (handle,):
            self._release_one(h, recycle=True)

    def _release_one(self, h: SandboxHandle, recycle: bool) -> bool:
        """Release or recycle one handle; returns whether this call did it.

        A handle that is released already, or being released, records no
        phase and no trace event.
        """
        return h._release_sync(recycle=recycle, phase=self._release_phase)

    @contextmanager
    def _release_phase(self, h: SandboxHandle, recycle: Callable[[], bool]) -> Iterator[None]:
        """Record the recycle argument sent to the backend. A guest error
        during the release cannot change an action already in flight."""
        def action() -> str:
            return "recycle" if recycle() else "release"

        # Keep phase(name, *, backend, family) compatible with observer wrappers.
        token = self._obs._recycle_action.set(action if recycle() else None)
        try:
            with self._obs.phase(action(), backend=self.backend_label, family=repo_family(h.task)):
                yield
                if self.backend_label == "mock" and is_trace_mode():
                    record_trace_event(
                        "suspend" if action() == "recycle" else "delete",
                        env=h.sandbox_id,
                        dur_ms=0.0,
                        ok=True,
                        run=self.run_id,
                        instance=h.task.id if h.task else None,
                        image=h.task.image if h.task else None,
                    )
        finally:
            self._obs._recycle_action.reset(token)

    def teardown(self, verify: bool = False) -> TeardownReport | None:
        """Teardown all resources provisioned by this fleet's run_id.

        After reaping environments and warm pools, deletes run-owned
        (``shared=False``) snapshots with ``force=False`` and spares
        ``shared=True`` snapshots (FL-84). ``NotFoundError`` counts as already
        gone, and individual delete failures are logged once and kept tracked
        for a later ``teardown()``. If the reap raises, snapshots stay tracked
        and are not deleted.

        With ``verify=True``, returns a TeardownReport of the environments
        that the reaps of the run targeted and that still exist (FL-18), plus
        ``snapshot_delete_failures``. When the reap raises, the verify still
        runs: its report is attached to the raised error as
        ``teardown_report``, and the error is raised as before. When that
        verify raises too, its error is attached as ``teardown_report_error``
        instead. A backend that cannot verify raises NotImplementedError after
        the reap, which is then complete.
        """
        with self._pool_limiter._lock:
            pre_reap_handles = dict(self._active_handles)
            pre_reap_leases = self._pool_limiter.snapshot_active_leases()
        snapshot_failures: dict[str, str] = {}
        reaped = False
        try:
            with self._obs.phase("teardown", backend=self.backend_label):
                self.backend.reap(self.run_id)
                reaped = True
                # Remove only handles and leases that existed before reap started,
                # holding strong references across reap so CPython cannot reuse
                # id(h) for a newly acquired handle. Uses _pool_limiter._lock
                # (an RLock) instead of _lock so a signal handler running teardown()
                # on the main thread while that thread holds _lock never deadlocks.
                with self._pool_limiter._lock:
                    for hid, h in pre_reap_handles.items():
                        if self._active_handles.get(hid) is h:
                            self._active_handles.pop(hid, None)
                    self._pool_limiter.release_active(pre_reap_leases)
                snapshot_failures = self._delete_owned_snapshots()
            self._unregister_hooks()
        except Exception as e:
            if not reaped and verify:
                try:
                    e.teardown_report = self.backend.verify_teardown(self.run_id)  # type: ignore[attr-defined]
                except Exception as verify_error:
                    e.teardown_report_error = verify_error  # type: ignore[attr-defined]
            raise
        finally:
            self._obs.warm_reset()
            # The next setup() or run() warms again. Replaced without _lock,
            # as _active_handles above.
            self._preflight_for = None
            self._warm_targets = {}
        if verify:
            report = self.backend.verify_teardown(self.run_id)
            if snapshot_failures:
                return dataclasses.replace(report, snapshot_delete_failures=snapshot_failures)
            return report
        return None

    def run(self, process_fn: Callable[[Task, SandboxHandle], Any],
            concurrency: int | None = None) -> list[Any]:
        """Execute all tasks using the configured strategy.

        The run's RunReport is available as ``fleet.report`` afterwards;
        ``fleet.report.summary()`` gives the table (logged only at DEBUG).
        """
        strat_fn = STRATEGIES.get(self.config.strategy)
        if not strat_fn:
            raise ValueError(f"Unknown strategy: {self.config.strategy}")
        self._register_hooks()
        c = concurrency or min(self.config.max_concurrent, len(self._tasks))
        with self._obs.run(self.config.strategy, backend=self.backend_label) as report:
            self.report = report
            report.environment = self.describe_environment(concurrency=max(1, c))
            self._in_run_ttl_scope = True
            self._ttl_warned_in_run = False
            try:
                if self._tasks and (self.config.preflight or self.config.strategy == "none"):
                    self._ensure_server_features()
                if self.config.preflight:
                    self._preflight_images(report)
                if self.config.strategy == "none" and self._tasks:
                    with self._lock:
                        warm = sum(self._warm_targets.values())
                    self._warn_ttl_capacity(max(max(1, c), warm))
                # The strategy can call setup() (naive does): the pass stays
                # reusable until the strategy ends, so setup() does not make
                # a second one when this one was short or had nothing to warm.
                results = strat_fn(self, process_fn, max(1, c))
            finally:
                self._in_run_ttl_scope = False
                self._ttl_warned_in_run = False
                if self.config.preflight:
                    self._preflight_spent()
        logger.debug("\n%s", report.summary())
        return results

    def _preflight_images(self, report: RunReport | None) -> PreflightCoverage | None:
        """``FleetConfig.preflight``: put the loaded tasks' images on the nodes
        their environments can land on, before the pools and the strategy,
        through the backend's ``preflight_images`` (the Substrate driver's
        goes through ate-env-api's ``WarmImage``; the mock has nothing to
        warm). The coverage lands in ``preflight_coverage`` and, from
        ``run()``, in the run report; an incomplete one is logged, and the run
        goes on with cold first boots where it is short. A pass ``setup()``
        made for the same images is not repeated by ``run()``."""
        images = self._preflight_image_list()
        if self._preflight_reused(images, report):
            return self.preflight_coverage
        self.preflight_coverage = None
        self._preflight_for = None
        try:
            with self._obs.phase("preflight_images", backend=self.backend_label):
                coverage = self.backend.preflight_images(
                    images, observer=self._obs, **self._preflight_knobs()
                )
        except PreflightError as e:
            # A pass that refuses the run (preflight_golden="fail") still
            # warmed nodes and can have left probes: record what it did.
            self._record_preflight(report, e.coverage)
            raise
        self._preflight_for = frozenset(images)
        self._record_preflight(report, coverage)
        return coverage

    def _preflight_knobs(self) -> dict[str, Any]:
        """The ``FleetConfig.preflight_*`` knobs as the keyword arguments of
        the backend's ``preflight_images``."""
        c = self.config
        return {
            "probes_per_node": c.preflight_probes_per_node,
            "max_rounds": c.preflight_rounds,
            "probe_timeout_s": c.preflight_probe_timeout_s,
            "golden_timeout_s": c.preflight_golden_timeout_s,
            "golden": c.preflight_golden,
        }

    def _preflight_reused(self, images: list[str], report: RunReport | None) -> bool:
        """True when the last pass was for these images, so this one is not
        made: also when that pass had nothing to warm (no coverage). The
        coverage it left, if any, goes into the report."""
        if self._preflight_for != frozenset(images):
            return False
        if report is not None and self.preflight_coverage is not None:
            self._record_preflight(report, self.preflight_coverage, log=False)
        return True

    def _preflight_spent(self) -> None:
        """After run() used a pass: only a complete coverage is kept for the
        next run(). A short pass, or one with nothing to warm, is made again
        then, since the cluster can have changed (pools back, goldens
        ready)."""
        coverage = self.preflight_coverage
        if coverage is None or not coverage.complete:
            self._preflight_for = None

    def _preflight_image_list(self) -> list[str]:
        """The images the pre-flight warms: those of the loaded tasks whose
        creates send a rootfs image. A task with ``Task.template`` creates
        from that template and sends no image, so its image is left out;
        the backend drops the ones routed through ``image_templates`` and
        the unpinned ones."""
        with self._lock:
            tasks = list(self._tasks)
        return list(dict.fromkeys(t.image for t in tasks if not t.template))

    def _record_preflight(
        self, report: RunReport | None, coverage: PreflightCoverage | None, *, log: bool = True
    ) -> None:
        self.preflight_coverage = coverage
        if coverage is None:
            return
        summary = {
            "run_id": coverage.run_id,
            "complete": coverage.complete,
            "clean": coverage.clean,
            "shortfall": coverage.shortfall(),
            "images": sum(len(d.images) for d in coverage.domains),
            "domains": len(coverage.domains),
            "undeleted_probes": list(coverage.undeleted_probes),
            # Time the pass's calls waited for probe slots other passes held.
            "waited_ms": sum(ic.waited_ms for d in coverage.domains for ic in d.images),
            "goldens_not_ready": sum(1 for g in coverage.goldens if not g.settled),
        }
        if report is not None:
            report.environment.setdefault(self.backend_label, {})["preflight"] = summary
        if not log:
            return
        if coverage.clean:
            logger.info(
                "image pre-flight complete: %d (image, domain) pairs over %d domains",
                summary["images"], summary["domains"],
            )
        elif coverage.complete:
            logger.warning(
                "image pre-flight complete, but %d probes were left undeleted and hold a node "
                "slot each until swept with ate-env delete: %s",
                len(coverage.undeleted_probes), ", ".join(coverage.undeleted_probes),
            )
        else:
            logger.warning(
                "image pre-flight incomplete; the run pays cold first boots where it is short: %s",
                coverage.shortfall(),
            )

    def describe_environment(self, concurrency: int | None = None) -> dict[str, dict[str, Any]]:
        """The run's environment block for the RunReport, keyed by backend."""
        info: dict[str, Any] = {"atespace": self.config.tenancy, "run_id": self.run_id}
        if self.backend_label == "substrate":
            info["endpoint"] = getattr(self.backend, "api_endpoint", self.config.endpoint)
        info.update({
            "strategy": self.config.strategy,
            "concurrency": concurrency,
            "tasks": len(self._tasks),
            "images": len(self.image_counts()),
        })
        return {self.backend_label: info}

    def _ensure_template_for_image(self, image: str) -> tuple[str, str | None]:
        with self._lock:
            if image in self._image_to_template:
                return self._image_to_template[image]
            with self._obs.phase("ensure_template", backend=self.backend_label,
                                 family=repo_family(image)):
                res: tuple[str, str | None]
                if image in self.config.image_templates:
                    res = (self.config.image_templates[image], None)
                else:
                    base = self.config.template or "default-template"
                    res = (base, image)
                self._image_to_template[image] = res
            return res

    def release_all(self) -> int:
        """Release each handed-out handle that is not yet released or recycled.

        Returns how many this call released. Every handle is tried; the first
        release error is raised after the others ran. A handle stays in the
        fleet until its release succeeds, so a later call retries the ones
        that failed, or that an interrupt left untried.
        """
        with self._pool_limiter._lock:
            handles = list(self._active_handles.values())
        errors: list[Exception] = []
        released = 0
        for h in handles:
            try:
                released += self._release_one(h, recycle=False)
            except Exception as e:  # noqa: BLE001 - raised after the others ran
                errors.append(e)
        if errors:
            raise errors[0]
        return released
