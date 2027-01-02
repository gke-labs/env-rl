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

"""Backend-agnostic ``SandboxProvider`` adapter over ``SandboxFleet`` and ``LookaheadWarmer``.

Defines the ``Sandbox``, ``SandboxProvider``, and ``WarmupController`` protocols
with no third-party or ``integrations/`` imports, alongside
``SubstrateSandboxProvider``, which adapts ``SandboxFleet`` and
``LookaheadWarmer`` (TX-35..TX-42).

Note:
    ``ate_env_rl.adapters.sandbox_provider.SubstrateSandboxProvider`` implements
    the generic ``SandboxProvider`` / ``WarmupController`` protocols in this
    module and is distinct from ``nemo_gym_substrate.SubstrateSandboxProvider``
    in ``integrations/nemo-gym``.
"""

from __future__ import annotations

import collections
import contextlib
import copy
import dataclasses
import inspect
import logging
import threading
import time
from collections.abc import Iterator, Mapping, Sequence
from typing import Any, Protocol, runtime_checkable

from ate_env_rl.lookahead import LookaheadWarmer, WarmReport
from ate_env_rl.types import EgressPolicy, ExecResult, Task, _egress_policy_key

logger = logging.getLogger(__name__)

__all__ = [
    "CleanGradeTransition",
    "ContainerSpec",
    "Sandbox",
    "SandboxProvider",
    "SandboxSpec",
    "SubstrateSandbox",
    "SubstrateSandboxProvider",
    "WarmupController",
    "release_rollout_before_grade",
]

_PUBLIC_MODES = frozenset({"public"})
_DENY_ALL_MODES = frozenset({"none", "deny-all", "deny_all", "closed"})
_SUPPORTED_MODES = _PUBLIC_MODES | _DENY_ALL_MODES
_DENY_ALL_POLICY = _egress_policy_key(EgressPolicy())
assert _DENY_ALL_POLICY is not None
_CLOSE_DRAIN_TIMEOUT_S = 0.05


@dataclasses.dataclass(frozen=True)
class ContainerSpec:
    """Container image and optional resource/command specification (TX-35).

    Resource and command fields default to ``None``, meaning "use the base
    ``ActorTemplate`` default" on Substrate.
    """

    name: str
    image: str
    cpu_request: str | None = None
    mem_request: str | None = None
    cpu_limit: str | None = None
    mem_limit: str | None = None
    command: tuple[str, ...] | None = None


@dataclasses.dataclass(frozen=True)
class SandboxSpec:
    """Backend-agnostic sandbox acquisition request (TX-35).

    ``env_vars`` and ``metadata`` are defensively copied into unaliased
    ``dict`` instances in ``__post_init__`` (``metadata`` via
    ``copy.deepcopy``, so ``metadata`` values must support ``copy.deepcopy``,
    and ``pickle`` if specs are pickled) so specs stay compatible with
    ``pickle``, ``copy.deepcopy``, ``dataclasses.asdict``, and
    ``dataclasses.astuple``. ``env_vars`` is omitted from ``repr()`` so
    secrets are not printed in logs.
    """

    task_id: str
    primary: ContainerSpec
    sidecars: tuple[ContainerSpec, ...] = ()
    workdir: str = "/testbed"
    network_mode: str = "public"
    env_vars: Mapping[str, str] = dataclasses.field(
        default_factory=dict, hash=False, repr=False
    )
    metadata: Mapping[str, Any] = dataclasses.field(default_factory=dict, hash=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "env_vars", dict(self.env_vars))
        object.__setattr__(self, "metadata", copy.deepcopy(dict(self.metadata)))

    def with_network_mode(self, network_mode: str) -> SandboxSpec:
        """Return a copy of this spec with a different ``network_mode``."""
        return dataclasses.replace(self, network_mode=network_mode)


@dataclasses.dataclass(frozen=True)
class CleanGradeTransition:
    """Client handle-order timing record for a rollout-to-grade handoff (TX-41).

    ``rollout_released_before_grade_acquire`` records client handle-release
    sequencing, not observed physical worker slot drain on the cluster. Note
    that ``SubstrateBackendDriver`` catches ``client.delete()`` errors and
    defers cleanup to ``teardown()`` / ``reap()``.
    """

    rollout_sandbox_id: str
    grade_sandbox_id: str
    rollout_released_before_grade_acquire: bool
    handle_release_s: float
    grade_acquire_s: float


@runtime_checkable
class Sandbox(Protocol):
    """Stateful sandbox acquired from and released back to a ``SandboxProvider`` (TX-35)."""

    @property
    def sandbox_id(self) -> str: ...

    def exec(
        self,
        cmd: str,
        *,
        timeout_s: float = 300.0,
        workdir: str | None = None,
        container: str | None = None,
        phase: str | None = None,
        check: bool = False,
    ) -> ExecResult: ...

    def copy_to(
        self,
        files: Mapping[str, bytes],
        *,
        container: str | None = None,
    ) -> None: ...

    def copy_from(
        self,
        path: str,
        *,
        container: str | None = None,
    ) -> bytes: ...

    def is_alive(self, timeout: float | None = None) -> bool: ...

    def reset(self) -> None: ...

    def close(self) -> None: ...


@runtime_checkable
class WarmupController(Protocol):
    """Optional warm-pool controller for backends that support lookahead warming (TX-35)."""

    def warm_step(
        self,
        step_id: int,
        specs: Sequence[SandboxSpec],
        *,
        include_grading_pool: bool = False,
        wait: bool = False,
    ) -> dict[str, WarmReport]: ...

    def finish_step(self, step_id: int) -> dict[str, WarmReport]: ...

    def close_warmers(self) -> dict[str, WarmReport]: ...


@runtime_checkable
class SandboxProvider(Protocol):
    """Factory for acquiring and releasing ``Sandbox`` objects (TX-35)."""

    def acquire(self, spec: SandboxSpec) -> Sandbox: ...

    def release(self, sandbox: Sandbox) -> None: ...

    def close(self) -> None: ...


def _normalize_network_mode(network_mode: str) -> str:
    """Validate and normalize ``network_mode``.

    Accepted modes (case-insensitive, stripped):
    - ``"public"``: uses ``rollout_egress_policy`` (when ``None``, falls back to
      ``FleetConfig.egress_policy``, then server default, then deny-all).
    - ``"deny-all"``, ``"none"``, ``"deny_all"``, ``"closed"``: routes to
      ``EgressPolicy()`` (requires the ``ate-env-api`` ``egress_policy`` server
      feature).
    """
    if not isinstance(network_mode, str):
        raise ValueError(
            f"network_mode must be a str, got {type(network_mode).__name__}"
        )
    mode = network_mode.strip().lower()
    if mode not in _SUPPORTED_MODES:
        raise ValueError(
            f"unsupported network_mode {network_mode!r}; expected one of {sorted(_SUPPORTED_MODES)}"
        )
    return mode


def _is_deny_all(network_mode: str) -> bool:
    return _normalize_network_mode(network_mode) in _DENY_ALL_MODES


def _check_step_id(step_id: int) -> None:
    if not isinstance(step_id, int) or isinstance(step_id, bool):
        raise TypeError(f"step_id must be an int, got {type(step_id).__name__}")


def _validate_substrate_spec(spec: SandboxSpec) -> None:
    """Reject ``SandboxSpec`` fields that ``SubstrateSandboxProvider`` cannot honor (TX-36)."""
    if not isinstance(spec.task_id, str) or not spec.task_id.strip():
        raise ValueError("SandboxSpec.task_id must be a non-empty string")
    _normalize_network_mode(spec.network_mode)
    if spec.sidecars:
        raise ValueError(
            "SubstrateSandboxProvider does not support sidecar containers; "
            "use a second deny-all environment for clean-copy grading."
        )
    p = spec.primary
    if not isinstance(p.name, str) or not p.name.strip():
        raise ValueError("ContainerSpec.name must be a non-empty string")
    if not isinstance(p.image, str) or not p.image.strip():
        raise ValueError("ContainerSpec.image must be a non-empty string")
    unsupported = [
        f"{field}={val!r}"
        for field, val in (
            ("cpu_request", p.cpu_request),
            ("mem_request", p.mem_request),
            ("cpu_limit", p.cpu_limit),
            ("mem_limit", p.mem_limit),
            ("command", p.command),
        )
        if val is not None
    ]
    if unsupported:
        raise ValueError(
            "SubstrateSandboxProvider fixes CPU, memory, and entrypoint on the base "
            f"ActorTemplate; unsupported primary overrides: {', '.join(unsupported)}"
        )


class SubstrateSandbox:
    """``Sandbox`` implementation backed by an ``ate_env_rl.SandboxHandle`` (TX-39, TX-40)."""

    def __init__(
        self,
        handle: Any,
        spec: SandboxSpec,
        *,
        release_fn: Any = None,
        _provider: Any = None,
    ) -> None:
        self._handle = handle
        self._spec = spec
        self._env_vars: dict[str, str] = dict(spec.env_vars)
        self._release_fn = release_fn
        self._provider = _provider
        self._lock = threading.RLock()
        self._closed = False

    @property
    def sandbox_id(self) -> str:
        return str(self._handle.sandbox_id)

    @property
    def handle(self) -> Any:
        return self._handle

    @property
    def spec(self) -> SandboxSpec:
        return self._spec

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError(f"sandbox {self.sandbox_id} is closed")

    def _check_container(self, container: str | None) -> None:
        if container is None or container == self._spec.primary.name:
            return
        raise ValueError(
            f"Substrate actors run a single container ({self._spec.primary.name!r}); "
            f"unsupported target container {container!r}. Use a second deny-all "
            "environment for clean-copy grading."
        )

    def exec(
        self,
        cmd: str,
        *,
        timeout_s: float = 300.0,
        workdir: str | None = None,
        container: str | None = None,
        phase: str | None = None,
        check: bool = False,
    ) -> ExecResult:
        self._check_open()
        self._check_container(container)
        cwd = workdir if workdir is not None else self._spec.workdir
        kwargs: dict[str, Any] = {
            "timeout_s": timeout_s,
            "cwd": cwd,
            "check": check,
        }
        if self._env_vars:
            kwargs["env"] = dict(self._env_vars)
        if phase is not None:
            kwargs["phase"] = phase
        return self._handle.exec(cmd, **kwargs)

    def copy_to(
        self,
        files: Mapping[str, bytes],
        *,
        container: str | None = None,
    ) -> None:
        self._check_open()
        self._check_container(container)
        for path, data in files.items():
            self._handle.write_file(path, data)

    def copy_from(
        self,
        path: str,
        *,
        container: str | None = None,
    ) -> bytes:
        self._check_open()
        self._check_container(container)
        return bytes(self._handle.read_file_bytes(path))

    def is_alive(self, timeout: float | None = None) -> bool:
        if self._closed:
            return False
        return bool(self._handle.is_alive(timeout=timeout))

    def reset(self) -> None:
        """In-place reset is unsupported; acquire a fresh sandbox from the provider."""
        raise NotImplementedError(
            "SubstrateSandbox does not support in-place reset; acquire a fresh sandbox."
        )

    def close(self) -> None:
        """Release this sandbox back to its provider (TX-40).

        Idempotent once release succeeds. Callers can retry ``close()`` when
        ``fleet.release()`` raises (note that ``SubstrateBackendDriver`` catches
        ``client.delete()`` errors and defers cleanup to ``teardown()`` /
        ``reap()``, and ``SandboxHandle`` closes its runtime even if
        ``backend.release()`` raises). Constructing ``SubstrateSandbox`` with
        ``release_fn=None`` marks the wrapper closed without releasing
        ``handle``; calling ``handle.release()`` directly leaves ``_closed``
        unchanged.
        """
        with self._lock:
            if self._closed:
                return
            if self._release_fn is not None:
                self._release_fn(self)
            self._closed = True


class SubstrateSandboxProvider:
    """``SandboxProvider`` and ``WarmupController`` backed by ``SandboxFleet`` (TX-36..TX-38).

    Routes deny-all network modes (``"deny-all"``, ``"none"``, ``"deny_all"``,
    ``"closed"``; case-insensitive, stripped) to ``EgressPolicy()`` (requiring
    the server ``egress_policy`` feature) and ``"public"`` to
    ``rollout_egress_policy`` (when ``None``, falls back to
    ``FleetConfig.egress_policy``, then server default, then deny-all).

    When the effective rollout policy is distinct from deny-all, ``warm_step``
    maintains separate ``"rollout"`` and ``"grading"`` ``LookaheadWarmer``
    instances. When the effective rollout policy is deny-all (either via
    ``rollout_egress_policy=EgressPolicy()`` or ``FleetConfig.egress_policy``),
    both rollout and grading counts are merged into a single ``"shared"``
    ``LookaheadWarmer`` so only one warmer targets each policy key (FL-33).

    Distinct from ``nemo_gym_substrate.SubstrateSandboxProvider`` in
    ``integrations/nemo-gym``.
    """

    def __init__(
        self,
        fleet: Any,
        *,
        rollout_egress_policy: EgressPolicy | None = None,
        grading_egress_policy: EgressPolicy | None = None,
        keep_finished: int = 0,
        warmer_cls: type[Any] = LookaheadWarmer,
    ) -> None:
        for method_name in ("acquire", "release", "teardown", "close"):
            if inspect.iscoroutinefunction(getattr(fleet, method_name, None)):
                raise TypeError(
                    "SubstrateSandboxProvider requires a synchronous SandboxFleet, "
                    f"got {type(fleet).__name__}: {method_name}() is a coroutine"
                )
        if (
            not isinstance(keep_finished, int)
            or isinstance(keep_finished, bool)
            or keep_finished < 0
        ):
            raise ValueError(
                f"keep_finished must be an int >= 0, got {keep_finished!r}"
            )
        if rollout_egress_policy is not None and not isinstance(
            rollout_egress_policy, EgressPolicy
        ):
            raise TypeError(
                "rollout_egress_policy must be an EgressPolicy or None, "
                f"got {type(rollout_egress_policy).__name__}"
            )
        canonical_rollout = _egress_policy_key(rollout_egress_policy)

        if grading_egress_policy is not None:
            if not isinstance(grading_egress_policy, EgressPolicy):
                raise TypeError(
                    "grading_egress_policy must be an EgressPolicy or None, "
                    f"got {type(grading_egress_policy).__name__}"
                )
            if _egress_policy_key(grading_egress_policy) != _DENY_ALL_POLICY:
                raise ValueError(
                    "grading_egress_policy must be deny-all (EgressPolicy()) for clean-copy grading"
                )

        fleet_cfg = getattr(fleet, "config", None)
        fleet_default_policy = getattr(fleet_cfg, "egress_policy", None)
        effective_rollout_policy = (
            canonical_rollout
            if canonical_rollout is not None
            else (
                _egress_policy_key(fleet_default_policy)
                if isinstance(fleet_default_policy, EgressPolicy)
                else None
            )
        )

        self._fleet = fleet
        self._rollout_egress_policy = canonical_rollout
        self._grading_egress_policy = _DENY_ALL_POLICY
        self._shared_deny_all_pool = effective_rollout_policy == _DENY_ALL_POLICY
        self._keep_finished = keep_finished
        self._warmer_cls = warmer_cls
        # Lock order: always acquire sandbox._lock -> _close_lock -> _state_lock
        # and _warmer_lock -> _close_lock -> _state_lock.
        # _close_lock serializes post-close warmer/handle cleanup and
        # self._fleet.close() calls without holding _close_lock across
        # _acquire_cv.wait(). _state_lock is a brief RLock never held across
        # pool/driver I/O.
        self._warmer_lock = threading.Lock()
        self._close_lock = threading.RLock()
        self._state_lock = threading.RLock()
        self._acquire_cv = threading.Condition(self._state_lock)
        self._inflight_acquires: dict[int, int] = {}
        self._inflight_releases: dict[int, int] = {}
        self._late_recloses_inflight: dict[int, int] = {}
        self._closed = False
        self._fleet_closed = False
        self._closing_fleet_tid: int | None = None
        self._reclose_needed = False
        self._deferred_warmer_close = False
        self._rollout_warmer: Any | None = None
        self._grading_warmer: Any | None = None
        self._live_steps: dict[int, tuple[str, ...]] = {}
        self._finished_steps: collections.deque[int] = collections.deque(
            maxlen=keep_finished
        )

    def _other_inflight_locked(self, tid: int) -> int:
        acquires = sum(
            cnt for owner, cnt in self._inflight_acquires.items() if owner != tid
        )
        releases = sum(
            cnt for owner, cnt in self._inflight_releases.items() if owner != tid
        )
        recloses = sum(
            cnt
            for owner, cnt in self._late_recloses_inflight.items()
            if owner != tid
        )
        return acquires + releases + recloses

    def _close_fleet_serialized(self) -> None:
        """Call self._fleet.close() serialized under _close_lock.

        If the same thread is already inside self._fleet.close() (re-entrant
        close()), skip the nested call and record _reclose_needed so the outer
        close() performs a final pass.
        """
        tid = threading.get_ident()
        with self._close_lock:
            if self._closing_fleet_tid == tid:
                with self._state_lock:
                    self._reclose_needed = True
                return
            self._closing_fleet_tid = tid
            try:
                self._fleet.close()
            finally:
                self._closing_fleet_tid = None

    @staticmethod
    def _warmer_retains_step(warmer: Any, step_id: int) -> bool:
        if warmer is None:
            return False
        remaining = getattr(warmer, "remaining", None)
        if callable(remaining):
            return step_id in remaining()
        return False

    @staticmethod
    def _warmer_has_live_step(warmer: Any, step_id: int) -> bool:
        if warmer is None:
            return False
        live = getattr(warmer, "_live", None)
        if isinstance(live, Mapping):
            return step_id in live
        return False

    def _finalize_warmer_op_locked(
        self, *, exc_propagating: bool, raise_if_closed: bool = True
    ) -> None:
        with self._state_lock:
            closed_now = self._closed
            deferred = self._deferred_warmer_close
            self._deferred_warmer_close = False
        if not (closed_now or deferred):
            return
        with self._close_lock:
            try:
                self._close_warmers_locked()
            except Exception:
                logger.warning(
                    "Failed to close warmers after concurrent provider.close()",
                    exc_info=True,
                )
            finally:
                try:
                    self._close_fleet_serialized()
                except Exception:
                    logger.warning(
                        "Failed to re-close fleet after concurrent warmer activity",
                        exc_info=True,
                    )
        if raise_if_closed and not exc_propagating:
            raise RuntimeError("SubstrateSandboxProvider is closed")

    def _drain_deferred_warmer_close(
        self, *, exc_propagating: bool, raise_if_closed: bool = True
    ) -> None:
        """Close warmers if close() set _deferred_warmer_close just before _warmer_lock release."""
        with self._state_lock:
            if not self._deferred_warmer_close:
                return
        with self._warmer_lock:
            self._finalize_warmer_op_locked(
                exc_propagating=exc_propagating,
                raise_if_closed=raise_if_closed,
            )

    def _egress_for_spec(self, spec: SandboxSpec) -> EgressPolicy | None:
        if _is_deny_all(spec.network_mode):
            return self._grading_egress_policy
        return self._rollout_egress_policy

    def _ensure_rollout_warmer_locked(self) -> Any:
        if self._rollout_warmer is None:
            self._rollout_warmer = self._warmer_cls(
                self._fleet,
                egress_policy=self._rollout_egress_policy,
                keep_finished=self._keep_finished,
            )
        return self._rollout_warmer

    def _ensure_grading_warmer_locked(self) -> Any:
        if self._grading_warmer is None:
            self._grading_warmer = self._warmer_cls(
                self._fleet,
                egress_policy=self._grading_egress_policy,
                keep_finished=self._keep_finished,
            )
        return self._grading_warmer

    def acquire(self, spec: SandboxSpec) -> SubstrateSandbox:
        _validate_substrate_spec(spec)
        policy = self._egress_for_spec(spec)
        task = Task(
            id=spec.task_id,
            image=spec.primary.image,
            metadata=copy.deepcopy(spec.metadata),
            egress_policy=policy,
        )
        tid = threading.get_ident()
        with self._state_lock:
            if self._closed:
                raise RuntimeError("SubstrateSandboxProvider is closed")
            self._inflight_acquires[tid] = self._inflight_acquires.get(tid, 0) + 1
        try:
            try:
                handle = self._fleet.acquire(task)
            except BaseException as exc:
                with self._state_lock:
                    closing = self._closed
                if closing:
                    with self._close_lock:
                        with self._state_lock:
                            reclose_now = self._fleet_closed
                            if not reclose_now:
                                self._reclose_needed = True
                        if reclose_now:
                            try:
                                self._close_fleet_serialized()
                            except Exception:
                                logger.warning(
                                    "Failed to re-close fleet after failed late acquire",
                                    exc_info=True,
                                )
                    if not isinstance(exc, Exception):
                        raise
                    raise RuntimeError("SubstrateSandboxProvider is closed") from exc
                raise
            with self._state_lock:
                closing = self._closed
            if closing:
                with self._close_lock:
                    try:
                        self._fleet.release(handle)
                    except Exception:
                        logger.warning(
                            "Failed to release sandbox acquired concurrently with provider.close()",
                            exc_info=True,
                        )
                    finally:
                        with self._state_lock:
                            reclose_now = self._fleet_closed
                            if not reclose_now:
                                self._reclose_needed = True
                        if reclose_now:
                            try:
                                self._close_fleet_serialized()
                            except Exception:
                                logger.warning(
                                    "Failed to re-close fleet after late acquire release",
                                    exc_info=True,
                                )
                raise RuntimeError("SubstrateSandboxProvider is closed")
            return SubstrateSandbox(
                handle, spec, release_fn=self.release, _provider=self
            )
        finally:
            with self._state_lock:
                rem = self._inflight_acquires.get(tid, 1) - 1
                if rem <= 0:
                    self._inflight_acquires.pop(tid, None)
                else:
                    self._inflight_acquires[tid] = rem
                self._acquire_cv.notify_all()

    def release(self, sandbox: Sandbox) -> None:
        if not isinstance(sandbox, SubstrateSandbox):
            raise TypeError(
                "SubstrateSandboxProvider.release expects a SubstrateSandbox, "
                f"got {type(sandbox).__name__}"
            )
        if sandbox._provider is not self:
            raise ValueError(
                f"sandbox {sandbox.sandbox_id!r} does not belong to this SubstrateSandboxProvider"
            )
        tid = threading.get_ident()
        with sandbox._lock:
            if sandbox._closed:
                return
            with self._state_lock:
                closed_now = self._closed
                self._inflight_releases[tid] = self._inflight_releases.get(tid, 0) + 1
            try:
                if closed_now:
                    with self._close_lock:
                        self._fleet.release(sandbox.handle)
                else:
                    self._fleet.release(sandbox.handle)
                sandbox._closed = True
            finally:
                reclose_now = False
                with self._state_lock:
                    rem = self._inflight_releases.get(tid, 1) - 1
                    if rem <= 0:
                        self._inflight_releases.pop(tid, None)
                    else:
                        self._inflight_releases[tid] = rem
                    if self._closed:
                        if self._fleet_closed and not self._inflight_releases:
                            reclose_now = True
                            self._reclose_needed = False
                            self._late_recloses_inflight[tid] = (
                                self._late_recloses_inflight.get(tid, 0) + 1
                            )
                        else:
                            self._reclose_needed = True
                    if not reclose_now:
                        self._acquire_cv.notify_all()
                if reclose_now:
                    try:
                        self._close_fleet_serialized()
                    except Exception:
                        logger.warning(
                            "Failed to re-close fleet after late release",
                            exc_info=True,
                        )
                    finally:
                        with self._state_lock:
                            rem = self._late_recloses_inflight.get(tid, 1) - 1
                            if rem <= 0:
                                self._late_recloses_inflight.pop(tid, None)
                            else:
                                self._late_recloses_inflight[tid] = rem
                            self._acquire_cv.notify_all()

    def warm_step(
        self,
        step_id: int,
        specs: Sequence[SandboxSpec],
        *,
        include_grading_pool: bool = False,
        wait: bool = False,
    ) -> dict[str, WarmReport]:
        """Register demand for ``step_id`` and resize warm pools (TX-37, TX-38).

        When ``include_grading_pool=True``, each ``"public"`` spec adds 1
        rollout replica plus 1 deny-all grading replica; deny-all specs already
        target the deny-all grading pool and add 1 replica each.

        Returns a dict keyed by ``"rollout"`` and/or ``"grading"`` when rollout
        and grading use distinct egress policies, or ``"shared"`` when the
        effective rollout policy is deny-all (single shared warmer, FL-33).
        """
        _check_step_id(step_id)
        rollout_counts: dict[str, int] = {}
        grading_counts: dict[str, int] = {}
        for spec in specs:
            _validate_substrate_spec(spec)
            img = spec.primary.image
            if _is_deny_all(spec.network_mode):
                grading_counts[img] = grading_counts.get(img, 0) + 1
            else:
                rollout_counts[img] = rollout_counts.get(img, 0) + 1
                if include_grading_pool:
                    grading_counts[img] = grading_counts.get(img, 0) + 1

        exc_propagating = False
        try:
            with self._warmer_lock:
                with self._state_lock:
                    if self._closed:
                        raise RuntimeError("SubstrateSandboxProvider is closed")
                if (
                    step_id in self._live_steps
                    or step_id in self._finished_steps
                    or self._warmer_retains_step(self._rollout_warmer, step_id)
                    or self._warmer_retains_step(self._grading_warmer, step_id)
                ):
                    raise ValueError(f"step {step_id} was already added")

                reports: dict[str, WarmReport] = {}
                added_warmers: list[str] = []
                try:
                    if self._shared_deny_all_pool:
                        shared_counts: dict[str, int] = dict(rollout_counts)
                        for img, cnt in grading_counts.items():
                            shared_counts[img] = shared_counts.get(img, 0) + cnt
                        try:
                            if shared_counts:
                                warmer = self._ensure_grading_warmer_locked()
                                reports["shared"] = warmer.add(
                                    step_id, shared_counts, wait=wait
                                )
                                added_warmers.append("shared")
                            elif self._grading_warmer is not None:
                                reports["shared"] = self._grading_warmer.add(
                                    step_id, {}, wait=wait
                                )
                                added_warmers.append("shared")
                        except BaseException:
                            exc_propagating = True
                            if self._warmer_retains_step(self._grading_warmer, step_id):
                                self._live_steps[step_id] = ("shared",)
                            raise
                    else:
                        try:
                            if rollout_counts:
                                warmer = self._ensure_rollout_warmer_locked()
                                reports["rollout"] = warmer.add(
                                    step_id, rollout_counts, wait=wait
                                )
                                added_warmers.append("rollout")
                            elif self._rollout_warmer is not None:
                                reports["rollout"] = self._rollout_warmer.add(
                                    step_id, {}, wait=wait
                                )
                                added_warmers.append("rollout")

                            with self._state_lock:
                                if self._closed:
                                    raise RuntimeError(
                                        "SubstrateSandboxProvider is closed"
                                    )

                            if grading_counts:
                                warmer = self._ensure_grading_warmer_locked()
                                reports["grading"] = warmer.add(
                                    step_id, grading_counts, wait=wait
                                )
                                added_warmers.append("grading")
                            elif self._grading_warmer is not None:
                                reports["grading"] = self._grading_warmer.add(
                                    step_id, {}, wait=wait
                                )
                                added_warmers.append("grading")
                        except BaseException:
                            exc_propagating = True
                            grading_live = self._warmer_retains_step(
                                self._grading_warmer, step_id
                            )
                            rollout_live = (
                                "rollout" in added_warmers
                                or self._warmer_retains_step(
                                    self._rollout_warmer, step_id
                                )
                            )
                            with self._state_lock:
                                closing_now = self._closed
                            if (
                                not closing_now
                                and "rollout" in added_warmers
                                and not grading_live
                                and self._keep_finished == 0
                                and self._rollout_warmer is not None
                            ):
                                rolled_back = False
                                try:
                                    self._rollout_warmer.finish(step_id)
                                    rolled_back = True
                                except BaseException:
                                    logger.warning(
                                        "Failed to roll back rollout warmer step %s",
                                        step_id,
                                        exc_info=True,
                                    )
                                finally:
                                    if callable(
                                        getattr(self._rollout_warmer, "remaining", None)
                                    ):
                                        rollout_live = self._warmer_retains_step(
                                            self._rollout_warmer, step_id
                                        )
                                    elif rolled_back:
                                        rollout_live = False
                            live_keys: list[str] = []
                            if rollout_live:
                                live_keys.append("rollout")
                            if grading_live:
                                live_keys.append("grading")
                            if live_keys:
                                self._live_steps[step_id] = tuple(live_keys)
                            raise

                    self._live_steps[step_id] = tuple(added_warmers)
                finally:
                    self._finalize_warmer_op_locked(exc_propagating=exc_propagating)
        except BaseException:
            exc_propagating = True
            raise
        finally:
            self._drain_deferred_warmer_close(exc_propagating=exc_propagating)
        return reports

    def finish_step(self, step_id: int) -> dict[str, WarmReport]:
        """Mark ``step_id`` finished on the warmers that registered it (TX-38)."""
        _check_step_id(step_id)
        exc_propagating = False
        try:
            with self._warmer_lock:
                with self._state_lock:
                    if self._closed:
                        raise RuntimeError("SubstrateSandboxProvider is closed")
                if step_id not in self._live_steps:
                    raise ValueError(f"step {step_id} is not live")
                warmer_keys = self._live_steps.pop(step_id)
                reports: dict[str, WarmReport] = {}
                retained_keys: list[str] = []
                first_err: BaseException | None = None
                try:
                    for key in warmer_keys:
                        with self._state_lock:
                            if self._closed:
                                if first_err is None:
                                    first_err = RuntimeError(
                                        "SubstrateSandboxProvider is closed"
                                    )
                                break
                        warmer = (
                            self._rollout_warmer
                            if key == "rollout"
                            else self._grading_warmer
                        )
                        if warmer is None:
                            continue
                        try:
                            reports[key] = warmer.finish(step_id)
                        except BaseException as exc:
                            if self._warmer_has_live_step(warmer, step_id):
                                retained_keys.append(key)
                            if first_err is None:
                                first_err = exc
                            else:
                                logger.warning(
                                    "Failed to finish step %s on %s warmer after earlier finish error",
                                    step_id,
                                    key,
                                    exc_info=True,
                                )
                    if retained_keys:
                        self._live_steps[step_id] = tuple(retained_keys)
                    else:
                        self._finished_steps.append(step_id)
                    if first_err is not None:
                        exc_propagating = True
                        raise first_err
                finally:
                    self._finalize_warmer_op_locked(
                        exc_propagating=first_err is not None
                    )
        except BaseException:
            exc_propagating = True
            raise
        finally:
            self._drain_deferred_warmer_close(exc_propagating=exc_propagating)
        return reports

    def _close_warmers_locked(self) -> dict[str, WarmReport]:
        reports: dict[str, WarmReport] = {}
        first_err: BaseException | None = None
        warmers: list[tuple[str, Any]] = []
        if self._rollout_warmer is not None:
            warmers.append(("rollout", self._rollout_warmer))
            self._rollout_warmer = None
        if self._grading_warmer is not None:
            key = "shared" if self._shared_deny_all_pool else "grading"
            warmers.append((key, self._grading_warmer))
            self._grading_warmer = None
        self._live_steps.clear()
        self._finished_steps.clear()
        for key, warmer in warmers:
            with self._state_lock:
                closed_now = self._closed
            try:
                if closed_now:
                    with self._close_lock:
                        reports[key] = warmer.close()
                else:
                    reports[key] = warmer.close()
            except BaseException as exc:
                if first_err is None:
                    first_err = exc
                else:
                    logger.warning(
                        "Failed to close %s warmer after earlier close error",
                        key,
                        exc_info=True,
                    )
        if first_err is not None:
            raise first_err
        return reports

    def close_warmers(self) -> dict[str, WarmReport]:
        """Close all initialized warmers, preserving the first error (TX-38)."""
        exc_propagating = False
        try:
            with self._warmer_lock:
                try:
                    return self._close_warmers_locked()
                except BaseException:
                    exc_propagating = True
                    raise
                finally:
                    self._finalize_warmer_op_locked(
                        exc_propagating=exc_propagating,
                        raise_if_closed=False,
                    )
        finally:
            self._drain_deferred_warmer_close(
                exc_propagating=exc_propagating,
                raise_if_closed=False,
            )

    def close(self) -> None:
        """Close warmers and shut down the underlying fleet (TX-38)."""
        with self._state_lock:
            self._closed = True
        first_err: BaseException | None = None
        try:
            acquired = self._warmer_lock.acquire(blocking=False)
            if not acquired:
                with self._state_lock:
                    self._deferred_warmer_close = True
                acquired = self._warmer_lock.acquire(blocking=False)
                if acquired:
                    with self._state_lock:
                        self._deferred_warmer_close = False
            if acquired:
                try:
                    self._close_warmers_locked()
                except BaseException as exc:
                    first_err = exc
                finally:
                    self._warmer_lock.release()
        finally:
            try:
                self._close_fleet_serialized()
            except BaseException as exc:
                if first_err is None:
                    first_err = exc
                else:
                    logger.warning(
                        "Failed to close fleet after warmer close error",
                        exc_info=True,
                    )
            wait_err: BaseException | None = None
            try:
                with self._state_lock:
                    self._fleet_closed = True
                    tid = threading.get_ident()
                    deadline = time.monotonic() + _CLOSE_DRAIN_TIMEOUT_S
                    while self._other_inflight_locked(tid) > 0:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            break
                        self._acquire_cv.wait(timeout=remaining)
            except BaseException as exc:
                wait_err = exc
                if first_err is not None:
                    logger.warning(
                        "Prior close() error displaced while waiting for in-flight acquires: %r",
                        first_err,
                    )
                raise
            finally:
                with self._state_lock:
                    need_reclose = self._reclose_needed
                    if need_reclose:
                        self._reclose_needed = False
                if need_reclose:
                    try:
                        self._close_fleet_serialized()
                    except BaseException as exc:
                        if wait_err is None and first_err is None:
                            first_err = exc
                        else:
                            logger.warning(
                                "Failed to re-close fleet after late acquire release",
                                exc_info=True,
                            )
        if first_err is not None:
            raise first_err


@contextlib.contextmanager
def release_rollout_before_grade(
    provider: SandboxProvider,
    rollout_sandbox: Sandbox,
    grade_spec: SandboxSpec,
) -> Iterator[tuple[Sandbox, CleanGradeTransition]]:
    """Release the rollout sandbox handle before acquiring the deny-all grading sandbox (TX-41, TX-42).

    Validates ``grade_spec`` (unknown ``network_mode`` raises ``ValueError``, and
    ``SubstrateSandboxProvider`` validates the full spec) before releasing
    ``rollout_sandbox``. Forces ``network_mode="deny-all"`` unless already
    deny-all. Always releases the grading sandbox on context exit, preserving
    any grading exception if release also fails.
    """
    effective_grade_spec = (
        grade_spec
        if _is_deny_all(grade_spec.network_mode)
        else grade_spec.with_network_mode("deny-all")
    )
    if isinstance(provider, SubstrateSandboxProvider):
        _validate_substrate_spec(effective_grade_spec)

    rollout_id = rollout_sandbox.sandbox_id
    t_rel = time.monotonic()
    provider.release(rollout_sandbox)
    handle_release_s = time.monotonic() - t_rel

    t_acq = time.monotonic()
    body_exc: BaseException | None = None
    grade_sandbox = provider.acquire(effective_grade_spec)
    try:
        grade_acquire_s = time.monotonic() - t_acq
        transition = CleanGradeTransition(
            rollout_sandbox_id=rollout_id,
            grade_sandbox_id=grade_sandbox.sandbox_id,
            rollout_released_before_grade_acquire=True,
            handle_release_s=handle_release_s,
            grade_acquire_s=grade_acquire_s,
        )
        yield grade_sandbox, transition
    except BaseException as exc:
        body_exc = exc
        raise
    finally:
        try:
            provider.release(grade_sandbox)
        except Exception:
            if body_exc is not None:
                logger.warning(
                    "Failed to release grading sandbox after error; preserving original exception",
                    exc_info=True,
                )
            else:
                raise
