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

import contextlib
import dataclasses
import inspect
import logging
import threading
import time
from collections.abc import Iterator, Mapping, Sequence
from types import MappingProxyType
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

    ``env_vars`` and ``metadata`` are defensively copied into read-only
    ``MappingProxyType`` instances in ``__post_init__``. ``env_vars`` is omitted
    from ``repr()`` so secrets are not printed in logs.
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
        object.__setattr__(self, "env_vars", MappingProxyType(dict(self.env_vars)))
        object.__setattr__(self, "metadata", MappingProxyType(dict(self.metadata)))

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
        if self._spec.env_vars:
            kwargs["env"] = dict(self._spec.env_vars)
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
        self._lock = threading.Lock()
        self._acquire_cv = threading.Condition(self._lock)
        self._inflight_acquires = 0
        self._closed = False
        self._rollout_warmer: Any | None = None
        self._grading_warmer: Any | None = None
        self._registered_steps: set[int] = set()
        self._live_steps: dict[int, tuple[str, ...]] = {}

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
            metadata=dict(spec.metadata),
            egress_policy=policy,
        )
        with self._lock:
            if self._closed:
                raise RuntimeError("SubstrateSandboxProvider is closed")
            self._inflight_acquires += 1
        try:
            handle = self._fleet.acquire(task)
            with self._lock:
                closing = self._closed
            if closing:
                try:
                    self._fleet.release(handle)
                except Exception:
                    logger.warning(
                        "Failed to release sandbox acquired concurrently with provider.close()",
                        exc_info=True,
                    )
                raise RuntimeError("SubstrateSandboxProvider is closed")
            return SubstrateSandbox(
                handle, spec, release_fn=self.release, _provider=self
            )
        finally:
            with self._lock:
                self._inflight_acquires -= 1
                if self._inflight_acquires == 0:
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
        with sandbox._lock:
            if sandbox._closed:
                return
            self._fleet.release(sandbox.handle)
            sandbox._closed = True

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

        with self._lock:
            if self._closed:
                raise RuntimeError("SubstrateSandboxProvider is closed")
            if step_id in self._registered_steps:
                raise ValueError(f"step {step_id} was already added")

            reports: dict[str, WarmReport] = {}
            added_warmers: list[str] = []

            if self._shared_deny_all_pool:
                shared_counts: dict[str, int] = dict(rollout_counts)
                for img, cnt in grading_counts.items():
                    shared_counts[img] = shared_counts.get(img, 0) + cnt
                if shared_counts:
                    warmer = self._ensure_grading_warmer_locked()
                    reports["shared"] = warmer.add(step_id, shared_counts, wait=wait)
                    added_warmers.append("shared")
                elif self._grading_warmer is not None:
                    reports["shared"] = self._grading_warmer.add(step_id, {}, wait=wait)
                    added_warmers.append("shared")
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
                    if "rollout" in added_warmers and self._rollout_warmer is not None:
                        try:
                            self._rollout_warmer.finish(step_id)
                        except Exception:
                            logger.warning(
                                "Failed to roll back rollout warmer step %s",
                                step_id,
                                exc_info=True,
                            )
                    raise

            self._registered_steps.add(step_id)
            self._live_steps[step_id] = tuple(added_warmers)
            return reports

    def finish_step(self, step_id: int) -> dict[str, WarmReport]:
        """Mark ``step_id`` finished on the warmers that registered it (TX-38)."""
        _check_step_id(step_id)
        with self._lock:
            if self._closed:
                raise RuntimeError("SubstrateSandboxProvider is closed")
            if step_id not in self._live_steps:
                raise ValueError(f"step {step_id} is not live")
            warmer_keys = self._live_steps.pop(step_id)
            reports: dict[str, WarmReport] = {}
            for key in warmer_keys:
                if key == "rollout" and self._rollout_warmer is not None:
                    reports["rollout"] = self._rollout_warmer.finish(step_id)
                elif key in ("grading", "shared") and self._grading_warmer is not None:
                    reports[key] = self._grading_warmer.finish(step_id)
            return reports

    def close_warmers(self) -> dict[str, WarmReport]:
        """Close all initialized warmers, preserving the first error (TX-38)."""
        with self._lock:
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
            self._registered_steps.clear()
            for key, warmer in warmers:
                try:
                    reports[key] = warmer.close()
                except Exception as exc:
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

    def close(self) -> None:
        """Close warmers and shut down the underlying fleet (TX-38)."""
        with self._lock:
            self._closed = True
            while self._inflight_acquires > 0:
                self._acquire_cv.wait()
        first_err: BaseException | None = None
        try:
            self.close_warmers()
        except Exception as exc:
            first_err = exc
        try:
            self._fleet.close()
        except Exception as exc:
            if first_err is None:
                first_err = exc
            else:
                logger.warning(
                    "Failed to close fleet after warmer close error",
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
