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

"""Trellis Sandboxes-redesign adapter over ``SandboxFleet`` and ``LookaheadWarmer``.

Defines the backend-agnostic ``Sandbox``, ``SandboxProvider``, and
``WarmupController`` protocols alongside ``SubstrateSandboxProvider``, which
wires ``SandboxFleet`` and separate rollout / deny-all grading
``LookaheadWarmer`` pools (TX-20..TX-23).
"""

from __future__ import annotations

import contextlib
import dataclasses
import time
from collections.abc import Iterator, Mapping, Sequence
from typing import Any, Protocol, runtime_checkable

from ate_env_rl.lookahead import LookaheadWarmer, WarmReport
from ate_env_rl.types import EgressPolicy, ExecResult, Task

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
_DEFAULT_CPU_REQUEST = "2"
_DEFAULT_MEM_REQUEST = "4Gi"
_DEFAULT_CPU_LIMIT = "2"
_DEFAULT_MEM_LIMIT = "4Gi"
_DEFAULT_COMMAND = ("sleep", "infinity")


@dataclasses.dataclass(frozen=True)
class ContainerSpec:
    """Container resource and image specification for a sandbox (TX-20)."""

    name: str
    image: str
    cpu_request: str = _DEFAULT_CPU_REQUEST
    mem_request: str = _DEFAULT_MEM_REQUEST
    cpu_limit: str = _DEFAULT_CPU_LIMIT
    mem_limit: str = _DEFAULT_MEM_LIMIT
    command: tuple[str, ...] = _DEFAULT_COMMAND


@dataclasses.dataclass(frozen=True)
class SandboxSpec:
    """Backend-agnostic sandbox acquisition request (TX-20)."""

    task_id: str
    primary: ContainerSpec
    sidecars: tuple[ContainerSpec, ...] = ()
    workdir: str = "/testbed"
    network_mode: str = "public"
    env_vars: Mapping[str, str] = dataclasses.field(default_factory=dict)
    metadata: Mapping[str, Any] = dataclasses.field(default_factory=dict)

    def with_network_mode(self, network_mode: str) -> SandboxSpec:
        """Return a copy of this spec with a different network_mode."""
        return dataclasses.replace(self, network_mode=network_mode)


@dataclasses.dataclass(frozen=True)
class CleanGradeTransition:
    """Client handle-order timing record for a rollout-to-grade handoff (TX-23).

    ``rollout_released_before_grade_acquire`` records client handle-release
    sequencing, not observed physical worker slot drain on the cluster.
    """

    rollout_sandbox_id: str
    grade_sandbox_id: str
    rollout_released_before_grade_acquire: bool
    handle_release_s: float
    grade_acquire_s: float


@runtime_checkable
class Sandbox(Protocol):
    """Stateful sandbox acquired from and released back to a ``SandboxProvider`` (TX-20)."""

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
    """Optional warm-pool controller for backends that support lookahead warming (TX-20)."""

    def warm_step(
        self,
        step_id: Any,
        specs: Sequence[SandboxSpec],
        *,
        include_grading_pool: bool = False,
        wait: bool = False,
    ) -> dict[str, WarmReport]: ...

    def finish_step(self, step_id: Any) -> dict[str, WarmReport]: ...

    def close_warmers(self) -> dict[str, WarmReport]: ...


@runtime_checkable
class SandboxProvider(Protocol):
    """Factory for acquiring and releasing ``Sandbox`` objects (TX-20)."""

    def acquire(self, spec: SandboxSpec) -> Sandbox: ...

    def release(self, sandbox: Sandbox) -> None: ...

    def close(self) -> None: ...


def _normalize_network_mode(network_mode: str) -> str:
    mode = network_mode.strip().lower()
    if mode not in _SUPPORTED_MODES:
        raise ValueError(
            f"unsupported network_mode {network_mode!r}; expected one of {sorted(_SUPPORTED_MODES)}"
        )
    return mode


def _is_deny_all(network_mode: str) -> bool:
    return _normalize_network_mode(network_mode) in _DENY_ALL_MODES


def _validate_substrate_spec(spec: SandboxSpec) -> None:
    """Reject SandboxSpec fields that SubstrateSandboxProvider cannot honor (TX-21)."""
    _normalize_network_mode(spec.network_mode)
    if spec.sidecars:
        raise ValueError(
            "SubstrateSandboxProvider does not support sidecar containers; "
            "use a second deny-all environment for clean-copy grading."
        )
    p = spec.primary
    if (
        p.cpu_request != _DEFAULT_CPU_REQUEST
        or p.mem_request != _DEFAULT_MEM_REQUEST
        or p.cpu_limit != _DEFAULT_CPU_LIMIT
        or p.mem_limit != _DEFAULT_MEM_LIMIT
        or p.command != _DEFAULT_COMMAND
    ):
        raise ValueError(
            "SubstrateSandboxProvider fixes CPU, memory, and entrypoint on the base "
            "ActorTemplate; per-spec resource or command overrides are unsupported."
        )


class SubstrateSandbox:
    """``Sandbox`` implementation backed by an ``ate_env_rl.SandboxHandle`` (TX-22)."""

    def __init__(
        self,
        handle: Any,
        spec: SandboxSpec,
        *,
        release_fn: Any = None,
    ) -> None:
        self._handle = handle
        self._spec = spec
        self._release_fn = release_fn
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
        if self._closed:
            return
        if self._release_fn is not None:
            self._release_fn(self)
        self._closed = True


class SubstrateSandboxProvider:
    """``SandboxProvider`` and ``WarmupController`` backed by ``SandboxFleet`` (TX-21).

    Routes ``"deny-all"`` / ``"none"`` specs to ``EgressPolicy()`` and wires a
    separate ``LookaheadWarmer(fleet, egress_policy=EgressPolicy())`` for
    clean-copy grading pools alongside the rollout warmer.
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
        deny_all = EgressPolicy()
        if grading_egress_policy is not None and grading_egress_policy != deny_all:
            raise ValueError(
                "grading_egress_policy must be deny-all (EgressPolicy()) for clean-copy grading"
            )
        self._fleet = fleet
        self._rollout_egress_policy = rollout_egress_policy
        self._grading_egress_policy = deny_all
        self._keep_finished = keep_finished
        self._warmer_cls = warmer_cls
        self._rollout_warmer: Any | None = None
        self._grading_warmer: Any | None = None

    def _egress_for_spec(self, spec: SandboxSpec) -> EgressPolicy | None:
        if _is_deny_all(spec.network_mode):
            return self._grading_egress_policy
        return self._rollout_egress_policy

    def _ensure_rollout_warmer(self) -> Any:
        if self._rollout_warmer is None:
            self._rollout_warmer = self._warmer_cls(
                self._fleet,
                egress_policy=self._rollout_egress_policy,
                keep_finished=self._keep_finished,
            )
        return self._rollout_warmer

    def _ensure_grading_warmer(self) -> Any:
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
        handle = self._fleet.acquire(task)
        return SubstrateSandbox(handle, spec, release_fn=self.release)

    def release(self, sandbox: Sandbox) -> None:
        if isinstance(sandbox, SubstrateSandbox):
            if sandbox._closed:
                return
            self._fleet.release(sandbox.handle)
            sandbox._closed = True
            return
        sandbox.close()

    def warm_step(
        self,
        step_id: Any,
        specs: Sequence[SandboxSpec],
        *,
        include_grading_pool: bool = False,
        wait: bool = False,
    ) -> dict[str, WarmReport]:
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
        reports: dict[str, WarmReport] = {}
        if rollout_counts:
            reports["rollout"] = self._ensure_rollout_warmer().add(
                step_id, rollout_counts, wait=wait
            )
        if grading_counts:
            reports["grading"] = self._ensure_grading_warmer().add(
                step_id, grading_counts, wait=wait
            )
        return reports

    def finish_step(self, step_id: Any) -> dict[str, WarmReport]:
        reports: dict[str, WarmReport] = {}
        if self._rollout_warmer is not None:
            reports["rollout"] = self._rollout_warmer.finish(step_id)
        if self._grading_warmer is not None:
            reports["grading"] = self._grading_warmer.finish(step_id)
        return reports

    def close_warmers(self) -> dict[str, WarmReport]:
        reports: dict[str, WarmReport] = {}
        if self._rollout_warmer is not None:
            reports["rollout"] = self._rollout_warmer.close()
            self._rollout_warmer = None
        if self._grading_warmer is not None:
            reports["grading"] = self._grading_warmer.close()
            self._grading_warmer = None
        return reports

    def close(self) -> None:
        try:
            self.close_warmers()
        finally:
            teardown = getattr(self._fleet, "teardown", None)
            if callable(teardown):
                teardown()


@contextlib.contextmanager
def release_rollout_before_grade(
    provider: SandboxProvider,
    rollout_sandbox: Sandbox,
    grade_spec: SandboxSpec,
) -> Iterator[tuple[Sandbox, CleanGradeTransition]]:
    """Release the rollout sandbox handle before acquiring the deny-all grading sandbox (TX-23).

    Orders client handle release ahead of grading acquisition (forcing
    ``network_mode="deny-all"`` unless already deny-all). Always releases the
    grading sandbox on context exit.
    """
    rollout_id = rollout_sandbox.sandbox_id
    t_rel = time.monotonic()
    provider.release(rollout_sandbox)
    handle_release_s = time.monotonic() - t_rel

    effective_grade_spec = (
        grade_spec if _is_deny_all(grade_spec.network_mode) else grade_spec.with_network_mode("deny-all")
    )
    t_acq = time.monotonic()
    grade_sandbox = provider.acquire(effective_grade_spec)
    grade_acquire_s = time.monotonic() - t_acq

    transition = CleanGradeTransition(
        rollout_sandbox_id=rollout_id,
        grade_sandbox_id=grade_sandbox.sandbox_id,
        rollout_released_before_grade_acquire=True,
        handle_release_s=handle_release_s,
        grade_acquire_s=grade_acquire_s,
    )
    try:
        yield grade_sandbox, transition
    finally:
        provider.release(grade_sandbox)
