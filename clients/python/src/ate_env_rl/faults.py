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

"""Three-tier fault classification for the Python SDK (AC-23, AC-24, AC-26).

Classifies exceptions strictly by execution phase (``before_episode`` or
``during_episode``) and typed exception class / structured fields (never by
parsing ``str(exc)``), emitting only the thirteen ``(tier, category)`` pairs
defined by ``internal/benchmarking/schema/report.go``.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import math
from typing import Any, Literal

import grpc

from .errors import (
    START_FAILURE_CRASHED,
    START_FAILURE_NO_CAPACITY,
    CommandExecutionError,
    CommandStartError,
    CommandTimeoutError,
    FailedPreconditionError,
    InfrastructureError,
    InvalidArgumentError,
    PermissionDeniedError,
    PreflightError,
    RpcError,
    SandboxLostError,
    SandboxStartError,
    SandboxUnavailableError,
)

# Canonical fault tiers matching internal/benchmarking/schema/report.go.
FAULT_TIER_BEFORE_EPISODE = "tier1_before_episode"
FAULT_TIER_POLICY = "tier2_policy"
FAULT_TIER_DURING_EPISODE = "tier3_during_episode"

FAULT_TIERS: tuple[str, str, str] = (
    FAULT_TIER_BEFORE_EPISODE,
    FAULT_TIER_POLICY,
    FAULT_TIER_DURING_EPISODE,
)

# Canonical fault categories matching internal/benchmarking/schema/report.go.
FAULT_CAT_CREATE_TIMEOUT = "create_timeout"
FAULT_CAT_NO_CAPACITY = "no_capacity"
FAULT_CAT_IMAGE_PULL_UNPACK = "image_pull_unpack"
FAULT_CAT_TRANSPORT_ERROR = "transport_error"

FAULT_CAT_NONZERO_EXIT = "nonzero_exit"
FAULT_CAT_COMMAND_TIMEOUT = "command_timeout"
FAULT_CAT_GUEST_OOM = "guest_oom"

FAULT_CAT_WAKE_RESUME_FAILURE = "wake_resume_failure"
FAULT_CAT_SANDBOX_CRASH = "sandbox_crash"
FAULT_CAT_SNAPSHOT_RESTORE_FAILURE = "snapshot_restore_failure"
FAULT_CAT_EVICTION_PREEMPTION = "eviction_preemption"

FAULT_CAT_OTHER = "other"

# The 13 permitted (tier, category) pairs emitted by Go's ClassifyEventFault.
PERMITTED_FAULT_PAIRS: frozenset[tuple[str, str]] = frozenset(
    {
        (FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_CREATE_TIMEOUT),
        (FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_NO_CAPACITY),
        (FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_IMAGE_PULL_UNPACK),
        (FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_TRANSPORT_ERROR),
        (FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_OTHER),
        (FAULT_TIER_POLICY, FAULT_CAT_NONZERO_EXIT),
        (FAULT_TIER_POLICY, FAULT_CAT_COMMAND_TIMEOUT),
        (FAULT_TIER_POLICY, FAULT_CAT_GUEST_OOM),
        (FAULT_TIER_DURING_EPISODE, FAULT_CAT_WAKE_RESUME_FAILURE),
        (FAULT_TIER_DURING_EPISODE, FAULT_CAT_SANDBOX_CRASH),
        (FAULT_TIER_DURING_EPISODE, FAULT_CAT_SNAPSHOT_RESTORE_FAILURE),
        (FAULT_TIER_DURING_EPISODE, FAULT_CAT_EVICTION_PREEMPTION),
        (FAULT_TIER_DURING_EPISODE, FAULT_CAT_OTHER),
    }
)

# Default reliability target: under 2% of rollouts dropped by infra faults.
DEFAULT_INFRA_FAULT_RATE_TARGET = 0.02

# Valid execution phases for classify_fault.
FAULT_PHASE_BEFORE_EPISODE = "before_episode"
FAULT_PHASE_DURING_EPISODE = "during_episode"
VALID_FAULT_PHASES: frozenset[str] = frozenset(
    {FAULT_PHASE_BEFORE_EPISODE, FAULT_PHASE_DURING_EPISODE}
)
FaultPhase = Literal["before_episode", "during_episode"]

MAX_FAULT_DETAIL_LEN = 200

# Python 3.10 keeps asyncio.TimeoutError and concurrent.futures.TimeoutError
# separate from builtins.TimeoutError (LoopRunner.run raises the latter).
_TIMEOUT_ERRORS = (TimeoutError, asyncio.TimeoutError, concurrent.futures.TimeoutError)
_ALLOWED_START_REASONS: frozenset[str] = frozenset(
    {START_FAILURE_CRASHED, START_FAILURE_NO_CAPACITY}
)
_ALLOWED_LOST_REASONS: frozenset[str] = frozenset(
    {"crashed", "deleted", "unreachable", "replaced", "restarted"}
)
_ALLOWED_STATUS_VALUES: frozenset[str] = frozenset(
    {f"grpc {code.name}" for code in grpc.StatusCode} | {"grpc RpcError"}
)
_POLICY_CAUSE_ERRORS = (
    PermissionDeniedError,
    InvalidArgumentError,
    FailedPreconditionError,
)
_EXCLUDED_POLICY_WRAPPERS = (
    SandboxStartError,
    SandboxUnavailableError,
    PreflightError,
)

__all__ = [
    "DEFAULT_INFRA_FAULT_RATE_TARGET",
    "FAULT_CAT_COMMAND_TIMEOUT",
    "FAULT_CAT_CREATE_TIMEOUT",
    "FAULT_CAT_EVICTION_PREEMPTION",
    "FAULT_CAT_GUEST_OOM",
    "FAULT_CAT_IMAGE_PULL_UNPACK",
    "FAULT_CAT_NO_CAPACITY",
    "FAULT_CAT_NONZERO_EXIT",
    "FAULT_CAT_OTHER",
    "FAULT_CAT_SANDBOX_CRASH",
    "FAULT_CAT_SNAPSHOT_RESTORE_FAILURE",
    "FAULT_CAT_TRANSPORT_ERROR",
    "FAULT_CAT_WAKE_RESUME_FAILURE",
    "FAULT_PHASE_BEFORE_EPISODE",
    "FAULT_PHASE_DURING_EPISODE",
    "FAULT_TIERS",
    "FAULT_TIER_BEFORE_EPISODE",
    "FAULT_TIER_DURING_EPISODE",
    "FAULT_TIER_POLICY",
    "FaultPhase",
    "MAX_FAULT_DETAIL_LEN",
    "PERMITTED_FAULT_PAIRS",
    "VALID_FAULT_PHASES",
    "classify_fault",
    "format_fault_detail",
    "validate_fault_phase",
    "validate_target_rate",
]


def validate_fault_phase(phase: Any) -> str:
    """Validate that ``phase`` is ``"before_episode"`` or ``"during_episode"``."""
    if type(phase) is not str or phase not in VALID_FAULT_PHASES:
        raise ValueError(
            f"phase must be one of {sorted(VALID_FAULT_PHASES)}, got {phase!r}"
        )
    return phase


def validate_target_rate(target_rate: Any) -> float:
    """Validate that ``target_rate`` is a finite float in ``(0.0, 1.0]``."""
    if (
        isinstance(target_rate, bool)
        or not isinstance(target_rate, (int, float))
        or target_rate <= 0.0
        or target_rate > 1.0
        or not math.isfinite(target_rate)
    ):
        raise ValueError(
            f"target_rate must be a finite float in (0.0, 1.0], got {target_rate!r}"
        )
    return float(target_rate)


def _is_rpc_code(err: BaseException | None, code: grpc.StatusCode) -> bool:
    return isinstance(err, RpcError) and err.code == code


def _rpc_code_name(err: BaseException | None) -> str | None:
    if isinstance(err, RpcError) and isinstance(err.code, grpc.StatusCode):
        return err.code.name
    return None


def _single_line(text: str) -> str:
    return " ".join(text.replace("\r\n", " ").replace("\r", " ").replace("\n", " ").split())


def classify_fault(exc: BaseException, phase: str) -> tuple[str, str]:
    """Classify ``exc`` into one of the 13 permitted ``(tier, category)`` pairs.

    Implements the priority table in ``AC-26.2`` (including the FL-94
    ``SandboxLostError`` crash row) using ``phase``, ``isinstance`` checks,
    structured attributes, and ``__cause__`` only. Never inspects ``str(exc)``.
    """
    valid_phase = validate_fault_phase(phase)
    if not isinstance(exc, BaseException):
        raise TypeError(f"exc must be a BaseException, got {type(exc).__name__}")

    # Row 1: cancellations and interrupts (any phase).
    if isinstance(exc, (asyncio.CancelledError, KeyboardInterrupt)):
        return FAULT_TIER_POLICY, FAULT_CAT_NONZERO_EXIT

    # Row 2: strict-mode command timeout (any phase).
    if isinstance(exc, CommandTimeoutError):
        return FAULT_TIER_POLICY, FAULT_CAT_COMMAND_TIMEOUT

    # Rows 3 & 4: strict-mode command execution errors (any phase).
    if isinstance(exc, CommandExecutionError):
        result = getattr(exc, "result", None)
        if (
            result is not None
            and not getattr(result, "timed_out", False)
            and getattr(result, "exit_code", None) == 137
        ):
            return FAULT_TIER_POLICY, FAULT_CAT_GUEST_OOM
        return FAULT_TIER_POLICY, FAULT_CAT_NONZERO_EXIT

    # Row 5: command start failure inside the guest (any phase).
    if isinstance(exc, CommandStartError):
        return FAULT_TIER_POLICY, FAULT_CAT_NONZERO_EXIT

    # Row 6: capacity exhaustion signaled by ate-env-api or FleetConfig.max_running_per_pool.
    if isinstance(exc, SandboxStartError) and exc.reason == START_FAILURE_NO_CAPACITY:
        return FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_NO_CAPACITY

    if valid_phase == FAULT_PHASE_BEFORE_EPISODE:
        # Row 7: SandboxStartError (no reason) wrapping a timeout or deadline exceeded.
        if isinstance(exc, SandboxStartError) and exc.reason is None:
            cause = exc.__cause__
            if (
                isinstance(cause, _TIMEOUT_ERRORS)
                or _is_rpc_code(cause, grpc.StatusCode.DEADLINE_EXCEEDED)
                or exc.status == "grpc DEADLINE_EXCEEDED"
            ):
                return FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_CREATE_TIMEOUT

        # Row 8: direct timeout or deadline exceeded before episode.
        if (
            isinstance(exc, _TIMEOUT_ERRORS)
            or _is_rpc_code(exc, grpc.StatusCode.DEADLINE_EXCEEDED)
            or (
                isinstance(exc, SandboxUnavailableError)
                and exc.status == "grpc DEADLINE_EXCEEDED"
            )
        ):
            return FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_CREATE_TIMEOUT

        # Row 9: SandboxStartError (no reason) wrapping transport UNAVAILABLE.
        if isinstance(exc, SandboxStartError) and exc.reason is None:
            if (
                _is_rpc_code(exc.__cause__, grpc.StatusCode.UNAVAILABLE)
                or exc.status == "grpc UNAVAILABLE"
            ):
                return FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_TRANSPORT_ERROR

        # Row 10: non-deadline SandboxUnavailableError or UNAVAILABLE RpcError.
        if isinstance(exc, SandboxUnavailableError) or _is_rpc_code(
            exc, grpc.StatusCode.UNAVAILABLE
        ):
            return FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_TRANSPORT_ERROR

        # Row 11: catch-all before episode.
        return FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_OTHER

    # valid_phase == FAULT_PHASE_DURING_EPISODE:
    # Rows 12 & 13: SandboxStartError during episode.
    if isinstance(exc, SandboxStartError):
        if exc.reason == START_FAILURE_CRASHED:
            return FAULT_TIER_DURING_EPISODE, FAULT_CAT_SANDBOX_CRASH
        return FAULT_TIER_DURING_EPISODE, FAULT_CAT_WAKE_RESUME_FAILURE

    # Row 12a (FL-94): crashed SandboxLostError during episode.
    if isinstance(exc, SandboxLostError) and exc.reason == START_FAILURE_CRASHED:
        return FAULT_TIER_DURING_EPISODE, FAULT_CAT_SANDBOX_CRASH

    # Row 14: handle-wrapped InfrastructureError / SandboxProtocolError with policy __cause__.
    if (
        isinstance(exc, InfrastructureError)
        and not isinstance(exc, _EXCLUDED_POLICY_WRAPPERS)
        and isinstance(exc.__cause__, _POLICY_CAUSE_ERRORS)
    ):
        return FAULT_TIER_POLICY, FAULT_CAT_NONZERO_EXIT

    # Row 15: remaining InfrastructureError or RpcError during episode.
    if isinstance(exc, (InfrastructureError, RpcError)):
        return FAULT_TIER_DURING_EPISODE, FAULT_CAT_OTHER

    # Row 16: catch-all during episode (policy / user exceptions).
    return FAULT_TIER_POLICY, FAULT_CAT_NONZERO_EXIT


def format_fault_detail(exc: BaseException, tier: str) -> str | None:
    """Return a single-line structured fault summary (<= 200 chars), or None for tier 2.

    Uses only the exception class name, allowlisted SDK structured fields
    (``reason`` in ``START_FAILURE_*`` or FL-88 ``SandboxLostError`` reasons,
    ``status`` in ``grpc <CODE>`` / ``grpc RpcError``), gRPC ``code``, and
    ``__cause__`` class and gRPC ``code``. Never reads ``str(exc)``,
    ``str(exc.__cause__)``, or arbitrary caller-set ``reason`` / ``status``
    strings.
    """
    if tier not in FAULT_TIERS:
        raise ValueError(f"tier must be one of {FAULT_TIERS}, got {tier!r}")
    if tier == FAULT_TIER_POLICY:
        return None
    if not isinstance(exc, BaseException):
        raise TypeError(f"exc must be a BaseException, got {type(exc).__name__}")

    name = _single_line(type(exc).__name__) or "BaseException"
    parts: list[str] = []

    if (
        isinstance(exc, SandboxStartError)
        and type(exc.reason) is str
        and exc.reason in _ALLOWED_START_REASONS
    ):
        parts.append(f"reason={exc.reason}")

    if (
        isinstance(exc, SandboxLostError)
        and type(exc.reason) is str
        and exc.reason in _ALLOWED_LOST_REASONS
    ):
        parts.append(f"reason={exc.reason}")

    if (
        isinstance(exc, InfrastructureError)
        and type(exc.status) is str
        and exc.status in _ALLOWED_STATUS_VALUES
    ):
        parts.append(f"status={exc.status}")

    code_name = _rpc_code_name(exc)
    if code_name:
        parts.append(f"code={code_name}")

    cause = exc.__cause__
    if cause is not None:
        cause_name = _single_line(type(cause).__name__) or "BaseException"
        parts.append(f"cause={cause_name}")
        cause_code = _rpc_code_name(cause)
        if cause_code:
            parts.append(f"cause_code={cause_code}")

    detail = f"{name}({', '.join(parts)})" if parts else name
    if len(detail) > MAX_FAULT_DETAIL_LEN:
        return detail[: MAX_FAULT_DETAIL_LEN - 3] + "..."
    return detail
