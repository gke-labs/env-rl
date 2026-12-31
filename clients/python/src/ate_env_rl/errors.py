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

"""Exceptions raised by the ate-env client."""

from __future__ import annotations

import re
from typing import Any

import grpc

__all__ = [
    "EnvError",
    "NotFoundError",
    "InvalidArgumentError",
    "PermissionDeniedError",
    "FailedPreconditionError",
    "ProcessExitedError",
    "RpcError",
    "map_rpc_error",
    "InfrastructureError",
    "SandboxUnavailableError",
    "SandboxLostError",
    "SandboxProtocolError",
    "CommandStartError",
    "ProcessLostError",
    "SandboxStartError",
    "START_FAILURE_CRASHED",
    "START_FAILURE_KEY",
    "START_FAILURE_NO_CAPACITY",
    "CommandExecutionError",
    "CommandTimeoutError",
    "PreflightError",
]


class EnvError(Exception):
    """Base class for all ate-env client errors."""


class NotFoundError(EnvError):
    """Environment, process, file, or directory does not exist."""


class InvalidArgumentError(EnvError):
    """The server rejected the request as malformed."""


class PermissionDeniedError(EnvError):
    """Access denied — e.g. a file path outside the workspace sandbox."""


class FailedPreconditionError(EnvError):
    """The operation is not valid in the target's current state."""


class ProcessExitedError(FailedPreconditionError):
    """The process has already exited (signals and stdin need a running one)."""


class RpcError(EnvError):
    """Any other RPC failure; carries the gRPC status code."""

    def __init__(self, message: str, code: grpc.StatusCode | None = None):
        super().__init__(message)
        self.code = code


# Trailing metadata key ate-env-api sets on a guest call that failed because
# the environment cannot start (internal/apiservice.StartFailureKey). Its
# value is a START_FAILURE_* reason.
START_FAILURE_KEY = "ate-env-start-failure"
# The control plane moved the environment to CRASHED while it was waking.
START_FAILURE_CRASHED = "crashed"
# No worker had room to run the environment for ate-env-api's
# --wake-no-capacity-grace, or a local FleetConfig.max_running_per_pool cap
# timed out waiting for a pool slot.
START_FAILURE_NO_CAPACITY = "no-capacity"


def _start_failure_reason(err: grpc.RpcError) -> str | None:
    """The START_FAILURE_KEY trailer of a failed call, if it carries one."""
    trailing = getattr(err, "trailing_metadata", None)
    if not callable(trailing):
        return None
    try:
        items = trailing() or ()
        for key, value in items:
            if key == START_FAILURE_KEY:
                return value.decode() if isinstance(value, bytes) else str(value)
    except Exception:
        return None
    return None


def map_rpc_error(err: BaseException) -> BaseException:
    """Convert a grpc.RpcError (including grpc.aio.AioRpcError) into an EnvError.

    A call that ate-env-api marked with START_FAILURE_KEY (the environment is
    CRASHED, either before the call or while waking, or no worker had room for
    it) becomes a retryable SandboxStartError carrying the reason, whatever its
    status code. Non-RPC exceptions pass through unchanged.
    """
    if not isinstance(err, grpc.RpcError):
        return err
    code = err.code()
    details = err.details() or str(err)
    reason = _start_failure_reason(err)
    if reason:
        status = f"grpc {code.name}" if code is not None else None
        return SandboxStartError(details, status=status, reason=reason)
    if code == grpc.StatusCode.NOT_FOUND:
        return NotFoundError(details)
    if code == grpc.StatusCode.INVALID_ARGUMENT:
        return InvalidArgumentError(details)
    if code == grpc.StatusCode.PERMISSION_DENIED:
        return PermissionDeniedError(details)
    if code == grpc.StatusCode.FAILED_PRECONDITION:
        if "has exited" in details:
            return ProcessExitedError(details)
        return FailedPreconditionError(details)
    return RpcError(details, code)


# ---------------------------------------------------------------------------
# Infrastructure and Execution Errors
#
# Contract: ExecResult is returned only when the guest ran the command and it
# either exited or was killed at timeout_s (timed_out=True). Every other outcome
# raises an InfrastructureError. Transport and HTTP/gRPC statuses are never
# encoded as exit codes.
# ---------------------------------------------------------------------------


class InfrastructureError(EnvError):
    """The SDK could not obtain a verdict from the sandbox for this call.

    Never score these as agent failures (e.g. reward 0). Retry the rollout on a
    fresh sandbox when ``retryable`` is True, otherwise mask it.

    Attributes:
        sandbox_id: Sandbox the call targeted, when known.
        status: Transport status, e.g. "grpc UNAVAILABLE".
        retryable: Whether retrying on a fresh sandbox may succeed.
    """

    default_retryable: bool = True

    def __init__(
        self,
        message: str,
        *,
        sandbox_id: str | None = None,
        status: str | None = None,
        retryable: bool | None = None,
    ):
        super().__init__(message)
        self.sandbox_id = sandbox_id
        self.status = status
        self.retryable = self.default_retryable if retryable is None else retryable

    def __reduce__(self):
        return (
            _rebuild_infra_error,
            (type(self), str(self), self.sandbox_id, self.status, self.retryable),
        )


def _rebuild_infra_error(
    cls: type,
    message: str,
    sandbox_id: str | None,
    status: str | None,
    retryable: bool,
) -> InfrastructureError:
    return cls(message, sandbox_id=sandbox_id, status=status, retryable=retryable)


class SandboxUnavailableError(InfrastructureError):
    """Sandbox or data plane unreachable, gone, overloaded, or failed mid-call.

    Examples: connection refused/reset, gRPC UNAVAILABLE/UNKNOWN/INTERNAL/ABORTED,
    environment not found during lifecycle operations.
    """

    default_retryable = True


class SandboxLostError(SandboxUnavailableError):
    """The sandbox is no longer usable or no longer the same instance (FL-88).

    Attributes:
        reason: Why the sandbox was lost: ``"crashed"``, ``"deleted"``,
            ``"unreachable"``, ``"replaced"``, or ``"restarted"``.
        crash_reason: The environment's control-plane crash message when
            ``reason`` is ``"crashed"``; ``""`` otherwise.
    """

    default_retryable = True

    def __init__(
        self,
        message: str,
        *,
        sandbox_id: str | None = None,
        status: str | None = None,
        retryable: bool | None = None,
        reason: str | None = None,
        crash_reason: str = "",
    ):
        super().__init__(message, sandbox_id=sandbox_id, status=status, retryable=retryable)
        self.reason = reason
        self.crash_reason = crash_reason

    def __reduce__(self):
        return (
            _rebuild_lost_error,
            (
                str(self),
                self.sandbox_id,
                self.status,
                self.retryable,
                self.reason,
                self.crash_reason,
            ),
        )


def _rebuild_lost_error(
    message: str,
    sandbox_id: str | None,
    status: str | None,
    retryable: bool,
    reason: str | None,
    crash_reason: str,
) -> SandboxLostError:
    return SandboxLostError(
        message,
        sandbox_id=sandbox_id,
        status=status,
        retryable=retryable,
        reason=reason,
        crash_reason=crash_reason,
    )


class SandboxProtocolError(InfrastructureError):
    """Request rejected or response malformed: a contract or configuration bug.

    Examples: gRPC INVALID_ARGUMENT, PERMISSION_DENIED.
    """

    default_retryable = False


class CommandStartError(InfrastructureError):
    """The guest could not start the command (missing executable or cwd inside guest)."""

    default_retryable = False


class ProcessLostError(InfrastructureError, NotFoundError):
    """The guest no longer has a process whose output the SDK was following.

    ``Env.shell()``, ``Process.wait()`` and ``SandboxHandle.exec`` raise it
    when the guest answers ``NOT_FOUND`` for the process (a cold boot on
    resume, or the retention of exited processes ran out). The exit status
    is unknown, so no partial result comes with it. Retrying the command on
    a fresh sandbox can succeed. It is a ``NotFoundError``, as the Go
    client's ``ProcessLostError`` matches ``ErrNotFound``.

    Attributes:
        process_id: The process the guest no longer has.
        received: How many output bytes, stdout and stderr together, the
            call received before the loss.
    """

    default_retryable = True

    def __init__(
        self,
        message: str,
        *,
        sandbox_id: str | None = None,
        status: str | None = None,
        retryable: bool | None = None,
        process_id: str = "",
        received: int = 0,
    ):
        super().__init__(message, sandbox_id=sandbox_id, status=status, retryable=retryable)
        self.process_id = process_id
        self.received = received

    def __reduce__(self):
        return (
            _rebuild_process_lost_error,
            (
                str(self),
                self.sandbox_id,
                self.status,
                self.retryable,
                self.process_id,
                self.received,
            ),
        )


def _rebuild_process_lost_error(
    message: str,
    sandbox_id: str | None,
    status: str | None,
    retryable: bool,
    process_id: str,
    received: int,
) -> ProcessLostError:
    return ProcessLostError(
        message,
        sandbox_id=sandbox_id,
        status=status,
        retryable=retryable,
        process_id=process_id,
        received=received,
    )


class SandboxStartError(InfrastructureError):
    """Raised when sandbox instantiation, template lookup, or boot fails.

    Attributes:
        reason: Why, when ate-env-api (or a local FleetConfig.max_running_per_pool
            cap) reported a structured start failure: START_FAILURE_CRASHED or
            START_FAILURE_NO_CAPACITY; None otherwise.
    """

    default_retryable = True

    def __init__(
        self,
        message: str,
        *,
        sandbox_id: str | None = None,
        status: str | None = None,
        retryable: bool | None = None,
        reason: str | None = None,
    ):
        super().__init__(message, sandbox_id=sandbox_id, status=status, retryable=retryable)
        self.reason = reason

    def __reduce__(self):
        return (
            _rebuild_start_error,
            (str(self), self.sandbox_id, self.status, self.retryable, self.reason),
        )


def _rebuild_start_error(
    message: str,
    sandbox_id: str | None,
    status: str | None,
    retryable: bool,
    reason: str | None,
) -> SandboxStartError:
    return SandboxStartError(
        message, sandbox_id=sandbox_id, status=status, retryable=retryable, reason=reason
    )


class PreflightError(InfrastructureError):
    """Raised when cluster or API connectivity verification fails.

    Attributes:
        coverage: The ``PreflightCoverage`` of the image pre-flight pass that
            raised (``FleetConfig.preflight_golden="fail"``); None otherwise.
    """

    default_retryable = False

    def __init__(
        self,
        message: str,
        *,
        sandbox_id: str | None = None,
        status: str | None = None,
        retryable: bool | None = None,
        coverage: Any = None,
    ):
        super().__init__(message, sandbox_id=sandbox_id, status=status, retryable=retryable)
        self.coverage = coverage

    def __reduce__(self):
        return (
            _rebuild_preflight_error,
            (str(self), self.sandbox_id, self.status, self.retryable, self.coverage),
        )


def _rebuild_preflight_error(
    message: str,
    sandbox_id: str | None,
    status: str | None,
    retryable: bool,
    coverage: Any,
) -> PreflightError:
    return PreflightError(
        message, sandbox_id=sandbox_id, status=status, retryable=retryable, coverage=coverage
    )


class CommandExecutionError(EnvError):
    """Raised when a non-zero exit code occurs in strict mode."""

    def __init__(self, message: str, result: object = None):
        super().__init__(message)
        self.result = result


class CommandTimeoutError(CommandExecutionError, TimeoutError):
    """Raised in strict mode (check=True) when a command hit its deadline."""


_CORE_SANDBOX_LOSS_GRPC_CODES = frozenset(
    {
        grpc.StatusCode.NOT_FOUND,
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.INTERNAL,
        grpc.StatusCode.ABORTED,
    }
)

_GUEST_RETRYABLE_GRPC_CODES = _CORE_SANDBOX_LOSS_GRPC_CODES | {
    grpc.StatusCode.DEADLINE_EXCEEDED,
}

_SANDBOX_LOSS_GRPC_CODES = _CORE_SANDBOX_LOSS_GRPC_CODES | {
    grpc.StatusCode.UNKNOWN,
    None,
}

# Guest missing-file NotFoundError formats: real guest/filesystem/service.go
# (`file "<path>" not found`) and FakeFileSystemService / os.Open
# (`open <path>: no such file or directory`). Excluded before substring checks
# so paths containing "actor" or "environment" stay FileNotFoundError.
_GUEST_MISSING_FILE_RE = re.compile(
    r'^(?:file "(?:[^"\\]|\\.)*" not found|open [\s\S]+: no such file or directory)\Z'
)


def _is_environment_not_found(exc: NotFoundError) -> bool:
    """Whether a ``NotFoundError`` names a missing environment or actor."""
    raw = str(exc)
    if _GUEST_MISSING_FILE_RE.match(raw):
        return False
    msg = raw.lower()
    return "environment" in msg or "actor" in msg


def _rpc_infra_error(exc: RpcError, env_id: str) -> InfrastructureError:
    """Map an ``RpcError`` from a guest call to a retryable or protocol error."""
    status_name = f"grpc {exc.code.name}" if exc.code else "grpc RpcError"
    if exc.code in _GUEST_RETRYABLE_GRPC_CODES:
        return SandboxUnavailableError(str(exc), sandbox_id=env_id, status=status_name)
    return SandboxProtocolError(str(exc), sandbox_id=env_id, status=status_name)


def _is_sandbox_loss_error(exc: BaseException, *, not_found_means_lost: bool = False) -> bool:
    """Whether ``exc`` from a guest call signals a lost sandbox (FL-58).

    Returns True for ``SandboxUnavailableError``, ``SandboxStartError``, and
    unmapped raw ``RpcError`` or ``NotFoundError`` values (such as from
    ``check_egress``) whose status or message indicates the sandbox or data
    plane is gone or unreachable. Raw ``DEADLINE_EXCEEDED`` on unmapped calls
    like ``check_egress`` stays excluded because ``check_egress``'s ``timeout``
    is a caller-chosen gRPC deadline on a potentially healthy or waking
    sandbox.

    ``CommandTimeoutError``, ``asyncio.CancelledError``, bare
    ``InfrastructureError``, ``CommandStartError``, ``SandboxProtocolError``,
    and ``ProcessExitedError`` return False; callers that want to discard a
    sandbox after timeouts or cancellations should call ``release()``.

    ``ProcessLostError`` returns False, so the handle goes back to the pool
    on recycle. The guest answered, so the sandbox runs: after the retention
    of exited processes ran out nothing is wrong with it, and after a cold
    boot on resume the guest started again with an empty process table, as
    a fresh sandbox does. Only the lost command's state is gone, and the
    caller retries the command.
    """
    if isinstance(exc, ProcessLostError):
        return False
    if isinstance(exc, (SandboxUnavailableError, SandboxStartError)):
        return True
    if isinstance(exc, RpcError):
        return exc.code in _SANDBOX_LOSS_GRPC_CODES
    if isinstance(exc, NotFoundError):
        return True if not_found_means_lost else _is_environment_not_found(exc)
    return False
