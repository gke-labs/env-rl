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

"""Property-based, anchor, and matrix tests for Env identity, is_alive, and lost_sandbox_error.

Covers AE-29 (Env identity latching, _guest_reached for FL-97/FL-98, is_alive,
and concurrent safety) and AE-33 (lost_sandbox_error FL-92 priority, latching,
cause.status copying, error handling, timeout validation, and concurrency).
Uses independent literal oracles with no assume() or filter().
"""

from __future__ import annotations

import asyncio
import builtins
import math
import threading
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from fractions import Fraction
from typing import Any

import grpc
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from ate_env_rl import (
    Client,
    Env,
    EnvError,
    EnvironmentStatus,
    FailedPreconditionError,
    GuestProbe,
    InfrastructureError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    ProbeResult,
    ProcessExitedError,
    ProcessLostError,
    RpcError,
    SandboxLostError,
    SandboxStartError,
    SandboxUnavailableError,
)
from ate_env_rl._gen.ateenv.v1alpha import env_pb2
from ate_env_rl.errors import (
    START_FAILURE_CRASHED,
    START_FAILURE_KEY,
    START_FAILURE_NO_CAPACITY,
)
from ate_env_rl.runtime.substrate_env_client import lost_sandbox_error

_UID_POOL: tuple[str, ...] = ("", "u1", "u2")
_BOOT_POOL: tuple[str, ...] = ("", "b1", "b2")
_CRASH_REASONS: tuple[str, ...] = ("", "oom killed", "exit code 137")
# Five equal seed modes: None means no seed probe runs before the step loop;
# the four tuples run a seed probe returning that (uid, guest_boot_id) pair.
_SEED_MODES: tuple[tuple[str, str] | None, ...] = (
    None,
    ("", ""),
    ("u1", ""),
    ("", "b1"),
    ("u1", "b1"),
)

_ALL_STATUS_INTS: tuple[int, ...] = (
    int(EnvironmentStatus.UNSPECIFIED),
    int(EnvironmentStatus.RESUMING),
    int(EnvironmentStatus.RUNNING),
    int(EnvironmentStatus.SUSPENDING),
    int(EnvironmentStatus.SUSPENDED),
    int(EnvironmentStatus.PAUSING),
    int(EnvironmentStatus.PAUSED),
    int(EnvironmentStatus.CRASHED),
    int(EnvironmentStatus.DELETING),
    99,
    -1,
)
_KNOWN_STATUS_INTS = frozenset(_ALL_STATUS_INTS[:-2])
_ALL_STATUSES: tuple[Any, ...] = (
    EnvironmentStatus.UNSPECIFIED,
    EnvironmentStatus.RESUMING,
    EnvironmentStatus.RUNNING,
    EnvironmentStatus.SUSPENDING,
    EnvironmentStatus.SUSPENDED,
    EnvironmentStatus.PAUSING,
    EnvironmentStatus.PAUSED,
    EnvironmentStatus.CRASHED,
    EnvironmentStatus.DELETING,
    99,
    -1,
)
_NON_RUNNING_ALIVE_STATUS_INTS: tuple[int, ...] = (
    int(EnvironmentStatus.UNSPECIFIED),
    int(EnvironmentStatus.RESUMING),
    int(EnvironmentStatus.SUSPENDING),
    int(EnvironmentStatus.SUSPENDED),
    int(EnvironmentStatus.PAUSING),
    int(EnvironmentStatus.PAUSED),
    99,
    -1,
)
_ALL_GUEST_INTS: tuple[int, ...] = (
    int(GuestProbe.UNSPECIFIED),
    int(GuestProbe.NOT_PROBED),
    int(GuestProbe.REACHABLE),
    int(GuestProbe.UNREACHABLE),
    99,
    -1,
)
_KNOWN_GUEST_INTS = frozenset(_ALL_GUEST_INTS[:-2])
_ALL_GUESTS: tuple[Any, ...] = (
    GuestProbe.UNSPECIFIED,
    GuestProbe.NOT_PROBED,
    GuestProbe.REACHABLE,
    GuestProbe.UNREACHABLE,
    99,
    -1,
)

# Independent literal copy of the five transient gRPC probe codes (AE-33).
# Do not import _TRANSIENT_PROBE_CODES from substrate_env_client.
_LITERAL_TRANSIENT_CODES = (
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.RESOURCE_EXHAUSTED,
    grpc.StatusCode.ABORTED,
    grpc.StatusCode.INTERNAL,
)
# Derive non-transient codes from every grpc.StatusCode outside the five
# transient ones, plus None, so newly added or omitted status codes are caught.
_LITERAL_NON_TRANSIENT_CODES: tuple[grpc.StatusCode | None, ...] = (
    *(c for c in grpc.StatusCode if c not in _LITERAL_TRANSIENT_CODES),
    None,
)

_RAISED_ERRORS = (Exception, asyncio.CancelledError)
_LOCKED_IDENTITY_ATTRS = frozenset({"_uid", "_guest_boot_id", "_guest_reached"})


class _DecoyStatusException(Exception):
    def __init__(self, message: str, status: str) -> None:
        super().__init__(message)
        self.status = status


class _DecoyEnvError(EnvError):
    def __init__(self, message: str, status: str) -> None:
        super().__init__(message)
        self.status = status


class _TrackingLock:
    """Wrapper around Env._identity_lock that tracks acquisitions and current-thread ownership."""

    def __init__(self, inner: threading.Lock) -> None:
        self._inner = inner
        self.acquisitions = 0
        self.generation = 0
        self._owner: int | None = None
        self._count_lock = threading.Lock()

    def locked(self) -> bool:
        return self._inner.locked()

    def held_by_current_thread(self) -> bool:
        return self._inner.locked() and self._owner == threading.get_ident()

    def __enter__(self) -> bool:
        self._inner.acquire()
        self._owner = threading.get_ident()
        self.generation += 1
        with self._count_lock:
            self.acquisitions += 1
        return True

    def __exit__(self, *args: Any) -> None:
        self._owner = None
        self._inner.release()


class _LockedCheckEnv(Env):
    """Env subclass asserting _identity_lock is held on every identity attribute read/write."""

    def __init__(self, client: Client, env_id: str, atespace: str) -> None:
        object.__setattr__(self, "_guard_active", False)
        object.__setattr__(self, "_write_gens_local", threading.local())
        super().__init__(client, env_id, atespace)
        tracker = _TrackingLock(object.__getattribute__(self, "_identity_lock"))
        object.__setattr__(self, "_identity_lock", tracker)
        object.__setattr__(self, "_guard_active", True)

    def _record_and_compare_identity(
        self,
        uid: str,
        guest_boot_id: str,
        *,
        guest: GuestProbe = GuestProbe.UNSPECIFIED,
    ) -> tuple[bool, bool]:
        local = object.__getattribute__(self, "_write_gens_local")
        gens: set[int] = set()
        local.gens = gens
        try:
            return super()._record_and_compare_identity(uid, guest_boot_id, guest=guest)
        finally:
            local.gens = None
            assert len(gens) <= 1, (
                f"split _identity_lock across identity writes: lock generations {sorted(gens)}"
            )

    def __getattribute__(self, name: str) -> Any:
        if name in _LOCKED_IDENTITY_ATTRS and object.__getattribute__(self, "_guard_active"):
            lock: _TrackingLock = object.__getattribute__(self, "_identity_lock")
            assert lock.held_by_current_thread(), (
                f"read of Env.{name} without holding _identity_lock"
            )
        return object.__getattribute__(self, name)

    def __setattr__(self, name: str, value: Any) -> None:
        if name in _LOCKED_IDENTITY_ATTRS and object.__getattribute__(self, "_guard_active"):
            lock: _TrackingLock = object.__getattribute__(self, "_identity_lock")
            assert lock.held_by_current_thread(), (
                f"write of Env.{name} without holding _identity_lock"
            )
            gens: set[int] | None = getattr(
                object.__getattribute__(self, "_write_gens_local"), "gens", None
            )
            if gens is not None:
                gens.add(lock.generation)
        object.__setattr__(self, name, value)


def _new_checked_env(client: Client, env_id: str, atespace: str) -> tuple[_LockedCheckEnv, _TrackingLock]:
    env = _LockedCheckEnv(client, env_id, atespace)
    tracker: _TrackingLock = object.__getattribute__(env, "_identity_lock")
    return env, tracker


def _read_identity(env: Env) -> tuple[str, str, bool]:
    """Read latched identity fields via object.__getattribute__ under the raw lock."""
    lock = object.__getattribute__(env, "_identity_lock")
    raw_lock = lock._inner if isinstance(lock, _TrackingLock) else lock
    with raw_lock:
        return (
            object.__getattribute__(env, "_uid"),
            object.__getattribute__(env, "_guest_boot_id"),
            object.__getattribute__(env, "_guest_reached"),
        )


@dataclass(frozen=True)
class _CauseSpec:
    kind: str  # "omit", "none", "infra", "unavailable", "start", "process_lost", "runtime", "decoy_*"
    status: str | None = None
    retryable: bool | None = None
    sandbox_id: str | None = None

    def build(self) -> BaseException | None:
        if self.kind in ("omit", "none"):
            return None
        if self.kind == "infra":
            return InfrastructureError(
                "infra failure",
                sandbox_id=self.sandbox_id,
                status=self.status,
                retryable=self.retryable,
            )
        if self.kind == "unavailable":
            return SandboxUnavailableError(
                "unavailable",
                sandbox_id=self.sandbox_id,
                status=self.status,
                retryable=self.retryable,
            )
        if self.kind == "start":
            return SandboxStartError(
                "start failed",
                sandbox_id=self.sandbox_id,
                status=self.status,
                retryable=self.retryable,
                reason="crashed",
            )
        if self.kind == "process_lost":
            return ProcessLostError(
                "process lost",
                sandbox_id=self.sandbox_id,
                status=self.status,
                retryable=self.retryable,
            )
        if self.kind == "runtime":
            return RuntimeError("plain runtime error")
        if self.kind == "decoy_exc":
            return _DecoyStatusException("decoy", status=self.status or "grpc DECOY")
        if self.kind == "decoy_env":
            return _DecoyEnvError("decoy env", status=self.status or "grpc DECOY_ENV")
        err = RpcError("decoy rpc", code=grpc.StatusCode.UNAVAILABLE)
        err.status = self.status or "grpc DECOY_RPC"  # type: ignore[attr-defined]
        return err

    def expected_status(self) -> str | None:
        if self.kind in ("infra", "unavailable", "start", "process_lost"):
            return self.status
        return None


_CAUSE_SPECS: tuple[_CauseSpec, ...] = (
    _CauseSpec("omit"),
    _CauseSpec("none"),
    _CauseSpec("infra", None),
    _CauseSpec("infra", ""),
    _CauseSpec("infra", "grpc UNAVAILABLE", retryable=False, sandbox_id="other-sb"),
    _CauseSpec("unavailable", "grpc DEADLINE_EXCEEDED", retryable=False, sandbox_id="other-sb"),
    _CauseSpec("start", "grpc FAILED_PRECONDITION", retryable=False, sandbox_id="other-sb"),
    _CauseSpec("process_lost", None),
    _CauseSpec("process_lost", "grpc NOT_FOUND", retryable=False, sandbox_id="other-sb"),
    _CauseSpec("runtime"),
    _CauseSpec("decoy_exc", "grpc DECOY"),
    _CauseSpec("decoy_env", "grpc DECOY_ENV"),
    _CauseSpec("decoy_rpc", "grpc DECOY_RPC"),
)
_KEY_MATRIX_CAUSE_SPECS: tuple[_CauseSpec, ...] = (
    _CauseSpec("omit"),
    _CauseSpec("none"),
    _CauseSpec("infra", "grpc UNAVAILABLE", retryable=False, sandbox_id="other-sb"),
    _CauseSpec("process_lost", "grpc NOT_FOUND", retryable=False, sandbox_id="other-sb"),
    _CauseSpec("decoy_env", "grpc DECOY_ENV"),
)


@dataclass(frozen=True)
class _TimeoutSpec:
    kind: str  # "omit", "valid", "type_err", "value_err"
    value: Any = None


_INVALID_TIMEOUT_SPECS: tuple[_TimeoutSpec, ...] = (
    _TimeoutSpec("type_err", True),
    _TimeoutSpec("type_err", False),
    _TimeoutSpec("type_err", "bad"),
    _TimeoutSpec("type_err", "10"),
    _TimeoutSpec("type_err", [1]),
    _TimeoutSpec("type_err", complex(1, 0)),
    _TimeoutSpec("type_err", Decimal("1")),
    _TimeoutSpec("type_err", Decimal("0")),
    _TimeoutSpec("value_err", float("nan")),
    _TimeoutSpec("value_err", float("inf")),
    _TimeoutSpec("value_err", float("-inf")),
    _TimeoutSpec("value_err", 10**400),
    _TimeoutSpec("value_err", 3_153_600_001),
    _TimeoutSpec("value_err", timedelta(seconds=3_153_600_001)),
    _TimeoutSpec("value_err", -1),
    _TimeoutSpec("value_err", -0.001),
    _TimeoutSpec("value_err", Fraction(-1, 2)),
    _TimeoutSpec("value_err", timedelta(seconds=-1)),
    _TimeoutSpec("value_err", timedelta(microseconds=-1)),
)


@dataclass(frozen=True)
class _ErrSpec:
    kind: str
    code: grpc.StatusCode | None = None
    reason: str = ""
    bytes_trailer: bool = False

    def build_stub(self) -> BaseException:
        if self.kind == "not_found":
            return NotFoundError("missing environment")
        if self.kind == "builtin_timeout":
            return builtins.TimeoutError("local probe timeout")
        if self.kind == "asyncio_timeout":
            return asyncio.TimeoutError("async probe timeout")
        if self.kind == "rpc":
            return RpcError(f"rpc {self.code}", code=self.code)
        if self.kind == "permission_denied":
            return PermissionDeniedError("denied")
        if self.kind == "failed_precondition":
            return FailedPreconditionError("precond")
        if self.kind == "process_exited":
            return ProcessExitedError("process p1 has exited")
        if self.kind == "invalid_argument":
            return InvalidArgumentError("invalid")
        if self.kind == "start_failure":
            status_str = f"grpc {self.code.name}" if self.code is not None else None
            return SandboxStartError("cannot start", status=status_str, reason=self.reason)
        if self.kind == "cancelled":
            return asyncio.CancelledError("cancelled")
        return RuntimeError("unexpected probe failure")

    def build_proto(self) -> BaseException:
        if self.kind == "not_found":
            return _FakeGrpcRpcError(grpc.StatusCode.NOT_FOUND, "missing environment")
        if self.kind == "permission_denied":
            return _FakeGrpcRpcError(grpc.StatusCode.PERMISSION_DENIED, "denied")
        if self.kind == "failed_precondition":
            return _FakeGrpcRpcError(grpc.StatusCode.FAILED_PRECONDITION, "precond")
        if self.kind == "process_exited":
            return _FakeGrpcRpcError(grpc.StatusCode.FAILED_PRECONDITION, "process p1 has exited")
        if self.kind == "invalid_argument":
            return _FakeGrpcRpcError(grpc.StatusCode.INVALID_ARGUMENT, "invalid")
        if self.kind == "start_failure":
            val: str | bytes = self.reason.encode() if self.bytes_trailer else self.reason
            return _FakeGrpcRpcError(
                self.code,
                "cannot start",
                trailing=((START_FAILURE_KEY, val),),
            )
        if self.kind == "rpc":
            name = self.code.name if self.code is not None else "NONE"
            return _FakeGrpcRpcError(self.code, f"fail {name}")
        # Non-gRPC exceptions are raised directly from the stub and pass through Client.probe.
        return self.build_stub()

    def is_not_found(self, *, proto_mode: bool) -> bool:
        if self.kind == "not_found":
            return True
        return proto_mode and self.kind == "rpc" and self.code == grpc.StatusCode.NOT_FOUND

    def is_transient(self) -> bool:
        if self.kind in ("builtin_timeout", "asyncio_timeout"):
            return True
        if self.kind == "rpc":
            return self.code in _LITERAL_TRANSIENT_CODES
        return False


_TRANSIENT_ERR_SPECS: tuple[_ErrSpec, ...] = (
    *(_ErrSpec("rpc", c) for c in _LITERAL_TRANSIENT_CODES),
    _ErrSpec("builtin_timeout"),
    _ErrSpec("asyncio_timeout"),
)
_PERMANENT_RPC_ERR_SPECS: tuple[_ErrSpec, ...] = tuple(
    _ErrSpec("rpc", c) for c in _LITERAL_NON_TRANSIENT_CODES
)
_PERMANENT_OTHER_ERR_SPECS: tuple[_ErrSpec, ...] = (
    _ErrSpec("permission_denied"),
    _ErrSpec("failed_precondition"),
    _ErrSpec("process_exited"),
    _ErrSpec("invalid_argument"),
    _ErrSpec("start_failure", grpc.StatusCode.FAILED_PRECONDITION, START_FAILURE_CRASHED),
    _ErrSpec(
        "start_failure",
        grpc.StatusCode.FAILED_PRECONDITION,
        START_FAILURE_CRASHED,
        bytes_trailer=True,
    ),
    _ErrSpec("start_failure", grpc.StatusCode.RESOURCE_EXHAUSTED, START_FAILURE_NO_CAPACITY),
    _ErrSpec("start_failure", None, START_FAILURE_CRASHED),
    _ErrSpec("cancelled"),
    _ErrSpec("runtime"),
)
_PERMANENT_ERR_SPECS: tuple[_ErrSpec, ...] = (
    *_PERMANENT_RPC_ERR_SPECS,
    *_PERMANENT_OTHER_ERR_SPECS,
)
_ALL_ERR_SPECS: tuple[_ErrSpec, ...] = (
    _ErrSpec("not_found"),
    *_TRANSIENT_ERR_SPECS,
    *_PERMANENT_ERR_SPECS,
)


def _draw_permanent_err(draw: st.DrawFn) -> _ErrSpec:
    if draw(st.booleans()):
        return draw(st.sampled_from(_PERMANENT_RPC_ERR_SPECS))
    return draw(st.sampled_from(_PERMANENT_OTHER_ERR_SPECS))


def _assert_mapped_proto_error(spec: _ErrSpec, exc: BaseException, injected: BaseException) -> None:
    if not isinstance(injected, grpc.RpcError):
        assert exc is injected
        return
    if spec.kind == "start_failure":
        assert isinstance(exc, SandboxStartError)
        assert exc.reason == spec.reason
        want_status = f"grpc {spec.code.name}" if spec.code is not None else None
        assert exc.status == want_status
        return
    if spec.kind == "process_exited":
        assert isinstance(exc, ProcessExitedError)
        return
    if spec.kind == "failed_precondition" or (
        spec.kind == "rpc" and spec.code == grpc.StatusCode.FAILED_PRECONDITION
    ):
        assert isinstance(exc, FailedPreconditionError)
        assert not isinstance(exc, ProcessExitedError)
        return
    if spec.kind == "not_found" or (spec.kind == "rpc" and spec.code == grpc.StatusCode.NOT_FOUND):
        assert isinstance(exc, NotFoundError)
        return
    if spec.kind == "permission_denied" or (
        spec.kind == "rpc" and spec.code == grpc.StatusCode.PERMISSION_DENIED
    ):
        assert isinstance(exc, PermissionDeniedError)
        return
    if spec.kind == "invalid_argument" or (
        spec.kind == "rpc" and spec.code == grpc.StatusCode.INVALID_ARGUMENT
    ):
        assert isinstance(exc, InvalidArgumentError)
        return
    assert isinstance(exc, RpcError)
    assert exc.code == spec.code


@dataclass(frozen=True)
class _ProbeCall:
    env_id: str
    atespace: str
    timeout: Any


class _StubClient(Client):
    """Minimal in-memory Client stub that bypasses gRPC and Client._grpc_timeout."""

    def __init__(
        self,
        handler: Callable[[_ProbeCall], Any],
        *,
        expected_target: tuple[str, str] | None = None,
    ) -> None:
        self._handler = handler
        self._expected_target = expected_target
        self.calls: list[_ProbeCall] = []
        self._lock = threading.Lock()

    async def probe(
        self,
        id: str,
        *,
        atespace: str = "ate-env",
        timeout: float | timedelta | None = None,
    ) -> ProbeResult:
        if self._expected_target is not None:
            assert (id, atespace) == self._expected_target
        call = _ProbeCall(id, atespace, timeout)
        with self._lock:
            self.calls.append(call)
        outcome = self._handler(call)
        if asyncio.iscoroutine(outcome):
            outcome = await outcome
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


class _FakeEnvServiceStub:
    def __init__(
        self,
        handler: Callable[[env_pb2.ProbeEnvironmentRequest, Any], Any],
        *,
        expected_target: tuple[str, str] | None = None,
    ) -> None:
        self._handler = handler
        self._expected_target = expected_target
        self.calls: list[tuple[str, str, Any]] = []

    async def ProbeEnvironment(
        self,
        req: env_pb2.ProbeEnvironmentRequest,
        *,
        metadata: Any = (),
        timeout: Any = None,
    ) -> env_pb2.ProbeEnvironmentResponse:
        del metadata
        if self._expected_target is not None:
            assert (req.id, req.atespace) == self._expected_target
        self.calls.append((req.id, req.atespace, timeout))
        outcome = self._handler(req, timeout)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


class _FakeGrpcRpcError(grpc.RpcError):
    def __init__(
        self,
        code: grpc.StatusCode | None,
        details: str,
        *,
        trailing: tuple[tuple[str, str | bytes], ...] = (),
    ) -> None:
        super().__init__()
        self._code = code
        self._details = details
        self._trailing = trailing

    def code(self) -> grpc.StatusCode | None:
        return self._code

    def details(self) -> str:
        return self._details

    def trailing_metadata(self) -> tuple[tuple[str, str | bytes], ...]:
        return self._trailing


class _StubProtoClient(Client):
    """Client subclass that executes real Client.probe against an in-memory proto stub."""

    def __init__(self, stub: _FakeEnvServiceStub) -> None:
        self._environments = stub  # type: ignore[assignment]
        self._auth_token_source = None
        self.tracer = None
        self._target = None


def _timeouts_equal(got: Any, want: Any) -> bool:
    if want is None:
        return got is None
    if isinstance(want, timedelta):
        return isinstance(got, timedelta) and got == want
    if isinstance(got, bool):
        return False
    if type(got) is not type(want):
        return False
    if isinstance(want, float):
        return got == want and math.copysign(1.0, got) == math.copysign(1.0, want)
    return got == want


def _expected_grpc_deadline(timeout: Any) -> float | None:
    if timeout is None:
        return None
    if isinstance(timeout, timedelta):
        return timeout.total_seconds()
    return float(timeout)


def _assert_proto_deadline(got: Any, want_timeout: Any) -> None:
    want_dl = _expected_grpc_deadline(want_timeout)
    if want_dl is None:
        assert got is None
    else:
        assert type(got) is float
        assert got == want_dl


def _valid_timeout_strategy() -> st.SearchStrategy[_TimeoutSpec]:
    return st.one_of(
        st.just(_TimeoutSpec("omit")),
        st.just(_TimeoutSpec("valid", None)),
        st.just(_TimeoutSpec("valid", 0)),
        st.just(_TimeoutSpec("valid", 0.0)),
        st.just(_TimeoutSpec("valid", -0.0)),
        st.just(_TimeoutSpec("valid", Fraction(0, 1))),
        st.just(_TimeoutSpec("valid", Fraction(1, 2))),
        st.just(_TimeoutSpec("valid", timedelta(0))),
        st.just(_TimeoutSpec("valid", 1)),
        st.just(_TimeoutSpec("valid", 10.0)),
        st.just(_TimeoutSpec("valid", 3_153_600_000)),
        st.builds(
            lambda x: _TimeoutSpec("valid", x),
            st.floats(min_value=0.001, max_value=3600.0, allow_nan=False, allow_infinity=False),
        ),
        st.builds(
            lambda us: _TimeoutSpec("valid", timedelta(microseconds=us)),
            st.integers(min_value=1, max_value=60_000_000),
        ),
    )


def _probe_result_strategy() -> st.SearchStrategy[ProbeResult]:
    return st.builds(
        ProbeResult,
        status=st.sampled_from(_ALL_STATUSES),
        crash_reason=st.sampled_from(_CRASH_REASONS),
        guest=st.sampled_from(_ALL_GUESTS),
        uid=st.sampled_from(_UID_POOL),
        guest_boot_id=st.sampled_from(_BOOT_POOL),
    )


def _other_id(pool: tuple[str, ...], current: str) -> str:
    for item in pool:
        if item and item != current:
            return item
    return pool[1]


def _oracle_latch(
    model_uid: str,
    model_boot: str,
    model_reached: bool,
    uid: str,
    boot: str,
    guest: Any,
) -> tuple[str, str, bool, bool, bool]:
    if not model_uid and uid:
        model_uid = uid
    uid_mismatch = bool(model_uid and uid and uid != model_uid)
    if not model_boot and boot and (not model_uid or uid == model_uid):
        model_boot = boot
    if guest == GuestProbe.REACHABLE and (not model_uid or uid == model_uid):
        model_reached = True
    boot_mismatch = bool(model_boot and boot and boot != model_boot)
    return model_uid, model_boot, model_reached, uid_mismatch, boot_mismatch


def _oracle_lost_reason(
    uid_mismatch: bool,
    boot_mismatch: bool,
    result: ProbeResult,
) -> tuple[str | None, str]:
    if uid_mismatch:
        return "replaced", ""
    if result.status == EnvironmentStatus.CRASHED:
        return "crashed", result.crash_reason
    if result.status == EnvironmentStatus.DELETING:
        return "deleted", ""
    if boot_mismatch:
        return "restarted", ""
    if result.status == EnvironmentStatus.RUNNING and result.guest == GuestProbe.UNREACHABLE:
        return "unreachable", ""
    return None, ""


def _lost_call_kwargs(cause_spec: _CauseSpec, timeout_spec: _TimeoutSpec) -> dict[str, Any]:
    kwargs: dict[str, Any] = {}
    if cause_spec.kind != "omit":
        kwargs["cause"] = cause_spec.build()
    if timeout_spec.kind != "omit":
        kwargs["timeout"] = timeout_spec.value
    return kwargs


def _assert_env_identity_and_readonly_mismatch(
    env: Env,
    model_uid: str,
    model_boot: str,
    model_reached: bool,
) -> None:
    assert _read_identity(env) == (model_uid, model_boot, model_reached)
    for u in _UID_POOL:
        for b in _BOOT_POOL:
            want_u = bool(model_uid and u and u != model_uid)
            want_b = bool(model_boot and b and b != model_boot)
            assert env._identity_mismatch(u, b) == (want_u, want_b)
    assert _read_identity(env) == (model_uid, model_boot, model_reached)


def _assert_concurrent_final_state(
    seed_uid: str,
    seed_boot: str,
    seed_reached: bool,
    env: Env,
    delivered: list[tuple[str, str, Any]],
) -> None:
    final_uid, final_boot, final_reached = _read_identity(env)

    has_non_empty_uid = bool(seed_uid) or any(u for u, _, _ in delivered)
    if seed_uid:
        assert final_uid == seed_uid
    elif has_non_empty_uid:
        assert final_uid and any(u == final_uid for u, _, _ in delivered)
    else:
        assert final_uid == ""

    if seed_boot:
        assert final_boot == seed_boot
    elif not final_boot:
        if not final_uid:
            assert not any(b for _, b, _ in delivered)
        else:
            assert not any(u == final_uid and b for u, b, _ in delivered)
    else:
        matched_final = any(u == final_uid and b == final_boot for u, b, _ in delivered)
        matched_empty = not seed_uid and any(u == "" and b == final_boot for u, b, _ in delivered)
        assert matched_final or matched_empty

    if seed_reached:
        assert final_reached is True
    else:
        must_reach = any(
            g == GuestProbe.REACHABLE and (u == final_uid or not final_uid)
            for u, _, g in delivered
        )
        can_reach = any(
            g == GuestProbe.REACHABLE and (u == final_uid or (not seed_uid and u == ""))
            for u, _, g in delivered
        )
        if must_reach:
            assert final_reached is True
        if final_reached:
            assert can_reach


def _assert_atomic_observations(
    seed_uid: str,
    seed_boot: str,
    observed: list[tuple[str, str]],
    delivered: list[tuple[str, str, Any]],
) -> None:
    """Any observed (u != '', b == '') requires a seeded or delivered (u, '') pair."""
    for u, b in observed:
        if u and not b:
            has_empty_boot = (seed_uid == u and not seed_boot) or any(
                du == u and not db for du, db, _ in delivered
            )
            assert has_empty_boot, (
                f"non-atomic identity ({u!r}, '') observed with seed=({seed_uid!r},{seed_boot!r}) "
                f"delivered={delivered!r}"
            )


def _uid_only_window_possible(
    seed_uid: str,
    seed_boot: str,
    final_uid: str,
    final_boot: str,
    delivered: list[tuple[str, str, Any]],
) -> bool:
    """Whether (final_uid, '') can precede latching final_boot in a valid linearization."""
    if seed_boot or not final_uid or not final_boot:
        return False
    # Once uid is latched to final_uid, only a (final_uid, final_boot) response can latch final_boot.
    has_exact_final_pair = any(u == final_uid and b == final_boot for u, b, _ in delivered)
    if not has_exact_final_pair:
        return False
    return seed_uid == final_uid or any(u == final_uid and not b for u, b, _ in delivered)


def _assert_lost_error_fields(
    err: SandboxLostError | None,
    env_id: str,
    want_reason: str | None,
    want_crash: str,
    want_status: str | None,
) -> None:
    if want_reason is None:
        assert err is None
        return
    assert isinstance(err, SandboxLostError)
    assert isinstance(err, SandboxUnavailableError)
    assert err.sandbox_id == env_id
    assert err.retryable is True
    assert err.reason == want_reason
    if want_status is None:
        assert err.status is None
    else:
        assert err.status == want_status
    if want_reason == "crashed":
        assert err.crash_reason == want_crash
        if want_crash:
            assert want_crash in str(err)
        else:
            assert not str(err).endswith(": ")
    else:
        assert err.crash_reason == ""


def _status_from_raw(raw: int, proto_mode: bool) -> Any:
    if raw in _KNOWN_STATUS_INTS:
        return EnvironmentStatus(raw)
    return EnvironmentStatus.UNSPECIFIED if proto_mode else raw


def _guest_from_raw(raw: int, proto_mode: bool) -> Any:
    if raw in _KNOWN_GUEST_INTS:
        return GuestProbe(raw)
    return GuestProbe.UNSPECIFIED if proto_mode else raw


def _run_balanced_two_thread_race(
    pool: ThreadPoolExecutor,
    fn0: Callable[[], Any],
    fn1: Callable[[], Any],
    iteration: int,
) -> tuple[Any, Any]:
    """Run two callables concurrently with balanced wakeups via main-thread go Event."""
    ready = (threading.Event(), threading.Event())
    go = threading.Event()
    fns = (fn0, fn1)

    def _worker(slot: int) -> Any:
        ready[slot].set()
        assert go.wait(timeout=30.0)
        return fns[slot]()

    # Alternate submission order across iterations to avoid single-thread winner skew.
    order = (0, 1) if iteration % 2 == 0 else (1, 0)
    futs: dict[int, Any] = {slot: pool.submit(_worker, slot) for slot in order}
    assert ready[0].wait(timeout=30.0)
    assert ready[1].wait(timeout=30.0)
    go.set()

    results: dict[int, Any] = {}
    first_exc: BaseException | None = None
    for slot in (0, 1):
        try:
            results[slot] = futs[slot].result(timeout=30.0)
        except BaseException as exc:
            if first_exc is None:
                first_exc = exc
    if first_exc is not None:
        raise first_exc
    return results[0], results[1]


@pytest.fixture(scope="module")
def _prop_loop() -> Iterator[asyncio.AbstractEventLoop]:
    loop = asyncio.new_event_loop()
    try:
        yield loop
    finally:
        loop.close()


@pytest.fixture(scope="module")
def _prop_pool(_prop_thread_loops: Callable[[Any], Any]) -> Iterator[ThreadPoolExecutor]:
    # Depend on _prop_thread_loops so pytest tears down the pool (joining worker
    # threads) before closing the per-thread event loops.
    del _prop_thread_loops
    with ThreadPoolExecutor(max_workers=8) as pool:
        yield pool


@pytest.fixture(scope="module")
def _prop_thread_loops() -> Iterator[Callable[[Any], Any]]:
    local = threading.local()
    created: list[asyncio.AbstractEventLoop] = []
    lock = threading.Lock()

    def _run_in_thread(coro: Any) -> Any:
        loop = getattr(local, "loop", None)
        if loop is None:
            loop = asyncio.new_event_loop()
            local.loop = loop
            with lock:
                created.append(loop)
        return loop.run_until_complete(coro)

    try:
        yield _run_in_thread
    finally:
        for loop in created:
            loop.close()


# ---------------------------------------------------------------------------
# AE-29: Literal anchor sequences and exhaustive status/guest/error matrix
# ---------------------------------------------------------------------------


def test_ae29_env_identity_anchors(
    _prop_loop: asyncio.AbstractEventLoop,
    _prop_pool: ThreadPoolExecutor,
    _prop_thread_loops: Callable[[Any], Any],
) -> None:
    """AE-29 / FL-97 / FL-98: literal identity sequences and linearizability anchors."""

    async def _run() -> None:
        next_outcome: Any = None

        def _make_env() -> tuple[_LockedCheckEnv, _TrackingLock]:
            stub = _StubClient(
                lambda _call: next_outcome,
                expected_target=("sb-ae29-anchor", "team-a"),
            )
            return _new_checked_env(stub, "sb-ae29-anchor", "team-a")

        # Anchor 1: ("u1", "") -> ("", "b1") -> ("u1", "b2") -> ("u1", "b1")
        env, tracker = _make_env()
        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.NOT_PROBED, "u1", "")
        assert await env.is_alive() is True
        assert _read_identity(env) == ("u1", "", False)

        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "", "b1")
        assert await env.is_alive() is True
        assert _read_identity(env) == ("u1", "", False)

        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u1", "b2")
        assert await env.is_alive() is True
        assert _read_identity(env) == ("u1", "b2", True)

        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u1", "b1")
        assert await env.is_alive() is False
        assert _read_identity(env) == ("u1", "b2", True)
        assert tracker.acquisitions >= 4

        # Anchor 2: boot-only mismatch before any uid latches, then after uid latches:
        # ("", "b1") -> ("", "b2") [False] -> ("u1", "b1") [True] -> ("", "b2") [False]
        env, tracker = _make_env()
        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "", "b1")
        await env.probe()
        assert _read_identity(env) == ("", "b1", True)

        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "", "b2")
        assert await env.is_alive() is False
        assert _read_identity(env) == ("", "b1", True)

        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u1", "b1")
        assert await env.is_alive() is True
        assert _read_identity(env) == ("u1", "b1", True)

        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "", "b2")
        assert await env.is_alive() is False
        assert _read_identity(env) == ("u1", "b1", True)
        assert tracker.acquisitions >= 4

        # Anchor 3: replacement after suspended does not poison boot or _guest_reached; non-sticky.
        env, _ = _make_env()
        next_outcome = ProbeResult(EnvironmentStatus.SUSPENDED, "", GuestProbe.NOT_PROBED, "u1", "")
        assert await env.is_alive() is True
        assert _read_identity(env) == ("u1", "", False)

        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u2", "b2")
        assert await env.is_alive() is False
        assert _read_identity(env) == ("u1", "", False)

        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u1", "b1")
        assert await env.is_alive() is True
        assert _read_identity(env) == ("u1", "b1", True)

        # Anchor 4: SUSPENDED + UNREACHABLE is False for is_alive; errors keep identity.
        env, tracker = _make_env()
        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u1", "b1")
        assert await env.is_alive() is True
        next_outcome = ProbeResult(
            EnvironmentStatus.SUSPENDED, "", GuestProbe.UNREACHABLE, "u1", "b1"
        )
        assert await env.is_alive() is False
        next_outcome = NotFoundError("gone")
        assert await env.is_alive() is False
        next_outcome = RpcError("exists", code=grpc.StatusCode.ALREADY_EXISTS)
        with pytest.raises(RpcError):
            await env.is_alive()
        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u1", "b1")
        assert await env.is_alive() is True
        assert _read_identity(env) == ("u1", "b1", True)
        # Each of the 3 successful responses acquires _identity_lock at least once.
        assert tracker.acquisitions >= 3

        # Linearizability anchor (async, both orderings): ("u1", "b1") and ("", "b2") on ("", "")
        # can never both return True.
        pair = (
            ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u1", "b1"),
            ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "", "b2"),
        )
        for order in ((0, 1), (1, 0)):
            ready = [asyncio.Event(), asyncio.Event()]
            ready[order[0]].set()

            async def _pair_handle(
                call: _ProbeCall,
                _ready: list[asyncio.Event] = ready,
                _order: tuple[int, int] = order,
            ) -> ProbeResult:
                idx = int(call.timeout) - 1000
                await _ready[idx].wait()
                if idx == _order[0]:
                    _ready[_order[1]].set()
                return pair[idx]

            env_lin, tracker_lin = _new_checked_env(
                _StubClient(_pair_handle, expected_target=("sb-lin", "team-a")),
                "sb-lin",
                "team-a",
            )
            a0, a1 = await asyncio.gather(
                env_lin.is_alive(timeout=1000),
                env_lin.is_alive(timeout=1001),
            )
            assert a0 != a1
            assert tracker_lin.acquisitions >= 2
            final_u, final_b, _ = _read_identity(env_lin)
            assert (final_u, final_b) == (("u1", "b1") if order[0] == 0 else ("u1", "b2"))

    _prop_loop.run_until_complete(_run())

    # Multi-threaded linearizability anchor: ("u1", "b1") vs ("", "b2") from ("", "").
    pair = (
        ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u1", "b1"),
        ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "", "b2"),
    )
    for it in range(50):
        env_t, tracker_t = _new_checked_env(
            _StubClient(
                lambda call: pair[int(call.timeout) - 1000],
                expected_target=("sb-lin-t", "team-a"),
            ),
            "sb-lin-t",
            "team-a",
        )
        a0, a1 = _run_balanced_two_thread_race(
            _prop_pool,
            lambda _env=env_t: _prop_thread_loops(_env.is_alive(timeout=1000)),
            lambda _env=env_t: _prop_thread_loops(_env.is_alive(timeout=1001)),
            it,
        )
        assert a0 != a1
        assert tracker_t.acquisitions >= 2
        final_u, final_b, _ = _read_identity(env_t)
        assert (final_u, final_b) in (("u1", "b1"), ("u1", "b2"))


@pytest.mark.parametrize("proto_mode", [False, True])
def test_ae29_env_status_guest_and_error_matrix(
    _prop_loop: asyncio.AbstractEventLoop,
    proto_mode: bool,
) -> None:
    """AE-29: deterministic matrix over all 66 (status, guest) pairs and all error/timeout shapes."""

    async def _run() -> None:
        next_outcome: Any = None
        target = ("sb-ae29-mat", "team-a")
        if proto_mode:
            proto_stub = _FakeEnvServiceStub(lambda _req, _t: next_outcome, expected_target=target)
            client: Client = _StubProtoClient(proto_stub)
        else:
            stub = _StubClient(lambda _call: next_outcome, expected_target=target)
            client = stub

        # All 11 x 6 = 66 (status, guest) pairs.
        for raw_st in _ALL_STATUS_INTS:
            for raw_g in _ALL_GUEST_INTS:
                st_val = _status_from_raw(raw_st, proto_mode)
                g_val = _guest_from_raw(raw_g, proto_mode)
                env, _ = _new_checked_env(client, *target)
                if proto_mode:
                    next_outcome = env_pb2.ProbeEnvironmentResponse(
                        status=raw_st, guest=raw_g, uid="u1", guest_boot_id="b1"
                    )
                else:
                    next_outcome = ProbeResult(st_val, "", g_val, "u1", "b1")
                want_alive = (
                    st_val not in (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING)
                    and g_val != GuestProbe.UNREACHABLE
                )
                assert await env.is_alive() is want_alive

        # All error specs (every grpc.StatusCode, None, mapped errors, start_failure, process_exited,
        # timeouts, CancelledError, RuntimeError).
        for spec in _ALL_ERR_SPECS:
            env, _ = _new_checked_env(client, *target)
            injected = spec.build_proto() if proto_mode else spec.build_stub()
            next_outcome = injected
            with pytest.raises(_RAISED_ERRORS) as excinfo:
                await env.probe()
            if proto_mode:
                _assert_mapped_proto_error(spec, excinfo.value, injected)
            else:
                assert excinfo.value is injected

            injected2 = spec.build_proto() if proto_mode else spec.build_stub()
            next_outcome = injected2
            if spec.is_not_found(proto_mode=proto_mode):
                assert await env.is_alive() is False
            else:
                with pytest.raises(_RAISED_ERRORS) as excinfo2:
                    await env.is_alive()
                if proto_mode:
                    _assert_mapped_proto_error(spec, excinfo2.value, injected2)
                else:
                    assert excinfo2.value is injected2

        # Valid timeout edge cases (-0.0, Fraction, timedelta, 0, None, 100-year boundary) and invalid timeouts.
        if proto_mode:
            env, _ = _new_checked_env(client, *target)
            for valid_to in (
                None,
                0,
                0.0,
                -0.0,
                Fraction(0, 1),
                Fraction(1, 2),
                timedelta(0),
                timedelta(seconds=2),
                3_153_600_000,
            ):
                next_outcome = env_pb2.ProbeEnvironmentResponse(
                    status=int(EnvironmentStatus.RUNNING),
                    guest=int(GuestProbe.REACHABLE),
                    uid="u1",
                    guest_boot_id="b1",
                )
                assert await env.is_alive(timeout=valid_to) is True
                _assert_proto_deadline(proto_stub.calls[-1][2], valid_to)

            before = len(proto_stub.calls)
            next_outcome = AssertionError("probe should not run")
            for bad in _INVALID_TIMEOUT_SPECS:
                exc_cls = TypeError if bad.kind == "type_err" else ValueError
                with pytest.raises(exc_cls, match="timeout"):
                    await env.probe(timeout=bad.value)
                with pytest.raises(exc_cls, match="timeout"):
                    await env.is_alive(timeout=bad.value)
            assert len(proto_stub.calls) == before

    _prop_loop.run_until_complete(_run())


# ---------------------------------------------------------------------------
# AE-29: Property tests for Env.probe and Env.is_alive
# ---------------------------------------------------------------------------


@st.composite
def _env_step_strategy(draw: st.DrawFn) -> dict[str, Any]:
    op = draw(st.sampled_from(("probe", "is_alive")))
    roll = draw(st.integers(min_value=0, max_value=99))
    timeout_spec = draw(_valid_timeout_strategy())
    if roll < 60:
        return {
            "op": op,
            "kind": "ok",
            "status_int": draw(st.sampled_from(_ALL_STATUS_INTS)),
            "guest_int": draw(st.sampled_from(_ALL_GUEST_INTS)),
            "crash_reason": draw(st.sampled_from(_CRASH_REASONS)),
            "uid": draw(st.sampled_from(_UID_POOL)),
            "boot": draw(st.sampled_from(_BOOT_POOL)),
            "timeout": timeout_spec,
        }
    if roll < 68:
        return {"op": op, "kind": "err", "err": _ErrSpec("not_found"), "timeout": timeout_spec}
    if roll < 80:
        return {
            "op": op,
            "kind": "err",
            "err": draw(st.sampled_from(_TRANSIENT_ERR_SPECS)),
            "timeout": timeout_spec,
        }
    return {
        "op": op,
        "kind": "err",
        "err": _draw_permanent_err(draw),
        "timeout": timeout_spec,
    }


@pytest.mark.parametrize("proto_mode", [False, True])
@settings(max_examples=500, deadline=None)
@given(
    seed_mode=st.sampled_from(_SEED_MODES),
    seed_guest=st.sampled_from((GuestProbe.NOT_PROBED, GuestProbe.REACHABLE)),
    steps=st.lists(_env_step_strategy(), min_size=1, max_size=16),
    bad_timeout=st.sampled_from(_INVALID_TIMEOUT_SPECS),
)
def test_ae29_prop_env_identity_and_is_alive(
    _prop_loop: asyncio.AbstractEventLoop,
    proto_mode: bool,
    seed_mode: tuple[str, str] | None,
    seed_guest: GuestProbe,
    steps: list[dict[str, Any]],
    bad_timeout: _TimeoutSpec,
) -> None:
    """AE-29: Python Env identity latching, _guest_reached (FL-97/FL-98), and is_alive oracle."""

    async def _run() -> None:
        next_outcome: Any = None
        target = ("sb-ae29", "team-a")
        if proto_mode:
            proto_stub = _FakeEnvServiceStub(lambda _req, _t: next_outcome, expected_target=target)
            client: Client = _StubProtoClient(proto_stub)
        else:
            stub = _StubClient(lambda _call: next_outcome, expected_target=target)
            client = stub

        env, tracker = _new_checked_env(client, *target)
        expected_lock_acquisitions = 0
        model_uid = ""
        model_boot = ""
        model_reached = False

        if seed_mode is not None:
            seed_u, seed_b = seed_mode
            if proto_mode:
                next_outcome = env_pb2.ProbeEnvironmentResponse(
                    status=int(EnvironmentStatus.RUNNING),
                    guest=int(seed_guest),
                    uid=seed_u,
                    guest_boot_id=seed_b,
                )
            else:
                next_outcome = ProbeResult(
                    status=EnvironmentStatus.RUNNING,
                    guest=seed_guest,
                    uid=seed_u,
                    guest_boot_id=seed_b,
                )
            await env.probe()
            expected_lock_acquisitions += 1
            model_uid, model_boot, model_reached, _, _ = _oracle_latch(
                model_uid, model_boot, model_reached, seed_u, seed_b, seed_guest
            )
            _assert_env_identity_and_readonly_mismatch(env, model_uid, model_boot, model_reached)
            expected_lock_acquisitions += len(_UID_POOL) * len(_BOOT_POOL)

        for step in steps:
            op = step["op"]
            t_spec: _TimeoutSpec = step["timeout"]
            call_kwargs: dict[str, Any] = {} if t_spec.kind == "omit" else {"timeout": t_spec.value}
            want_timeout = None if t_spec.kind == "omit" else t_spec.value

            if step["kind"] == "ok":
                st_val = _status_from_raw(step["status_int"], proto_mode)
                g_val = _guest_from_raw(step["guest_int"], proto_mode)
                want_res = ProbeResult(
                    status=st_val,
                    crash_reason=step["crash_reason"],
                    guest=g_val,
                    uid=step["uid"],
                    guest_boot_id=step["boot"],
                )
                if proto_mode:
                    next_outcome = env_pb2.ProbeEnvironmentResponse(
                        status=step["status_int"],
                        crash_reason=step["crash_reason"],
                        guest=step["guest_int"],
                        uid=step["uid"],
                        guest_boot_id=step["boot"],
                    )
                else:
                    next_outcome = want_res

                before = len(proto_stub.calls) if proto_mode else len(stub.calls)
                if op == "probe":
                    got = await env.probe(**call_kwargs)
                    assert got == want_res
                    model_uid, model_boot, model_reached, _, _ = _oracle_latch(
                        model_uid, model_boot, model_reached, step["uid"], step["boot"], g_val
                    )
                else:
                    alive = await env.is_alive(**call_kwargs)
                    model_uid, model_boot, model_reached, uid_mm, boot_mm = _oracle_latch(
                        model_uid, model_boot, model_reached, step["uid"], step["boot"], g_val
                    )
                    dead_status = st_val in (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING)
                    dead_guest = g_val == GuestProbe.UNREACHABLE
                    want_alive = not (uid_mm or boot_mm or dead_status or dead_guest)
                    assert alive is want_alive
                expected_lock_acquisitions += 1

                if proto_mode:
                    assert len(proto_stub.calls) == before + 1
                    cid, cat, cto = proto_stub.calls[-1]
                    assert (cid, cat) == target
                    _assert_proto_deadline(cto, want_timeout)
                else:
                    assert len(stub.calls) == before + 1
                    rec = stub.calls[-1]
                    assert (rec.env_id, rec.atespace) == target
                    assert _timeouts_equal(rec.timeout, want_timeout)
            else:
                err_spec: _ErrSpec = step["err"]
                injected = err_spec.build_proto() if proto_mode else err_spec.build_stub()
                next_outcome = injected
                is_nf = err_spec.is_not_found(proto_mode=proto_mode)

                before = len(proto_stub.calls) if proto_mode else len(stub.calls)
                if op == "is_alive" and is_nf:
                    assert await env.is_alive(**call_kwargs) is False
                else:
                    with pytest.raises(_RAISED_ERRORS) as excinfo:
                        if op == "probe":
                            await env.probe(**call_kwargs)
                        else:
                            await env.is_alive(**call_kwargs)
                    if proto_mode:
                        _assert_mapped_proto_error(err_spec, excinfo.value, injected)
                    else:
                        assert excinfo.value is injected

                if proto_mode:
                    assert len(proto_stub.calls) == before + 1
                    cid, cat, cto = proto_stub.calls[-1]
                    assert (cid, cat) == target
                    _assert_proto_deadline(cto, want_timeout)
                else:
                    assert len(stub.calls) == before + 1
                    rec = stub.calls[-1]
                    assert (rec.env_id, rec.atespace) == target
                    assert _timeouts_equal(rec.timeout, want_timeout)

            _assert_env_identity_and_readonly_mismatch(env, model_uid, model_boot, model_reached)
            expected_lock_acquisitions += len(_UID_POOL) * len(_BOOT_POOL)

        assert tracker.acquisitions >= expected_lock_acquisitions

        if proto_mode:
            before = len(proto_stub.calls)
            next_outcome = AssertionError("probe should not run")
            exc_cls = TypeError if bad_timeout.kind == "type_err" else ValueError
            with pytest.raises(exc_cls, match="timeout"):
                await env.probe(timeout=bad_timeout.value)
            with pytest.raises(exc_cls, match="timeout"):
                await env.is_alive(timeout=bad_timeout.value)
            assert len(proto_stub.calls) == before
            _assert_env_identity_and_readonly_mismatch(env, model_uid, model_boot, model_reached)

    _prop_loop.run_until_complete(_run())


# ---------------------------------------------------------------------------
# AE-33: Literal anchor sequences and exhaustive matrix for lost_sandbox_error
# ---------------------------------------------------------------------------


def test_ae33_lost_sandbox_error_anchors(
    _prop_loop: asyncio.AbstractEventLoop,
    _prop_pool: ThreadPoolExecutor,
    _prop_thread_loops: Callable[[Any], Any],
) -> None:
    """AE-33 / FL-92: literal lost_sandbox_error sequences, priority ladder, and linearizability."""

    async def _run() -> None:
        next_outcome: Any = None

        def _make_env() -> tuple[_LockedCheckEnv, _TrackingLock]:
            stub = _StubClient(
                lambda _call: next_outcome,
                expected_target=("sb-ae33-anchor", "team-b"),
            )
            return _new_checked_env(stub, "sb-ae33-anchor", "team-b")

        # Anchor 1: ("u1", "") -> ("", "b1") -> ("u1", "b2") -> ("u1", "b1")
        env, tracker = _make_env()
        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.NOT_PROBED, "u1", "")
        assert await lost_sandbox_error(env) is None
        assert _read_identity(env) == ("u1", "", False)

        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "", "b1")
        assert await lost_sandbox_error(env) is None
        assert _read_identity(env) == ("u1", "", False)

        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u1", "b2")
        assert await lost_sandbox_error(env) is None
        assert _read_identity(env) == ("u1", "b2", True)

        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u1", "b1")
        err = await lost_sandbox_error(env)
        _assert_lost_error_fields(err, "sb-ae33-anchor", "restarted", "", None)
        assert 4 <= tracker.acquisitions <= 8

        # Anchor 2: boot-only mismatch before any uid latches: ("", "b1") -> ("", "b2") -> restarted.
        env, tracker = _make_env()
        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "", "b1")
        assert await lost_sandbox_error(env) is None
        assert _read_identity(env) == ("", "b1", True)
        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "", "b2")
        _assert_lost_error_fields(
            await lost_sandbox_error(env), "sb-ae33-anchor", "restarted", "", None
        )
        assert _read_identity(env) == ("", "b1", True)
        assert 2 <= tracker.acquisitions <= 4

        # Anchor 3: uid-only window ("u1", "") allows ("", "b2", RUNNING, UNREACHABLE) to report
        # "unreachable" before ("u1", "b1") latches "b1", and "restarted" after "b1" latches.
        env, _ = _make_env()
        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.NOT_PROBED, "u1", "")
        assert await lost_sandbox_error(env) is None
        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.UNREACHABLE, "", "b2")
        _assert_lost_error_fields(
            await lost_sandbox_error(env), "sb-ae33-anchor", "unreachable", "", None
        )
        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u1", "b1")
        assert await lost_sandbox_error(env) is None
        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.UNREACHABLE, "", "b2")
        _assert_lost_error_fields(
            await lost_sandbox_error(env), "sb-ae33-anchor", "restarted", "", None
        )

        # Anchor 4: 6-level FL-92 priority ladder plus SUSPENDED + UNREACHABLE returning None,
        # and empty crash_reason formatting without trailing ": ".
        env, _ = _make_env()
        next_outcome = ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u1", "b1")
        assert await lost_sandbox_error(env) is None

        # Non-RUNNING + UNREACHABLE -> None (unlike is_alive which returns False).
        next_outcome = ProbeResult(
            EnvironmentStatus.SUSPENDED, "", GuestProbe.UNREACHABLE, "u1", "b1"
        )
        assert await lost_sandbox_error(env) is None

        # Level 1: NotFound -> "deleted"
        next_outcome = NotFoundError("missing")
        cause_non_retryable = SandboxUnavailableError(
            "conn reset", sandbox_id="other-sb", status="grpc UNAVAILABLE", retryable=False
        )
        _assert_lost_error_fields(
            await lost_sandbox_error(env, cause=cause_non_retryable),
            "sb-ae33-anchor",
            "deleted",
            "",
            "grpc UNAVAILABLE",
        )

        # Level 2: uid mismatch beats CRASHED, boot mismatch, and UNREACHABLE.
        next_outcome = ProbeResult(
            EnvironmentStatus.CRASHED, "oom", GuestProbe.UNREACHABLE, "u2", "b2"
        )
        _assert_lost_error_fields(
            await lost_sandbox_error(env, cause=cause_non_retryable),
            "sb-ae33-anchor",
            "replaced",
            "",
            "grpc UNAVAILABLE",
        )

        # Level 3: CRASHED (non-empty and empty crash_reason) beats boot mismatch and UNREACHABLE.
        next_outcome = ProbeResult(
            EnvironmentStatus.CRASHED, "oom", GuestProbe.UNREACHABLE, "u1", "b2"
        )
        _assert_lost_error_fields(
            await lost_sandbox_error(env),
            "sb-ae33-anchor",
            "crashed",
            "oom",
            None,
        )
        next_outcome = ProbeResult(
            EnvironmentStatus.CRASHED, "", GuestProbe.UNREACHABLE, "u1", "b2"
        )
        _assert_lost_error_fields(
            await lost_sandbox_error(env),
            "sb-ae33-anchor",
            "crashed",
            "",
            None,
        )

        # Level 4: DELETING beats boot mismatch and UNREACHABLE.
        next_outcome = ProbeResult(
            EnvironmentStatus.DELETING, "ignored", GuestProbe.UNREACHABLE, "u1", "b2"
        )
        _assert_lost_error_fields(
            await lost_sandbox_error(env),
            "sb-ae33-anchor",
            "deleted",
            "",
            None,
        )

        # Level 5: boot mismatch beats RUNNING + UNREACHABLE.
        next_outcome = ProbeResult(
            EnvironmentStatus.RUNNING, "", GuestProbe.UNREACHABLE, "u1", "b2"
        )
        _assert_lost_error_fields(
            await lost_sandbox_error(env),
            "sb-ae33-anchor",
            "restarted",
            "",
            None,
        )

        # Level 6: RUNNING + UNREACHABLE with matching identity -> "unreachable".
        next_outcome = ProbeResult(
            EnvironmentStatus.RUNNING, "", GuestProbe.UNREACHABLE, "u1", "b1"
        )
        _assert_lost_error_fields(
            await lost_sandbox_error(env),
            "sb-ae33-anchor",
            "unreachable",
            "",
            None,
        )

        # Linearizability anchor: ("u1", "b1") and ("", "b2") on ("", "") cannot both return None.
        pair = (
            ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u1", "b1"),
            ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "", "b2"),
        )
        for order in ((0, 1), (1, 0)):
            ready = [asyncio.Event(), asyncio.Event()]
            ready[order[0]].set()

            async def _pair_handle(
                call: _ProbeCall,
                _ready: list[asyncio.Event] = ready,
                _order: tuple[int, int] = order,
            ) -> ProbeResult:
                idx = int(call.timeout) - 1000
                await _ready[idx].wait()
                if idx == _order[0]:
                    _ready[_order[1]].set()
                return pair[idx]

            env_lin, tracker_lin = _new_checked_env(
                _StubClient(_pair_handle, expected_target=("sb-lost-lin", "team-b")),
                "sb-lost-lin",
                "team-b",
            )
            r0, r1 = await asyncio.gather(
                lost_sandbox_error(env_lin, timeout=1000),
                lost_sandbox_error(env_lin, timeout=1001),
            )
            assert (r0 is None) != (r1 is None)
            lost_res = r1 if r0 is None else r0
            _assert_lost_error_fields(lost_res, "sb-lost-lin", "restarted", "", None)
            assert 2 <= tracker_lin.acquisitions <= 4

    _prop_loop.run_until_complete(_run())

    # Multi-threaded linearizability anchor for lost_sandbox_error.
    pair = (
        ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "u1", "b1"),
        ProbeResult(EnvironmentStatus.RUNNING, "", GuestProbe.REACHABLE, "", "b2"),
    )
    for it in range(50):
        env_t, tracker_t = _new_checked_env(
            _StubClient(
                lambda call: pair[int(call.timeout) - 1000],
                expected_target=("sb-lost-t", "team-b"),
            ),
            "sb-lost-t",
            "team-b",
        )
        r0, r1 = _run_balanced_two_thread_race(
            _prop_pool,
            lambda _env=env_t: _prop_thread_loops(lost_sandbox_error(_env, timeout=1000)),
            lambda _env=env_t: _prop_thread_loops(lost_sandbox_error(_env, timeout=1001)),
            it,
        )
        assert (r0 is None) != (r1 is None)
        lost_res = r1 if r0 is None else r0
        _assert_lost_error_fields(lost_res, "sb-lost-t", "restarted", "", None)
        assert 2 <= tracker_t.acquisitions <= 4


@pytest.mark.parametrize("proto_mode", [False, True])
def test_ae33_lost_sandbox_error_matrix(
    _prop_loop: asyncio.AbstractEventLoop,
    proto_mode: bool,
) -> None:
    """AE-33: deterministic matrix over all 66 (status, guest) pairs, all errors, causes, timeouts."""

    async def _run() -> None:
        next_outcome: Any = None
        target = ("sb-ae33-mat", "team-b")
        if proto_mode:
            proto_stub = _FakeEnvServiceStub(lambda _req, _t: next_outcome, expected_target=target)
            client: Client = _StubProtoClient(proto_stub)
        else:
            stub = _StubClient(lambda _call: next_outcome, expected_target=target)
            client = stub

        def _make_resp(
            raw_st: int, crash: str, raw_g: int, uid: str, boot: str
        ) -> Any:
            if proto_mode:
                return env_pb2.ProbeEnvironmentResponse(
                    status=raw_st,
                    crash_reason=crash,
                    guest=raw_g,
                    uid=uid,
                    guest_boot_id=boot,
                )
            return ProbeResult(
                _status_from_raw(raw_st, False),
                crash,
                _guest_from_raw(raw_g, False),
                uid,
                boot,
            )

        # All 11 x 6 = 66 (status, guest) pairs.
        for raw_st in _ALL_STATUS_INTS:
            for raw_g in _ALL_GUEST_INTS:
                st_val = _status_from_raw(raw_st, proto_mode)
                g_val = _guest_from_raw(raw_g, proto_mode)
                env, _ = _new_checked_env(client, *target)
                next_outcome = _make_resp(raw_st, "oom", raw_g, "u1", "b1")
                got = await lost_sandbox_error(env)
                want_reason, want_crash = _oracle_lost_reason(
                    False, False, ProbeResult(st_val, "oom", g_val, "u1", "b1")
                )
                _assert_lost_error_fields(got, target[0], want_reason, want_crash, None)

        # Every error spec (all 17 grpc.StatusCode values, None, mapped errors, SandboxStartError,
        # ProcessExitedError, timeouts, CancelledError, RuntimeError).
        for spec in _ALL_ERR_SPECS:
            env, _ = _new_checked_env(client, *target)
            injected = spec.build_proto() if proto_mode else spec.build_stub()
            next_outcome = injected
            if spec.is_not_found(proto_mode=proto_mode):
                _assert_lost_error_fields(
                    await lost_sandbox_error(env), target[0], "deleted", "", None
                )
            elif spec.is_transient():
                assert await lost_sandbox_error(env) is None
            else:
                with pytest.raises(_RAISED_ERRORS) as excinfo:
                    await lost_sandbox_error(env)
                if proto_mode:
                    _assert_mapped_proto_error(spec, excinfo.value, injected)
                else:
                    assert excinfo.value is injected

        # Full cause spec sweep on CRASHED (non-empty and empty crash_reason).
        for crash_msg in ("oom", ""):
            for cause_spec in _CAUSE_SPECS:
                env, _ = _new_checked_env(client, *target)
                next_outcome = _make_resp(
                    int(EnvironmentStatus.CRASHED),
                    crash_msg,
                    int(GuestProbe.NOT_PROBED),
                    "u1",
                    "",
                )
                kwargs = _lost_call_kwargs(cause_spec, _TimeoutSpec("omit"))
                _assert_lost_error_fields(
                    await lost_sandbox_error(env, **kwargs),
                    target[0],
                    "crashed",
                    crash_msg,
                    cause_spec.expected_status(),
                )

        # Key cause specs across all 6 SandboxLostError return sites (NotFound, replaced,
        # crashed, deleting, restarted, unreachable).
        nf_spec = _ErrSpec("not_found")
        site_cases: list[tuple[str, bool, Callable[[], Any], str, str]] = [
            (
                "not_found",
                False,
                lambda: nf_spec.build_proto() if proto_mode else nf_spec.build_stub(),
                "deleted",
                "",
            ),
            (
                "replaced",
                True,
                lambda: _make_resp(
                    int(EnvironmentStatus.RUNNING), "", int(GuestProbe.REACHABLE), "u2", "b1"
                ),
                "replaced",
                "",
            ),
            (
                "crashed_non_empty",
                False,
                lambda: _make_resp(
                    int(EnvironmentStatus.CRASHED), "oom", int(GuestProbe.NOT_PROBED), "u1", ""
                ),
                "crashed",
                "oom",
            ),
            (
                "crashed_empty",
                False,
                lambda: _make_resp(
                    int(EnvironmentStatus.CRASHED), "", int(GuestProbe.NOT_PROBED), "u1", ""
                ),
                "crashed",
                "",
            ),
            (
                "deleting",
                False,
                lambda: _make_resp(
                    int(EnvironmentStatus.DELETING), "", int(GuestProbe.NOT_PROBED), "u1", ""
                ),
                "deleted",
                "",
            ),
            (
                "restarted",
                True,
                lambda: _make_resp(
                    int(EnvironmentStatus.RUNNING), "", int(GuestProbe.REACHABLE), "u1", "b2"
                ),
                "restarted",
                "",
            ),
            (
                "unreachable",
                True,
                lambda: _make_resp(
                    int(EnvironmentStatus.RUNNING), "", int(GuestProbe.UNREACHABLE), "u1", "b1"
                ),
                "unreachable",
                "",
            ),
        ]
        for _site_name, need_seed, build_outcome, want_reason, want_crash in site_cases:
            for cause_spec in _KEY_MATRIX_CAUSE_SPECS:
                env, _ = _new_checked_env(client, *target)
                if need_seed:
                    next_outcome = _make_resp(
                        int(EnvironmentStatus.RUNNING), "", int(GuestProbe.REACHABLE), "u1", "b1"
                    )
                    await env.probe()
                next_outcome = build_outcome()
                kwargs = _lost_call_kwargs(cause_spec, _TimeoutSpec("omit"))
                _assert_lost_error_fields(
                    await lost_sandbox_error(env, **kwargs),
                    target[0],
                    want_reason,
                    want_crash,
                    cause_spec.expected_status(),
                )

        # Valid timeout edge cases and invalid timeouts (0 probes on invalid).
        env, _ = _new_checked_env(client, *target)
        for valid_to in (
            None,
            0,
            0.0,
            -0.0,
            Fraction(0, 1),
            Fraction(1, 2),
            timedelta(0),
            timedelta(seconds=2),
            3_153_600_000,
        ):
            next_outcome = _make_resp(
                int(EnvironmentStatus.RUNNING), "", int(GuestProbe.REACHABLE), "u1", "b1"
            )
            assert await lost_sandbox_error(env, timeout=valid_to) is None
            if proto_mode:
                _assert_proto_deadline(proto_stub.calls[-1][2], valid_to)
            else:
                assert _timeouts_equal(stub.calls[-1].timeout, valid_to)

        before = len(proto_stub.calls) if proto_mode else len(stub.calls)
        next_outcome = AssertionError("probe should not run")
        for bad in _INVALID_TIMEOUT_SPECS:
            exc_cls = TypeError if bad.kind == "type_err" else ValueError
            with pytest.raises(exc_cls, match="timeout"):
                await lost_sandbox_error(env, timeout=bad.value)
        after = len(proto_stub.calls) if proto_mode else len(stub.calls)
        assert after == before

    _prop_loop.run_until_complete(_run())


# ---------------------------------------------------------------------------
# AE-33: Property test for lost_sandbox_error
# ---------------------------------------------------------------------------


@st.composite
def _lost_step_strategy(draw: st.DrawFn) -> dict[str, Any]:
    op = draw(st.sampled_from(("lost", "lost", "lost", "probe", "is_alive")))
    cause = draw(st.sampled_from(_CAUSE_SPECS))
    if op == "lost" and draw(st.integers(min_value=0, max_value=19)) == 0:
        return {
            "op": "lost",
            "kind": "bad_timeout",
            "cause": cause,
            "timeout": draw(st.sampled_from(_INVALID_TIMEOUT_SPECS)),
        }
    timeout_spec = draw(_valid_timeout_strategy())
    roll = draw(st.integers(min_value=0, max_value=99))
    if roll < 22 and op == "lost":
        # Focused multi-trigger collision shapes distinguishing adjacent FL-92
        # priority levels and non-RUNNING + UNREACHABLE.
        mode = draw(
            st.sampled_from(
                (
                    "uid_vs_crashed_all",
                    "uid_vs_deleting_all",
                    "uid_vs_boot_unreach",
                    "crashed_vs_boot_unreach",
                    "deleting_vs_boot_unreach",
                    "boot_vs_unreach",
                    "empty_uid_with_boot",
                    "non_running_unreach",
                )
            )
        )
        return {
            "op": op,
            "kind": "collision",
            "mode": mode,
            "crash_reason": draw(st.sampled_from(_CRASH_REASONS)),
            "non_running_status_int": draw(st.sampled_from(_NON_RUNNING_ALIVE_STATUS_INTS)),
            "empty_uid_boot": draw(st.sampled_from(("b1", "b2"))),
            "cause": cause,
            "timeout": timeout_spec,
        }
    if roll < 58:
        return {
            "op": op,
            "kind": "ok",
            "status_int": draw(st.sampled_from(_ALL_STATUS_INTS)),
            "guest_int": draw(st.sampled_from(_ALL_GUEST_INTS)),
            "crash_reason": draw(st.sampled_from(_CRASH_REASONS)),
            "uid": draw(st.sampled_from(_UID_POOL)),
            "boot": draw(st.sampled_from(_BOOT_POOL)),
            "cause": cause,
            "timeout": timeout_spec,
        }
    if roll < 66:
        return {
            "op": op,
            "kind": "err",
            "err": _ErrSpec("not_found"),
            "cause": cause,
            "timeout": timeout_spec,
        }
    if roll < 80:
        return {
            "op": op,
            "kind": "err",
            "err": draw(st.sampled_from(_TRANSIENT_ERR_SPECS)),
            "cause": cause,
            "timeout": timeout_spec,
        }
    return {
        "op": op,
        "kind": "err",
        "err": _draw_permanent_err(draw),
        "cause": cause,
        "timeout": timeout_spec,
    }


def _build_collision_raw(
    mode: str,
    model_uid: str,
    model_boot: str,
    crash_reason: str,
    non_running_status_int: int,
    empty_uid_boot: str,
) -> tuple[int, str, int, str, str]:
    same_uid = model_uid or "u1"
    diff_uid = _other_id(_UID_POOL, model_uid) if model_uid else "u1"
    diff_boot = _other_id(_BOOT_POOL, model_boot) if model_boot else "b1"
    if mode == "uid_vs_crashed_all":
        return (
            int(EnvironmentStatus.CRASHED),
            crash_reason,
            int(GuestProbe.UNREACHABLE),
            diff_uid,
            diff_boot,
        )
    if mode == "uid_vs_deleting_all":
        return (
            int(EnvironmentStatus.DELETING),
            crash_reason,
            int(GuestProbe.UNREACHABLE),
            diff_uid,
            diff_boot,
        )
    if mode == "uid_vs_boot_unreach":
        return (
            int(EnvironmentStatus.RUNNING),
            crash_reason,
            int(GuestProbe.UNREACHABLE),
            diff_uid,
            diff_boot,
        )
    if mode == "crashed_vs_boot_unreach":
        return (
            int(EnvironmentStatus.CRASHED),
            crash_reason,
            int(GuestProbe.UNREACHABLE),
            same_uid,
            diff_boot,
        )
    if mode == "deleting_vs_boot_unreach":
        return (
            int(EnvironmentStatus.DELETING),
            crash_reason,
            int(GuestProbe.UNREACHABLE),
            same_uid,
            diff_boot,
        )
    if mode == "boot_vs_unreach":
        return (
            int(EnvironmentStatus.RUNNING),
            crash_reason,
            int(GuestProbe.UNREACHABLE),
            same_uid,
            diff_boot,
        )
    if mode == "empty_uid_with_boot":
        return (
            int(EnvironmentStatus.RUNNING),
            "",
            int(GuestProbe.REACHABLE),
            "",
            empty_uid_boot,
        )
    return (
        non_running_status_int,
        "",
        int(GuestProbe.UNREACHABLE),
        same_uid,
        model_boot,
    )


@pytest.mark.parametrize("proto_mode", [False, True])
@settings(max_examples=500, deadline=None)
@given(
    seed_mode=st.sampled_from(_SEED_MODES),
    seed_guest=st.sampled_from((GuestProbe.NOT_PROBED, GuestProbe.REACHABLE)),
    steps=st.lists(_lost_step_strategy(), min_size=1, max_size=16),
    bad_timeout=st.sampled_from(_INVALID_TIMEOUT_SPECS),
)
def test_ae33_prop_lost_sandbox_error(
    _prop_loop: asyncio.AbstractEventLoop,
    proto_mode: bool,
    seed_mode: tuple[str, str] | None,
    seed_guest: GuestProbe,
    steps: list[dict[str, Any]],
    bad_timeout: _TimeoutSpec,
) -> None:
    """AE-33: lost_sandbox_error priority, latching, cause status, errors, and timeout."""

    async def _run() -> None:
        next_outcome: Any = None
        target = ("sb-lost-ae33", "team-b")
        if proto_mode:
            proto_stub = _FakeEnvServiceStub(lambda _req, _t: next_outcome, expected_target=target)
            client: Client = _StubProtoClient(proto_stub)
        else:
            stub = _StubClient(lambda _call: next_outcome, expected_target=target)
            client = stub

        env, tracker = _new_checked_env(client, *target)
        min_lock_acquisitions = 0
        max_lock_acquisitions = 0

        model_uid = ""
        model_boot = ""
        model_reached = False

        if seed_mode is not None:
            seed_u, seed_b = seed_mode
            if proto_mode:
                next_outcome = env_pb2.ProbeEnvironmentResponse(
                    status=int(EnvironmentStatus.RUNNING),
                    guest=int(seed_guest),
                    uid=seed_u,
                    guest_boot_id=seed_b,
                )
            else:
                next_outcome = ProbeResult(
                    status=EnvironmentStatus.RUNNING,
                    guest=seed_guest,
                    uid=seed_u,
                    guest_boot_id=seed_b,
                )
            await env.probe()
            min_lock_acquisitions += 1
            max_lock_acquisitions += 1
            model_uid, model_boot, model_reached, _, _ = _oracle_latch(
                model_uid, model_boot, model_reached, seed_u, seed_b, seed_guest
            )
            _assert_env_identity_and_readonly_mismatch(env, model_uid, model_boot, model_reached)
            mismatch_checks = len(_UID_POOL) * len(_BOOT_POOL)
            min_lock_acquisitions += mismatch_checks
            max_lock_acquisitions += mismatch_checks

        for step in steps:
            op = step["op"]
            kind = step["kind"]
            cause_spec: _CauseSpec = step["cause"]
            t_spec: _TimeoutSpec = step["timeout"]
            before = len(proto_stub.calls) if proto_mode else len(stub.calls)

            if kind == "bad_timeout":
                next_outcome = AssertionError("probe should not run")
                exc_cls = TypeError if t_spec.kind == "type_err" else ValueError
                kwargs = _lost_call_kwargs(cause_spec, t_spec)
                with pytest.raises(exc_cls, match="timeout"):
                    await lost_sandbox_error(env, **kwargs)
                after = len(proto_stub.calls) if proto_mode else len(stub.calls)
                assert after == before
                _assert_env_identity_and_readonly_mismatch(
                    env, model_uid, model_boot, model_reached
                )
                mismatch_checks = len(_UID_POOL) * len(_BOOT_POOL)
                min_lock_acquisitions += mismatch_checks
                max_lock_acquisitions += mismatch_checks
                continue

            if kind in ("ok", "collision"):
                if kind == "ok":
                    raw_st = step["status_int"]
                    crash = step["crash_reason"]
                    raw_g = step["guest_int"]
                    uid = step["uid"]
                    boot = step["boot"]
                else:
                    raw_st, crash, raw_g, uid, boot = _build_collision_raw(
                        step["mode"],
                        model_uid,
                        model_boot,
                        step["crash_reason"],
                        step["non_running_status_int"],
                        step["empty_uid_boot"],
                    )
                st_val = _status_from_raw(raw_st, proto_mode)
                g_val = _guest_from_raw(raw_g, proto_mode)
                res = ProbeResult(
                    status=st_val,
                    crash_reason=crash,
                    guest=g_val,
                    uid=uid,
                    guest_boot_id=boot,
                )
                if proto_mode:
                    next_outcome = env_pb2.ProbeEnvironmentResponse(
                        status=raw_st,
                        crash_reason=crash,
                        guest=raw_g,
                        uid=uid,
                        guest_boot_id=boot,
                    )
                else:
                    next_outcome = res

                model_uid, model_boot, model_reached, uid_mm, boot_mm = _oracle_latch(
                    model_uid, model_boot, model_reached, res.uid, res.guest_boot_id, res.guest
                )
                if op == "lost":
                    want_timeout: Any = 10.0 if t_spec.kind == "omit" else t_spec.value
                    got = await lost_sandbox_error(env, **_lost_call_kwargs(cause_spec, t_spec))
                    want_reason, want_crash = _oracle_lost_reason(uid_mm, boot_mm, res)
                    _assert_lost_error_fields(
                        got, env.id, want_reason, want_crash, cause_spec.expected_status()
                    )
                    min_lock_acquisitions += 1
                    max_lock_acquisitions += 2
                elif op == "probe":
                    kw = {} if t_spec.kind == "omit" else {"timeout": t_spec.value}
                    want_timeout = None if t_spec.kind == "omit" else t_spec.value
                    assert await env.probe(**kw) == res
                    min_lock_acquisitions += 1
                    max_lock_acquisitions += 1
                else:
                    kw = {} if t_spec.kind == "omit" else {"timeout": t_spec.value}
                    want_timeout = None if t_spec.kind == "omit" else t_spec.value
                    dead = (
                        uid_mm
                        or boot_mm
                        or res.status in (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING)
                        or res.guest == GuestProbe.UNREACHABLE
                    )
                    assert (await env.is_alive(**kw)) is (not dead)
                    min_lock_acquisitions += 1
                    max_lock_acquisitions += 1
            else:
                err_spec: _ErrSpec = step["err"]
                injected = err_spec.build_proto() if proto_mode else err_spec.build_stub()
                next_outcome = injected
                is_nf = err_spec.is_not_found(proto_mode=proto_mode)

                if op == "lost":
                    want_timeout = 10.0 if t_spec.kind == "omit" else t_spec.value
                    kwargs = _lost_call_kwargs(cause_spec, t_spec)
                    if is_nf:
                        got = await lost_sandbox_error(env, **kwargs)
                        _assert_lost_error_fields(
                            got, env.id, "deleted", "", cause_spec.expected_status()
                        )
                    elif err_spec.is_transient():
                        assert await lost_sandbox_error(env, **kwargs) is None
                    else:
                        with pytest.raises(_RAISED_ERRORS) as excinfo:
                            await lost_sandbox_error(env, **kwargs)
                        if proto_mode:
                            _assert_mapped_proto_error(err_spec, excinfo.value, injected)
                        else:
                            assert excinfo.value is injected
                elif op == "is_alive":
                    kw = {} if t_spec.kind == "omit" else {"timeout": t_spec.value}
                    want_timeout = None if t_spec.kind == "omit" else t_spec.value
                    if is_nf:
                        assert await env.is_alive(**kw) is False
                    else:
                        with pytest.raises(_RAISED_ERRORS) as excinfo:
                            await env.is_alive(**kw)
                        if proto_mode:
                            _assert_mapped_proto_error(err_spec, excinfo.value, injected)
                        else:
                            assert excinfo.value is injected
                else:
                    kw = {} if t_spec.kind == "omit" else {"timeout": t_spec.value}
                    want_timeout = None if t_spec.kind == "omit" else t_spec.value
                    with pytest.raises(_RAISED_ERRORS) as excinfo:
                        await env.probe(**kw)
                    if proto_mode:
                        _assert_mapped_proto_error(err_spec, excinfo.value, injected)
                    else:
                        assert excinfo.value is injected

            if proto_mode:
                assert len(proto_stub.calls) == before + 1
                cid, cat, cto = proto_stub.calls[-1]
                assert (cid, cat) == target
                _assert_proto_deadline(cto, want_timeout)
            else:
                assert len(stub.calls) == before + 1
                rec = stub.calls[-1]
                assert (rec.env_id, rec.atespace) == target
                assert _timeouts_equal(rec.timeout, want_timeout)

            _assert_env_identity_and_readonly_mismatch(env, model_uid, model_boot, model_reached)
            mismatch_checks = len(_UID_POOL) * len(_BOOT_POOL)
            min_lock_acquisitions += mismatch_checks
            max_lock_acquisitions += mismatch_checks

        assert min_lock_acquisitions <= tracker.acquisitions <= max_lock_acquisitions

        # Also guarantee an invalid timeout check runs on every example.
        before = len(proto_stub.calls) if proto_mode else len(stub.calls)
        next_outcome = AssertionError("probe should not run")
        exc_cls = TypeError if bad_timeout.kind == "type_err" else ValueError
        with pytest.raises(exc_cls, match="timeout"):
            await lost_sandbox_error(env, timeout=bad_timeout.value)
        after = len(proto_stub.calls) if proto_mode else len(stub.calls)
        assert after == before
        _assert_env_identity_and_readonly_mismatch(env, model_uid, model_boot, model_reached)

    _prop_loop.run_until_complete(_run())


# ---------------------------------------------------------------------------
# AE-29 & AE-33: Concurrent property tests (async non-FIFO + multi-threaded)
# ---------------------------------------------------------------------------


@st.composite
def _concurrent_op_strategy(draw: st.DrawFn) -> dict[str, Any]:
    op = draw(st.sampled_from(("probe", "is_alive")))
    roll = draw(st.integers(min_value=0, max_value=11))
    if roll < 7:
        return {"op": op, "kind": "ok", "result": draw(_probe_result_strategy())}
    if roll == 7:
        return {"op": op, "kind": "err", "err": _ErrSpec("not_found")}
    if roll in (8, 9):
        return {"op": op, "kind": "err", "err": draw(st.sampled_from(_TRANSIENT_ERR_SPECS))}
    return {"op": op, "kind": "err", "err": _draw_permanent_err(draw)}


@st.composite
def _concurrent_env_batch_strategy(draw: st.DrawFn) -> tuple[list[dict[str, Any]], list[int]]:
    ops = draw(st.lists(_concurrent_op_strategy(), min_size=2, max_size=8))
    order = draw(st.permutations(range(len(ops))))
    return ops, order


def _check_concurrent_is_alive(
    res: ProbeResult,
    alive: bool,
    seed_boot: str,
    final_uid: str,
    final_boot: str,
    uid_only_window_possible: bool,
) -> None:
    if res.uid and res.uid != final_uid:
        assert alive is False
        return
    if res.status in (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING):
        assert alive is False
        return
    if res.guest == GuestProbe.UNREACHABLE:
        assert alive is False
        return
    if res.guest_boot_id and final_boot and res.guest_boot_id != final_boot:
        if (
            res.uid == final_uid
            or not final_uid
            or bool(seed_boot)
            or not uid_only_window_possible
        ):
            assert alive is False
        return
    assert alive is True


@pytest.mark.parametrize("use_threads", [False, True])
@settings(max_examples=500, deadline=None)
@given(
    seed_mode=st.sampled_from(_SEED_MODES),
    seed_guest=st.sampled_from((GuestProbe.NOT_PROBED, GuestProbe.REACHABLE)),
    batch=_concurrent_env_batch_strategy(),
)
def test_ae29_prop_env_concurrent_identity(
    _prop_loop: asyncio.AbstractEventLoop,
    _prop_pool: ThreadPoolExecutor,
    _prop_thread_loops: Callable[[Any], Any],
    use_threads: bool,
    seed_mode: tuple[str, str] | None,
    seed_guest: GuestProbe,
    batch: tuple[list[dict[str, Any]], list[int]],
) -> None:
    """AE-29: concurrent async tasks (non-FIFO) and threads keep latched Env identity invariant."""
    ops, order = batch
    seed_uid, seed_boot = seed_mode if seed_mode is not None else ("", "")
    seed_reached = seed_mode is not None and seed_guest == GuestProbe.REACHABLE
    delivered: list[tuple[str, str, Any]] = []
    observed: list[tuple[str, str]] = []
    obs_lock = threading.Lock()
    obs_uid = seed_uid
    obs_boot = seed_boot
    obs_reached = seed_reached
    failures: list[str] = []

    def _observe(env: Env) -> None:
        nonlocal obs_uid, obs_boot, obs_reached
        with obs_lock:
            u, b, r = _read_identity(env)
            observed.append((u, b))
            if not obs_uid and u:
                obs_uid = u
            elif obs_uid and u != obs_uid:
                failures.append(f"uid mutated {obs_uid!r} -> {u!r}")
            if not obs_boot and b:
                obs_boot = b
            elif obs_boot and b != obs_boot:
                failures.append(f"boot mutated {obs_boot!r} -> {b!r}")
            if obs_reached and not r:
                failures.append("_guest_reached flipped True -> False")
            obs_reached = obs_reached or r

    async def _invoke_one(
        env: Env,
        i: int,
        injected: list[BaseException | None],
        alive_results: list[bool | None],
    ) -> None:
        op = ops[i]
        if op["kind"] == "err":
            err_spec: _ErrSpec = op["err"]
            if op["op"] == "is_alive" and err_spec.kind == "not_found":
                assert await env.is_alive(timeout=1000 + i) is False
            else:
                with pytest.raises(_RAISED_ERRORS) as excinfo:
                    if op["op"] == "is_alive":
                        await env.is_alive(timeout=1000 + i)
                    else:
                        await env.probe(timeout=1000 + i)
                assert excinfo.value is injected[i]
        elif op["op"] == "is_alive":
            got = await env.is_alive(timeout=1000 + i)
            assert isinstance(got, bool)
            alive_results[i] = got
        else:
            got_probe = await env.probe(timeout=1000 + i)
            assert got_probe == op["result"]
        _observe(env)

    ok_count = sum(1 for op in ops if op["kind"] == "ok")
    seed_calls = 1 if seed_mode is not None else 0

    if not use_threads:

        async def _run_async() -> None:
            target = ("sb-conc", "team-a")
            seeding = True
            injected: list[BaseException | None] = [
                op["err"].build_stub() if op["kind"] == "err" else None for op in ops
            ]
            alive_results: list[bool | None] = [None] * len(ops)
            pos = {idx: p for p, idx in enumerate(order)}
            ready = [asyncio.Event() for _ in ops]
            ready[order[0]].set()

            async def _handle(call: _ProbeCall) -> Any:
                if seeding:
                    return ProbeResult(
                        EnvironmentStatus.RUNNING, "", seed_guest, seed_uid, seed_boot
                    )
                my_idx = int(call.timeout) - 1000
                await ready[my_idx].wait()
                nxt_pos = pos[my_idx] + 1
                if nxt_pos < len(order):
                    ready[order[nxt_pos]].set()
                op = ops[my_idx]
                if op["kind"] == "err":
                    return injected[my_idx]
                res: ProbeResult = op["result"]
                delivered.append((res.uid, res.guest_boot_id, res.guest))
                return res

            stub = _StubClient(_handle, expected_target=target)
            env, tracker = _new_checked_env(stub, *target)
            if seed_mode is not None:
                await env.probe()
            seeding = False

            await asyncio.gather(
                *(_invoke_one(env, i, injected, alive_results) for i in range(len(ops)))
            )
            assert not failures
            assert len(stub.calls) == seed_calls + len(ops)
            assert tracker.acquisitions >= seed_calls + ok_count
            _assert_concurrent_final_state(seed_uid, seed_boot, seed_reached, env, delivered)
            _assert_atomic_observations(seed_uid, seed_boot, observed, delivered)
            final_uid, final_boot, _ = _read_identity(env)
            uid_only_window_possible = _uid_only_window_possible(
                seed_uid, seed_boot, final_uid, final_boot, delivered
            )
            for i, op in enumerate(ops):
                if op["kind"] == "ok" and op["op"] == "is_alive":
                    assert alive_results[i] is not None
                    _check_concurrent_is_alive(
                        op["result"],
                        alive_results[i],
                        seed_boot,
                        final_uid,
                        final_boot,
                        uid_only_window_possible,
                    )

        _prop_loop.run_until_complete(_run_async())
        return

    # Multi-threaded check running real Env.probe and Env.is_alive across per-thread loops.
    target_t = ("sb-conc-thr", "team-a")
    injected_t: list[BaseException | None] = [
        op["err"].build_stub() if op["kind"] == "err" else None for op in ops
    ]
    alive_results_t: list[bool | None] = [None] * len(ops)
    seeding_t = True
    deliv_lock = threading.Lock()

    def _thr_handle(call: _ProbeCall) -> Any:
        if seeding_t:
            return ProbeResult(EnvironmentStatus.RUNNING, "", seed_guest, seed_uid, seed_boot)
        my_idx = int(call.timeout) - 1000
        op = ops[my_idx]
        if op["kind"] == "err":
            return injected_t[my_idx]
        res: ProbeResult = op["result"]
        with deliv_lock:
            delivered.append((res.uid, res.guest_boot_id, res.guest))
        return res

    stub_t = _StubClient(_thr_handle, expected_target=target_t)
    env_t, tracker_t = _new_checked_env(stub_t, *target_t)
    if seed_mode is not None:
        _prop_loop.run_until_complete(env_t.probe())
    seeding_t = False

    barrier = threading.Barrier(len(ops))

    def _thread_worker(i: int) -> None:
        barrier.wait(timeout=30.0)
        _prop_thread_loops(_invoke_one(env_t, i, injected_t, alive_results_t))

    futs = [_prop_pool.submit(_thread_worker, i) for i in range(len(ops))]
    first_exc: BaseException | None = None
    for fut in futs:
        try:
            fut.result(timeout=30.0)
        except BaseException as exc:
            if first_exc is None:
                first_exc = exc
    if first_exc is not None:
        raise first_exc
    assert not failures
    assert len(stub_t.calls) == seed_calls + len(ops)
    assert tracker_t.acquisitions >= seed_calls + ok_count
    _assert_concurrent_final_state(seed_uid, seed_boot, seed_reached, env_t, delivered)
    _assert_atomic_observations(seed_uid, seed_boot, observed, delivered)
    final_uid, final_boot, _ = _read_identity(env_t)
    uid_only_window_possible = _uid_only_window_possible(
        seed_uid, seed_boot, final_uid, final_boot, delivered
    )
    for i, op in enumerate(ops):
        if op["kind"] == "ok" and op["op"] == "is_alive":
            assert alive_results_t[i] is not None
            _check_concurrent_is_alive(
                op["result"],
                alive_results_t[i],
                seed_boot,
                final_uid,
                final_boot,
                uid_only_window_possible,
            )


@st.composite
def _concurrent_lost_op_strategy(draw: st.DrawFn) -> dict[str, Any]:
    op = draw(st.sampled_from(("lost", "lost", "probe", "is_alive")))
    cause = draw(st.sampled_from(_CAUSE_SPECS))
    roll = draw(st.integers(min_value=0, max_value=11))
    if roll < 7:
        return {"op": op, "kind": "ok", "result": draw(_probe_result_strategy()), "cause": cause}
    if roll == 7:
        return {"op": op, "kind": "err", "err": _ErrSpec("not_found"), "cause": cause}
    if roll in (8, 9):
        return {
            "op": op,
            "kind": "err",
            "err": draw(st.sampled_from(_TRANSIENT_ERR_SPECS)),
            "cause": cause,
        }
    return {
        "op": op,
        "kind": "err",
        "err": _draw_permanent_err(draw),
        "cause": cause,
    }


@st.composite
def _concurrent_lost_batch_strategy(draw: st.DrawFn) -> tuple[list[dict[str, Any]], list[int]]:
    ops = draw(st.lists(_concurrent_lost_op_strategy(), min_size=2, max_size=8))
    order = draw(st.permutations(range(len(ops))))
    return ops, order


@pytest.mark.parametrize("use_threads", [False, True])
@settings(max_examples=500, deadline=None)
@given(
    seed_mode=st.sampled_from(_SEED_MODES),
    seed_guest=st.sampled_from((GuestProbe.NOT_PROBED, GuestProbe.REACHABLE)),
    batch=_concurrent_lost_batch_strategy(),
)
def test_ae33_prop_lost_sandbox_error_concurrent(
    _prop_loop: asyncio.AbstractEventLoop,
    _prop_pool: ThreadPoolExecutor,
    _prop_thread_loops: Callable[[Any], Any],
    use_threads: bool,
    seed_mode: tuple[str, str] | None,
    seed_guest: GuestProbe,
    batch: tuple[list[dict[str, Any]], list[int]],
) -> None:
    """AE-33: concurrent lost_sandbox_error calls across non-FIFO asyncio tasks and threads."""
    ops, order = batch
    seed_uid, seed_boot = seed_mode if seed_mode is not None else ("", "")
    seed_reached = seed_mode is not None and seed_guest == GuestProbe.REACHABLE
    target = ("sb-lost-conc", "team-b")
    observed: list[tuple[str, str]] = []
    obs_lock = threading.Lock()
    obs_uid = seed_uid
    obs_boot = seed_boot
    obs_reached = seed_reached
    failures: list[str] = []

    def _observe(env: Env) -> None:
        nonlocal obs_uid, obs_boot, obs_reached
        with obs_lock:
            u, b, r = _read_identity(env)
            observed.append((u, b))
            if not obs_uid and u:
                obs_uid = u
            elif obs_uid and u != obs_uid:
                failures.append(f"uid mutated {obs_uid!r} -> {u!r}")
            if not obs_boot and b:
                obs_boot = b
            elif obs_boot and b != obs_boot:
                failures.append(f"boot mutated {obs_boot!r} -> {b!r}")
            if obs_reached and not r:
                failures.append("_guest_reached flipped True -> False")
            obs_reached = obs_reached or r

    def _check_outcome(
        op: dict[str, Any],
        got: Any,
        final_uid: str,
        final_boot: str,
        uid_only_window_possible: bool,
    ) -> None:
        if op["op"] == "probe":
            if op["kind"] == "ok":
                assert got == op["result"]
            return
        if op["op"] == "is_alive":
            if op["kind"] == "ok":
                assert isinstance(got, bool)
                _check_concurrent_is_alive(
                    op["result"],
                    got,
                    seed_boot,
                    final_uid,
                    final_boot,
                    uid_only_window_possible,
                )
            elif op["err"].kind == "not_found":
                assert got is False
            return
        want_status = op["cause"].expected_status()
        if op["kind"] == "err":
            err_spec: _ErrSpec = op["err"]
            if err_spec.kind == "not_found":
                _assert_lost_error_fields(got, target[0], "deleted", "", want_status)
            else:
                assert got is None
            return
        res: ProbeResult = op["result"]
        if res.uid and res.uid != final_uid:
            _assert_lost_error_fields(got, target[0], "replaced", "", want_status)
            return
        if res.status == EnvironmentStatus.CRASHED:
            _assert_lost_error_fields(got, target[0], "crashed", res.crash_reason, want_status)
            return
        if res.status == EnvironmentStatus.DELETING:
            _assert_lost_error_fields(got, target[0], "deleted", "", want_status)
            return
        if res.guest_boot_id and final_boot and res.guest_boot_id != final_boot:
            if (
                res.uid == final_uid
                or not final_uid
                or bool(seed_boot)
                or not uid_only_window_possible
            ):
                _assert_lost_error_fields(got, target[0], "restarted", "", want_status)
                return
            # Empty uid when final_uid had a uid-only window may run before or after final_boot latches.
            alt = (
                "unreachable"
                if res.status == EnvironmentStatus.RUNNING and res.guest == GuestProbe.UNREACHABLE
                else None
            )
            if got is None:
                assert alt is None
            else:
                assert got.reason in ("restarted", alt)
                _assert_lost_error_fields(got, target[0], got.reason, "", want_status)
            return
        if res.status == EnvironmentStatus.RUNNING and res.guest == GuestProbe.UNREACHABLE:
            _assert_lost_error_fields(got, target[0], "unreachable", "", want_status)
            return
        assert got is None

    async def _invoke(env: Env, i: int, injected: list[BaseException | None]) -> Any:
        op = ops[i]
        kind = op["op"]
        try:
            if kind == "lost":
                kwargs = _lost_call_kwargs(op["cause"], _TimeoutSpec("valid", 1000 + i))
                if (
                    op["kind"] == "err"
                    and op["err"].kind != "not_found"
                    and not op["err"].is_transient()
                ):
                    with pytest.raises(_RAISED_ERRORS) as excinfo:
                        await lost_sandbox_error(env, **kwargs)
                    assert excinfo.value is injected[i]
                    return None
                return await lost_sandbox_error(env, **kwargs)
            if kind == "is_alive":
                if op["kind"] == "err" and op["err"].kind != "not_found":
                    with pytest.raises(_RAISED_ERRORS) as excinfo:
                        await env.is_alive(timeout=1000 + i)
                    assert excinfo.value is injected[i]
                    return None
                return await env.is_alive(timeout=1000 + i)
            if op["kind"] == "err":
                with pytest.raises(_RAISED_ERRORS) as excinfo:
                    await env.probe(timeout=1000 + i)
                assert excinfo.value is injected[i]
                return None
            return await env.probe(timeout=1000 + i)
        finally:
            _observe(env)

    seed_calls = 1 if seed_mode is not None else 0
    ok_total = sum(1 for op in ops if op["kind"] == "ok")
    min_locks = seed_calls + ok_total
    max_locks = seed_calls + sum(
        2 if op["op"] == "lost" else 1 for op in ops if op["kind"] == "ok"
    )

    if not use_threads:

        async def _run() -> None:
            delivered: list[tuple[str, str, Any]] = []
            injected: list[BaseException | None] = [
                op["err"].build_stub() if op["kind"] == "err" else None for op in ops
            ]
            # Pass the op index in the valid timeout slot (1000 + i) to correlate each
            # call without shared mutable cursor races across asyncio tasks or threads.
            seeding = True
            pos = {idx: p for p, idx in enumerate(order)}
            ready = [asyncio.Event() for _ in ops]
            ready[order[0]].set()

            async def _handle(call: _ProbeCall) -> Any:
                if seeding:
                    return ProbeResult(
                        EnvironmentStatus.RUNNING, "", seed_guest, seed_uid, seed_boot
                    )
                my_idx = int(call.timeout) - 1000
                await ready[my_idx].wait()
                nxt_pos = pos[my_idx] + 1
                if nxt_pos < len(order):
                    ready[order[nxt_pos]].set()
                op = ops[my_idx]
                if op["kind"] == "err":
                    return injected[my_idx]
                res: ProbeResult = op["result"]
                delivered.append((res.uid, res.guest_boot_id, res.guest))
                return res

            stub = _StubClient(_handle, expected_target=target)
            env, tracker = _new_checked_env(stub, *target)
            if seed_mode is not None:
                await env.probe()
            seeding = False

            results = await asyncio.gather(*(_invoke(env, i, injected) for i in range(len(ops))))
            assert not failures
            assert len(stub.calls) == seed_calls + len(ops)
            assert min_locks <= tracker.acquisitions <= max_locks
            _assert_concurrent_final_state(seed_uid, seed_boot, seed_reached, env, delivered)
            _assert_atomic_observations(seed_uid, seed_boot, observed, delivered)
            final_uid, final_boot, _ = _read_identity(env)
            uid_only_window_possible = _uid_only_window_possible(
                seed_uid, seed_boot, final_uid, final_boot, delivered
            )
            for i, op in enumerate(ops):
                if (
                    op["kind"] == "err"
                    and op["op"] == "lost"
                    and op["err"].kind != "not_found"
                    and not op["err"].is_transient()
                ):
                    continue
                _check_outcome(
                    op, results[i], final_uid, final_boot, uid_only_window_possible
                )

        _prop_loop.run_until_complete(_run())
        return

    # Multi-threaded execution of lost_sandbox_error across all 2..8 concurrent ops.
    thr_delivered: list[tuple[str, str, Any]] = []
    deliv_lock = threading.Lock()
    thr_injected: list[BaseException | None] = [
        op["err"].build_stub() if op["kind"] == "err" else None for op in ops
    ]
    seeding_t = True
    barrier = threading.Barrier(len(ops))

    def _thr_handle(call: _ProbeCall) -> Any:
        if seeding_t:
            return ProbeResult(EnvironmentStatus.RUNNING, "", seed_guest, seed_uid, seed_boot)
        my_idx = int(call.timeout) - 1000
        op = ops[my_idx]
        if op["kind"] == "err":
            return thr_injected[my_idx]
        res: ProbeResult = op["result"]
        with deliv_lock:
            thr_delivered.append((res.uid, res.guest_boot_id, res.guest))
        return res

    stub_t = _StubClient(_thr_handle, expected_target=target)
    env_t, tracker_t = _new_checked_env(stub_t, *target)
    if seed_mode is not None:
        _prop_loop.run_until_complete(env_t.probe())
    seeding_t = False

    def _run_one(i: int) -> Any:
        barrier.wait(timeout=30.0)
        return _prop_thread_loops(_invoke(env_t, i, thr_injected))

    futs = [_prop_pool.submit(_run_one, i) for i in range(len(ops))]
    thr_results: list[Any] = []
    first_exc: BaseException | None = None
    for fut in futs:
        try:
            thr_results.append(fut.result(timeout=30.0))
        except BaseException as exc:
            if first_exc is None:
                first_exc = exc
    if first_exc is not None:
        raise first_exc
    assert not failures
    assert len(stub_t.calls) == seed_calls + len(ops)
    assert min_locks <= tracker_t.acquisitions <= max_locks
    _assert_concurrent_final_state(seed_uid, seed_boot, seed_reached, env_t, thr_delivered)
    _assert_atomic_observations(seed_uid, seed_boot, observed, thr_delivered)
    final_uid, final_boot, _ = _read_identity(env_t)
    uid_only_window_possible = _uid_only_window_possible(
        seed_uid, seed_boot, final_uid, final_boot, thr_delivered
    )
    for i, op in enumerate(ops):
        if (
            op["kind"] == "err"
            and op["op"] == "lost"
            and op["err"].kind != "not_found"
            and not op["err"].is_transient()
        ):
            continue
        _check_outcome(
            op, thr_results[i], final_uid, final_boot, uid_only_window_possible
        )
