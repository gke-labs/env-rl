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

"""Property-based and matrix tests for handle and runtime liveness and recycle.

Covers FL-58, FL-89, FL-90, FL-91, FL-92, FL-93, FL-95, FL-97, FL-98, and FL-99
against real AsyncSandboxFleet, SandboxHandle, SubstrateBackendDriver,
SubstrateEnvClientRuntime, Env, and follow_output over an in-process scripted
client and an inline LoopRunner (zero threads, zero sleeps, zero assume/filter).

Scope note:
- _model_record_identity and _model_lost_probe mirror the identity-latching and
  probe-reason priority rules of Env._record_and_compare_identity and
  lost_sandbox_error. They catch regressions and state-machine divergences
  against that specification rather than bugs shared by both copies.
- Sticky-loss monotonicity, probe counts, 10 s internal probe deadlines,
  UNIMPLEMENTED suppression, fill-probe coalescing and cancellation, and
  close_async vs _end_release ordering are verified as direct invariants.
- Sync exec, write_file, read_file_bytes, check_egress, is_alive, recycle,
  and SandboxFleet stay covered by the existing FL-58 and FL-89 to FL-99
  unit tests.
"""

from __future__ import annotations

import asyncio
import dataclasses
import itertools
import sys
import threading
from collections import deque
from collections.abc import Callable, Coroutine, Iterator, Sequence
from datetime import timedelta
from typing import Any

import grpc
import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    initialize,
    invariant,
    precondition,
    rule,
    run_state_machine_as_test,
)

from ate_env_rl import (
    AsyncSandboxFleet,
    CommandExecutionError,
    CommandStartError,
    CommandTimeoutError,
    EnvironmentStatus,
    ExecResult,
    FailedPreconditionError,
    FleetConfig,
    GuestProbe,
    InfrastructureError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    ProbeResult,
    ProcessExitedError,
    ProcessLostError,
    RpcError,
    SandboxHandle,
    SandboxLostError,
    SandboxProtocolError,
    SandboxStartError,
    SandboxUnavailableError,
    Task,
)
from ate_env_rl._gen.ateenv.v1alpha import guest_pb2
from ate_env_rl.backend.substrate import SubstrateBackendDriver
from ate_env_rl.config import ObservabilityConfig
from ate_env_rl.env import Env
from ate_env_rl.runtime.substrate_env_client import SubstrateEnvClientRuntime
from ate_env_rl.telemetry import trace_recorder
from ate_env_rl.types import EgressHostCheck, ShellResult


@pytest.fixture(autouse=True)
def _clean_env_meta_and_threads() -> Iterator[None]:
    """Keep global trace_recorder state clean and check for leaked threads even on failure."""
    with trace_recorder._META_LOCK:
        saved_proc = dict(trace_recorder._PROCESS_CONTEXT)
        saved_env = dict(trace_recorder._ENV_META)
        saved_span = dict(trace_recorder._SPAN_ANNOTATIONS)
    before = set(threading.enumerate())
    try:
        yield
    finally:
        with trace_recorder._META_LOCK:
            trace_recorder._PROCESS_CONTEXT.clear()
            trace_recorder._PROCESS_CONTEXT.update(saved_proc)
            trace_recorder._ENV_META.clear()
            trace_recorder._ENV_META.update(saved_env)
            trace_recorder._SPAN_ANNOTATIONS.clear()
            trace_recorder._SPAN_ANNOTATIONS.update(saved_span)
        leaked = [t.name for t in threading.enumerate() if t not in before]
        assert not leaked, f"leaked threads: {leaked}"


# ---------------------------------------------------------------------------
# Independent reference tables (do not import production mapping helpers)
# ---------------------------------------------------------------------------

_INTERNAL_PROBE_TIMEOUT_S = 10.0

_UID_POOL = ("u1", "u2", "")
_BOOT_POOL = ("b1", "b2", "")
_CRASH_REASONS = ("", "oom", "init exited 137")

_ALL_STATUSES = (
    EnvironmentStatus.UNSPECIFIED,
    EnvironmentStatus.RESUMING,
    EnvironmentStatus.RUNNING,
    EnvironmentStatus.SUSPENDING,
    EnvironmentStatus.SUSPENDED,
    EnvironmentStatus.PAUSED,
    EnvironmentStatus.CRASHED,
    EnvironmentStatus.DELETING,
)
_ALL_GUEST_PROBES = (
    GuestProbe.UNSPECIFIED,
    GuestProbe.NOT_PROBED,
    GuestProbe.REACHABLE,
    GuestProbe.UNREACHABLE,
)

_RETRYABLE_GRPC_CODES = frozenset(
    {
        grpc.StatusCode.NOT_FOUND,
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.INTERNAL,
        grpc.StatusCode.ABORTED,
        grpc.StatusCode.DEADLINE_EXCEEDED,
    }
)
_LOSS_GRPC_CODES = frozenset(
    {
        grpc.StatusCode.NOT_FOUND,
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.INTERNAL,
        grpc.StatusCode.ABORTED,
        grpc.StatusCode.UNKNOWN,
        None,
    }
)
_RPC_CODES: tuple[grpc.StatusCode | None, ...] = (
    grpc.StatusCode.NOT_FOUND,
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.INTERNAL,
    grpc.StatusCode.ABORTED,
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.UNKNOWN,
    None,
    grpc.StatusCode.RESOURCE_EXHAUSTED,
    grpc.StatusCode.CANCELLED,
    grpc.StatusCode.UNIMPLEMENTED,
    grpc.StatusCode.UNAUTHENTICATED,
)

_VALID_TIMEOUTS: tuple[float | timedelta | None, ...] = (
    None,
    0,
    5.0,
    timedelta(seconds=12),
)
_INVALID_TIMEOUT_TAGS: tuple[str, ...] = (
    "str",
    "bool_true",
    "bool_false",
    "neg_int",
    "nan",
    "neg_td",
)
_INVALID_TIMEOUT_BY_TAG: dict[str, tuple[Any, type[Exception]]] = {
    "str": ("5", TypeError),
    "bool_true": (True, TypeError),
    "bool_false": (False, TypeError),
    "neg_int": (-1, ValueError),
    "nan": (float("nan"), ValueError),
    "neg_td": (timedelta(seconds=-1), ValueError),
}


def _rpc_status_str(code: grpc.StatusCode | None) -> str:
    return f"grpc {code.name}" if code is not None else "grpc RpcError"


@dataclasses.dataclass(frozen=True)
class _ErrCase:
    tag: str
    factory: Callable[[], Exception]
    is_env_not_found: bool = False
    rpc_code: grpc.StatusCode | None = None
    has_rpc_code: bool = False
    start_reason: str | None = None
    is_start_error: bool = False
    is_lost_error: bool = False
    is_unavailable: bool = False
    is_process_lost: bool = False


_GUEST_ERR_CASES: tuple[_ErrCase, ...] = (
    _ErrCase(
        "start_crashed_none_id",
        lambda: SandboxStartError("crashed", status="grpc FAILED_PRECONDITION", reason="crashed"),
        is_start_error=True,
        start_reason="crashed",
    ),
    _ErrCase(
        "start_crashed_empty_msg",
        lambda: SandboxStartError("", status=None, reason="crashed", sandbox_id="other"),
        is_start_error=True,
        start_reason="crashed",
    ),
    _ErrCase(
        "start_no_capacity",
        lambda: SandboxStartError("full", status="grpc RESOURCE_EXHAUSTED", reason="no-capacity"),
        is_start_error=True,
        start_reason="no-capacity",
    ),
    _ErrCase(
        "start_none_reason",
        lambda: SandboxStartError("failed", status=None, reason=None, sandbox_id="other"),
        is_start_error=True,
        start_reason=None,
    ),
    _ErrCase(
        "preexisting_lost_deleted",
        lambda: SandboxLostError("gone", status="grpc NOT_FOUND", reason="deleted"),
        is_lost_error=True,
        is_unavailable=True,
    ),
    _ErrCase(
        "preexisting_lost_crashed",
        lambda: SandboxLostError("dead", reason="crashed", crash_reason="oom"),
        is_lost_error=True,
        is_unavailable=True,
    ),
    _ErrCase(
        "preexisting_lost_replaced",
        lambda: SandboxLostError("replaced", reason="replaced"),
        is_lost_error=True,
        is_unavailable=True,
    ),
    _ErrCase(
        "unavailable_grpc",
        lambda: SandboxUnavailableError("down", status="grpc UNAVAILABLE"),
        is_unavailable=True,
    ),
    _ErrCase(
        "unavailable_deadline",
        lambda: SandboxUnavailableError("slow", status="grpc DEADLINE_EXCEEDED"),
        is_unavailable=True,
    ),
    _ErrCase(
        "unavailable_none_status",
        lambda: SandboxUnavailableError("drop", status=None),
        is_unavailable=True,
    ),
    _ErrCase(
        "process_lost",
        lambda: ProcessLostError("proc missing", status="grpc NOT_FOUND", process_id="p1"),
        is_process_lost=True,
    ),
    _ErrCase(
        "process_lost_actor",
        lambda: ProcessLostError(
            'actor "sb-1" process lost', status="grpc NOT_FOUND", process_id="p2"
        ),
        is_process_lost=True,
    ),
    _ErrCase(
        "process_lost_env",
        lambda: ProcessLostError(
            'environment "sb-1" process lost', status="grpc NOT_FOUND", process_id="p3"
        ),
        is_process_lost=True,
    ),
    _ErrCase("protocol", lambda: SandboxProtocolError("bad")),
    _ErrCase("cmd_start", lambda: CommandStartError("no bin")),
    _ErrCase("bare_infra", lambda: InfrastructureError("bare")),
    _ErrCase("invalid_arg", lambda: InvalidArgumentError("bad arg")),
    _ErrCase("permission_denied", lambda: PermissionDeniedError("denied")),
    _ErrCase("failed_precond", lambda: FailedPreconditionError("precond")),
    _ErrCase("process_exited", lambda: ProcessExitedError("exited")),
    _ErrCase("nf_env", lambda: NotFoundError('environment "sb-1" not found'), is_env_not_found=True),
    _ErrCase(
        "nf_env_upper",
        lambda: NotFoundError('ENVIRONMENT "sb-1" not found'),
        is_env_not_found=True,
    ),
    _ErrCase("nf_actor", lambda: NotFoundError('actor "sb-1" missing'), is_env_not_found=True),
    _ErrCase(
        "nf_actor_mixed",
        lambda: NotFoundError('Actor "sb-1" missing'),
        is_env_not_found=True,
    ),
    _ErrCase("nf_file_actor", lambda: NotFoundError('file "/tmp/actor/state.json" not found')),
    _ErrCase(
        "nf_file_env",
        lambda: NotFoundError("open /var/environment/cfg: no such file or directory"),
    ),
    _ErrCase(
        "nf_file_escaped_quote",
        lambda: NotFoundError('file "/tmp/\\"actor\\"/x" not found'),
    ),
    _ErrCase(
        "nf_file_open_multiline",
        lambda: NotFoundError("open /var/environment\n/cfg: no such file or directory"),
    ),
    _ErrCase(
        "nf_file_trailing_nl",
        lambda: NotFoundError('file "/tmp/actor/x" not found\n'),
        is_env_not_found=True,
    ),
    _ErrCase(
        "nf_file_trailing_suffix",
        lambda: NotFoundError('file "/tmp/environment/x" not found (extra)'),
        is_env_not_found=True,
    ),
    _ErrCase(
        "nf_file_compound_actor",
        lambda: NotFoundError('file "/tmp/a" not found; actor "sb-1" not found'),
        is_env_not_found=True,
    ),
    _ErrCase(
        "nf_prefixed_actor_file",
        lambda: NotFoundError('actor "sb-1": file "/tmp/x" not found'),
        is_env_not_found=True,
    ),
    _ErrCase("nf_file_plain", lambda: NotFoundError('file "/tmp/missing.txt" not found')),
    _ErrCase("nf_generic", lambda: NotFoundError("process not found")),
    _ErrCase("runtime_err", lambda: RuntimeError("unexpected")),
    *(
        _ErrCase(
            f"rpc_{'NONE' if code is None else code.name}",
            (lambda c: lambda: RpcError(f"rpc {c}", c))(code),
            rpc_code=code,
            has_rpc_code=True,
        )
        for code in _RPC_CODES
    ),
)

_GUEST_ERR_BY_TAG: dict[str, _ErrCase] = {c.tag: c for c in _GUEST_ERR_CASES}

_GUEST_ERR_CATEGORIES: tuple[tuple[str, ...], ...] = (
    ("start_crashed_none_id", "start_crashed_empty_msg", "start_no_capacity", "start_none_reason"),
    ("preexisting_lost_deleted", "preexisting_lost_crashed", "preexisting_lost_replaced"),
    ("unavailable_grpc", "unavailable_deadline", "unavailable_none_status"),
    ("process_lost", "process_lost_actor", "process_lost_env"),
    (
        "nf_env",
        "nf_env_upper",
        "nf_actor",
        "nf_actor_mixed",
        "nf_file_trailing_nl",
        "nf_file_trailing_suffix",
        "nf_file_compound_actor",
        "nf_prefixed_actor_file",
    ),
    (
        "nf_file_actor",
        "nf_file_env",
        "nf_file_escaped_quote",
        "nf_file_open_multiline",
        "nf_file_plain",
        "nf_generic",
    ),
    ("rpc_DEADLINE_EXCEEDED", "rpc_UNKNOWN", "rpc_NONE"),
    tuple(
        f"rpc_{code.name}"
        for code in _RPC_CODES
        if code not in (grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.UNKNOWN, None)
    ),
    (
        "protocol",
        "cmd_start",
        "bare_infra",
        "invalid_arg",
        "permission_denied",
        "failed_precond",
        "process_exited",
        "runtime_err",
    ),
)


def _guest_err_tag_strategy() -> st.SearchStrategy[str]:
    return st.one_of(*(st.sampled_from(cat) for cat in _GUEST_ERR_CATEGORIES))


@dataclasses.dataclass(frozen=True)
class _IsAliveErrSpec:
    tag: str
    factory: Callable[[], Exception]
    expected_type: type[Exception] | None  # None means returns False
    same_object: bool = False
    expect_owned_id: bool = False
    expected_status: str | None = None
    check_status: bool = True


_IS_ALIVE_ERR_TABLE: tuple[_IsAliveErrSpec, ...] = (
    _IsAliveErrSpec("nf", lambda: NotFoundError('environment "sb-1" not found'), None),
    _IsAliveErrSpec(
        "start_crashed_none_id",
        lambda: SandboxStartError("boom", status="grpc FAILED_PRECONDITION", reason="crashed"),
        SandboxStartError,
        same_object=True,
        expect_owned_id=True,
        expected_status="grpc FAILED_PRECONDITION",
    ),
    _IsAliveErrSpec(
        "start_nocap_with_id",
        lambda: SandboxStartError("full", sandbox_id="keep", reason="no-capacity"),
        SandboxStartError,
        same_object=True,
        expect_owned_id=False,
        expected_status=None,
    ),
    _IsAliveErrSpec(
        "unavail",
        lambda: SandboxUnavailableError("down", status="grpc UNAVAILABLE"),
        SandboxUnavailableError,
        same_object=True,
        expected_status="grpc UNAVAILABLE",
    ),
    _IsAliveErrSpec(
        "lost",
        lambda: SandboxLostError("gone", reason="deleted"),
        SandboxLostError,
        same_object=True,
        expected_status=None,
    ),
    _IsAliveErrSpec(
        "protocol", lambda: SandboxProtocolError("bad"), SandboxProtocolError, same_object=True
    ),
    _IsAliveErrSpec(
        "cmd_start", lambda: CommandStartError("no bin"), CommandStartError, same_object=True
    ),
    _IsAliveErrSpec(
        "bare_infra", lambda: InfrastructureError("bare"), InfrastructureError, same_object=True
    ),
    _IsAliveErrSpec(
        "invalid_arg", lambda: InvalidArgumentError("bad"), SandboxProtocolError, expect_owned_id=True
    ),
    _IsAliveErrSpec(
        "perm", lambda: PermissionDeniedError("denied"), SandboxProtocolError, expect_owned_id=True
    ),
    _IsAliveErrSpec(
        "precond",
        lambda: FailedPreconditionError("precond"),
        SandboxProtocolError,
        expect_owned_id=True,
    ),
    _IsAliveErrSpec(
        "proc_exited",
        lambda: ProcessExitedError("exited"),
        SandboxProtocolError,
        expect_owned_id=True,
    ),
    _IsAliveErrSpec(
        "runtime_err", lambda: RuntimeError("boom"), InfrastructureError, expect_owned_id=True
    ),
    _IsAliveErrSpec(
        "timeout_err", lambda: TimeoutError("local"), InfrastructureError, expect_owned_id=True
    ),
    *(
        _IsAliveErrSpec(
            f"rpc_{'NONE' if code is None else code.name}",
            (lambda c: lambda: RpcError(f"rpc {c}", c))(code),
            SandboxUnavailableError if code in _RETRYABLE_GRPC_CODES else SandboxProtocolError,
            expect_owned_id=True,
            expected_status=_rpc_status_str(code),
        )
        for code in _RPC_CODES
    ),
)

_IS_ALIVE_ERR_BY_TAG: dict[str, _IsAliveErrSpec] = {s.tag: s for s in _IS_ALIVE_ERR_TABLE}
_IS_ALIVE_ERR_TAGS: tuple[str, ...] = tuple(s.tag for s in _IS_ALIVE_ERR_TABLE)

_INTERNAL_PROBE_ERR_BY_TAG: dict[str, Callable[[], Exception]] = {
    "nf": lambda: NotFoundError('environment "sb-1" not found'),
    "unimpl": lambda: RpcError("not implemented", grpc.StatusCode.UNIMPLEMENTED),
    "unavail": lambda: RpcError("unavailable", grpc.StatusCode.UNAVAILABLE),
    "deadline": lambda: RpcError("deadline", grpc.StatusCode.DEADLINE_EXCEEDED),
    "internal": lambda: RpcError("internal", grpc.StatusCode.INTERNAL),
    "unauth": lambda: RpcError("unauth", grpc.StatusCode.UNAUTHENTICATED),
    "perm": lambda: PermissionDeniedError("denied"),
    "timeout": lambda: TimeoutError("local timeout"),
    "runtime": lambda: RuntimeError("probe boom"),
    "start_crashed": lambda: SandboxStartError("crashed", reason="crashed"),
}
_INTERNAL_PROBE_ERR_TAGS: tuple[str, ...] = tuple(_INTERNAL_PROBE_ERR_BY_TAG)

# Adjacent FL-92 priority-collision probe shapes for a handle latched with uid="u1", boot_id="b1".
_PRIORITY_COLLISION_PROBES: tuple[ProbeResult, ...] = (
    ProbeResult(
        status=EnvironmentStatus.CRASHED,
        crash_reason="oom",
        guest=GuestProbe.UNREACHABLE,
        uid="u2",
        guest_boot_id="b2",
    ),
    ProbeResult(
        status=EnvironmentStatus.DELETING,
        crash_reason="",
        guest=GuestProbe.UNREACHABLE,
        uid="u2",
        guest_boot_id="b2",
    ),
    ProbeResult(
        status=EnvironmentStatus.RUNNING,
        crash_reason="",
        guest=GuestProbe.UNREACHABLE,
        uid="u2",
        guest_boot_id="b2",
    ),
    ProbeResult(
        status=EnvironmentStatus.CRASHED,
        crash_reason="oom",
        guest=GuestProbe.UNREACHABLE,
        uid="u1",
        guest_boot_id="b2",
    ),
    ProbeResult(
        status=EnvironmentStatus.DELETING,
        crash_reason="",
        guest=GuestProbe.UNREACHABLE,
        uid="u1",
        guest_boot_id="b2",
    ),
    ProbeResult(
        status=EnvironmentStatus.RUNNING,
        crash_reason="",
        guest=GuestProbe.UNREACHABLE,
        uid="u1",
        guest_boot_id="b2",
    ),
)


def _probe_result_strategy() -> st.SearchStrategy[ProbeResult]:
    return st.builds(
        ProbeResult,
        status=st.sampled_from(_ALL_STATUSES),
        crash_reason=st.sampled_from(_CRASH_REASONS),
        guest=st.sampled_from(_ALL_GUEST_PROBES),
        uid=st.sampled_from(_UID_POOL),
        guest_boot_id=st.sampled_from(_BOOT_POOL),
    )


def _suspended_probe_strategy() -> st.SearchStrategy[ProbeResult]:
    return st.builds(
        ProbeResult,
        status=st.sampled_from((EnvironmentStatus.SUSPENDED, EnvironmentStatus.PAUSED)),
        crash_reason=st.just(""),
        guest=st.just(GuestProbe.NOT_PROBED),
        uid=st.sampled_from(("u1", "")),
        guest_boot_id=st.just(""),
    )


def _reachable_probe_strategy() -> st.SearchStrategy[ProbeResult]:
    return st.builds(
        ProbeResult,
        status=st.sampled_from((EnvironmentStatus.RUNNING, EnvironmentStatus.SUSPENDED)),
        crash_reason=st.sampled_from(_CRASH_REASONS),
        guest=st.just(GuestProbe.REACHABLE),
        uid=st.sampled_from(_UID_POOL),
        guest_boot_id=st.sampled_from(_BOOT_POOL),
    )


def _latched_running_probe_strategy() -> st.SearchStrategy[ProbeResult]:
    return st.just(
        ProbeResult(
            status=EnvironmentStatus.RUNNING,
            crash_reason="",
            guest=GuestProbe.REACHABLE,
            uid="u1",
            guest_boot_id="b1",
        )
    )


def _crashed_collision_probe_strategy() -> st.SearchStrategy[ProbeResult]:
    return st.one_of(
        st.sampled_from(_PRIORITY_COLLISION_PROBES),
        st.builds(
            ProbeResult,
            status=st.sampled_from(
                (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING, EnvironmentStatus.RUNNING)
            ),
            crash_reason=st.sampled_from(_CRASH_REASONS),
            guest=st.sampled_from(
                (GuestProbe.NOT_PROBED, GuestProbe.UNREACHABLE, GuestProbe.REACHABLE)
            ),
            uid=st.sampled_from(_UID_POOL),
            guest_boot_id=st.sampled_from(_BOOT_POOL),
        ),
    )


def _internal_probe_outcome_strategy(
    *, bias_suspended: bool = False, include_latched_running: bool = False
) -> st.SearchStrategy[tuple[str, Any]]:
    crashed_with_reason = st.builds(
        ProbeResult,
        status=st.just(EnvironmentStatus.CRASHED),
        crash_reason=st.sampled_from(("oom", "init exited 137")),
        guest=st.just(GuestProbe.NOT_PROBED),
        uid=st.sampled_from(("u1", "")),
        guest_boot_id=st.just(""),
    )
    result_part = st.tuples(
        st.just("result"),
        st.one_of(
            _probe_result_strategy(),
            _reachable_probe_strategy(),
            _crashed_collision_probe_strategy(),
            crashed_with_reason,
        ),
    )
    err_part = st.tuples(st.just("err"), st.sampled_from(_INTERNAL_PROBE_ERR_TAGS))
    unimpl_part = st.just(("err", "unimpl"))
    if bias_suspended:
        parts: list[st.SearchStrategy[tuple[str, Any]]] = [
            st.tuples(st.just("result"), _suspended_probe_strategy()),
            st.tuples(st.just("result"), _suspended_probe_strategy()),
            st.tuples(st.just("result"), _reachable_probe_strategy()),
            result_part,
            err_part,
            unimpl_part,
        ]
        if include_latched_running:
            parts.append(st.tuples(st.just("result"), _latched_running_probe_strategy()))
            parts.append(st.tuples(st.just("result"), _latched_running_probe_strategy()))
        return st.one_of(*parts)
    return st.one_of(result_part, result_part, err_part, unimpl_part)


def _materialize_probe(spec: tuple[str, Any]) -> ProbeResult | Exception:
    kind, payload = spec
    if kind == "result":
        return payload
    return _INTERNAL_PROBE_ERR_BY_TAG[payload]()


# ---------------------------------------------------------------------------
# In-process fakes (single-threaded, zero sleeps)
# ---------------------------------------------------------------------------


class _InlineLoopRunner:
    """LoopRunner-compatible helper driving a single test-owned event loop."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self.run_calls = 0

    @property
    def loop(self) -> asyncio.AbstractEventLoop:
        return self._loop

    def on_loop_thread(self) -> bool:
        return False

    def run(self, coro: Coroutine[Any, Any, Any], timeout: float | None = None) -> Any:
        self.run_calls += 1
        if self._loop.is_closed():
            coro.close()
            return None
        return self._loop.run_until_complete(coro)

    def stop(self) -> None:
        pass


class _FakeChannel:
    def get_state(self, try_to_connect: bool = False) -> grpc.ChannelConnectivity:
        return grpc.ChannelConnectivity.READY


class _FakeStreamCall:
    def __init__(
        self,
        exit_code: int,
        timed_out: bool,
        *,
        stream_error: BaseException | None = None,
    ) -> None:
        if stream_error is not None:
            self._items: deque[Any] = deque(
                [guest_pb2.ProcessOutput(stdout=b"ok"), stream_error]
            )
        else:
            self._items = deque(
                [
                    guest_pb2.ProcessOutput(stdout=b"ok"),
                    guest_pb2.ProcessOutput(
                        exit=guest_pb2.Process(
                            process_id="proc-1",
                            exit_code=exit_code,
                            timed_out=timed_out,
                        )
                    ),
                ]
            )
        self._done = False

    async def initial_metadata(self) -> grpc.aio.Metadata:
        return grpc.aio.Metadata()

    async def read(self) -> Any:
        if self._items:
            item = self._items.popleft()
            if isinstance(item, BaseException):
                self._done = True
                raise item
            return item
        self._done = True
        return grpc.aio.EOF

    def done(self) -> bool:
        return self._done

    def cancel(self) -> bool:
        self._done = True
        return True


class _FakeProcess:
    def __init__(
        self,
        env: Env,
        exit_code: int,
        timed_out: bool,
        *,
        stream_error: BaseException | None = None,
    ) -> None:
        self.id = "proc-1"
        self.env = env
        self._env = env
        self._stub = self
        self._exit_code = exit_code
        self._timed_out = timed_out
        self._stream_error = stream_error
        self.killed = False

    def StreamProcessOutput(self, req: Any, metadata: Any = None) -> _FakeStreamCall:
        return _FakeStreamCall(
            self._exit_code, self._timed_out, stream_error=self._stream_error
        )

    async def kill(self) -> None:
        self.killed = True


class _ScriptedEnv(Env):
    """Real Env keeping probe/is_alive/identity intact; guest RPCs are queued."""

    def __init__(self, client: Any, id: str, atespace: str) -> None:
        super().__init__(client, id, atespace)
        self.guest_queue: deque[Any] = deque()
        self.guest_calls: list[str] = []
        self.last_process: _FakeProcess | None = None

    def _pop(self, op: str) -> Any:
        self.guest_calls.append(op)
        assert self.guest_queue, f"no scripted outcome for {op}"
        return self.guest_queue.popleft()

    async def shell(
        self,
        command: str,
        *,
        cwd: str = "",
        env: Any = None,
        timeout: float | timedelta | None = None,
        wait_for_output_eof: bool = False,
    ) -> ShellResult:
        del wait_for_output_eof
        item = self._pop("shell")
        if isinstance(item, BaseException):
            raise item
        exit_code, timed_out = item
        return ShellResult(stdout="ok", stderr="", exit_code=exit_code, timed_out=timed_out)

    async def start_process(
        self,
        command: Sequence[str],
        *,
        cwd: str = "",
        env: Any = None,
        stdin: bool = False,
        timeout: float | timedelta | None = None,
        wait_for_output_eof: bool = False,
    ) -> Any:
        del wait_for_output_eof
        item = self._pop("start_process")
        if isinstance(item, BaseException):
            self.last_process = None
            raise item
        if isinstance(item, tuple) and len(item) == 2 and item[0] == "stream_err":
            proc = _FakeProcess(self, 0, False, stream_error=item[1])
            self.last_process = proc
            return proc
        exit_code, timed_out = item
        proc = _FakeProcess(self, exit_code, timed_out)
        self.last_process = proc
        return proc

    async def write_file(self, path: str, data: Any, **kwargs: Any) -> None:
        item = self._pop("write_file")
        if isinstance(item, BaseException):
            raise item

    async def read_file_bytes(self, path: str) -> bytes:
        item = self._pop("read_file_bytes")
        if isinstance(item, BaseException):
            raise item
        return item

    async def check_egress(
        self, hostnames: Sequence[str], *, timeout: float | timedelta | None = None
    ) -> list[EgressHostCheck]:
        item = self._pop("check_egress")
        if isinstance(item, BaseException):
            raise item
        return [EgressHostCheck(hostname=h, result="addresses", ips=("1.2.3.4",)) for h in hostnames]


@dataclasses.dataclass
class _ProbeCall:
    env_id: str
    timeout: Any
    outcome: ProbeResult | Exception
    cancelled: bool = False
    completed: bool = False


class _FakeClient:
    def __init__(self) -> None:
        self._channel = _FakeChannel()
        self.tracer = None
        self.live: set[str] = set()
        self.creates: list[str] = []
        self.create_error: Exception | None = None
        self.suspends: list[str] = []
        self.suspend_error: Exception | None = None
        self.deletes: list[str] = []
        self.delete_error: Exception | None = None
        self.probe_calls: list[tuple[str, Any]] = []
        self.probe_queue: deque[tuple[ProbeResult | Exception, asyncio.Event | None]] = deque()
        self.active_probes: list[_ProbeCall] = []

    def _auth_metadata(self) -> tuple[tuple[str, str], ...]:
        return ()

    def env(self, env_id: str, *, atespace: str = "ate-env") -> _ScriptedEnv:
        return _ScriptedEnv(self, env_id, atespace)

    async def create(self, actor_id: str, **kw: Any) -> None:
        self.creates.append(actor_id)
        if self.create_error is not None:
            err = self.create_error
            self.create_error = None
            raise err
        self.live.add(actor_id)

    async def get(self, actor_id: str, **kw: Any) -> None:
        if actor_id not in self.live:
            raise NotFoundError(f'environment "{actor_id}" not found')

    async def suspend(self, actor_id: str, **kw: Any) -> None:
        self.suspends.append(actor_id)
        if self.suspend_error is not None:
            raise self.suspend_error

    async def delete(self, actor_id: str, **kw: Any) -> None:
        self.deletes.append(actor_id)
        if self.delete_error is not None:
            raise self.delete_error
        self.live.discard(actor_id)

    async def probe(
        self, actor_id: str, *, atespace: str = "ate-env", timeout: Any = None
    ) -> ProbeResult:
        self.probe_calls.append((actor_id, timeout))
        assert self.probe_queue, f"unexpected probe RPC for {actor_id} (timeout={timeout!r})"
        outcome, gate = self.probe_queue.popleft()
        call = _ProbeCall(env_id=actor_id, timeout=timeout, outcome=outcome)
        self.active_probes.append(call)
        if gate is not None:
            try:
                await gate.wait()
            except asyncio.CancelledError:
                call.cancelled = True
                raise
        call.completed = True
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    async def close(self) -> None:
        pass


class _TestDriver(SubstrateBackendDriver):
    """Real SubstrateBackendDriver with optional acquire start failure and release gating."""

    def __init__(self, client: _FakeClient, loop_runner: _InlineLoopRunner) -> None:
        super().__init__(
            client=client,  # type: ignore[arg-type]
            loop_runner=loop_runner,  # type: ignore[arg-type]
            default_template="tmpl",
            background_delete_timeout_s=0.0,
        )
        self.acquire_start_error: SandboxStartError | None = None
        self.release_calls: list[tuple[str, bool]] = []
        self.release_gate: asyncio.Event | None = None
        self.raise_on_release: Exception | None = None

    async def acquire_async(self, *args: Any, **kwargs: Any) -> Any:
        if self.acquire_start_error is not None:
            err = self.acquire_start_error
            self.acquire_start_error = None
            raise err
        return await super().acquire_async(*args, **kwargs)

    async def release_async(self, instance_id: str, recycle: bool = False) -> None:
        self.release_calls.append((instance_id, recycle))
        if self.release_gate is not None:
            await self.release_gate.wait()
        if self.raise_on_release is not None:
            err = self.raise_on_release
            self.raise_on_release = None
            raise err
        await super().release_async(instance_id, recycle=recycle)


async def _spin(turns: int = 8) -> None:
    for _ in range(turns):
        await asyncio.sleep(0)


# ---------------------------------------------------------------------------
# Pure independent state model
# ---------------------------------------------------------------------------


@dataclasses.dataclass
class _HandleModel:
    env_id: str
    uid: str = ""
    boot_id: str = ""
    env_guest_reached: bool = False
    rt_guest_reached: bool = False
    probe_unimplemented: bool = False
    sandbox_lost: bool = False
    closed: bool = False
    releasing: bool = False
    released: bool = False

    def has_guest_reached(self) -> bool:
        return self.rt_guest_reached or self.env_guest_reached

    def mark_lost(self) -> None:
        self.sandbox_lost = True


def _model_record_identity(m: _HandleModel, res: ProbeResult) -> tuple[bool, bool]:
    if not m.uid and res.uid:
        m.uid = res.uid
    uid_mismatch = bool(m.uid and res.uid and res.uid != m.uid)
    if not m.boot_id and res.guest_boot_id and (not m.uid or res.uid == m.uid):
        m.boot_id = res.guest_boot_id
    if res.guest == GuestProbe.REACHABLE and (not m.uid or res.uid == m.uid):
        m.env_guest_reached = True
    boot_mismatch = bool(m.boot_id and res.guest_boot_id and res.guest_boot_id != m.boot_id)
    return uid_mismatch, boot_mismatch


def _model_apply_initial_or_fill(m: _HandleModel, outcome: ProbeResult | Exception) -> None:
    if isinstance(outcome, ProbeResult):
        _model_record_identity(m, outcome)
        # Tracked in #276: _probe_initial_async and _run_fill_probe currently flip
        # runtime._guest_reached on any REACHABLE reply without checking uid == env._uid.
        if outcome.guest == GuestProbe.REACHABLE:
            m.rt_guest_reached = True
    elif isinstance(outcome, RpcError) and outcome.code == grpc.StatusCode.UNIMPLEMENTED:
        m.probe_unimplemented = True


def _model_lost_probe(m: _HandleModel, outcome: ProbeResult | Exception) -> tuple[str, str] | None:
    if isinstance(outcome, NotFoundError):
        return ("deleted", "")
    if isinstance(outcome, RpcError):
        if outcome.code == grpc.StatusCode.UNIMPLEMENTED:
            m.probe_unimplemented = True
        return None
    if isinstance(outcome, Exception):
        return None
    uid_mismatch, boot_mismatch = _model_record_identity(m, outcome)
    if uid_mismatch:
        return ("replaced", "")
    if outcome.status == EnvironmentStatus.CRASHED:
        return ("crashed", outcome.crash_reason)
    if outcome.status == EnvironmentStatus.DELETING:
        return ("deleted", "")
    if boot_mismatch:
        return ("restarted", "")
    if outcome.status == EnvironmentStatus.RUNNING and outcome.guest == GuestProbe.UNREACHABLE:
        return ("unreachable", "")
    return None


def _attach_observer_spy(fleet: AsyncSandboxFleet) -> tuple[list[tuple[str, str]], list[str]]:
    phases: list[tuple[str, str]] = []
    release_failures: list[str] = []
    obs = fleet.observer
    orig_record = obs.record_phase
    orig_rel_fail = obs.release_failed

    def record_phase(
        name: str, dur: float, *, backend: str = "-", family: str = "-", status: str = "ok"
    ) -> None:
        phases.append((name, status))
        orig_record(name, dur, backend=backend, family=family, status=status)

    def release_failed(backend: str) -> None:
        release_failures.append(backend)
        orig_rel_fail(backend)

    obs.record_phase = record_phase  # type: ignore[method-assign]
    obs.release_failed = release_failed  # type: ignore[method-assign]
    return phases, release_failures


def _make_fleet(
    loop: asyncio.AbstractEventLoop,
) -> tuple[
    _FakeClient,
    _InlineLoopRunner,
    _TestDriver,
    AsyncSandboxFleet,
    list[tuple[str, str]],
    list[str],
]:
    client = _FakeClient()
    runner = _InlineLoopRunner(loop)
    driver = _TestDriver(client, runner)
    cfg = FleetConfig(
        backend="substrate",
        template="tmpl",
        observability=ObservabilityConfig(enable_metrics=False),
    )
    fleet = AsyncSandboxFleet(cfg, driver=driver)
    phases, release_failures = _attach_observer_spy(fleet)
    return client, runner, driver, fleet, phases, release_failures


def _assert_guest_error(
    op: str,
    case: _ErrCase,
    orig: Exception,
    orig_sandbox_id: str | None,
    raised: BaseException | None,
    m: _HandleModel,
    client: _FakeClient,
    probes_before: int,
    probe_outcome: ProbeResult | Exception | None,
) -> None:
    """Verify raised exception, __cause__, message, probe count/timeout, and lost flag."""
    assert raised is not None, f"{op} with {case.tag} unexpectedly succeeded"
    new_probes = client.probe_calls[probes_before:]

    def expect_no_probe() -> None:
        assert new_probes == [], f"{op}/{case.tag} sent unexpected probe: {new_probes}"

    def expect_one_probe_if_enabled() -> bool:
        if m.probe_unimplemented:
            assert new_probes == [], f"{op}/{case.tag} probed while UNIMPLEMENTED-suppressed"
            return False
        assert new_probes == [(m.env_id, _INTERNAL_PROBE_TIMEOUT_S)], (
            f"{op}/{case.tag} probe mismatch: {new_probes}"
        )
        assert probe_outcome is not None
        return True

    if op == "check_egress":
        expect_no_probe()
        assert raised is orig
        if case.is_start_error:
            want_id = m.env_id if orig_sandbox_id is None else orig_sandbox_id
            assert raised.sandbox_id == want_id  # type: ignore[attr-defined]
            m.mark_lost()
        elif case.is_process_lost:
            pass  # ProcessLostError subclasses NotFoundError but stays recyclable
        elif case.is_unavailable:
            m.mark_lost()
        elif case.has_rpc_code:
            if case.rpc_code in _LOSS_GRPC_CODES:
                m.mark_lost()
        elif isinstance(orig, NotFoundError):
            m.mark_lost()
        return

    # exec, write_file, read_file_bytes, initialize
    if case.is_start_error:
        assert raised is not None
        if case.start_reason == "crashed":
            if expect_one_probe_if_enabled():
                assert probe_outcome is not None
                lost = _model_lost_probe(m, probe_outcome)
                want_crash = (
                    lost[1] if (lost is not None and lost[0] == "crashed" and lost[1]) else ""
                )
            else:
                want_crash = ""
            assert type(raised) is SandboxLostError
            assert raised.reason == "crashed"
            assert raised.crash_reason == want_crash
            if want_crash == "":
                assert str(raised) == (str(orig) or f"sandbox {m.env_id} crashed")
            else:
                assert want_crash in str(raised)
            assert raised.sandbox_id == m.env_id
            assert raised.status == orig.status  # type: ignore[attr-defined]
            assert raised.__cause__ is orig
            m.mark_lost()
        else:
            expect_no_probe()
            assert raised is orig
            want_id = m.env_id if orig_sandbox_id is None else orig_sandbox_id
            assert raised.sandbox_id == want_id  # type: ignore[attr-defined]
            m.mark_lost()
        return

    if case.is_lost_error:
        expect_no_probe()
        assert raised is orig
        m.mark_lost()
        return

    if case.is_unavailable or case.is_process_lost:
        lost = None
        if expect_one_probe_if_enabled():
            assert probe_outcome is not None
            lost = _model_lost_probe(m, probe_outcome)
        if lost is not None:
            assert type(raised) is SandboxLostError
            assert raised.reason == lost[0]
            assert raised.crash_reason == lost[1]
            assert raised.sandbox_id == m.env_id
            assert raised.status == orig.status  # type: ignore[attr-defined]
            assert raised.__cause__ is orig
            m.mark_lost()
        else:
            assert raised is orig
            if case.is_unavailable:
                m.mark_lost()
        return

    if isinstance(orig, InfrastructureError):
        expect_no_probe()
        assert raised is orig
        return

    def check_mapped_unavailable(want_status: str | None) -> None:
        lost = None
        if expect_one_probe_if_enabled():
            assert probe_outcome is not None
            lost = _model_lost_probe(m, probe_outcome)
        if lost is not None:
            assert type(raised) is SandboxLostError
            assert raised.reason == lost[0]
            assert raised.crash_reason == lost[1]
            assert raised.sandbox_id == m.env_id
            assert raised.status == want_status
            infra = raised.__cause__
            assert type(infra) is SandboxUnavailableError
            assert infra.sandbox_id == m.env_id
            assert infra.status == want_status
            assert infra.__cause__ is orig
        else:
            assert type(raised) is SandboxUnavailableError
            assert raised.sandbox_id == m.env_id
            assert raised.status == want_status
            assert raised.__cause__ is orig
        m.mark_lost()

    if isinstance(orig, NotFoundError):
        if op == "write_file":
            check_mapped_unavailable(None)
        elif op == "read_file_bytes":
            if case.is_env_not_found:
                check_mapped_unavailable(None)
            else:
                expect_no_probe()
                assert type(raised) is FileNotFoundError
                assert raised.__cause__ is orig
        else:  # exec / initialize
            if case.is_env_not_found:
                check_mapped_unavailable(None)
            else:
                expect_no_probe()
                assert type(raised) is CommandStartError
                assert raised.sandbox_id == m.env_id
                assert raised.__cause__ is orig
        return

    if case.has_rpc_code:
        want_status = _rpc_status_str(case.rpc_code)
        if case.rpc_code in _RETRYABLE_GRPC_CODES:
            check_mapped_unavailable(want_status)
        else:
            expect_no_probe()
            assert type(raised) is SandboxProtocolError
            assert raised.sandbox_id == m.env_id
            assert raised.status == want_status
            assert raised.__cause__ is orig
        return

    expect_no_probe()
    if isinstance(orig, InvalidArgumentError):
        assert type(raised) is SandboxProtocolError
    elif op in ("exec", "initialize") and isinstance(
        orig, (PermissionDeniedError, FailedPreconditionError)
    ):
        assert type(raised) is SandboxProtocolError
    else:
        assert type(raised) is InfrastructureError
    assert raised.sandbox_id == m.env_id  # type: ignore[attr-defined]
    assert raised.__cause__ is orig


def _err_triggers_probe(op: str, case: _ErrCase) -> bool:
    if op == "check_egress":
        return False
    if case.is_start_error:
        return case.start_reason == "crashed"
    if case.is_lost_error:
        return False
    if case.is_unavailable or case.is_process_lost:
        return True
    if case.tag.startswith("nf_"):
        return True if op == "write_file" else case.is_env_not_found
    if case.has_rpc_code:
        return case.rpc_code in _RETRYABLE_GRPC_CODES
    return False


# ---------------------------------------------------------------------------
# Stateful machine 1: Handle/runtime liveness, error conversion, sticky recycle
# ---------------------------------------------------------------------------


def _exec_outcome_strategy() -> st.SearchStrategy[tuple[str, Any]]:
    return st.one_of(
        st.just(("ok", (0, False))),
        st.tuples(st.just("nonzero"), st.tuples(st.sampled_from((1, 2, 127)), st.just(False))),
        st.just(("timeout", (137, True))),
        st.just(("local_timeout", False)),
        st.just(("local_timeout", True)),
        st.tuples(st.just("err"), _guest_err_tag_strategy()),
        st.tuples(st.just("err"), _guest_err_tag_strategy()),
    )


def _file_outcome_strategy() -> st.SearchStrategy[tuple[str, Any]]:
    return st.one_of(
        st.just(("ok", None)),
        st.tuples(st.just("err"), _guest_err_tag_strategy()),
        st.tuples(st.just("err"), _guest_err_tag_strategy()),
    )


class _HandleLivenessMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.loop = asyncio.new_event_loop()
        self.client, self.runner, self.driver, self.fleet, self.phases, self.release_failures = (
            _make_fleet(self.loop)
        )
        self._task_seq = itertools.count()
        self._start_err_count = 0
        self.handle: SandboxHandle | None = None
        self.runtime: SubstrateEnvClientRuntime | None = None
        self.env: _ScriptedEnv | None = None
        self.model: _HandleModel | None = None
        self.close_log: list[tuple[bool, bool, bool]] = []
        self.recycle_task: asyncio.Task[None] | None = None
        self.recycle_gate: asyncio.Event | None = None
        self.recycle_ctx: dict[str, Any] | None = None

    def _is_open(self) -> bool:
        m = self.model
        return m is not None and not m.closed and not m.releasing and not m.released

    def _do_acquire(self, init_probe: tuple[str, Any]) -> None:
        outcome = _materialize_probe(init_probe)
        self.client.probe_queue.append((outcome, None))
        probes_before = len(self.client.probe_calls)
        phases_before = len(self.phases)
        task = Task(id=f"t-{next(self._task_seq)}", image="img", template="tmpl")
        handle = self.loop.run_until_complete(self.fleet.acquire(task))
        assert isinstance(handle.runtime, SubstrateEnvClientRuntime)
        assert self.client.probe_calls[probes_before:] == [
            (handle.sandbox_id, _INTERNAL_PROBE_TIMEOUT_S)
        ]
        assert not self.client.probe_queue
        assert self.phases[phases_before:] == [("acquire", "ok")]

        # Spy on close_async to prove _end_release(ok) runs after close_async finishes.
        orig_close = handle.runtime.close_async
        close_log = self.close_log
        client = self.client
        fleet = self.fleet

        async def _tracked_close() -> None:
            probes_mark = len(client.probe_calls)
            alive_before = await handle.is_alive_async()
            probed_before = len(client.probe_calls) > probes_mark
            active_before = id(handle) in fleet._fleet._active_handles
            await orig_close()
            active_after = id(handle) in fleet._fleet._active_handles
            still_releasing = handle._releasing and not handle._released
            close_log.append(
                (
                    not alive_before and not probed_before,
                    active_before and active_after,
                    still_releasing,
                )
            )

        handle.runtime.close_async = _tracked_close  # type: ignore[method-assign]

        m = _HandleModel(env_id=handle.sandbox_id)
        _model_apply_initial_or_fill(m, outcome)
        self.handle = handle
        self.runtime = handle.runtime
        self.env = handle.runtime.env  # type: ignore[assignment]
        self.model = m

    @initialize(
        init_probe=_internal_probe_outcome_strategy(
            bias_suspended=True, include_latched_running=True
        )
    )
    def init_handle(self, init_probe: tuple[str, Any]) -> None:
        self._do_acquire(init_probe)

    @precondition(
        lambda self: self.recycle_task is None
        and (self.model is None or self.model.released)
    )
    @rule(
        init_probe=_internal_probe_outcome_strategy(
            bias_suspended=True, include_latched_running=True
        )
    )
    def acquire_ok(self, init_probe: tuple[str, Any]) -> None:
        self._do_acquire(init_probe)

    @precondition(lambda self: self.recycle_task is None and self._start_err_count < 2)
    @rule(reason=st.sampled_from(("crashed", "no-capacity", "create_failed_precond")))
    def acquire_start_error(self, reason: str) -> None:
        self._start_err_count += 1
        probes_before = len(self.client.probe_calls)
        phases_before = len(self.phases)
        creates_before = len(self.client.creates)
        orig_create_err: FailedPreconditionError | None = None
        orig_start_err: SandboxStartError | None = None
        if reason == "create_failed_precond":
            orig_create_err = FailedPreconditionError("template missing")
            self.client.create_error = orig_create_err
            task = Task(id=f"f-{next(self._task_seq)}", image="img-bad", template="bad-tmpl")
        else:
            orig_start_err = SandboxStartError(
                "start failed", status="grpc FAILED_PRECONDITION", reason=reason
            )
            self.driver.acquire_start_error = orig_start_err
            task = Task(id=f"f-{next(self._task_seq)}", image="img", template="tmpl")
        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(self.fleet.acquire(task))
        except BaseException as exc:
            raised = exc
        assert type(raised) is SandboxStartError
        if orig_create_err is not None:
            assert len(self.client.creates) == creates_before + 1
            assert raised.__cause__ is orig_create_err
        else:
            assert raised is orig_start_err
        assert self.client.probe_calls[probes_before:] == []
        assert self.phases[phases_before:] == [("acquire", "error")]

    def _run_exec_like(
        self,
        op: str,
        outcome: tuple[str, Any],
        probe_spec: tuple[str, Any],
        *,
        use_list: bool,
        via_stream: bool,
        check: bool,
        invoke: Callable[[], ExecResult],
    ) -> None:
        assert self.env is not None and self.model is not None
        m = self.model
        kind, payload = outcome
        probes_before = len(self.client.probe_calls)
        calls_before = len(self.env.guest_calls)
        probe_outcome: ProbeResult | Exception | None = None

        if kind == "err":
            case = _GUEST_ERR_BY_TAG[payload]
            orig = case.factory()
            orig_sandbox_id = getattr(orig, "sandbox_id", None)
            if use_list and via_stream:
                self.env.guest_queue.append(("stream_err", orig))
            else:
                self.env.guest_queue.append(orig)
            if _err_triggers_probe(op, case) and not m.probe_unimplemented:
                probe_outcome = _materialize_probe(probe_spec)
                self.client.probe_queue.append((probe_outcome, None))
            raised: BaseException | None = None
            try:
                invoke()
            except BaseException as exc:
                raised = exc
            assert self.env.guest_calls[calls_before:] == [
                "start_process" if use_list else "shell"
            ]
            _assert_guest_error(
                op, case, orig, orig_sandbox_id, raised, m, self.client, probes_before, probe_outcome
            )
            return

        killed_expected = False
        if kind == "local_timeout":
            stream_to = bool(payload) and use_list
            if stream_to:
                self.env.guest_queue.append(("stream_err", TimeoutError("local stream timeout")))
                killed_expected = True
            else:
                self.env.guest_queue.append(TimeoutError("local exec timeout"))
            want_exit, want_timeout = None, True
        else:
            exit_code, timed_out = payload
            self.env.guest_queue.append((exit_code, timed_out))
            want_exit = None if timed_out else exit_code
            want_timeout = timed_out

        fill_expected = (not want_timeout) and want_exit == 0 and (
            not m.has_guest_reached() and not m.probe_unimplemented
        )
        if fill_expected:
            probe_outcome = _materialize_probe(probe_spec)
            self.client.probe_queue.append((probe_outcome, None))

        raised_ok: BaseException | None = None
        res: ExecResult | None = None
        try:
            res = invoke()
        except BaseException as exc:
            raised_ok = exc

        assert self.env.guest_calls[calls_before:] == ["start_process" if use_list else "shell"]
        if killed_expected:
            assert self.env.last_process is not None and self.env.last_process.killed is True
        new_probes = self.client.probe_calls[probes_before:]
        if fill_expected:
            assert new_probes == [(m.env_id, _INTERNAL_PROBE_TIMEOUT_S)]
            assert probe_outcome is not None
            _model_apply_initial_or_fill(m, probe_outcome)
        else:
            assert new_probes == []

        if check and want_timeout:
            assert type(raised_ok) is CommandTimeoutError
        elif check and want_exit != 0:
            assert type(raised_ok) is CommandExecutionError
        else:
            assert raised_ok is None and res is not None
            assert res.exit_code == want_exit
            assert res.timed_out is want_timeout

    @precondition(lambda self: self._is_open())
    @rule(
        use_list=st.sampled_from((True, False)),
        via_stream=st.booleans(),
        check=st.booleans(),
        outcome=_exec_outcome_strategy(),
        probe_spec=_internal_probe_outcome_strategy(),
    )
    def call_exec_async(
        self,
        use_list: bool,
        via_stream: bool,
        check: bool,
        outcome: tuple[str, Any],
        probe_spec: tuple[str, Any],
    ) -> None:
        assert self.handle is not None
        cmd: str | list[str] = ["echo", "hi"] if use_list else "echo hi"
        self._run_exec_like(
            "exec",
            outcome,
            probe_spec,
            use_list=use_list,
            via_stream=via_stream,
            check=check,
            invoke=lambda: self.loop.run_until_complete(
                self.handle.exec_async(cmd, check=check)  # type: ignore[union-attr]
            ),
        )

    @precondition(
        lambda self: self.recycle_task is not None
        and self.model is not None
        and not self.model.closed
    )
    @rule(
        use_list=st.sampled_from((True, False)),
        outcome=_exec_outcome_strategy(),
        probe_spec=_internal_probe_outcome_strategy(),
    )
    def call_exec_during_paused_recycle(
        self,
        use_list: bool,
        outcome: tuple[str, Any],
        probe_spec: tuple[str, Any],
    ) -> None:
        """Guest calls while backend.release_async is paused still run on the open runtime."""
        assert self.handle is not None
        cmd: str | list[str] = ["echo", "mid"] if use_list else "echo mid"
        self._run_exec_like(
            "exec",
            outcome,
            probe_spec,
            use_list=use_list,
            via_stream=False,
            check=False,
            invoke=lambda: self.loop.run_until_complete(
                self.handle.exec_async(cmd, check=False)  # type: ignore[union-attr]
            ),
        )

    @precondition(
        lambda self: self._is_open()
        and self.model is not None
        and bool(self.model.uid)
        and bool(self.model.boot_id)
        and not self.model.probe_unimplemented
    )
    @rule(probe=st.sampled_from(_PRIORITY_COLLISION_PROBES))
    def call_priority_collision(self, probe: ProbeResult) -> None:
        """Exercise FL-92 priority collisions directly once uid and boot_id are latched."""
        assert self.handle is not None
        self._run_exec_like(
            "exec",
            ("err", "unavailable_grpc"),
            ("result", probe),
            use_list=False,
            via_stream=False,
            check=False,
            invoke=lambda: self.loop.run_until_complete(
                self.handle.exec_async("echo coll", check=False)  # type: ignore[union-attr]
            ),
        )

    @precondition(lambda self: self._is_open())
    @rule(
        script=st.sampled_from((None, "", "echo init")),
        outcome=_exec_outcome_strategy(),
        probe_spec=_internal_probe_outcome_strategy(),
    )
    def call_initialize_sync(
        self,
        script: str | None,
        outcome: tuple[str, Any],
        probe_spec: tuple[str, Any],
    ) -> None:
        assert self.handle is not None and self.env is not None
        if not script:
            runs_before = self.runner.run_calls
            probes_before = len(self.client.probe_calls)
            calls_before = len(self.env.guest_calls)
            res = self.handle.initialize(init_script=script)
            assert res.exit_code == 0 and res.timed_out is False
            assert self.runner.run_calls == runs_before
            assert self.client.probe_calls[probes_before:] == []
            assert self.env.guest_calls[calls_before:] == []
            return
        runs_before = self.runner.run_calls
        self._run_exec_like(
            "initialize",
            outcome,
            probe_spec,
            use_list=True,
            via_stream=False,
            check=False,
            invoke=lambda: self.handle.initialize(init_script=script),  # type: ignore[union-attr]
        )
        assert self.runner.run_calls == runs_before + 1

    @precondition(lambda self: self._is_open())
    @rule(outcome=_file_outcome_strategy(), probe_spec=_internal_probe_outcome_strategy())
    def call_write_file_async(
        self, outcome: tuple[str, Any], probe_spec: tuple[str, Any]
    ) -> None:
        assert self.handle is not None and self.env is not None and self.model is not None
        m = self.model
        kind, payload = outcome
        probes_before = len(self.client.probe_calls)
        if kind == "ok":
            self.env.guest_queue.append(None)
            fill_expected = not m.has_guest_reached() and not m.probe_unimplemented
            probe_outcome = _materialize_probe(probe_spec) if fill_expected else None
            if probe_outcome is not None:
                self.client.probe_queue.append((probe_outcome, None))
            self.loop.run_until_complete(self.handle.write_file_async("/tmp/f", b"data"))
            if fill_expected:
                assert self.client.probe_calls[probes_before:] == [
                    (m.env_id, _INTERNAL_PROBE_TIMEOUT_S)
                ]
                assert probe_outcome is not None
                _model_apply_initial_or_fill(m, probe_outcome)
            else:
                assert self.client.probe_calls[probes_before:] == []
            return
        case = _GUEST_ERR_BY_TAG[payload]
        orig = case.factory()
        orig_sandbox_id = getattr(orig, "sandbox_id", None)
        self.env.guest_queue.append(orig)
        probe_outcome = None
        if _err_triggers_probe("write_file", case) and not m.probe_unimplemented:
            probe_outcome = _materialize_probe(probe_spec)
            self.client.probe_queue.append((probe_outcome, None))
        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(self.handle.write_file_async("/tmp/actor/f", b"data"))
        except BaseException as exc:
            raised = exc
        _assert_guest_error(
            "write_file",
            case,
            orig,
            orig_sandbox_id,
            raised,
            m,
            self.client,
            probes_before,
            probe_outcome,
        )

    @precondition(lambda self: self._is_open())
    @rule(outcome=_file_outcome_strategy(), probe_spec=_internal_probe_outcome_strategy())
    def call_read_file_bytes_async(
        self, outcome: tuple[str, Any], probe_spec: tuple[str, Any]
    ) -> None:
        assert self.handle is not None and self.env is not None and self.model is not None
        m = self.model
        kind, payload = outcome
        probes_before = len(self.client.probe_calls)
        if kind == "ok":
            self.env.guest_queue.append(b"payload")
            fill_expected = not m.has_guest_reached() and not m.probe_unimplemented
            probe_outcome = _materialize_probe(probe_spec) if fill_expected else None
            if probe_outcome is not None:
                self.client.probe_queue.append((probe_outcome, None))
            data = self.loop.run_until_complete(self.handle.read_file_bytes_async("/tmp/f"))
            assert data == b"payload"
            if fill_expected:
                assert self.client.probe_calls[probes_before:] == [
                    (m.env_id, _INTERNAL_PROBE_TIMEOUT_S)
                ]
                assert probe_outcome is not None
                _model_apply_initial_or_fill(m, probe_outcome)
            else:
                assert self.client.probe_calls[probes_before:] == []
            return
        case = _GUEST_ERR_BY_TAG[payload]
        orig = case.factory()
        orig_sandbox_id = getattr(orig, "sandbox_id", None)
        self.env.guest_queue.append(orig)
        probe_outcome = None
        if _err_triggers_probe("read_file_bytes", case) and not m.probe_unimplemented:
            probe_outcome = _materialize_probe(probe_spec)
            self.client.probe_queue.append((probe_outcome, None))
        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(
                self.handle.read_file_bytes_async("/tmp/actor/environment/file")
            )
        except BaseException as exc:
            raised = exc
        _assert_guest_error(
            "read_file_bytes",
            case,
            orig,
            orig_sandbox_id,
            raised,
            m,
            self.client,
            probes_before,
            probe_outcome,
        )

    @precondition(lambda self: self._is_open())
    @rule(outcome=_file_outcome_strategy())
    def call_check_egress_async(self, outcome: tuple[str, Any]) -> None:
        assert self.handle is not None and self.env is not None and self.model is not None
        m = self.model
        kind, payload = outcome
        probes_before = len(self.client.probe_calls)
        if kind == "ok":
            self.env.guest_queue.append(None)
            checks = self.loop.run_until_complete(self.handle.check_egress_async(["example.com"]))
            assert len(checks) == 1
            assert self.client.probe_calls[probes_before:] == []
            return
        case = _GUEST_ERR_BY_TAG[payload]
        orig = case.factory()
        orig_sandbox_id = getattr(orig, "sandbox_id", None)
        self.env.guest_queue.append(orig)
        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(self.handle.check_egress_async(["example.com"]))
        except BaseException as exc:
            raised = exc
        _assert_guest_error(
            "check_egress", case, orig, orig_sandbox_id, raised, m, self.client, probes_before, None
        )

    @precondition(lambda self: self.handle is not None and self.model is not None)
    @rule(
        timeout=st.sampled_from(_VALID_TIMEOUTS),
        outcome=st.one_of(
            st.tuples(st.just("result"), _probe_result_strategy()),
            st.tuples(st.just("result"), _reachable_probe_strategy()),
            st.tuples(st.just("err"), st.sampled_from(_IS_ALIVE_ERR_TAGS)),
        ),
    )
    def call_is_alive_valid(
        self, timeout: float | timedelta | None, outcome: tuple[str, Any]
    ) -> None:
        assert self.handle is not None and self.model is not None
        m = self.model
        probes_before = len(self.client.probe_calls)
        if m.releasing or m.released or m.closed:
            alive = self.loop.run_until_complete(self.handle.is_alive_async(timeout=timeout))
            assert alive is False
            assert self.client.probe_calls[probes_before:] == []
            if m.closed and not m.releasing and not m.released:
                m.mark_lost()
            return

        kind, payload = outcome
        if kind == "result":
            res: ProbeResult = payload
            self.client.probe_queue.append((res, None))
            alive = self.loop.run_until_complete(self.handle.is_alive_async(timeout=timeout))
            assert type(alive) is bool
            assert self.client.probe_calls[probes_before:] == [(m.env_id, timeout)]
            uid_mismatch, boot_mismatch = _model_record_identity(m, res)
            want_alive = not (
                uid_mismatch
                or boot_mismatch
                or res.status in (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING)
                or res.guest == GuestProbe.UNREACHABLE
            )
            assert alive is want_alive
            if not want_alive:
                m.mark_lost()
            return

        spec = _IS_ALIVE_ERR_BY_TAG[payload]
        orig = spec.factory()
        orig_id = getattr(orig, "sandbox_id", None)
        self.client.probe_queue.append((orig, None))
        alive_err: bool | None = None
        raised: BaseException | None = None
        try:
            alive_err = self.loop.run_until_complete(self.handle.is_alive_async(timeout=timeout))
        except BaseException as exc:
            raised = exc
        assert self.client.probe_calls[probes_before:] == [(m.env_id, timeout)]
        if spec.expected_type is None:
            assert raised is None and alive_err is False
            m.mark_lost()
            return

        assert raised is not None and type(raised) is spec.expected_type
        if spec.same_object:
            assert raised is orig
            if spec.expect_owned_id and orig_id is None:
                assert raised.sandbox_id == m.env_id  # type: ignore[attr-defined]
            elif orig_id is not None:
                assert raised.sandbox_id == orig_id  # type: ignore[attr-defined]
        else:
            assert raised.__cause__ is orig
            if spec.expect_owned_id:
                assert raised.sandbox_id == m.env_id  # type: ignore[attr-defined]
        if spec.check_status:
            assert raised.status == spec.expected_status  # type: ignore[attr-defined]
        # Raising is_alive_async never latches sandbox_lost or _probe_unimplemented.

    @precondition(lambda self: self.handle is not None and self.model is not None)
    @rule(bad_tag=st.sampled_from(_INVALID_TIMEOUT_TAGS))
    def call_is_alive_invalid_timeout(self, bad_tag: str) -> None:
        assert self.handle is not None and self.model is not None
        m = self.model
        bad_value, want_exc = _INVALID_TIMEOUT_BY_TAG[bad_tag]
        probes_before = len(self.client.probe_calls)
        if m.releasing or m.released or m.closed:
            alive = self.loop.run_until_complete(self.handle.is_alive_async(timeout=bad_value))
            assert alive is False
            assert self.client.probe_calls[probes_before:] == []
            if m.closed and not m.releasing and not m.released:
                m.mark_lost()
            return
        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(self.handle.is_alive_async(timeout=bad_value))
        except BaseException as exc:
            raised = exc
        assert raised is not None and type(raised) is want_exc
        assert self.client.probe_calls[probes_before:] == []

    def _begin_recycle(self, via_fleet: bool, mode: str, paused: bool) -> None:
        assert self.handle is not None and self.model is not None
        m = self.model
        want_recycle_arg = not m.sandbox_lost
        ctx = {
            "via_fleet": via_fleet,
            "mode": mode,
            "want_recycle_arg": want_recycle_arg,
            "rel_before": len(self.driver.release_calls),
            "phases_before": len(self.phases),
            "suspends_before": len(self.client.suspends),
            "deletes_before": len(self.client.deletes),
            "rel_fail_before": len(self.release_failures),
            "probes_before": len(self.client.probe_calls),
            "close_before": len(self.close_log),
        }
        if mode == "swallow_delete_err":
            # When healthy, failing suspend falls through to delete so delete-error
            # swallowing is exercised on both healthy and lost handles.
            if want_recycle_arg:
                self.client.suspend_error = RuntimeError("suspend failed")
            self.client.delete_error = RuntimeError("delete failed")
        elif mode == "raise_err":
            self.driver.raise_on_release = RuntimeError("backend release failed")

        async def _coro() -> None:
            assert self.handle is not None
            if via_fleet:
                await self.fleet.recycle(self.handle)
            else:
                await self.handle.recycle_async()

        if paused:
            gate = asyncio.Event()
            self.driver.release_gate = gate
            task = self.loop.create_task(_coro())
            self.loop.run_until_complete(_spin())
            assert not task.done()
            assert self.driver.release_calls[ctx["rel_before"] :] == [
                (m.env_id, want_recycle_arg)
            ]
            # Public check: while releasing, is_alive_async returns False with zero RPCs.
            probes_mid = len(self.client.probe_calls)
            assert self.loop.run_until_complete(self.handle.is_alive_async()) is False
            assert self.client.probe_calls[probes_mid:] == []
            m.releasing = True
            self.recycle_task = task
            self.recycle_gate = gate
            self.recycle_ctx = ctx
            return

        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(_coro())
        except BaseException as exc:
            raised = exc
        self._verify_recycle_done(ctx, raised)

    def _verify_recycle_done(self, ctx: dict[str, Any], raised: BaseException | None) -> None:
        assert self.handle is not None and self.model is not None
        m = self.model
        self.client.suspend_error = None
        self.client.delete_error = None
        self.driver.release_gate = None
        self.driver.raise_on_release = None
        mode = ctx["mode"]
        want_recycle_arg = ctx["want_recycle_arg"]
        assert self.driver.release_calls[ctx["rel_before"] :] == [(m.env_id, want_recycle_arg)]
        assert self.close_log[ctx["close_before"] :] == [(True, True, True)]

        want_phase = "recycle" if want_recycle_arg else "release"
        if ctx["via_fleet"]:
            want_status = "error" if mode == "raise_err" else "ok"
            assert self.phases[ctx["phases_before"] :] == [(want_phase, want_status)]
        else:
            assert self.phases[ctx["phases_before"] :] == []

        m.releasing = False
        m.closed = True
        if mode == "ok":
            assert raised is None
            m.released = True
            if want_recycle_arg:
                assert self.client.suspends[ctx["suspends_before"] :] == [m.env_id]
                assert self.client.deletes[ctx["deletes_before"] :] == []
            else:
                assert self.client.deletes[ctx["deletes_before"] :] == [m.env_id]
                assert self.client.suspends[ctx["suspends_before"] :] == []
        elif mode == "swallow_delete_err":
            assert raised is None
            m.released = True
            if want_recycle_arg:
                assert self.client.suspends[ctx["suspends_before"] :] == [m.env_id]
            else:
                assert self.client.suspends[ctx["suspends_before"] :] == []
            assert self.client.deletes[ctx["deletes_before"] :] == [m.env_id]
            assert len(self.release_failures) == ctx["rel_fail_before"] + 1
        else:  # raise_err
            assert type(raised) is RuntimeError
            m.released = False
        assert (id(self.handle) in self.fleet._fleet._active_handles) is (not m.released)

    @precondition(
        lambda self: self.model is not None
        and not self.model.releasing
        and not self.model.released
        and self.recycle_task is None
    )
    @rule(
        via_fleet=st.booleans(),
        mode=st.sampled_from(("ok", "swallow_delete_err", "raise_err")),
        paused=st.booleans(),
    )
    def start_recycle(self, via_fleet: bool, mode: str, paused: bool) -> None:
        self._begin_recycle(via_fleet=via_fleet, mode=mode, paused=paused)

    @precondition(lambda self: self.recycle_task is not None)
    @rule()
    def finish_recycle(self) -> None:
        assert self.recycle_task is not None
        assert self.recycle_gate is not None
        assert self.recycle_ctx is not None
        task = self.recycle_task
        ctx = self.recycle_ctx
        self.recycle_gate.set()
        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(task)
        except BaseException as exc:
            raised = exc
        self.recycle_task = None
        self.recycle_gate = None
        self.recycle_ctx = None
        self._verify_recycle_done(ctx, raised)

    @precondition(
        lambda self: self.model is not None and (self.model.released or self.model.releasing)
    )
    @rule(via_fleet=st.booleans())
    def recycle_again_noop(self, via_fleet: bool) -> None:
        assert self.handle is not None
        rel_before = len(self.driver.release_calls)
        phases_before = len(self.phases)
        probes_before = len(self.client.probe_calls)
        if via_fleet:
            self.loop.run_until_complete(self.fleet.recycle(self.handle))
        else:
            self.loop.run_until_complete(self.handle.recycle_async())
        assert self.driver.release_calls[rel_before:] == []
        assert self.phases[phases_before:] == []
        assert self.client.probe_calls[probes_before:] == []

    @invariant()
    def state_invariants(self) -> None:
        assert not self.client.probe_queue
        if self.env is not None:
            assert not self.env.guest_queue

    def teardown(self) -> None:
        try:
            if sys.exc_info()[0] is None:
                if self.recycle_task is not None:
                    self.finish_recycle()
                if self.model is not None and not self.model.released:
                    self._begin_recycle(via_fleet=True, mode="ok", paused=False)
                assert self.loop.run_until_complete(self.fleet.release_all()) == 0
                self.client.suspend_error = None
                self.client.delete_error = None
                self.driver.raise_on_release = None
                self.driver.release_gate = None
                self.loop.run_until_complete(self.fleet.teardown())
                assert not self.client.live
                self.loop.run_until_complete(self.fleet.close_async())
        finally:
            if self.recycle_gate is not None:
                self.recycle_gate.set()
            if self.recycle_task is not None:
                self.recycle_task.cancel()
                if not self.loop.is_closed():
                    self.loop.run_until_complete(
                        asyncio.gather(self.recycle_task, return_exceptions=True)
                    )
            self.client.suspend_error = None
            self.client.delete_error = None
            self.driver.raise_on_release = None
            self.driver.release_gate = None
            if not self.loop.is_closed():
                self.loop.run_until_complete(self.fleet.close_async())
                self.loop.close()
            trace_recorder.clear_bench_context()


# ---------------------------------------------------------------------------
# Stateful machine 2: Probe deadlines, UNIMPLEMENTED suppression, fill probes
# ---------------------------------------------------------------------------


def _fill_outcome_strategy() -> st.SearchStrategy[tuple[str, Any]]:
    non_reachable = st.tuples(
        st.just("result"),
        st.builds(
            ProbeResult,
            status=st.sampled_from((EnvironmentStatus.SUSPENDED, EnvironmentStatus.RUNNING)),
            crash_reason=st.just(""),
            guest=st.sampled_from(
                (GuestProbe.NOT_PROBED, GuestProbe.UNREACHABLE, GuestProbe.UNSPECIFIED)
            ),
            uid=st.sampled_from(_UID_POOL),
            guest_boot_id=st.just(""),
        ),
    )
    mismatch_uid_reachable = st.tuples(
        st.just("result"),
        st.builds(
            ProbeResult,
            status=st.just(EnvironmentStatus.RUNNING),
            crash_reason=st.just(""),
            guest=st.just(GuestProbe.REACHABLE),
            uid=st.just("u2"),
            guest_boot_id=st.sampled_from(("b2", "")),
        ),
    )
    empty_uid_reachable = st.tuples(
        st.just("result"),
        st.builds(
            ProbeResult,
            status=st.just(EnvironmentStatus.RUNNING),
            crash_reason=st.just(""),
            guest=st.just(GuestProbe.REACHABLE),
            uid=st.just(""),
            guest_boot_id=st.sampled_from(("b2", "")),
        ),
    )
    older_guest_reachable = st.tuples(
        st.just("result"),
        st.builds(
            ProbeResult,
            status=st.just(EnvironmentStatus.RUNNING),
            crash_reason=st.just(""),
            guest=st.just(GuestProbe.REACHABLE),
            uid=st.sampled_from(("u1", "")),
            guest_boot_id=st.just(""),
        ),
    )
    err_part = st.tuples(st.just("err"), st.sampled_from(_INTERNAL_PROBE_ERR_TAGS))
    return st.one_of(
        non_reachable,
        non_reachable,
        mismatch_uid_reachable,
        empty_uid_reachable,
        older_guest_reachable,
        st.tuples(st.just("result"), _reachable_probe_strategy()),
        err_part,
        err_part,
        st.just(("err", "unimpl")),
    )


@dataclasses.dataclass
class _FillWaiter:
    op: str
    task: asyncio.Task[Any]
    next_hook: list[Callable[[], Coroutine[Any, Any, Any]] | None]
    first_results: list[Any]


class _FillProbeAndSuppressionMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.loop = asyncio.new_event_loop()
        self.client, self.runner, self.driver, self.fleet, _, _ = _make_fleet(self.loop)
        self._seq = itertools.count()
        self._direct_init_count = 0
        self._handle_steps = 0
        self._preempt_count = 0
        self.handle: SandboxHandle | None = None
        self.runtime: SubstrateEnvClientRuntime | None = None
        self.env: _ScriptedEnv | None = None
        self.model: _HandleModel | None = None
        self.waiters: list[_FillWaiter] = []
        self.fill_gate: asyncio.Event | None = None
        self.fill_probe_call: _ProbeCall | None = None
        self.fill_outcome: ProbeResult | Exception | None = None

    def _setup_handle(self, seed_uid: bool, init_probe: tuple[str, Any]) -> None:
        self._direct_init_count = 0
        self._handle_steps = 0
        outcome = _materialize_probe(init_probe)
        self.client.probe_queue.append((outcome, None))
        probes_before = len(self.client.probe_calls)
        if seed_uid:
            env_id = f"seeded-{next(self._seq)}"
            env = _ScriptedEnv(self.client, env_id, "ate-env")
            env._uid = "u1"
            runtime = SubstrateEnvClientRuntime(
                env_id=env_id, env=env, loop_runner=self.runner  # type: ignore[arg-type]
            )
            handle = SandboxHandle(
                sandbox_id=env_id,
                endpoint="localhost:7777",
                task=Task(id=f"ts-{env_id}", image="img", template="tmpl"),
                run_id="r",
                backend=self.driver,
                runtime=runtime,
            )
            self.loop.run_until_complete(runtime._probe_initial_async())
            m = _HandleModel(env_id=env_id, uid="u1")
        else:
            task = Task(id=f"tf-{next(self._seq)}", image="img", template="tmpl")
            handle = self.loop.run_until_complete(self.fleet.acquire(task))
            assert isinstance(handle.runtime, SubstrateEnvClientRuntime)
            runtime = handle.runtime
            env = runtime.env  # type: ignore[assignment]
            m = _HandleModel(env_id=handle.sandbox_id)

        assert self.client.probe_calls[probes_before:] == [(m.env_id, _INTERNAL_PROBE_TIMEOUT_S)]
        uid_before = m.uid
        _model_apply_initial_or_fill(m, outcome)
        # Tracked in #276: _probe_initial_async sets runtime._guest_reached even
        # when env._uid is latched and the probe's uid does not match (or is empty).
        if (
            isinstance(outcome, ProbeResult)
            and outcome.guest == GuestProbe.REACHABLE
            and uid_before
            and outcome.uid != uid_before
        ):
            assert env._guest_reached is False
            assert env._guest_boot_id == ""
            assert runtime._guest_reached is True

        self.handle = handle
        self.runtime = runtime
        self.env = env
        self.model = m

    @initialize(
        seed_uid=st.booleans(),
        init_probe=_internal_probe_outcome_strategy(bias_suspended=True),
    )
    def init_state(self, seed_uid: bool, init_probe: tuple[str, Any]) -> None:
        self._setup_handle(seed_uid, init_probe)

    @precondition(
        lambda self: not self.waiters
        and (
            self.model is None
            or self.model.closed
            or (
                self._handle_steps >= 3
                and (self.model.has_guest_reached() or self.model.probe_unimplemented)
            )
        )
    )
    @rule(
        seed_uid=st.booleans(),
        init_probe=_internal_probe_outcome_strategy(bias_suspended=True),
    )
    def reset_handle(self, seed_uid: bool, init_probe: tuple[str, Any]) -> None:
        if self.runtime is not None and self.model is not None and not self.model.closed:
            self.loop.run_until_complete(self.runtime.close_async())
            self.model.closed = True
        self._setup_handle(seed_uid, init_probe)

    def _make_waiter_task(self, op: str) -> _FillWaiter:
        assert self.handle is not None and self.env is not None
        if op in ("exec_str", "exec_list"):
            self.env.guest_queue.append((0, False))
        elif op == "write":
            self.env.guest_queue.append(None)
        else:
            self.env.guest_queue.append(b"ok")

        next_hook: list[Callable[[], Coroutine[Any, Any, Any]] | None] = [None]
        first_results: list[Any] = []

        async def _call() -> Any:
            assert self.handle is not None
            if op == "exec_str":
                res: Any = await self.handle.exec_async("echo ok")
            elif op == "exec_list":
                res = await self.handle.exec_async(["echo", "ok"])
            elif op == "write":
                res = await self.handle.write_file_async("/tmp/w", b"x")
            else:
                res = await self.handle.read_file_bytes_async("/tmp/r")
            while next_hook[0] is not None:
                first_results.append(res)
                coro = next_hook[0]()
                next_hook[0] = None
                res = await coro
            return res

        task = self.loop.create_task(_call())
        return _FillWaiter(op=op, task=task, next_hook=next_hook, first_results=first_results)

    def _run_non_blocking(
        self, task: asyncio.Task[Any], probes_before: int, label: str
    ) -> Any:
        """Spin a task expected to finish without probing; cancel on stall to avoid deadlocks."""
        blocked = False
        res: Any = None
        try:
            self.loop.run_until_complete(_spin())
            blocked = not task.done()
            if not blocked:
                res = task.result()
        finally:
            if not task.done():
                task.cancel()
                self.loop.run_until_complete(asyncio.gather(task, return_exceptions=True))

        assert not blocked and self.client.probe_calls[probes_before:] == [], (
            f"{label} triggered a fill probe "
            f"(blocked={blocked}, probes={self.client.probe_calls[probes_before:]})"
        )
        return res

    @precondition(lambda self: self.model is not None and not self.model.closed and len(self.waiters) < 4)
    @rule(
        op=st.sampled_from(("exec_str", "exec_list", "write", "read")),
        probe_spec=_fill_outcome_strategy(),
    )
    def start_fill_waiter(self, op: str, probe_spec: tuple[str, Any]) -> None:
        assert self.handle is not None and self.runtime is not None
        assert self.env is not None and self.model is not None
        self._handle_steps += 1
        m = self.model
        probes_before = len(self.client.probe_calls)

        if m.has_guest_reached() or m.probe_unimplemented:
            waiter = self._make_waiter_task(op)
            res = self._run_non_blocking(waiter.task, probes_before, f"start_fill_waiter({op})")
            self._check_waiter_result(op, res)
            return

        if self.fill_gate is not None:
            waiter = self._make_waiter_task(op)
            self.loop.run_until_complete(_spin())
            assert not waiter.task.done()
            assert self.client.probe_calls[probes_before:] == []
            self.waiters.append(waiter)
            return

        gate = asyncio.Event()
        outcome = _materialize_probe(probe_spec)
        self.client.probe_queue.append((outcome, gate))
        waiter = self._make_waiter_task(op)
        self.loop.run_until_complete(_spin())
        assert not waiter.task.done()
        assert self.client.probe_calls[probes_before:] == [(m.env_id, _INTERNAL_PROBE_TIMEOUT_S)]
        call = self.client.active_probes[-1]
        assert not call.completed and not call.cancelled
        self.fill_gate = gate
        self.fill_probe_call = call
        self.fill_outcome = outcome
        self.waiters.append(waiter)

    @staticmethod
    def _check_waiter_result(op: str, res: Any) -> None:
        if op in ("exec_str", "exec_list"):
            assert isinstance(res, ExecResult) and res.exit_code == 0 and res.timed_out is False
        elif op == "write":
            assert res is None
        else:
            assert res == b"ok"

    @precondition(lambda self: len(self.waiters) >= 1)
    @rule(idx=st.integers(min_value=0, max_value=7))
    def cancel_one_waiter(self, idx: int) -> None:
        assert self.runtime is not None and self.fill_probe_call is not None
        self._handle_steps += 1
        pos = idx % len(self.waiters)
        waiter = self.waiters.pop(pos)
        waiter.task.cancel()
        self.loop.run_until_complete(asyncio.gather(waiter.task, return_exceptions=True))
        self.loop.run_until_complete(_spin())
        assert waiter.task.cancelled()
        if self.waiters:
            assert not self.fill_probe_call.cancelled
            assert not self.fill_probe_call.completed
            assert all(not w.task.done() for w in self.waiters)
        else:
            assert self.fill_probe_call.cancelled is True
            assert not self.fill_probe_call.completed
            assert self.loop not in self.runtime._fill_probes
            self.fill_gate = None
            self.fill_probe_call = None
            self.fill_outcome = None

    @precondition(
        lambda self: len(self.waiters) == 1
        and self.fill_gate is not None
        and self.model is not None
        and not self.model.closed
        and not self.model.has_guest_reached()
        and not self.model.probe_unimplemented
    )
    @rule(
        op=st.sampled_from(("exec_str", "exec_list", "write", "read")),
        next_probe_spec=_fill_outcome_strategy(),
    )
    def cancel_sole_waiter_and_reenter(
        self, op: str, next_probe_spec: tuple[str, Any]
    ) -> None:
        """Cancel the sole waiter and queue a new waiter on the same tick before state.task finishes."""
        assert self.runtime is not None and self.fill_probe_call is not None
        assert self.model is not None
        self._handle_steps += 1
        m = self.model
        w1 = self.waiters.pop()
        old_call = self.fill_probe_call
        gate2 = asyncio.Event()
        outcome2 = _materialize_probe(next_probe_spec)
        probes_before = len(self.client.probe_calls)

        async def _same_tick() -> _FillWaiter:
            self.client.probe_queue.append((outcome2, gate2))
            w1.task.cancel()
            w2 = self._make_waiter_task(op)
            await asyncio.gather(w1.task, return_exceptions=True)
            await _spin()
            return w2

        w2 = self.loop.run_until_complete(_same_tick())
        assert w1.task.cancelled()
        assert old_call.cancelled is True
        assert not old_call.completed
        assert not w2.task.done()
        assert self.client.probe_calls[probes_before:] == [(m.env_id, _INTERNAL_PROBE_TIMEOUT_S)]
        call2 = self.client.active_probes[-1]
        assert not call2.completed and not call2.cancelled
        self.waiters = [w2]
        self.fill_gate = gate2
        self.fill_probe_call = call2
        self.fill_outcome = outcome2

    def _outcome_keeps_fill_eligible(self, outcome: ProbeResult | Exception) -> bool:
        if isinstance(outcome, ProbeResult):
            return outcome.guest != GuestProbe.REACHABLE
        return not (isinstance(outcome, RpcError) and outcome.code == grpc.StatusCode.UNIMPLEMENTED)

    @precondition(lambda self: self.fill_gate is not None)
    @rule()
    def complete_fill_probe(self) -> None:
        assert self.runtime is not None and self.env is not None and self.model is not None
        assert self.fill_gate is not None and self.fill_probe_call is not None
        assert self.fill_outcome is not None
        assert self.handle is not None
        self._handle_steps += 1
        m = self.model
        uid_before = m.uid
        boot_before = m.boot_id
        env_reached_before = m.env_guest_reached
        outcome = self.fill_outcome
        self.fill_gate.set()
        results = self.loop.run_until_complete(asyncio.gather(*(w.task for w in self.waiters)))
        for w, res in zip(self.waiters, results):
            self._check_waiter_result(w.op, res)
        assert self.fill_probe_call.completed is True
        assert not self.fill_probe_call.cancelled
        assert self.loop not in self.runtime._fill_probes
        _model_apply_initial_or_fill(m, outcome)
        # Tracked in #276: _run_fill_probe currently flips runtime._guest_reached on
        # any REACHABLE reply even when env._uid is latched and probe uid mismatches.
        if (
            isinstance(outcome, ProbeResult)
            and outcome.guest == GuestProbe.REACHABLE
            and uid_before
            and outcome.uid != uid_before
        ):
            if not env_reached_before:
                assert self.env._guest_reached is False
            if not boot_before:
                assert self.env._guest_boot_id == ""
            assert self.runtime._guest_reached is True
        self.waiters.clear()
        self.fill_gate = None
        self.fill_probe_call = None
        self.fill_outcome = None

    @precondition(
        lambda self: self.fill_gate is not None
        and len(self.waiters) >= 2
        and self.fill_outcome is not None
        and self.model is not None
        and not self.model.has_guest_reached()
        and not self.model.probe_unimplemented
        and self._outcome_keeps_fill_eligible(self.fill_outcome)
    )
    @rule(next_probe_spec=_fill_outcome_strategy())
    def complete_fill_probe_with_replacement(self, next_probe_spec: tuple[str, Any]) -> None:
        """Start replacement state2 from waiter 0 before waiter 1's finally runs."""
        assert self.runtime is not None and self.env is not None and self.model is not None
        assert self.fill_gate is not None and self.fill_probe_call is not None
        assert self.fill_outcome is not None
        assert self.handle is not None
        self._handle_steps += 1
        m = self.model
        outcome = self.fill_outcome

        w0 = self.waiters[0]
        rest = self.waiters[1:]
        gate2 = asyncio.Event()
        outcome2 = _materialize_probe(next_probe_spec)
        probes_before = len(self.client.probe_calls)

        def _start_replacement() -> Coroutine[Any, Any, Any]:
            assert self.env is not None and self.handle is not None
            self.env.guest_queue.append((0, False))
            self.client.probe_queue.append((outcome2, gate2))
            return self.handle.exec_async("echo replace")

        w0.next_hook[0] = _start_replacement
        self.fill_gate.set()
        rest_results = self.loop.run_until_complete(asyncio.gather(*(w.task for w in rest)))
        self.loop.run_until_complete(_spin())
        for w, res in zip(rest, rest_results):
            self._check_waiter_result(w.op, res)
        assert len(w0.first_results) == 1
        self._check_waiter_result(w0.op, w0.first_results[0])
        assert self.fill_probe_call.completed is True
        assert not self.fill_probe_call.cancelled
        _model_apply_initial_or_fill(m, outcome)
        assert not w0.task.done()
        assert self.client.probe_calls[probes_before:] == [
            (m.env_id, _INTERNAL_PROBE_TIMEOUT_S)
        ]
        call2 = self.client.active_probes[-1]
        assert not call2.completed and not call2.cancelled

        # A new waiter must coalesce onto state2 with zero additional probe RPCs.
        probes_coalesce = len(self.client.probe_calls)
        w_coalesce = self._make_waiter_task("exec_str")
        self.loop.run_until_complete(_spin())
        assert not w_coalesce.task.done()
        assert self.client.probe_calls[probes_coalesce:] == []

        w0.op = "exec_str"
        w0.first_results.clear()
        self.waiters = [w0, w_coalesce]
        self.fill_gate = gate2
        self.fill_probe_call = call2
        self.fill_outcome = outcome2

    @precondition(
        lambda self: self.model is not None
        and not self.model.closed
        and not self.model.has_guest_reached()
        and not self.model.probe_unimplemented
        and not self.waiters
        and self._preempt_count < 1
    )
    @rule(kind=st.sampled_from(("close", "unimpl", "is_alive_reachable")))
    def preempt_queued_fill_probe(self, kind: str) -> None:
        """Flip runtime state after a fill probe task is queued but before _run_fill_probe runs."""
        assert self.handle is not None and self.runtime is not None
        assert self.env is not None and self.model is not None
        self._preempt_count += 1
        self._handle_steps += 1
        m = self.model
        self.env.guest_queue.append((0, False))

        async def _interleave() -> tuple[ExecResult, int]:
            assert self.handle is not None and self.runtime is not None
            waiter = self.loop.create_task(self.handle.exec_async("echo queued"))
            # One turn lets waiter run non-yielding shell() into _maybe_fill_boot_id_async(),
            # queuing _run_fill_probe behind this coroutine on the ready queue.
            await asyncio.sleep(0)
            assert not waiter.done()
            if kind == "close":
                await self.runtime.close_async()
                m.closed = True
            elif kind == "unimpl":
                self.client.probe_queue.append(
                    (RpcError("unimpl", grpc.StatusCode.UNIMPLEMENTED), None)
                )
                await self.runtime._probe_initial_async()
                m.probe_unimplemented = True
            else:
                res_probe = ProbeResult(
                    status=EnvironmentStatus.RUNNING,
                    crash_reason="",
                    guest=GuestProbe.REACHABLE,
                    uid=m.uid or "u1",
                    guest_boot_id="b1",
                )
                self.client.probe_queue.append((res_probe, None))
                alive = await self.handle.is_alive_async()
                uid_mm, boot_mm = _model_record_identity(m, res_probe)
                assert alive is (not uid_mm and not boot_mm)
                if not alive:
                    m.mark_lost()
            probes_after_preempt = len(self.client.probe_calls)
            exec_res = await waiter
            return exec_res, probes_after_preempt

        exec_res, probes_after_preempt = self.loop.run_until_complete(_interleave())
        assert exec_res.exit_code == 0 and exec_res.timed_out is False
        assert self.client.probe_calls[probes_after_preempt:] == []

    @precondition(lambda self: self.model is not None and not self.model.closed)
    @rule(
        kind=st.sampled_from(
            ("exec_str_nz", "exec_list_nz", "exec_str_to", "exec_list_to", "egress_ok", "init_none")
        )
    )
    def non_eligible_call(self, kind: str) -> None:
        assert self.handle is not None and self.env is not None
        self._handle_steps += 1
        probes_before = len(self.client.probe_calls)
        if kind == "init_none":
            res = self.handle.initialize(None)
            assert res.exit_code == 0
            assert self.client.probe_calls[probes_before:] == []
            return
        if kind == "egress_ok":
            self.env.guest_queue.append(None)
            coro: Coroutine[Any, Any, Any] = self.handle.check_egress_async(["example.com"])
        elif kind == "exec_str_nz":
            self.env.guest_queue.append((1, False))
            coro = self.handle.exec_async("false", check=False)
        elif kind == "exec_list_nz":
            self.env.guest_queue.append((2, False))
            coro = self.handle.exec_async(["false"], check=False)
        elif kind == "exec_str_to":
            self.env.guest_queue.append((137, True))
            coro = self.handle.exec_async("sleep 9", check=False)
        else:
            self.env.guest_queue.append((137, True))
            coro = self.handle.exec_async(["sleep", "9"], check=False)

        # Spin via create_task instead of run_until_complete(coro) so a buggy fill probe
        # fails fast instead of deadlocking when fill_gate is currently held unset.
        task = self.loop.create_task(coro)
        res = self._run_non_blocking(task, probes_before, f"non_eligible_call({kind})")
        if kind == "exec_str_nz":
            assert res.exit_code == 1
        elif kind == "exec_list_nz":
            assert res.exit_code == 2
        elif kind in ("exec_str_to", "exec_list_to"):
            assert res.timed_out is True

    @precondition(
        lambda self: self.model is not None
        and not self.model.closed
        and not self.model.has_guest_reached()
        and not self.model.probe_unimplemented
        and not self.waiters
    )
    @rule(
        first_kind=st.sampled_from(("err", "nonreach", "cancel")),
        second_spec=_fill_outcome_strategy(),
    )
    def retry_fill_after_incomplete(
        self, first_kind: str, second_spec: tuple[str, Any]
    ) -> None:
        """Complete or cancel an incomplete fill probe and verify the next eligible call retries."""
        suspended = ProbeResult(
            status=EnvironmentStatus.SUSPENDED,
            crash_reason="",
            guest=GuestProbe.NOT_PROBED,
            uid=self.model.uid if self.model is not None else "",
            guest_boot_id="",
        )
        if first_kind == "err":
            self.start_fill_waiter("exec_str", ("err", "unavail"))
            self.complete_fill_probe()
        elif first_kind == "nonreach":
            self.start_fill_waiter("write", ("result", suspended))
            self.complete_fill_probe()
        else:
            self.start_fill_waiter("read", ("result", suspended))
            self.cancel_one_waiter(0)
        self.start_fill_waiter("exec_list", second_spec)
        self.complete_fill_probe()

    @precondition(lambda self: self.model is not None and not self.model.closed and not self.waiters)
    @rule(exit_zero=st.booleans(), probe_spec=_fill_outcome_strategy())
    def sync_initialize_with_script(
        self, exit_zero: bool, probe_spec: tuple[str, Any]
    ) -> None:
        assert self.handle is not None and self.env is not None and self.model is not None
        self._handle_steps += 1
        m = self.model
        self.env.guest_queue.append((0 if exit_zero else 1, False))
        probes_before = len(self.client.probe_calls)
        runs_before = self.runner.run_calls
        fill_expected = exit_zero and not m.has_guest_reached() and not m.probe_unimplemented
        outcome = _materialize_probe(probe_spec) if fill_expected else None
        if outcome is not None:
            self.client.probe_queue.append((outcome, None))
        res = self.handle.initialize("echo init")
        assert self.runner.run_calls == runs_before + 1
        assert res.exit_code == (0 if exit_zero else 1)
        if fill_expected:
            assert self.client.probe_calls[probes_before:] == [
                (m.env_id, _INTERNAL_PROBE_TIMEOUT_S)
            ]
            assert outcome is not None
            _model_apply_initial_or_fill(m, outcome)
        else:
            assert self.client.probe_calls[probes_before:] == []

    @precondition(lambda self: self.model is not None and not self.model.closed)
    @rule(
        site=st.sampled_from(("loss_unavail", "loss_proc_lost", "crash_start")),
        probe_spec=_internal_probe_outcome_strategy(),
    )
    def trigger_loss_or_crash_probe(self, site: str, probe_spec: tuple[str, Any]) -> None:
        assert self.handle is not None and self.env is not None and self.model is not None
        self._handle_steps += 1
        m = self.model
        if site == "loss_unavail":
            case = _GUEST_ERR_BY_TAG["unavailable_grpc"]
        elif site == "loss_proc_lost":
            case = _GUEST_ERR_BY_TAG["process_lost_actor"]
        else:
            case = _GUEST_ERR_BY_TAG["start_crashed_none_id"]
        orig = case.factory()
        orig_sandbox_id = getattr(orig, "sandbox_id", None)
        self.env.guest_queue.append(orig)
        probes_before = len(self.client.probe_calls)
        probe_outcome = None
        if not m.probe_unimplemented:
            probe_outcome = _materialize_probe(probe_spec)
            self.client.probe_queue.append((probe_outcome, None))
        raised: BaseException | None = None
        try:
            self.loop.run_until_complete(self.handle.exec_async("echo x"))
        except BaseException as exc:
            raised = exc
        _assert_guest_error(
            "exec", case, orig, orig_sandbox_id, raised, m, self.client, probes_before, probe_outcome
        )

    @precondition(
        lambda self: self.model is not None
        and not self.model.closed
        and not self.waiters
        and self._direct_init_count < 1
    )
    @rule(probe_spec=_internal_probe_outcome_strategy())
    def probe_initial_direct(self, probe_spec: tuple[str, Any]) -> None:
        assert self.runtime is not None and self.model is not None
        self._direct_init_count += 1
        self._handle_steps += 1
        m = self.model
        probes_before = len(self.client.probe_calls)
        if m.probe_unimplemented:
            self.loop.run_until_complete(self.runtime._probe_initial_async())
            assert self.client.probe_calls[probes_before:] == []
            return
        outcome = _materialize_probe(probe_spec)
        self.client.probe_queue.append((outcome, None))
        self.loop.run_until_complete(self.runtime._probe_initial_async())
        assert self.client.probe_calls[probes_before:] == [(m.env_id, _INTERNAL_PROBE_TIMEOUT_S)]
        _model_apply_initial_or_fill(m, outcome)

    @precondition(lambda self: self.model is not None and not self.model.closed)
    @rule(
        timeout=st.sampled_from(_VALID_TIMEOUTS),
        probe_spec=st.one_of(
            st.tuples(st.just("result"), _reachable_probe_strategy()),
            st.tuples(st.just("result"), _probe_result_strategy()),
            st.just(("unimpl", None)),
            st.just(("nf", None)),
        ),
    )
    def explicit_is_alive(
        self, timeout: float | timedelta | None, probe_spec: tuple[str, Any]
    ) -> None:
        assert self.handle is not None and self.model is not None
        self._handle_steps += 1
        m = self.model
        probes_before = len(self.client.probe_calls)
        kind, payload = probe_spec
        orig: Exception | None = None
        if kind == "unimpl":
            orig = RpcError("unimpl", grpc.StatusCode.UNIMPLEMENTED)
            self.client.probe_queue.append((orig, None))
        elif kind == "nf":
            self.client.probe_queue.append((NotFoundError("gone"), None))
        else:
            self.client.probe_queue.append((payload, None))

        alive: bool | None = None
        raised: BaseException | None = None
        try:
            alive = self.loop.run_until_complete(self.handle.is_alive_async(timeout=timeout))
        except BaseException as exc:
            raised = exc

        assert self.client.probe_calls[probes_before:] == [(m.env_id, timeout)]
        if kind == "unimpl":
            assert type(raised) is SandboxProtocolError
            assert raised.__cause__ is orig
            # Explicit is_alive_async never enables suppression or latches sandbox_lost.
            return
        if kind == "nf":
            assert raised is None and alive is False
            m.mark_lost()
            return
        assert raised is None
        res: ProbeResult = payload
        uid_mismatch, boot_mismatch = _model_record_identity(m, res)
        want_alive = not (
            uid_mismatch
            or boot_mismatch
            or res.status in (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING)
            or res.guest == GuestProbe.UNREACHABLE
        )
        assert alive is want_alive
        if not want_alive:
            m.mark_lost()

    @precondition(
        lambda self: self.model is not None
        and not self.model.closed
        and not self.waiters
        and self._handle_steps >= 4
    )
    @rule(bad_tag=st.sampled_from(_INVALID_TIMEOUT_TAGS))
    def close_runtime_and_check_probes(self, bad_tag: str) -> None:
        assert self.runtime is not None and self.model is not None
        bad_value, _ = _INVALID_TIMEOUT_BY_TAG[bad_tag]
        self.loop.run_until_complete(self.runtime.close_async())
        self.model.closed = True
        probes_before = len(self.client.probe_calls)
        assert self.loop.run_until_complete(self.runtime.is_alive_async(timeout=bad_value)) is False
        self.loop.run_until_complete(self.runtime._probe_initial_async())
        self.loop.run_until_complete(self.runtime._maybe_fill_boot_id_async())
        assert (
            self.loop.run_until_complete(
                self.runtime._probe_lost_async(SandboxUnavailableError("down"))
            )
            is None
        )
        crashed = self.loop.run_until_complete(
            self.runtime._crashed_lost_error_async(SandboxStartError("c", reason="crashed"))
        )
        assert crashed.reason == "crashed" and crashed.crash_reason == ""
        assert self.client.probe_calls[probes_before:] == []

    @invariant()
    def state_invariants(self) -> None:
        assert not self.client.probe_queue
        if self.env is not None:
            assert not self.env.guest_queue

    def teardown(self) -> None:
        try:
            if self.fill_gate is not None:
                self.fill_gate.set()
            if self.waiters:
                for w in self.waiters:
                    w.task.cancel()
                if not self.loop.is_closed():
                    self.loop.run_until_complete(
                        asyncio.gather(*(w.task for w in self.waiters), return_exceptions=True)
                    )
                self.waiters.clear()
        finally:
            if not self.loop.is_closed():
                self.loop.run_until_complete(self.fleet.close_async())
                self.loop.close()
            trace_recorder.clear_bench_context()


# ---------------------------------------------------------------------------
# Deterministic matrix test (guarantees CI reach for every op x error cell)
# ---------------------------------------------------------------------------


def test_guest_error_matrix() -> None:
    """FL-58, FL-90, FL-92, FL-93, FL-95: exhaustive op x error, priority collision, and is_alive error sweep."""
    loop = asyncio.new_event_loop()
    client, _runner, driver, fleet, phases, _ = _make_fleet(loop)
    seq = itertools.count()

    def acquire_fresh(init_probe: ProbeResult) -> tuple[SandboxHandle, _ScriptedEnv, _HandleModel]:
        client.probe_queue.append((init_probe, None))
        task = Task(id=f"m-{next(seq)}", image="img", template="tmpl")
        handle = loop.run_until_complete(fleet.acquire(task))
        assert isinstance(handle.runtime, SubstrateEnvClientRuntime)
        env: _ScriptedEnv = handle.runtime.env  # type: ignore[assignment]
        m = _HandleModel(env_id=handle.sandbox_id)
        _model_apply_initial_or_fill(m, init_probe)
        return handle, env, m

    alive_probe = ProbeResult(
        status=EnvironmentStatus.RUNNING,
        crash_reason="",
        guest=GuestProbe.REACHABLE,
        uid="u1",
        guest_boot_id="b1",
    )
    crashed_probe = ProbeResult(
        status=EnvironmentStatus.CRASHED,
        crash_reason="oom",
        guest=GuestProbe.NOT_PROBED,
        uid="u1",
        guest_boot_id="",
    )
    crashed_empty_reason_probe = ProbeResult(
        status=EnvironmentStatus.CRASHED,
        crash_reason="",
        guest=GuestProbe.NOT_PROBED,
        uid="u1",
        guest_boot_id="",
    )

    try:
        # 1. Every operation x every guest error case on a fresh handle, verified via recycle.
        ops = ("exec_str", "exec_list", "write_file", "read_file_bytes", "check_egress", "initialize")
        for op in ops:
            for case in _GUEST_ERR_CASES:
                norm_op = "exec" if op in ("exec_str", "exec_list") else op
                triggers = _err_triggers_probe(norm_op, case)
                if not triggers:
                    probe_variants: tuple[ProbeResult | None, ...] = (None,)
                elif case.is_start_error and case.start_reason == "crashed":
                    probe_variants = (alive_probe, crashed_probe, crashed_empty_reason_probe)
                else:
                    probe_variants = (alive_probe, crashed_probe)
                for probe_outcome in probe_variants:
                    handle, env, m = acquire_fresh(alive_probe)
                    orig = case.factory()
                    orig_id = getattr(orig, "sandbox_id", None)
                    env.guest_queue.append(orig)
                    probes_before = len(client.probe_calls)
                    if probe_outcome is not None:
                        client.probe_queue.append((probe_outcome, None))
                    raised: BaseException | None = None
                    try:
                        if op == "exec_str":
                            loop.run_until_complete(handle.exec_async("echo hi"))
                        elif op == "exec_list":
                            loop.run_until_complete(handle.exec_async(["echo", "hi"]))
                        elif op == "write_file":
                            loop.run_until_complete(handle.write_file_async("/tmp/actor/f", b"x"))
                        elif op == "read_file_bytes":
                            loop.run_until_complete(
                                handle.read_file_bytes_async("/tmp/actor/environment/f")
                            )
                        elif op == "check_egress":
                            loop.run_until_complete(handle.check_egress_async(["example.com"]))
                        else:
                            handle.initialize("echo init")
                    except BaseException as exc:
                        raised = exc
                    _assert_guest_error(
                        norm_op,
                        case,
                        orig,
                        orig_id,
                        raised,
                        m,
                        client,
                        probes_before,
                        probe_outcome,
                    )
                    rel_before = len(driver.release_calls)
                    phases_before = len(phases)
                    loop.run_until_complete(fleet.recycle(handle))
                    want_recycle = not m.sandbox_lost
                    assert driver.release_calls[rel_before:] == [(m.env_id, want_recycle)]
                    assert phases[phases_before:] == [
                        ("recycle" if want_recycle else "release", "ok")
                    ]

        # 2. Every adjacent FL-92 priority collision on a latched handle (uid="u1", boot_id="b1").
        collision_outcomes: tuple[tuple[ProbeResult | Exception, str, str], ...] = (
            (NotFoundError('environment "sb-1" not found'), "deleted", ""),
            (_PRIORITY_COLLISION_PROBES[0], "replaced", ""),
            (_PRIORITY_COLLISION_PROBES[1], "replaced", ""),
            (_PRIORITY_COLLISION_PROBES[2], "replaced", ""),
            (_PRIORITY_COLLISION_PROBES[3], "crashed", "oom"),
            (_PRIORITY_COLLISION_PROBES[4], "deleted", ""),
            (_PRIORITY_COLLISION_PROBES[5], "restarted", ""),
            (
                ProbeResult(
                    status=EnvironmentStatus.RUNNING,
                    crash_reason="",
                    guest=GuestProbe.UNREACHABLE,
                    uid="u1",
                    guest_boot_id="b1",
                ),
                "unreachable",
                "",
            ),
        )
        for probe_outcome, want_reason, want_crash in collision_outcomes:
            handle, env, m = acquire_fresh(alive_probe)
            orig = SandboxUnavailableError("down", status="grpc UNAVAILABLE")
            env.guest_queue.append(orig)
            client.probe_queue.append((probe_outcome, None))
            with pytest.raises(SandboxLostError) as exc_info:
                loop.run_until_complete(handle.exec_async("echo coll"))
            assert type(exc_info.value) is SandboxLostError
            assert exc_info.value.reason == want_reason
            assert exc_info.value.crash_reason == want_crash
            assert exc_info.value.__cause__ is orig
            loop.run_until_complete(fleet.recycle(handle))

        # Non-RUNNING UNREACHABLE probes are not lost in lost_sandbox_error (FL-92).
        for status in (
            EnvironmentStatus.UNSPECIFIED,
            EnvironmentStatus.RESUMING,
            EnvironmentStatus.SUSPENDING,
            EnvironmentStatus.SUSPENDED,
            EnvironmentStatus.PAUSED,
        ):
            handle, env, m = acquire_fresh(alive_probe)
            orig = SandboxUnavailableError("down", status="grpc UNAVAILABLE")
            env.guest_queue.append(orig)
            client.probe_queue.append(
                (
                    ProbeResult(
                        status=status,
                        crash_reason="",
                        guest=GuestProbe.UNREACHABLE,
                        uid="u1",
                        guest_boot_id="b1",
                    ),
                    None,
                )
            )
            with pytest.raises(SandboxUnavailableError) as exc_info:
                loop.run_until_complete(handle.exec_async("echo non-running-unreachable"))
            assert exc_info.value is orig
            rel_before = len(driver.release_calls)
            loop.run_until_complete(fleet.recycle(handle))
            assert driver.release_calls[rel_before:] == [(m.env_id, False)]

        # 3. Every is_alive_async error table entry on a fresh handle.
        for spec in _IS_ALIVE_ERR_TABLE:
            handle, env, m = acquire_fresh(alive_probe)
            orig = spec.factory()
            orig_id = getattr(orig, "sandbox_id", None)
            client.probe_queue.append((orig, None))
            probes_before = len(client.probe_calls)
            if spec.expected_type is None:
                assert loop.run_until_complete(handle.is_alive_async(timeout=5.0)) is False
                assert client.probe_calls[probes_before:] == [(m.env_id, 5.0)]
                rel_before = len(driver.release_calls)
                loop.run_until_complete(fleet.recycle(handle))
                assert driver.release_calls[rel_before:] == [(m.env_id, False)]
                continue
            with pytest.raises(spec.expected_type) as exc_info:
                loop.run_until_complete(handle.is_alive_async(timeout=5.0))
            raised = exc_info.value
            assert type(raised) is spec.expected_type
            assert client.probe_calls[probes_before:] == [(m.env_id, 5.0)]
            if spec.same_object:
                assert raised is orig
                if spec.expect_owned_id and orig_id is None:
                    assert raised.sandbox_id == m.env_id  # type: ignore[attr-defined]
                elif orig_id is not None:
                    assert raised.sandbox_id == orig_id  # type: ignore[attr-defined]
            else:
                assert raised.__cause__ is orig
                if spec.expect_owned_id:
                    assert raised.sandbox_id == m.env_id  # type: ignore[attr-defined]
            if spec.check_status:
                assert raised.status == spec.expected_status  # type: ignore[attr-defined]
            # Raising is_alive_async must not latch loss or suppress later internal probes.
            env.guest_queue.append(ProcessLostError("proc lost", status="grpc NOT_FOUND"))
            client.probe_queue.append((alive_probe, None))
            probes_mid = len(client.probe_calls)
            with pytest.raises(ProcessLostError):
                loop.run_until_complete(handle.exec_async("echo probe-check"))
            assert client.probe_calls[probes_mid:] == [(m.env_id, _INTERNAL_PROBE_TIMEOUT_S)]
            rel_before = len(driver.release_calls)
            loop.run_until_complete(fleet.recycle(handle))
            assert driver.release_calls[rel_before:] == [(m.env_id, True)]

        # 4. Mismatched or empty uid must not poison guest_boot_id on a latched handle.
        suspended_u1 = ProbeResult(
            status=EnvironmentStatus.SUSPENDED,
            crash_reason="",
            guest=GuestProbe.NOT_PROBED,
            uid="u1",
            guest_boot_id="",
        )
        for bad_uid, expect_first_alive in (("u2", False), ("", True)):
            handle, _env, _m = acquire_fresh(suspended_u1)
            client.probe_queue.append(
                (
                    ProbeResult(
                        status=EnvironmentStatus.RUNNING,
                        crash_reason="",
                        guest=GuestProbe.REACHABLE,
                        uid=bad_uid,
                        guest_boot_id="b2",
                    ),
                    None,
                )
            )
            assert loop.run_until_complete(handle.is_alive_async()) is expect_first_alive
            client.probe_queue.append((alive_probe, None))
            assert loop.run_until_complete(handle.is_alive_async()) is True
            loop.run_until_complete(fleet.recycle(handle))

        # 5. Real grpc.aio.AioRpcError through follow_output._unresumable (zero sleeps).
        def _aio_err(code: grpc.StatusCode, details: str) -> grpc.aio.AioRpcError:
            return grpc.aio.AioRpcError(
                code, grpc.aio.Metadata(), grpc.aio.Metadata(), details=details
            )

        # Process NOT_FOUND -> ProcessLostError -> probes; alive keeps ProcessLostError and recycles.
        handle, env, m = acquire_fresh(alive_probe)
        env.guest_queue.append(("stream_err", _aio_err(grpc.StatusCode.NOT_FOUND, "proc gone")))
        client.probe_queue.append((alive_probe, None))
        probes_before = len(client.probe_calls)
        with pytest.raises(ProcessLostError):
            loop.run_until_complete(handle.exec_async(["echo", "stream"]))
        assert client.probe_calls[probes_before:] == [(m.env_id, _INTERNAL_PROBE_TIMEOUT_S)]
        rel_before = len(driver.release_calls)
        loop.run_until_complete(fleet.recycle(handle))
        assert driver.release_calls[rel_before:] == [(m.env_id, True)]

        # Process NOT_FOUND -> ProcessLostError -> crashed probe -> SandboxLostError and deletes.
        handle, env, m = acquire_fresh(alive_probe)
        env.guest_queue.append(("stream_err", _aio_err(grpc.StatusCode.NOT_FOUND, "proc gone")))
        client.probe_queue.append((crashed_probe, None))
        with pytest.raises(SandboxLostError) as exc_info:
            loop.run_until_complete(handle.exec_async(["echo", "stream"]))
        assert type(exc_info.value) is SandboxLostError
        assert exc_info.value.reason == "crashed"
        assert exc_info.value.crash_reason == "oom"
        assert type(exc_info.value.__cause__) is ProcessLostError
        rel_before = len(driver.release_calls)
        loop.run_until_complete(fleet.recycle(handle))
        assert driver.release_calls[rel_before:] == [(m.env_id, False)]

        # Environment NOT_FOUND -> NotFoundError -> SandboxUnavailableError -> probes and deletes.
        handle, env, m = acquire_fresh(alive_probe)
        env.guest_queue.append(
            ("stream_err", _aio_err(grpc.StatusCode.NOT_FOUND, 'environment "sb-1" not found'))
        )
        client.probe_queue.append((alive_probe, None))
        probes_before = len(client.probe_calls)
        with pytest.raises(SandboxUnavailableError) as exc_info:
            loop.run_until_complete(handle.exec_async(["echo", "stream"]))
        assert type(exc_info.value) is SandboxUnavailableError
        assert client.probe_calls[probes_before:] == [(m.env_id, _INTERNAL_PROBE_TIMEOUT_S)]
        rel_before = len(driver.release_calls)
        loop.run_until_complete(fleet.recycle(handle))
        assert driver.release_calls[rel_before:] == [(m.env_id, False)]

        # PERMISSION_DENIED -> PermissionDeniedError -> SandboxProtocolError, 0 probes, recycles.
        handle, env, m = acquire_fresh(alive_probe)
        env.guest_queue.append(
            ("stream_err", _aio_err(grpc.StatusCode.PERMISSION_DENIED, "denied"))
        )
        probes_before = len(client.probe_calls)
        with pytest.raises(SandboxProtocolError) as exc_info:
            loop.run_until_complete(handle.exec_async(["echo", "stream"]))
        assert type(exc_info.value) is SandboxProtocolError
        assert client.probe_calls[probes_before:] == []
        rel_before = len(driver.release_calls)
        loop.run_until_complete(fleet.recycle(handle))
        assert driver.release_calls[rel_before:] == [(m.env_id, True)]

        assert loop.run_until_complete(fleet.release_all()) == 0
        loop.run_until_complete(fleet.teardown())
        assert not client.live
    finally:
        if not loop.is_closed():
            loop.run_until_complete(fleet.close_async())
            loop.close()
        trace_recorder.clear_bench_context()


def _verify_fill_probe_guards() -> None:
    """Deterministic guard checks so CI's fixed seed always covers races, retries, and all 4 UNIMPLEMENTED sites."""
    suspended_u1 = ProbeResult(
        status=EnvironmentStatus.SUSPENDED,
        crash_reason="",
        guest=GuestProbe.NOT_PROBED,
        uid="u1",
        guest_boot_id="",
    )
    reachable_u1_b1 = ProbeResult(
        status=EnvironmentStatus.RUNNING,
        crash_reason="",
        guest=GuestProbe.REACHABLE,
        uid="u1",
        guest_boot_id="b1",
    )
    reachable_older_guest = ProbeResult(
        status=EnvironmentStatus.RUNNING,
        crash_reason="",
        guest=GuestProbe.REACHABLE,
        uid="u1",
        guest_boot_id="",
    )

    # 1. Older waiter's finally must not pop a replacement fill probe (2 consecutive steps).
    m = _FillProbeAndSuppressionMachine()
    try:
        m.init_state(seed_uid=False, init_probe=("result", suspended_u1))
        m.start_fill_waiter("exec_str", ("result", suspended_u1))
        m.start_fill_waiter("write", ("result", suspended_u1))
        m.complete_fill_probe_with_replacement(("result", suspended_u1))
        m.complete_fill_probe_with_replacement(("result", reachable_u1_b1))
        m.complete_fill_probe()
        assert m.runtime is not None and m.loop not in m.runtime._fill_probes
    finally:
        m.teardown()

    # 1b. Same-tick sole-waiter cancel and re-entry must pop the cancelled entry before w2 enters.
    m = _FillProbeAndSuppressionMachine()
    try:
        m.init_state(seed_uid=False, init_probe=("result", suspended_u1))
        m.start_fill_waiter("exec_str", ("result", suspended_u1))
        # Non-eligible calls while a fill probe is in flight must complete without waiting or probing.
        m.non_eligible_call("exec_str_nz")
        m.non_eligible_call("exec_list_to")
        m.non_eligible_call("egress_ok")
        m.cancel_sole_waiter_and_reenter("write", ("result", reachable_u1_b1))
        m.complete_fill_probe()
        assert m.runtime is not None and m.loop not in m.runtime._fill_probes
    finally:
        m.teardown()

    # 1c. Mid-tick re-entry after state.task finishes but before the waiter's finally pops
    # _fill_probes[loop] must start a fresh fill probe instead of re-awaiting the done task.
    m = _FillProbeAndSuppressionMachine()
    try:
        m.init_state(seed_uid=False, init_probe=("result", suspended_u1))
        m.start_fill_waiter("exec_str", ("result", suspended_u1))
        assert m.handle is not None and m.runtime is not None and m.env is not None
        assert m.fill_gate is not None and m.model is not None
        w1 = m.waiters.pop()
        gate1 = m.fill_gate
        m.fill_gate = None
        m.fill_probe_call = None
        m.fill_outcome = None

        async def _mid_tick_reenter() -> tuple[ExecResult, Any, int]:
            assert m.handle is not None and m.runtime is not None and m.env is not None
            gate1.set()
            # One turn runs state1.task to completion; w1's shield continuation is queued behind us.
            await asyncio.sleep(0)
            state1 = m.runtime._fill_probes.get(m.loop)
            assert state1 is not None and state1.task.done() and not w1.task.done()
            probes_before = len(m.client.probe_calls)
            m.env.guest_queue.append((0, False))
            m.client.probe_queue.append((reachable_u1_b1, None))
            res2 = await m.handle.exec_async("echo mid-tick")
            res1 = await w1.task
            return res2, res1, probes_before

        res2, res1, probes_before = m.loop.run_until_complete(_mid_tick_reenter())
        assert res2.exit_code == 0 and res2.timed_out is False
        m._check_waiter_result(w1.op, res1)
        assert m.client.probe_calls[probes_before:] == [(m.model.env_id, _INTERNAL_PROBE_TIMEOUT_S)]
        assert m.env._guest_reached is True and m.env._guest_boot_id == "b1"
        assert m.loop not in m.runtime._fill_probes
        assert not m.client.probe_queue
    finally:
        m.teardown()

    # 1d. Short-circuit while a fill probe is already in flight: once guest_reached or
    # probe_unimplemented flips, a new eligible call must return without waiting or probing.
    for flip_kind in ("guest_reached", "probe_unimplemented"):
        m = _FillProbeAndSuppressionMachine()
        try:
            m.init_state(seed_uid=False, init_probe=("result", suspended_u1))
            m.start_fill_waiter("exec_str", ("result", suspended_u1))
            if flip_kind == "guest_reached":
                m.explicit_is_alive(5.0, ("result", reachable_u1_b1))
            else:
                m.trigger_loss_or_crash_probe("loss_unavail", ("err", "unimpl"))
            m.start_fill_waiter("write", ("result", reachable_u1_b1))
            m.complete_fill_probe()
            assert m.runtime is not None and m.loop not in m.runtime._fill_probes
        finally:
            m.teardown()

    # 1e. Cancelling one of two waiters on a coalesced fill probe must keep the probe running
    # for the remaining waiter.
    m = _FillProbeAndSuppressionMachine()
    try:
        m.init_state(seed_uid=False, init_probe=("result", suspended_u1))
        m.start_fill_waiter("exec_str", ("result", reachable_u1_b1))
        m.start_fill_waiter("write", ("result", suspended_u1))
        m.cancel_one_waiter(0)
        m.complete_fill_probe()
        assert m.runtime is not None and m.loop not in m.runtime._fill_probes
    finally:
        m.teardown()

    # 2. Queued fill probe must re-check _closed, _probe_unimplemented, and _has_guest_reached on entry.
    for kind in ("close", "unimpl", "is_alive_reachable"):
        m = _FillProbeAndSuppressionMachine()
        try:
            m.init_state(seed_uid=False, init_probe=("result", suspended_u1))
            m.preempt_queued_fill_probe(kind)
        finally:
            m.teardown()

    # 3. Retries after error, non-reachable, and full waiter cancel, stopping on older-guest REACHABLE.
    m = _FillProbeAndSuppressionMachine()
    try:
        m.init_state(seed_uid=False, init_probe=("result", suspended_u1))
        m.start_fill_waiter("exec_str", ("err", "unavail"))
        m.complete_fill_probe()
        m.start_fill_waiter("write", ("result", suspended_u1))
        m.complete_fill_probe()
        m.start_fill_waiter("read", ("result", reachable_u1_b1))
        m.cancel_one_waiter(0)
        m.start_fill_waiter("exec_list", ("result", reachable_older_guest))
        m.complete_fill_probe()
        # Older-guest REACHABLE with empty boot ID stops further fill probes.
        m.start_fill_waiter("exec_str", ("result", reachable_u1_b1))
    finally:
        m.teardown()

    # 4. UNIMPLEMENTED at each of the four internal probe sites suppresses later internal probes
    # while explicit is_alive_async still probes.
    for site in ("acquire", "fill", "loss", "crash"):
        m = _FillProbeAndSuppressionMachine()
        try:
            if site == "acquire":
                m.init_state(seed_uid=False, init_probe=("err", "unimpl"))
            else:
                m.init_state(seed_uid=False, init_probe=("result", suspended_u1))
                if site == "fill":
                    m.start_fill_waiter("exec_str", ("err", "unimpl"))
                    m.complete_fill_probe()
                elif site == "loss":
                    m.trigger_loss_or_crash_probe("loss_unavail", ("err", "unimpl"))
                else:
                    m.trigger_loss_or_crash_probe("crash_start", ("err", "unimpl"))
            m.probe_initial_direct(("result", reachable_u1_b1))
            m.start_fill_waiter("exec_str", ("result", reachable_u1_b1))
            m.trigger_loss_or_crash_probe("loss_proc_lost", ("result", reachable_u1_b1))
            m.explicit_is_alive(5.0, ("result", reachable_u1_b1))
        finally:
            m.teardown()


def test_handle_liveness_and_recycle_prop() -> None:
    """FL-58, FL-89, FL-90, FL-91, FL-92, FL-93, FL-95, FL-97, FL-99: stateful handle liveness and sticky recycle."""
    run_state_machine_as_test(
        _HandleLivenessMachine,
        settings=settings(
            max_examples=250, stateful_step_count=18, deadline=None, report_multiple_bugs=False
        ),
    )


def test_fill_probe_and_suppression_prop() -> None:
    """FL-90, FL-91, FL-92, FL-93, FL-97, FL-98, FL-99: internal probe deadlines, suppression, and fill-probe lifecycle."""
    _verify_fill_probe_guards()
    run_state_machine_as_test(
        _FillProbeAndSuppressionMachine,
        settings=settings(
            max_examples=250, stateful_step_count=18, deadline=None, report_multiple_bugs=False
        ),
    )
