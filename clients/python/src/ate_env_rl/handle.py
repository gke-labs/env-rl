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
import concurrent.futures
import logging
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, NoReturn

from .backend.base import BackendDriver
from .backend.substrate import SubstrateBackendDriver, _ReleaseClaim
from .config import FleetConfig, ValidationError
from .errors import (
    CommandExecutionError,
    CommandTimeoutError,
    _is_sandbox_loss_error,
)
from .faults import FAULT_PHASE_DURING_EPISODE
from .loop_runner import LoopRunner
from .runtime.base import RuntimeGuestHook
from .telemetry import metrics
from .telemetry.trace_recorder import (
    annotate_span,
    bench_mode,
    handle_exec_span,
    in_handle_span,
    normalize_command_list,
)
from .telemetry.tracing import (
    CLIENT_SPAN_PREFIX,
    executable_attr,
    mark_error,
    set_attributes,
    set_fault_attributes,
    start_span,
)
from .types import (
    DataPlaneEndpoint,
    EgressHostCheck,
    EgressPolicy,
    EgressPolicyUpdate,
    ExecResult,
    RawSandboxInstance,
    SnapshotInfo,
    Task,
)

logger = logging.getLogger(__name__)


def _record_handle_fault(
    span: Any,
    operation: str,
    exc: BaseException,
    phase: str,
    *,
    outer_op: bool,
) -> None:
    """Attach span fault attributes and record client fault without replacing caller errors."""
    try:
        if not metrics.client_fault_suppressed(exc):
            set_fault_attributes(span, exc, phase)
            if outer_op:
                metrics.record_client_fault(operation, exc, phase)
    except Exception:
        logger.debug("Failed to record fault telemetry for %s", operation, exc_info=True)


@dataclass
class _ReadyProbeState:
    task: asyncio.Task[ExecResult]
    deadline: float
    waiters: int = 0


@dataclass
class SandboxHandle:
    """Unified handle to a claimed sandbox bound to a specific task.

    Provides high-level command execution, file operations,
    and release/recycling through the fleet.

    ``data_plane`` holds this sandbox's own connection coordinates (address
    plus routing headers) for harnesses that talk to the sandbox
    directly; it is None for the mock backend.

    ``tracer`` (set by the fleet when tracing is on) wraps exec and file
    operations in ``ate_env_client.exec`` / ``.write_file`` / ``.read_file``
    spans. Each carries ``ate.actor.name`` and ``ate_env.run_id``, so one
    run's step-level spans are selectable without walking parents. The first
    exec on a handle also carries ``ate_env.first_command=true`` and ends the
    time-to-first-command window that starts with ``ate_env_client.acquire``:
    in ``ENV_BENCH_MODE=off`` (default) it holds the wake and readiness wait;
    in ``measure`` and ``trace`` modes on a fleet handle, a ``true`` readiness
    probe runs first so the wake wait lands in ``ttfi`` and
    ``ready_to_first_command`` (adding one ``true`` round trip to ``ttfi``
    even on an already-awake sandbox).
    """

    sandbox_id: str
    endpoint: str
    task: Task
    run_id: str
    backend: BackendDriver = field(repr=False)
    runtime: RuntimeGuestHook = field(repr=False)
    data_plane: DataPlaneEndpoint | None = None
    default_timeout_s: float = 120.0
    tracer: Any = field(default=None, repr=False, compare=False)
    claim_source: str = field(default="direct", repr=False, compare=False)
    _acquired_at: float = field(default_factory=time.monotonic, init=False, repr=False, compare=False)
    # When the caller asked the fleet for a sandbox (before any slot wait).
    # None for a handle built outside a fleet: no ttfi sample then, rather
    # than one that merely repeats ready_to_first_command.
    _acquire_started_at: float | None = field(default=None, repr=False, compare=False)
    _first_command_started: bool = field(default=False, init=False, repr=False, compare=False)
    _first_command_span_emitted: bool = field(default=False, init=False, repr=False, compare=False)
    _first_command_lock: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False, compare=False
    )
    _ready_probe_done: bool = field(default=False, init=False, repr=False, compare=False)
    _ready_probe_state: _ReadyProbeState | None = field(
        default=None, init=False, repr=False, compare=False
    )
    _on_release: Any = field(default=None, repr=False, compare=False)
    # False for cold snapshot-seeded and forked handles so recycle deletes them
    # instead of placing them in a warm pool (FL-81, FL-82).
    _recyclable: bool = field(default=True, repr=False, compare=False)
    # Fleet hooks for validating/merging snapshot labels and tracking run-owned
    # snapshots (FL-80). None on standalone handles.
    _prepare_snapshot_labels: Any = field(default=None, repr=False, compare=False)
    _on_snapshot: Any = field(default=None, repr=False, compare=False)
    # Effective worker selector recorded when max_running_per_pool is enabled,
    # used to pick the inherited placement pool on fork (FL-82).
    _worker_selector: dict[str, str] | None = field(default=None, repr=False, compare=False)
    # Optional LoopRunner set by AsyncSandboxFleet on an ephemeral setup handle
    # so sync backend calls from a worker thread run on the caller's loop (FL-87).
    _sync_loop_runner: LoopRunner | None = field(
        default=None, init=False, repr=False, compare=False
    )
    # _released: a release or recycle succeeded. _releasing: one is running.
    _released: bool = field(default=False, init=False, repr=False, compare=False)
    _releasing: bool = field(default=False, init=False, repr=False, compare=False)
    _release_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False, compare=False)
    # Set before a set_egress_policy call: the sandbox no longer matches the
    # pool of its policy, so a recycle deletes it (FL-28).
    _egress_policy_changed: bool = field(default=False, init=False, repr=False, compare=False)
    # Set when a guest call raises a sandbox-loss error (FL-58) or is_alive
    # returns False (FL-95): a recycle deletes the sandbox instead of pooling it.
    _sandbox_lost: bool = field(default=False, init=False, repr=False, compare=False)

    # Substrings that mark a command as grading when the caller passes no
    # ``phase``. Empty: only ``exec(..., phase="grade")`` counts, since a
    # string match also counts an agent's own test run as grading.
    DEFAULT_GRADE_COMMAND_MARKERS: tuple[str, ...] = ()

    _fleet_config: FleetConfig | None = field(default=None, repr=False, compare=False)
    _recycle_count: int = field(default=0, repr=False, compare=False)
    _claimed_instance: RawSandboxInstance | None = field(default=None, repr=False, compare=False)
    _reset_failed: bool = field(default=False, init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if self._claimed_instance is None and issubclass(type(self.backend), SubstrateBackendDriver):
            self._claimed_instance = self.backend._handle_instance(self.sandbox_id, self.runtime)
            if self._claimed_instance is not None:
                self._recycle_count = self._claimed_instance.recycle_count

    @classmethod
    def _is_grade_command(cls, command: str | list[str]) -> bool:
        parts = [command] if isinstance(command, str) else [str(c) for c in command]
        return any(m in p for p in parts for m in cls.DEFAULT_GRADE_COMMAND_MARKERS)

    def _exec_phase(self, command: str | list[str], phase: str | None) -> str | None:
        if phase is not None:
            return phase or None
        return "grade" if self._is_grade_command(command) else None

    def _note_guest_error(self, exc: BaseException, *, not_found_means_lost: bool = False) -> None:
        """Mark this handle lost when a guest call raises a sandbox-loss error (FL-58)."""
        if _is_sandbox_loss_error(exc, not_found_means_lost=not_found_means_lost):
            self._sandbox_lost = True

    @property
    def _can_recycle(self) -> bool:
        if not self._recyclable or self._egress_policy_changed or self._sandbox_lost or self._reset_failed:
            return False
        limit = self._fleet_config.max_reuses if self._fleet_config else None
        return limit is None or self._recycle_count + 1 < limit

    def _span_ids(self) -> dict[str, Any]:
        return {
            "ate.actor.name": self.sandbox_id,
            # The runtime's atespace, when it has one (the Substrate runtime);
            # the Go client records it on its exec and file spans too.
            "ate.atespace": getattr(self.runtime, "atespace", None) or None,
            "ate_env.run_id": self.run_id or None,
        }

    def _needs_ready_probe(self) -> bool:
        return (
            not self._first_command_started
            and not self._ready_probe_done
            and self._acquire_started_at is not None
            and bench_mode() in ("measure", "trace")
        )

    def _claim_first_command_span(self) -> bool:
        """Claim ``ate_env.first_command=true`` once per handle (AC-3 single-span rule)."""
        with self._first_command_lock:
            if self._first_command_span_emitted:
                return False
            self._first_command_span_emitted = True
            return True

    def _record_probe_exception(
        self,
        command: str | list[str],
        exec_phase: str | None,
        fault_phase: str,
        exc: BaseException,
        started: float,
        start_time_ns: int,
    ) -> NoReturn:
        """Record a raised readiness-probe error through the same telemetry path as a failed exec."""
        self._note_guest_error(exc)
        elapsed = max(0.0, time.monotonic() - started)
        status = metrics.status_of(exc)
        first = self._claim_first_command_span()
        try:
            with (
                self._exec_span(command, first=first, start_time=start_time_ns) as span,
                metrics.track_fault_operation("exec") as outer_exec,
            ):
                annotate_span(
                    span,
                    op="exec",
                    env=self.sandbox_id,
                    command=normalize_command_list(command, is_shell=True),
                    instance=self.task.id if self.task else None,
                    image=self.task.image if self.task else None,
                    run_id=self.run_id,
                    phase=exec_phase,
                )
                _record_handle_fault(span, "exec", exc, fault_phase, outer_op=outer_exec)
                metrics.observe("exec", elapsed, status=status)
                raise exc
        finally:
            self._record_exec_phases(exec_phase, started, status)

    @staticmethod
    def _coerce_probe_timeout_result(
        probe_res: ExecResult | None, elapsed: float
    ) -> ExecResult:
        if probe_res is not None and probe_res.timed_out:
            return probe_res
        return ExecResult(
            exit_code=None, stdout="", stderr="", duration_s=elapsed, timed_out=True
        )

    def _handle_probe_timeout(
        self,
        command: str | list[str],
        exec_phase: str | None,
        fault_phase: str,
        timeout_s: float,
        check: bool,
        started: float,
        start_time_ns: int,
        probe_res: ExecResult | None = None,
    ) -> ExecResult:
        """Record a timed-out readiness probe; raise after span exit when check=True."""
        elapsed = max(0.0, time.monotonic() - started)
        res = self._coerce_probe_timeout_result(probe_res, elapsed)
        first = self._claim_first_command_span()
        phase_status = self._exec_status(res, check)
        metric_status = "error" if check else "ok"
        err = self._probe_timeout_error(command, timeout_s, res) if check else None
        try:
            with (
                self._exec_span(command, first=first, start_time=start_time_ns) as span,
                metrics.track_fault_operation("exec") as outer_exec,
            ):
                annotate_span(
                    span,
                    op="exec",
                    env=self.sandbox_id,
                    command=normalize_command_list(command, is_shell=True),
                    instance=self.task.id if self.task else None,
                    image=self.task.image if self.task else None,
                    run_id=self.run_id,
                    phase=exec_phase,
                )
                self._exec_result_attrs(span, res, check=check)
                if err is not None:
                    _record_handle_fault(span, "exec", err, fault_phase, outer_op=outer_exec)
                metrics.observe("exec", elapsed, status=metric_status)
        finally:
            self._record_exec_phases(exec_phase, started, phase_status)
        if err is not None:
            raise err
        return res

    @staticmethod
    def _probe_timeout_error(
        command: str | list[str], to_s: float, res: ExecResult
    ) -> CommandTimeoutError:
        return CommandTimeoutError(
            f"Command '{command}' timed out after {to_s:g}s (during readiness probe):\n"
            f"STDOUT: {res.stdout}\nSTDERR: {res.stderr}",
            result=res,
        )

    def _ensure_ready_for_ttfi(
        self,
        command: str | list[str],
        exec_phase: str | None,
        fault_phase: str,
        timeout_s: float,
        *,
        check: bool = True,
    ) -> tuple[float, ExecResult | None]:
        """Issue a trivial readiness probe before the first command in bench modes (#18).

        When ``ENV_BENCH_MODE`` is ``measure`` or ``trace`` and this handle came from
        a fleet (``_acquire_started_at`` is set), running ``true`` before recording
        ``ttfi`` establishes guest readiness so the server-side boot/wake wait lands
        in ``ate_env_client_ttfi_seconds`` and ``ready_to_first_command`` instead of
        inflating the first real command's ``exec`` latency.

        Returns ``(remaining_timeout_s, None)`` when ready, or ``(0.0, timeout_res)``
        when ``check=False`` and the probe timed out. Probe failures and ``check=True``
        timeouts are recorded through the standard ``exec`` error telemetry path and
        leave ``ttfi`` unrecorded.
        """
        if not self._needs_ready_probe():
            return timeout_s, None
        probe_t0 = time.monotonic()
        probe_start_ns = time.time_ns()
        token = in_handle_span.set(True)
        try:
            probe_res = self.runtime.exec("true", timeout_s=timeout_s)
        except BaseException as exc:
            self._record_probe_exception(
                command, exec_phase, fault_phase, exc, probe_t0, probe_start_ns
            )
        finally:
            in_handle_span.reset(token)

        elapsed = max(0.0, time.monotonic() - probe_t0)
        remaining = timeout_s - elapsed
        if probe_res.timed_out or remaining <= 0:
            return 0.0, self._handle_probe_timeout(
                command,
                exec_phase,
                fault_phase,
                timeout_s,
                check,
                probe_t0,
                probe_start_ns,
                probe_res=probe_res,
            )
        self._ready_probe_done = True
        return remaining, None

    async def _run_ready_probe_async(self, timeout_s: float) -> ExecResult:
        token = in_handle_span.set(True)
        try:
            return await self.runtime.exec_async("true", timeout_s=timeout_s)
        finally:
            in_handle_span.reset(token)

    async def _ensure_ready_for_ttfi_async(
        self,
        command: str | list[str],
        exec_phase: str | None,
        fault_phase: str,
        timeout_s: float,
        *,
        check: bool = True,
    ) -> tuple[float, ExecResult | None]:
        """Async counterpart to ``_ensure_ready_for_ttfi`` (#18).

        Concurrent first ``exec_async`` calls on the same handle share a single
        in-flight ``true`` probe task so guest load is not multiplied. The shared
        probe runs with at least ``default_timeout_s`` while each caller enforces
        its own ``timeout_s`` budget via ``asyncio.wait_for``.
        """
        if not self._needs_ready_probe():
            return timeout_s, None
        probe_t0 = time.monotonic()
        probe_start_ns = time.time_ns()
        caller_deadline = probe_t0 + timeout_s

        while True:
            elapsed = max(0.0, time.monotonic() - probe_t0)
            remaining = timeout_s - elapsed
            if remaining <= 0:
                return 0.0, self._handle_probe_timeout(
                    command,
                    exec_phase,
                    fault_phase,
                    timeout_s,
                    check,
                    probe_t0,
                    probe_start_ns,
                )

            state = self._ready_probe_state
            started_by_self = False
            if state is None or state.task.done():
                probe_timeout_s = max(remaining, self.default_timeout_s)
                task = asyncio.create_task(self._run_ready_probe_async(probe_timeout_s))
                task.add_done_callback(lambda t: t.exception() if not t.cancelled() else None)
                state = _ReadyProbeState(
                    task=task, deadline=time.monotonic() + probe_timeout_s
                )
                self._ready_probe_state = state
                started_by_self = True

            state.waiters += 1
            try:
                try:
                    probe_res = await asyncio.wait_for(
                        asyncio.shield(state.task), timeout=remaining
                    )
                except (TimeoutError, asyncio.TimeoutError):
                    return 0.0, self._handle_probe_timeout(
                        command,
                        exec_phase,
                        fault_phase,
                        timeout_s,
                        check,
                        probe_t0,
                        probe_start_ns,
                    )
                except BaseException as exc:
                    if self._ready_probe_state is state and state.task.done():
                        self._ready_probe_state = None
                    self._record_probe_exception(
                        command, exec_phase, fault_phase, exc, probe_t0, probe_start_ns
                    )
            finally:
                state.waiters -= 1
                if state.waiters == 0:
                    if not state.task.done():
                        state.task.cancel()
                    if self._ready_probe_state is state:
                        self._ready_probe_state = None

            elapsed = max(0.0, time.monotonic() - probe_t0)
            remaining = timeout_s - elapsed
            if probe_res.timed_out:
                if self._ready_probe_state is state:
                    self._ready_probe_state = None
                if not started_by_self and remaining > 0 and state.deadline < caller_deadline:
                    continue
                return 0.0, self._handle_probe_timeout(
                    command,
                    exec_phase,
                    fault_phase,
                    timeout_s,
                    check,
                    probe_t0,
                    probe_start_ns,
                    probe_res=probe_res,
                )
            if remaining <= 0:
                return 0.0, self._handle_probe_timeout(
                    command,
                    exec_phase,
                    fault_phase,
                    timeout_s,
                    check,
                    probe_t0,
                    probe_start_ns,
                )
            self._ready_probe_done = True
            return remaining, None

    def _note_first_command(self) -> bool:
        """Mark the first command and record its wait metrics.

        ``ttfi`` (time to first instruction) runs from the ask for a sandbox
        to the moment the first command is issued. When ``ENV_BENCH_MODE`` is
        ``measure`` or ``trace``, ``_ensure_ready_for_ttfi`` runs a trivial
        ``true`` probe beforehand so the boot/wake wait is included in ``ttfi``.
        In normal (``off``) mode no extra probe runs and the server's
        ``ate_env_api_create_to_ready_seconds`` sizes that wait.
        """
        with self._first_command_lock:
            record_metrics = not self._first_command_started
            if record_metrics:
                self._first_command_started = True
            first_span = not self._first_command_span_emitted
            if first_span:
                self._first_command_span_emitted = True
        if record_metrics:
            now = time.monotonic()
            metrics.observe_subphase(
                "ready_to_first_command",
                max(0.0, now - self._acquired_at),
                status="ok",
                source=self.claim_source,
            )
            if self._acquire_started_at is not None:
                metrics.observe_subphase(
                    "ttfi",
                    max(0.0, now - self._acquire_started_at),
                    status="ok",
                    source=self.claim_source,
                )
        return first_span

    @staticmethod
    def _exec_status(res: ExecResult, check: bool) -> str:
        # A timeout is an error whatever ``check`` says; a non-zero exit is
        # one only when the caller asked for it to be.
        if res.timed_out or (check and res.exit_code != 0):
            return "error"
        return "ok"

    def _record_exec_phases(self, phase: str | None, started: float, status: str) -> None:
        if phase == "grade":
            metrics.observe_subphase(
                "grade", max(0.0, time.monotonic() - started), status=status, source=self.claim_source
            )

    def _error_for_result(
        self, command: str | list[str], res: ExecResult, to_s: float, check: bool
    ) -> CommandExecutionError | None:
        if check and res.timed_out:
            return CommandTimeoutError(
                f"Command '{command}' timed out after {to_s:g}s:\n"
                f"STDOUT: {res.stdout}\nSTDERR: {res.stderr}",
                result=res,
            )
        if check and res.exit_code != 0:
            return CommandExecutionError(
                f"Command '{command}' failed with exit code {res.exit_code}:\n"
                f"STDOUT: {res.stdout}\nSTDERR: {res.stderr}",
                result=res,
            )
        return None

    def _exec_span(
        self, command: str | list[str], *, first: bool, start_time: int | None = None
    ) -> Any:
        if not self.tracer:
            return nullcontext()
        return start_span(
            self.tracer,
            f"{CLIENT_SPAN_PREFIX}.exec",
            {
                **self._span_ids(),
                "ate_env.command.executable": executable_attr(command),
                "ate_env.first_command": True if first else None,
            },
            start_time=start_time,
        )

    def _file_span(self, op: str, path: str, content: bytes | str | None = None) -> Any:
        if not self.tracer:
            return nullcontext()
        return start_span(
            self.tracer,
            f"{CLIENT_SPAN_PREFIX}.{op}",
            {
                **self._span_ids(),
                "ate_env.file.path": path,
                "ate_env.file.size": None if content is None else _size(content),
            },
        )

    @staticmethod
    def _exec_result_attrs(span: Any, res: ExecResult, check: bool) -> None:
        set_attributes(
            span, {"ate_env.exit_code": res.exit_code, "ate_env.timed_out": res.timed_out}
        )
        annotate_span(span, exit=res.exit_code)
        # check=True raises after the span closes; mark it failed here so the
        # trace agrees with the caller. Only the exit state is recorded.
        if check and res.timed_out:
            mark_error(span, "command timed out")
            annotate_span(span, ok=False, err="command timed out")
        elif check and res.exit_code != 0:
            mark_error(span, f"command exited with code {res.exit_code}")
            annotate_span(span, ok=False, err=f"command exited with code {res.exit_code}")

    def exec(
        self,
        command: str | list[str],
        cwd: str = "",
        env: dict[str, str] | None = None,
        timeout_s: float | None = None,
        check: bool = True,
        phase: str | None = None,
        *,
        wait_for_output_eof: bool = False,
    ) -> ExecResult:
        """Execute command inside the sandbox.

        If check=True, raises CommandExecutionError on non-zero exit code
        (CommandTimeoutError if the command hit its deadline).
        Infrastructure failures always raise InfrastructureError, regardless
        of ``check``.
        ``phase`` names what the command is for in the benchmark metrics:
        ``"grade"`` records it in ``ate_env_client_grade_seconds`` as well as
        in the exec family. Unset, a command counts as grading only if it
        contains one of ``DEFAULT_GRADE_COMMAND_MARKERS`` (none by default);
        ``""`` opts out.
        ``wait_for_output_eof=True`` asks the guest to wait until stdout and
        stderr reach EOF before reporting exit (bounded by ``timeout_s`` and
        floored at the guest's output exit grace). Through ``SandboxHandle``,
        ``timeout_s=None`` uses ``default_timeout_s`` (120.0 s by default), and
        ``SubstrateEnvClientRuntime.exec_async`` stops every call at
        ``timeout_s + 5.0`` s (``RS-26``), so ``timeout_s=0`` does not wait
        unboundedly here; use ``Env.start_process`` or ``Env.shell`` when you
        need the guest default timeout or an unbounded wait. While waiting,
        the process keeps its concurrency slot and a background child holding
        stdout or stderr open delays return until it closes them or
        ``timeout_s`` expires; on timeout detach, ``timed_out`` stays ``False``
        and surviving children stay alive. Older servers and guest snapshots
        reject ``True`` with ``SandboxProtocolError`` (non-retryable
        ``INVALID_ARGUMENT``), and older custom ``RuntimeGuestHook`` subclasses
        that omit the parameter raise ``TypeError`` when ``True`` (while
        staying compatible when ``False``).
        Returns ExecResult.
        """
        to_s = self.default_timeout_s if timeout_s is None else timeout_s
        exec_phase = self._exec_phase(command, phase)
        fault_phase = metrics.current_fault_phase(FAULT_PHASE_DURING_EPISODE)
        to_s, probe_timeout_res = self._ensure_ready_for_ttfi(
            command, exec_phase, fault_phase, to_s, check=check
        )
        if probe_timeout_res is not None:
            return probe_timeout_res
        first = self._note_first_command()
        token = in_handle_span.set(True)
        cmd_t0 = time.monotonic()
        status = "ok"
        result_err: CommandExecutionError | None = None
        try:
            with (
                self._exec_span(command, first=first) as span,
                metrics.timed("exec"),
                metrics.track_fault_operation("exec") as outer_exec,
            ):
                try:
                    annotate_span(
                        span,
                        op="exec",
                        env=self.sandbox_id,
                        command=normalize_command_list(command, is_shell=True),
                        instance=self.task.id if self.task else None,
                        image=self.task.image if self.task else None,
                        run_id=self.run_id,
                        phase=exec_phase,
                    )
                    # The runtime's output follow records its resumes on this span.
                    span_token = handle_exec_span.set(span)
                    try:
                        if wait_for_output_eof:
                            res = self.runtime.exec(
                                command,
                                cwd=cwd,
                                env=env,
                                timeout_s=to_s,
                                wait_for_output_eof=True,
                            )
                        else:
                            res = self.runtime.exec(command, cwd=cwd, env=env, timeout_s=to_s)
                    finally:
                        handle_exec_span.reset(span_token)
                    status = self._exec_status(res, check)
                    self._exec_result_attrs(span, res, check)
                    result_err = self._error_for_result(command, res, to_s, check)
                    if result_err is not None:
                        _record_handle_fault(
                            span, "exec", result_err, fault_phase, outer_op=outer_exec
                        )
                except BaseException as exc:
                    self._note_guest_error(exc)
                    status = "error"
                    _record_handle_fault(span, "exec", exc, fault_phase, outer_op=outer_exec)
                    raise
        finally:
            in_handle_span.reset(token)
            self._record_exec_phases(exec_phase, cmd_t0, status)
        if result_err is not None:
            raise result_err
        return res

    async def exec_async(
        self,
        command: str | list[str],
        cwd: str = "",
        env: dict[str, str] | None = None,
        timeout_s: float | None = None,
        check: bool = True,
        phase: str | None = None,
        *,
        wait_for_output_eof: bool = False,
    ) -> ExecResult:
        """Asynchronously execute command inside the sandbox; see ``exec``."""
        to_s = self.default_timeout_s if timeout_s is None else timeout_s
        exec_phase = self._exec_phase(command, phase)
        fault_phase = metrics.current_fault_phase(FAULT_PHASE_DURING_EPISODE)
        to_s, probe_timeout_res = await self._ensure_ready_for_ttfi_async(
            command, exec_phase, fault_phase, to_s, check=check
        )
        if probe_timeout_res is not None:
            return probe_timeout_res
        first = self._note_first_command()
        token = in_handle_span.set(True)
        cmd_t0 = time.monotonic()
        status = "ok"
        result_err: CommandExecutionError | None = None
        try:
            with (
                self._exec_span(command, first=first) as span,
                metrics.timed("exec"),
                metrics.track_fault_operation("exec") as outer_exec,
            ):
                try:
                    annotate_span(
                        span,
                        op="exec",
                        env=self.sandbox_id,
                        command=normalize_command_list(command, is_shell=True),
                        instance=self.task.id if self.task else None,
                        image=self.task.image if self.task else None,
                        run_id=self.run_id,
                        phase=exec_phase,
                    )
                    # The runtime's output follow records its resumes on this span.
                    span_token = handle_exec_span.set(span)
                    try:
                        if wait_for_output_eof:
                            res = await self.runtime.exec_async(
                                command,
                                cwd=cwd,
                                env=env,
                                timeout_s=to_s,
                                wait_for_output_eof=True,
                            )
                        else:
                            res = await self.runtime.exec_async(
                                command, cwd=cwd, env=env, timeout_s=to_s
                            )
                    finally:
                        handle_exec_span.reset(span_token)
                    status = self._exec_status(res, check)
                    self._exec_result_attrs(span, res, check)
                    result_err = self._error_for_result(command, res, to_s, check)
                    if result_err is not None:
                        _record_handle_fault(
                            span, "exec", result_err, fault_phase, outer_op=outer_exec
                        )
                except BaseException as exc:
                    self._note_guest_error(exc)
                    status = "error"
                    _record_handle_fault(span, "exec", exc, fault_phase, outer_op=outer_exec)
                    raise
        finally:
            in_handle_span.reset(token)
            self._record_exec_phases(exec_phase, cmd_t0, status)
        if result_err is not None:
            raise result_err
        return res

    def write_file(self, path: str, content: bytes | str) -> None:
        """Write file content directly into sandbox filesystem."""
        token = in_handle_span.set(True)
        t0 = time.monotonic()
        status = "ok"
        fault_phase = metrics.current_fault_phase(FAULT_PHASE_DURING_EPISODE)
        try:
            with (
                self._file_span("write_file", path, content) as span,
                metrics.track_fault_operation("write_file") as outer_op,
            ):
                try:
                    annotate_span(
                        span,
                        op="write_file",
                        env=self.sandbox_id,
                        path=path,
                        bytes=_size(content),
                        instance=self.task.id if self.task else None,
                        image=self.task.image if self.task else None,
                        run_id=self.run_id,
                    )
                    self.runtime.write_file(path, content)
                except BaseException as exc:
                    self._note_guest_error(exc)
                    status = "error"
                    _record_handle_fault(span, "write_file", exc, fault_phase, outer_op=outer_op)
                    raise
        finally:
            metrics.observe_subphase(
                "write_file",
                max(0.0, time.monotonic() - t0),
                status=status,
                source=self.claim_source,
            )
            in_handle_span.reset(token)

    async def write_file_async(self, path: str, content: bytes | str) -> None:
        """Asynchronously write file content directly into sandbox filesystem."""
        token = in_handle_span.set(True)
        t0 = time.monotonic()
        status = "ok"
        fault_phase = metrics.current_fault_phase(FAULT_PHASE_DURING_EPISODE)
        try:
            with (
                self._file_span("write_file", path, content) as span,
                metrics.track_fault_operation("write_file") as outer_op,
            ):
                try:
                    annotate_span(
                        span,
                        op="write_file",
                        env=self.sandbox_id,
                        path=path,
                        bytes=_size(content),
                        instance=self.task.id if self.task else None,
                        image=self.task.image if self.task else None,
                        run_id=self.run_id,
                    )
                    await self.runtime.write_file_async(path, content)
                except BaseException as exc:
                    self._note_guest_error(exc)
                    status = "error"
                    _record_handle_fault(span, "write_file", exc, fault_phase, outer_op=outer_op)
                    raise
        finally:
            metrics.observe_subphase(
                "write_file",
                max(0.0, time.monotonic() - t0),
                status=status,
                source=self.claim_source,
            )
            in_handle_span.reset(token)

    def read_file_bytes(self, path: str) -> bytes:
        """Read binary file content from sandbox filesystem."""
        token = in_handle_span.set(True)
        t0 = time.monotonic()
        status = "ok"
        fault_phase = metrics.current_fault_phase(FAULT_PHASE_DURING_EPISODE)
        try:
            with (
                self._file_span("read_file", path) as span,
                metrics.track_fault_operation("read_file") as outer_op,
            ):
                try:
                    annotate_span(
                        span,
                        op="read_file",
                        env=self.sandbox_id,
                        path=path,
                        instance=self.task.id if self.task else None,
                        image=self.task.image if self.task else None,
                        run_id=self.run_id,
                    )
                    data = self.runtime.read_file_bytes(path)
                    set_attributes(span, {"ate_env.file.size": len(data)})
                    annotate_span(span, bytes=len(data))
                    return data
                except BaseException as exc:
                    self._note_guest_error(exc)
                    status = "error"
                    _record_handle_fault(span, "read_file", exc, fault_phase, outer_op=outer_op)
                    raise
        finally:
            metrics.observe_subphase(
                "read_file",
                max(0.0, time.monotonic() - t0),
                status=status,
                source=self.claim_source,
            )
            in_handle_span.reset(token)

    async def read_file_bytes_async(self, path: str) -> bytes:
        """Asynchronously read binary file content from sandbox filesystem."""
        token = in_handle_span.set(True)
        t0 = time.monotonic()
        status = "ok"
        fault_phase = metrics.current_fault_phase(FAULT_PHASE_DURING_EPISODE)
        try:
            with (
                self._file_span("read_file", path) as span,
                metrics.track_fault_operation("read_file") as outer_op,
            ):
                try:
                    annotate_span(
                        span,
                        op="read_file",
                        env=self.sandbox_id,
                        path=path,
                        instance=self.task.id if self.task else None,
                        image=self.task.image if self.task else None,
                        run_id=self.run_id,
                    )
                    data = await self.runtime.read_file_bytes_async(path)
                    set_attributes(span, {"ate_env.file.size": len(data)})
                    annotate_span(span, bytes=len(data))
                    return data
                except BaseException as exc:
                    self._note_guest_error(exc)
                    status = "error"
                    _record_handle_fault(span, "read_file", exc, fault_phase, outer_op=outer_op)
                    raise
        finally:
            metrics.observe_subphase(
                "read_file",
                max(0.0, time.monotonic() - t0),
                status=status,
                source=self.claim_source,
            )
            in_handle_span.reset(token)

    def initialize(
        self,
        init_script: str | None = None,
        cwd: str = "",
        timeout_s: float = 120.0,
    ) -> ExecResult:
        """Run post-boot initialization script inside the guest container."""
        try:
            return self.runtime.initialize(init_script=init_script, cwd=cwd, timeout_s=timeout_s)
        except BaseException as exc:
            self._note_guest_error(exc)
            raise

    def set_egress_policy(
        self, policy: EgressPolicy, *, wait: bool = False, timeout: float | timedelta | None = None
    ) -> EgressPolicyUpdate:
        """Store the egress policy of this sandbox's environment.

        Returns an ``EgressPolicyUpdate`` whose ``policy`` is the policy as
        stored, with the port defaults. The call returns once the server
        stored the policy, and a running sandbox applies it within seconds.
        ``wait`` and ``timeout`` are as in ``Client.set_egress_policy``: with
        ``wait=True`` the call returns once the access the change removes is
        enforced. Raises the client's errors (``InvalidArgumentError`` for a
        policy the server refuses), and ``NotImplementedError`` on a runtime
        without egress support (the mock runtime).

        A later recycle deletes the sandbox instead of pooling it, also when
        this call raised (FL-28): its policy may no longer match its pool's.
        A change made outside this method is not seen, and a recycle pools
        that sandbox in the pool of its first policy: ``Client.set_egress_policy``
        (or ``Env.set_egress_policy``) on the environment, and
        ``handle.runtime.set_egress_policy``, which skips the handle. So is a
        set that starts after a recycle of this handle began.
        """
        self._egress_policy_changed = True
        return self.runtime.set_egress_policy(policy, wait=wait, timeout=timeout)

    async def set_egress_policy_async(
        self, policy: EgressPolicy, *, wait: bool = False, timeout: float | timedelta | None = None
    ) -> EgressPolicyUpdate:
        """Asynchronously store the egress policy; as ``set_egress_policy``."""
        self._egress_policy_changed = True
        return await self.runtime.set_egress_policy_async(policy, wait=wait, timeout=timeout)

    def get_egress_policy(self) -> EgressPolicy:
        """Return the egress policy of this sandbox's environment.

        An existing environment with no stored policy row returns an empty
        deny-all ``EgressPolicy``. Raises the client's errors (``NotFoundError``
        for an unknown environment, or against a server predating #289 when no
        policy is stored), and ``NotImplementedError`` on a runtime without
        egress support.
        """
        return self.runtime.get_egress_policy()

    async def get_egress_policy_async(self) -> EgressPolicy:
        """Asynchronously return the stored egress policy; as ``get_egress_policy``."""
        return await self.runtime.get_egress_policy_async()

    def check_egress(
        self, hostnames: Sequence[str], *, timeout: float | timedelta | None = None
    ) -> list[EgressHostCheck]:
        """Resolve hostnames from inside this sandbox's environment.

        As ``Client.check_egress``: one ``EgressHostCheck`` per hostname, in
        request order, and the call wakes a suspended environment.
        ``timeout`` (seconds or a ``timedelta``) is the gRPC deadline of the
        call, unlike ``timeout_s`` of ``exec``, which limits the command.
        Raises the client's errors, and ``NotImplementedError`` on a runtime
        without egress support.
        """
        try:
            return self.runtime.check_egress(hostnames, timeout=timeout)
        except BaseException as exc:
            self._note_guest_error(exc, not_found_means_lost=True)
            raise

    async def check_egress_async(
        self, hostnames: Sequence[str], *, timeout: float | timedelta | None = None
    ) -> list[EgressHostCheck]:
        """Asynchronously resolve hostnames; as ``check_egress``."""
        try:
            return await self.runtime.check_egress_async(hostnames, timeout=timeout)
        except BaseException as exc:
            self._note_guest_error(exc, not_found_means_lost=True)
            raise

    def _prepare_snapshot_call(
        self, labels: Mapping[str, str] | None, shared: bool
    ) -> dict[str, str] | None:
        if not isinstance(shared, bool):
            raise ValidationError(f"shared must be a bool, got {shared!r}")
        if self._release_started():
            raise RuntimeError(f"SandboxHandle {self.sandbox_id!r} is released or releasing")
        if self._prepare_snapshot_labels is not None:
            return self._prepare_snapshot_labels(labels, shared)
        if labels is None:
            return None
        if not isinstance(labels, Mapping):
            raise ValidationError(
                f"labels must be a mapping or None, got {type(labels).__name__}"
            )
        return dict(labels)

    def snapshot(
        self,
        name: str,
        *,
        time_to_live: float | timedelta | None = None,
        labels: Mapping[str, str] | None = None,
        shared: bool = False,
    ) -> SnapshotInfo:
        """Save this sandbox's environment as named snapshot ``name`` (FL-80).

        Delegates through ``BackendDriver`` without calling ``RuntimeGuestHook``.
        On ``SubstrateBackendDriver``, the call runs through ``LoopRunner.run``.
        When ``shared`` is False on a fleet handle, the fleet tracks the
        created snapshot for teardown regardless of
        ``FleetConfig.label_environments``. When ``label_environments`` is True
        and ``shared`` is False, the fleet merges ``FLEET_RUN_ID_LABEL`` and
        ``FLEET_OWNER_LABEL`` into a copy of ``labels`` (leaving
        ``FleetConfig.labels`` out). When ``shared`` is True, run labels are
        omitted and teardown spares the snapshot. A failed call leaves the
        snapshot untracked.
        """
        merged_labels = self._prepare_snapshot_call(labels, shared)
        runner = self._sync_loop_runner
        create_async = (
            getattr(self.backend, "create_snapshot_async", None) if runner is not None else None
        )
        if runner is not None and create_async is not None:
            info = runner.run(
                create_async(
                    name,
                    self.sandbox_id,
                    time_to_live=time_to_live,
                    labels=merged_labels,
                )
            )
        else:
            create_fn = getattr(self.backend, "create_snapshot", None)
            if create_fn is None:
                raise NotImplementedError(
                    f"{type(self.backend).__name__} does not support snapshots"
                )
            info = create_fn(
                name,
                self.sandbox_id,
                time_to_live=time_to_live,
                labels=merged_labels,
            )
        if self._on_snapshot is not None:
            self._on_snapshot(info.id, shared)
        return info

    async def snapshot_async(
        self,
        name: str,
        *,
        time_to_live: float | timedelta | None = None,
        labels: Mapping[str, str] | None = None,
        shared: bool = False,
    ) -> SnapshotInfo:
        """Asynchronously save this sandbox as named snapshot ``name`` (FL-80, FL-87).

        Follows the same label, tracking, and error rules as ``snapshot``.
        Uses ``backend.create_snapshot_async`` when present, and otherwise runs
        ``backend.create_snapshot`` in a worker thread.
        """
        merged_labels = self._prepare_snapshot_call(labels, shared)
        create_async = getattr(self.backend, "create_snapshot_async", None)
        if create_async is not None:
            info = await create_async(
                name,
                self.sandbox_id,
                time_to_live=time_to_live,
                labels=merged_labels,
            )
        else:
            create_fn = getattr(self.backend, "create_snapshot", None)
            if create_fn is None:
                raise NotImplementedError(
                    f"{type(self.backend).__name__} does not support snapshots"
                )
            info = await asyncio.to_thread(
                create_fn,
                name,
                self.sandbox_id,
                time_to_live=time_to_live,
                labels=merged_labels,
            )
        if self._on_snapshot is not None:
            self._on_snapshot(info.id, shared)
        return info

    def is_alive(self, timeout: float | timedelta | None = None) -> bool:
        """Return whether the sandbox is still usable without running a command (FL-89).

        Returns what the runtime's ``is_alive(timeout=timeout)`` returns, where
        ``timeout`` (seconds or a ``timedelta``) is the gRPC deadline of the
        probe. On a handle whose release or recycle has begun or succeeded,
        returns False and makes no call. Once this returns False, a later
        recycle deletes the sandbox instead of pooling it, even if a later
        ``is_alive`` returns True (FL-95).
        """
        if self._release_started():
            return False
        alive = bool(self.runtime.is_alive(timeout=timeout))
        if not alive:
            self._sandbox_lost = True
        return alive

    async def is_alive_async(self, timeout: float | timedelta | None = None) -> bool:
        """Asynchronously return whether the sandbox is still usable; as ``is_alive`` (FL-89, FL-95)."""
        if self._release_started():
            return False
        alive = bool(await self.runtime.is_alive_async(timeout=timeout))
        if not alive:
            self._sandbox_lost = True
        return alive

    def _begin_release(self) -> bool:
        """Claim the release: False when it is done or another caller runs it."""
        with self._release_lock:
            if self._released or self._releasing:
                return False
            self._releasing = True
            return True

    def _end_release(self, ok: bool) -> None:
        """Mark the handle released only when the backend call succeeded, so
        a failed, interrupted or cancelled release can run again."""
        with self._release_lock:
            self._releasing = False
            self._released = ok
        if ok and self._on_release:
            self._on_release(self)

    def _release_started(self) -> bool:
        with self._release_lock:
            return self._released or self._releasing

    def _recycle_commands(self, claim: _ReleaseClaim) -> Iterator[tuple[str, str | list[str], float]]:
        config = self._fleet_config
        if config is None:
            return
        for name in ("recycle_reset", "recycle_verify"):
            if not self._can_recycle:
                return
            cmd = getattr(config, name)
            if cmd is not None:
                if isinstance(self.backend, SubstrateBackendDriver):
                    self.backend._check_release_claim(claim)
                    if claim.state != "current":
                        return
                yield name, cmd, config.recycle_timeout_s

    @contextmanager
    def _recycle_step(self, name: str) -> Iterator[None]:
        # A cancellation propagates. A retry must delete the sandbox even
        # if the command was still running when the caller cancelled.
        self._reset_failed = True
        # As with a readiness probe, an internal command must not count
        # as the first command of an episode.
        token = in_handle_span.set(True)
        try:
            yield
        except concurrent.futures.CancelledError:
            # LoopRunner raises the futures variant on the sync path.
            raise
        except Exception as exc:
            logger.warning("%s raised %s for %s, deleting", name, type(exc).__name__, self.sandbox_id)
        finally:
            in_handle_span.reset(token)

    def _check_recycle_result(self, name: str, result: ExecResult) -> None:
        self._reset_failed = not result.ok
        if self._reset_failed:
            reason = "timed_out" if result.timed_out else f"exit_code={result.exit_code}"
            logger.warning("%s failed for %s (%s), deleting", name, self.sandbox_id, reason)

    def _release_claim(self) -> AbstractContextManager[_ReleaseClaim]:
        claim = _ReleaseClaim(self.sandbox_id, self._recycle_count, self._claimed_instance)
        if isinstance(self.backend, SubstrateBackendDriver):
            return self.backend._handle_release(claim)
        return nullcontext(claim)

    def _release_sync(
        self, recycle: bool,
        phase: Callable[[SandboxHandle, Callable[[], bool]], AbstractContextManager[None]] | None = None,
    ) -> bool:
        """Release or recycle once; returns whether this call did it."""
        if not self._begin_release():
            return False
        ok = False
        try:
            recycle = recycle and self._can_recycle
            with (
                self._release_claim() as claim,
                phase(self, lambda: recycle and claim.state == "current")
                if phase and claim.state in ("current", "delete_only") else nullcontext(),
            ):
                try:
                    if claim.state in ("pending", "stale"):
                        ok = claim.state == "stale"
                        return False
                    recycle = recycle and claim.state == "current"
                    if recycle:
                        for name, cmd, timeout in self._recycle_commands(claim):
                            with self._recycle_step(name):
                                result = self.runtime.exec(cmd, timeout_s=timeout)
                                self._check_recycle_result(name, result)
                    recycle = recycle and self._can_recycle
                    runner = self._sync_loop_runner
                    release_async = (
                        getattr(self.backend, "release_async", None) if runner is not None else None
                    )
                    if runner is not None and release_async is not None:
                        runner.run(release_async(self.sandbox_id, recycle=recycle))
                    else:
                        self.backend.release(self.sandbox_id, recycle=recycle)
                    ok = claim.state != "pending"
                finally:
                    self.runtime.close()
        finally:
            self._end_release(ok)
        return ok and claim.state != "stale"

    async def _release_async(
        self, recycle: bool,
        phase: Callable[[SandboxHandle, Callable[[], bool]], AbstractContextManager[None]] | None = None,
    ) -> bool:
        """Release or recycle once; returns whether this call did it."""
        if not self._begin_release():
            return False
        ok = False
        try:
            recycle = recycle and self._can_recycle
            with (
                self._release_claim() as claim,
                phase(self, lambda: recycle and claim.state == "current")
                if phase and claim.state in ("current", "delete_only") else nullcontext(),
            ):
                try:
                    if claim.state in ("pending", "stale"):
                        ok = claim.state == "stale"
                        return False
                    recycle = recycle and claim.state == "current"
                    if recycle:
                        for name, cmd, timeout in self._recycle_commands(claim):
                            with self._recycle_step(name):
                                result = await self.runtime.exec_async(cmd, timeout_s=timeout)
                                self._check_recycle_result(name, result)
                    recycle = recycle and self._can_recycle
                    if hasattr(self.backend, "release_async"):
                        await self.backend.release_async(self.sandbox_id, recycle=recycle)
                    else:
                        self.backend.release(self.sandbox_id, recycle=recycle)
                    ok = claim.state != "pending"
                finally:
                    if hasattr(self.runtime, "close_async"):
                        await self.runtime.close_async()
                    else:
                        self.runtime.close()
        finally:
            self._end_release(ok)
        return ok and claim.state != "stale"

    def release(self) -> None:
        """Release this sandbox back to the backend or terminate it.

        After a release or recycle that succeeded, a call does nothing; so does
        a call while another caller releases the handle. A release that failed
        or was interrupted can be called again."""
        self._release_sync(recycle=False)

    async def release_async(self) -> None:
        """Asynchronously release this sandbox back to the backend or terminate it.

        Runs once per handle, as ``release`` does."""
        await self._release_async(recycle=False)

    def recycle(self) -> None:
        """Return sandbox to warm pool.

        By default the next claim receives the previous workload's state.
        With a fleet reset or verification command, only success returns the
        sandbox to the pool. The max_reuses-th recycle deletes it (FL-10 to FL-13).

        The pool is the one of the policy the sandbox was created with
        (FL-27). After ``set_egress_policy`` on this handle (FL-28),
        ``is_alive`` / ``is_alive_async`` returning False (FL-95), or a
        sandbox-loss error from a guest call (FL-58), this method deletes the
        sandbox rather than pooling it. Sandbox-loss errors include
        ``SandboxUnavailableError`` (which also covers ``SandboxLostError`` and
        guest filesystem ``INTERNAL`` errors such as reading a directory or a
        failed open), ``SandboxStartError`` (including ``no-capacity``), and on
        ``check_egress`` an environment ``NotFoundError`` or loss transport
        ``RpcError``. The lost-sandbox flag is sticky for the lifetime of the
        handle: a later successful call or a later ``is_alive`` returning True
        does not clear it. During an episode, command timeouts, cancellations,
        missing guest files, ``CommandStartError``, and ``SandboxProtocolError``
        still allow pooling. Call ``release()`` to discard the sandbox after
        those outcomes. A failed or interrupted recycle command prevents pooling.
        Cold snapshot-seeded handles and forked handles are deleted (FL-81, FL-82).
        Warm snapshot claims return to their snapshot pool only if eligible.

        Runs once per handle, as ``release`` does.
        """
        self._release_sync(recycle=True)

    async def recycle_async(self) -> None:
        """Asynchronously return sandbox to warm pool.

        By default the next claim receives the previous workload's state.
        With a fleet reset or verification command, only success returns the
        sandbox to the pool. The max_reuses-th recycle deletes it (FL-10 to FL-13).

        The pool is the one of the policy the sandbox was created with
        (FL-27). After ``set_egress_policy`` on this handle (FL-28),
        ``is_alive`` / ``is_alive_async`` returning False (FL-95), or a
        sandbox-loss error from a guest call (FL-58), this method deletes the
        sandbox rather than pooling it. Sandbox-loss errors include
        ``SandboxUnavailableError`` (which also covers ``SandboxLostError`` and
        guest filesystem ``INTERNAL`` errors such as reading a directory or a
        failed open), ``SandboxStartError`` (including ``no-capacity``), and on
        ``check_egress`` an environment ``NotFoundError`` or loss transport
        ``RpcError``. The lost-sandbox flag is sticky for the lifetime of the
        handle: a later successful call or a later ``is_alive`` returning True
        does not clear it. During an episode, command timeouts, cancellations,
        missing guest files, ``CommandStartError``, and ``SandboxProtocolError``
        still allow pooling. Call ``release_async()`` to discard the sandbox after
        those outcomes. A failed or interrupted recycle command prevents pooling.
        Cold snapshot-seeded handles and forked handles are deleted (FL-81, FL-82).
        Warm snapshot claims return to their snapshot pool only if eligible.

        Runs once per handle, as ``release`` does.
        """
        await self._release_async(recycle=True)

    def __enter__(self) -> SandboxHandle:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.release()

    async def __aenter__(self) -> SandboxHandle:
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.release_async()


def _size(content: bytes | str) -> int:
    return len(content.encode("utf-8")) if isinstance(content, str) else len(content)
