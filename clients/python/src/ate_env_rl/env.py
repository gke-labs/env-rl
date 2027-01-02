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

"""Handles to a single environment and to processes running inside it."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import AsyncIterable, AsyncIterator, Iterable, Mapping, Sequence
from contextlib import nullcontext
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

import grpc

from ._gen.ateenv.v1alpha import guest_pb2
from .errors import NotFoundError, ProcessExitedError, map_rpc_error
from .faults import FAULT_PHASE_DURING_EPISODE
from .follow import follow_output
from .telemetry import metrics
from .telemetry.trace_recorder import (
    annotate_span,
    handle_exec_span,
    in_env_span,
    in_handle_span,
    is_measure_mode,
)
from .telemetry.tracing import (
    CLIENT_SPAN_PREFIX,
    executable_attr,
    set_attributes,
    set_fault_attributes,
    start_span,
)
from .types import (
    EgressHostCheck,
    EgressPolicy,
    EgressPolicyUpdate,
    EnvironmentInfo,
    EnvironmentStatus,
    ForkResult,
    GuestProbe,
    PortCapability,
    ProbeResult,
    ProcessInfo,
    ProcessOutput,
    ShellResult,
    Signal,
    SnapshotInfo,
    SuspendMode,
    _process_info_from_pb,
    _process_output_from_pb,
)

if TYPE_CHECKING:
    from .client import Client

logger = logging.getLogger(__name__)


def _record_env_fault(
    span: Any,
    operation: str,
    exc: BaseException,
    phase: str,
    *,
    outer: bool,
    outer_op: bool,
) -> None:
    """Attach span fault attributes and record client fault without replacing caller errors."""
    if not outer:
        return
    try:
        if not metrics.client_fault_suppressed(exc):
            set_fault_attributes(span, exc, phase)
            if outer_op:
                metrics.record_client_fault(operation, exc, phase)
    except Exception:
        logger.debug("Failed to record fault telemetry for %s", operation, exc_info=True)

__all__ = ["Env", "Process"]

# Matches the server's file chunk size (guest/filesystem).
_CHUNK_SIZE = 64 * 1024

# Offsets past any spool: follow the stream without receiving output.
_SKIP_ALL = 2**63 - 1

_Bytes = bytes | bytearray | memoryview
_ByteSource = _Bytes | Iterable[bytes] | AsyncIterable[bytes]


class Env:
    """A handle to a single environment.

    Constructed by Client.create() or Client.env(). Guest operations
    (processes and files) automatically carry the x-env-id/x-env-atespace
    routing metadata the API server requires.
    """

    def __init__(self, client: Client, id: str, atespace: str):
        self._client = client
        self._id = id
        self._atespace = atespace
        self._acquired_at = time.monotonic()
        self._create_time: datetime | None = None
        self._first_command_sent = False
        self._identity_lock = threading.Lock()
        self._uid: str = ""
        self._guest_boot_id: str = ""
        self._guest_reached: bool = False

    def _record_first_command_if_needed(self) -> bool:
        first = not self._first_command_sent
        self._first_command_sent = True
        if first and (metrics.client_metrics_enabled() or is_measure_mode()):
            metrics.observe_subphase(
                "ready_to_first_command",
                max(0.0, time.monotonic() - self._acquired_at),
                status="ok",
                source="direct",
            )
        return first

    @property
    def id(self) -> str:
        """The environment's identifier."""
        return self._id

    @property
    def atespace(self) -> str:
        """The environment's atespace."""
        return self._atespace

    def _metadata(self) -> tuple[tuple[str, str], ...]:
        return (
            ("x-env-id", self._id),
            ("x-env-atespace", self._atespace),
            *self._client._auth_metadata(),
        )

    async def info(self) -> EnvironmentInfo:
        """Retrieve the environment's current status and configuration."""
        return await self._client.get(self._id, atespace=self._atespace)

    async def suspend(self, *, mode: SuspendMode = SuspendMode.DURABLE) -> None:
        """Checkpoint and stop the environment; ``mode`` as in ``Client.suspend``."""
        await self._client.suspend(self._id, atespace=self._atespace, mode=mode)

    async def delete(self) -> None:
        """Remove the environment permanently."""
        await self._client.delete(self._id, atespace=self._atespace)

    async def set_time_to_live(self, time_to_live: float | timedelta | None) -> EnvironmentInfo:
        """Move or remove the environment's deadline; as ``Client.set_time_to_live``."""
        return await self._client.set_time_to_live(
            self._id, time_to_live, atespace=self._atespace
        )

    async def mint_port_capability(
        self, port: int, ttl: float | timedelta | None = None
    ) -> PortCapability:
        """Mint a port capability for ``port``; as ``Client.mint_port_capability``."""
        return await self._client.mint_port_capability(
            self._id, port, atespace=self._atespace, ttl=ttl
        )

    async def snapshot(
        self,
        id: str,
        *,
        time_to_live: float | timedelta | None = None,
        labels: Mapping[str, str] | None = None,
        timeout: float | timedelta | None = None,
    ) -> SnapshotInfo:
        """Save this environment as a named snapshot; as in ``Client.create_snapshot``."""
        return await self._client.create_snapshot(
            id,
            self._id,
            atespace=self._atespace,
            time_to_live=time_to_live,
            labels=labels,
            timeout=timeout,
        )

    async def fork(
        self,
        count: int,
        *,
        id_prefix: str | None = None,
        worker_selector: Mapping[str, str] | None = None,
        snapshot_id: str | None = None,
        snapshot_time_to_live: float | timedelta | None = None,
    ) -> list[Env]:
        """Copy the environment ``count`` times; as in ``Client.fork``."""
        return await self._client.fork(
            self._id,
            count,
            atespace=self._atespace,
            id_prefix=id_prefix,
            worker_selector=worker_selector,
            snapshot_id=snapshot_id,
            snapshot_time_to_live=snapshot_time_to_live,
        )

    async def fork_with_snapshot(
        self,
        count: int,
        *,
        id_prefix: str | None = None,
        worker_selector: Mapping[str, str] | None = None,
        snapshot_id: str | None = None,
        snapshot_time_to_live: float | timedelta | None = None,
    ) -> ForkResult:
        """Copy the environment ``count`` times and return its tag; as in ``Client.fork_with_snapshot``."""
        return await self._client.fork_with_snapshot(
            self._id,
            count,
            atespace=self._atespace,
            id_prefix=id_prefix,
            worker_selector=worker_selector,
            snapshot_id=snapshot_id,
            snapshot_time_to_live=snapshot_time_to_live,
        )

    async def set_egress_policy(
        self,
        egress_policy: EgressPolicy,
        *,
        wait: bool = False,
        timeout: float | timedelta | None = None,
    ) -> EgressPolicyUpdate:
        """Replace the environment's egress policy; as ``Client.set_egress_policy``."""
        return await self._client.set_egress_policy(
            self._id, egress_policy, atespace=self._atespace, wait=wait, timeout=timeout
        )

    async def egress_policy(self) -> EgressPolicy:
        """Return the environment's egress policy; as ``Client.get_egress_policy``."""
        return await self._client.get_egress_policy(self._id, atespace=self._atespace)

    async def check_egress(
        self, hostnames: Sequence[str], *, timeout: float | timedelta | None = None
    ) -> list[EgressHostCheck]:
        """Resolve hostnames from inside the environment; as ``Client.check_egress``."""
        return await self._client.check_egress(
            self._id, hostnames, atespace=self._atespace, timeout=timeout
        )

    def _record_and_compare_identity(
        self,
        uid: str,
        guest_boot_id: str,
        *,
        guest: GuestProbe = GuestProbe.UNSPECIFIED,
    ) -> tuple[bool, bool]:
        with self._identity_lock:
            if not self._uid and uid:
                self._uid = uid
            uid_mismatch = bool(self._uid and uid and uid != self._uid)
            if not self._guest_boot_id and guest_boot_id and (not self._uid or uid == self._uid):
                self._guest_boot_id = guest_boot_id
            if guest == GuestProbe.REACHABLE and (not self._uid or uid == self._uid):
                self._guest_reached = True
            boot_mismatch = bool(
                self._guest_boot_id and guest_boot_id and guest_boot_id != self._guest_boot_id
            )
            return uid_mismatch, boot_mismatch

    def _identity_mismatch(self, uid: str, guest_boot_id: str) -> tuple[bool, bool]:
        with self._identity_lock:
            uid_mismatch = bool(self._uid and uid and uid != self._uid)
            boot_mismatch = bool(
                self._guest_boot_id and guest_boot_id and guest_boot_id != self._guest_boot_id
            )
            return uid_mismatch, boot_mismatch

    async def probe(self, timeout: float | timedelta | None = None) -> ProbeResult:
        """Probe the environment's status, guest reachability, and identity.

        Does not wake a suspended environment; as ``Client.probe``. Keeps the
        first non-empty ``uid`` and ``guest_boot_id`` observed on this ``Env``
        for ``is_alive``, recording a ``guest_boot_id`` only when no ``uid`` is
        kept yet or ``uid`` matches the kept one.
        """
        result = await self._client.probe(self._id, atespace=self._atespace, timeout=timeout)
        self._record_and_compare_identity(result.uid, result.guest_boot_id, guest=result.guest)
        return result

    async def is_alive(self, timeout: float | timedelta | None = None) -> bool:
        """Probe once without waking and report whether this sandbox is usable.

        Returns False when status is ``CRASHED`` or ``DELETING``, the
        environment is ``NotFound``, the guest is ``GUEST_PROBE_UNREACHABLE``,
        or the ``uid`` or ``guest_boot_id`` differs from the first non-empty
        one this ``Env`` observed. Returns True otherwise (including
        ``RESUMING``, ``SUSPENDING``, ``SUSPENDED``, ``PAUSED``,
        ``UNSPECIFIED``, and ``GUEST_PROBE_UNSPECIFIED``). Any other probe
        error is raised and never answered as False.
        """
        try:
            result = await self._client.probe(self._id, atespace=self._atespace, timeout=timeout)
        except NotFoundError:
            return False
        uid_mismatch, boot_mismatch = self._record_and_compare_identity(
            result.uid, result.guest_boot_id, guest=result.guest
        )
        if uid_mismatch or boot_mismatch:
            return False
        if result.status in (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING):
            return False
        if result.guest == GuestProbe.UNREACHABLE:
            return False
        return True

    # --- processes ---

    async def start_process(
        self,
        command: Sequence[str],
        *,
        cwd: str = "",
        env: Mapping[str, str] | None = None,
        stdin: bool = False,
        timeout: float | timedelta | None = None,
        wait_for_output_eof: bool = False,
    ) -> Process:
        """Launch a process in the background and return a handle to it.

        stdin=True opens a pipe for standard input, fed with
        Process.write_input(); otherwise the process reads EOF immediately.
        timeout (seconds or timedelta) kills the process with SIGKILL when it
        elapses; None applies the guest default.
        wait_for_output_eof=True asks the guest to wait until stdout and stderr
        reach EOF before reporting exit (bounded by timeout or the guest's
        default timeout, floored at the guest's output exit grace, and unbounded
        when both timeouts are zero). While waiting, the process keeps its
        concurrency slot, and a background child holding stdout or stderr open
        delays the exit until it closes them or timeout expires; on timeout
        detach, timed_out stays False, exit_code keeps the leader's status, and
        surviving children stay alive. Has no effect on PTY processes. Older
        ate-env-api servers and older guest snapshots reject wait_for_output_eof=True
        with non-retryable InvalidArgumentError.
        """
        req = guest_pb2.StartProcessRequest(
            command=list(command),
            cwd=cwd,
            env=dict(env or {}),
            stdin=stdin,
            wait_for_output_eof=wait_for_output_eof,
        )
        if timeout is not None:
            req.timeout.FromTimedelta(
                timeout if isinstance(timeout, timedelta) else timedelta(seconds=timeout)
            )
        outer = not in_handle_span.get() and not in_env_span.get()
        fault_phase = metrics.current_fault_phase(FAULT_PHASE_DURING_EPISODE)
        tracer = self._client.tracer if outer else None
        first = self._record_first_command_if_needed() if outer else False
        span_cm = (
            start_span(
                tracer,
                f"{CLIENT_SPAN_PREFIX}.start_process",
                {
                    "ate.actor.name": self._id,
                    "ate.atespace": self._atespace,
                    "ate_env.command.executable": executable_attr(list(command)),
                    "ate_env.first_command": True if first else None,
                },
            )
            if tracer
            else nullcontext()
        )
        metric_cm = (
            metrics.timed("exec")
            if outer and is_measure_mode()
            else nullcontext()
        )
        op_cm = metrics.track_fault_operation("start_process") if outer else nullcontext(False)
        with span_cm as span, metric_cm, op_cm as outer_op:
            if span is not None:
                annotate_span(
                    span,
                    op="start_process",
                    env=self._id,
                    command=[str(c) for c in command],
                )
            try:
                try:
                    proc = await self._client._processes.StartProcess(
                        req, metadata=self._metadata()
                    )
                except grpc.RpcError as e:
                    raise map_rpc_error(e) from e
            except BaseException as exc:
                _record_env_fault(
                    span, "start_process", exc, fault_phase, outer=outer, outer_op=outer_op
                )
                raise
        return Process(self, proc.process_id)

    def process(self, process_id: str) -> Process:
        """Return a handle to an existing process without checking that it exists."""
        return Process(self, process_id)

    async def shell(
        self,
        command_line: str,
        *,
        stdin: bytes | str | None = None,
        cwd: str = "",
        env: Mapping[str, str] | None = None,
        timeout: float | timedelta | None = None,
        wait_for_output_eof: bool = False,
    ) -> ShellResult:
        """Run `sh -c command_line`, feed it stdin, and capture output and exit status.

        Output is buffered fully in memory; for incremental output or
        interactive input use start_process(). When the output stream breaks
        with a transient failure, shell() reopens it from the bytes it has
        received, so the output has no gap and no repeated byte. It sends
        StartProcess once and never retries it. If the guest no longer has
        the process, it raises ProcessLostError. Bound the call with an
        asyncio timeout: a reopen wakes a suspended environment.

        wait_for_output_eof=True asks the guest to wait until stdout and stderr
        reach EOF before reporting exit instead of stopping after the guest's
        output exit grace (bounded by timeout or the guest default, floored at
        the output grace, unbounded when both are zero; on timeout detach,
        timed_out stays False and surviving children stay alive; older servers
        and guest snapshots reject True with non-retryable InvalidArgumentError).
        """
        outer = not in_handle_span.get() and not in_env_span.get()
        fault_phase = metrics.current_fault_phase(FAULT_PHASE_DURING_EPISODE)
        tracer = self._client.tracer if outer else None
        first = self._record_first_command_if_needed() if outer else False
        span_cm = (
            start_span(
                tracer,
                f"{CLIENT_SPAN_PREFIX}.shell",
                {
                    "ate.actor.name": self._id,
                    "ate.atespace": self._atespace,
                    "ate_env.command.executable": executable_attr(command_line),
                    "ate_env.first_command": True if first else None,
                },
            )
            if tracer
            else nullcontext()
        )
        metric_cm = (
            metrics.timed("exec")
            if outer and is_measure_mode()
            else nullcontext()
        )
        op_cm = metrics.track_fault_operation("shell") if outer else nullcontext(False)
        tok = in_env_span.set(True)
        try:
            with span_cm as span, metric_cm, op_cm as outer_op:
                try:
                    if span is not None:
                        annotate_span(
                            span,
                            op="shell",
                            env=self._id,
                            command=["sh", "-c", command_line],
                        )
                    t0 = time.monotonic()
                    proc = await self.start_process(
                        ["sh", "-c", command_line],
                        cwd=cwd,
                        env=env,
                        stdin=stdin is not None,
                        timeout=timeout,
                        wait_for_output_eof=wait_for_output_eof,
                    )
                    if stdin is not None:
                        await proc.write_input(
                            stdin.encode() if isinstance(stdin, str) else stdin, close=True
                        )

                    # Inside SandboxHandle.exec the handle's exec span records
                    # the resumes in place of the suppressed shell span.
                    out = await follow_output(
                        proc, offset=0, span=span if span is not None else handle_exec_span.get()
                    )
                    stdout, stderr, exit_info = out.stdout, out.stderr, out.exit
                    assert exit_info is not None
                    duration = time.monotonic() - t0
                    if span is not None:
                        if exit_info.timed_out is not None:
                            timed_out = exit_info.timed_out
                        else:
                            # A guest that predates Process.timed_out: the
                            # exit-code heuristic, as in ExecResult and Go's Run.
                            to_s = timeout.total_seconds() if isinstance(timeout, timedelta) else timeout
                            timed_out = (
                                exit_info.exit_code == 137
                                and to_s is not None
                                and to_s > 0
                                and duration >= to_s
                            )
                        set_attributes(
                            span,
                            {"ate_env.exit_code": exit_info.exit_code, "ate_env.timed_out": timed_out},
                        )
                        annotate_span(
                            span,
                            exit=exit_info.exit_code,
                            ok=exit_info.exit_code == 0,
                            err=(
                                f"exit code {exit_info.exit_code}"
                                if exit_info.exit_code != 0
                                else None
                            ),
                        )
                    return ShellResult(
                        stdout=stdout.decode("utf-8", errors="replace"),
                        stderr=stderr.decode("utf-8", errors="replace"),
                        exit_code=exit_info.exit_code,
                        timed_out=exit_info.timed_out,
                    )
                except BaseException as exc:
                    _record_env_fault(
                        span, "shell", exc, fault_phase, outer=outer, outer_op=outer_op
                    )
                    raise
        finally:
            in_env_span.reset(tok)

    # --- files ---

    async def read_file(self, path: str) -> AsyncIterator[bytes]:
        """Stream the contents of a file in chunks.

        Errors (e.g. NotFoundError) surface on the first iteration.
        """
        outer = not in_handle_span.get() and not in_env_span.get()
        outer_op = outer and not metrics.is_fault_operation_active("read_file")
        fault_phase = metrics.current_fault_phase(FAULT_PHASE_DURING_EPISODE)
        tracer = self._client.tracer if outer else None
        span_cm = (
            start_span(
                tracer,
                f"{CLIENT_SPAN_PREFIX}.read_file",
                {
                    "ate.actor.name": self._id,
                    "ate.atespace": self._atespace,
                    "ate_env.file.path": path,
                },
            )
            if tracer
            else nullcontext()
        )
        metric_cm = (
            metrics.timed("read_file")
            if outer and is_measure_mode()
            else nullcontext()
        )
        req = guest_pb2.ReadFileRequest(path=path)
        total_bytes = 0
        with span_cm as span, metric_cm:
            if span is not None:
                annotate_span(span, op="read_file", env=self._id, path=path)
            call = None
            try:
                try:
                    call = self._client._filesystem.ReadFile(req, metadata=self._metadata())
                    async for msg in call:
                        if msg.chunk:
                            total_bytes += len(msg.chunk)
                            yield msg.chunk
                    if span is not None:
                        set_attributes(span, {"ate_env.file.size": total_bytes})
                        annotate_span(span, bytes=total_bytes)
                except grpc.RpcError as e:
                    raise map_rpc_error(e) from e
            except GeneratorExit:
                raise
            except BaseException as exc:
                _record_env_fault(
                    span, "read_file", exc, fault_phase, outer=outer, outer_op=outer_op
                )
                raise
            finally:
                if call is not None:
                    call.cancel()

    async def read_file_bytes(self, path: str) -> bytes:
        """Read a whole file into memory."""
        return b"".join([chunk async for chunk in self.read_file(path)])

    async def write_file(
        self,
        path: str,
        data: _ByteSource,
        *,
        mode: int = 0o644,
        seek_offset: int = 0,
    ) -> int:
        """Write data to a file; returns the number of bytes written.

        data may be bytes-like (sent in 64 KiB chunks) or a sync/async
        iterable of bytes chunks. With seek_offset=0 (the default) the file
        is replaced. A positive seek_offset keeps existing content and
        starts writing at that byte, extending the file with zeros if it is
        shorter. mode applies when the file is created.
        """
        _validate_byte_source(data, "write_file")
        if seek_offset < 0:
            raise ValueError(f"ate_env_rl: seek_offset must be >= 0, got {seek_offset}")
        outer = not in_handle_span.get() and not in_env_span.get()
        fault_phase = metrics.current_fault_phase(FAULT_PHASE_DURING_EPISODE)
        tracer = self._client.tracer if outer else None
        span_cm = (
            start_span(
                tracer,
                f"{CLIENT_SPAN_PREFIX}.write_file",
                {
                    "ate.actor.name": self._id,
                    "ate.atespace": self._atespace,
                    "ate_env.file.path": path,
                },
            )
            if tracer
            else nullcontext()
        )
        metric_cm = (
            metrics.timed("write_file")
            if outer and is_measure_mode()
            else nullcontext()
        )
        op_cm = metrics.track_fault_operation("write_file") if outer else nullcontext(False)
        with span_cm as span, metric_cm, op_cm as outer_op:
            if span is not None:
                annotate_span(span, op="write_file", env=self._id, path=path)
            try:
                try:
                    resp = await self._client._filesystem.WriteFile(
                        self._write_requests(path, data, mode, seek_offset),
                        metadata=self._metadata(),
                    )
                except grpc.RpcError as e:
                    raise map_rpc_error(e) from e
                written = int(resp.bytes_written)
                if span is not None:
                    set_attributes(span, {"ate_env.file.size": written})
                    annotate_span(span, bytes=written)
                return written
            except BaseException as exc:
                _record_env_fault(
                    span, "write_file", exc, fault_phase, outer=outer, outer_op=outer_op
                )
                raise

    async def _write_requests(
        self, path: str, data: _ByteSource, mode: int, seek_offset: int
    ) -> AsyncIterator[guest_pb2.WriteFileRequest]:
        chunks = _chunk_stream(data)
        # The first message carries path, mode and seek_offset, even for
        # empty input (required to create empty files).
        first = b""
        async for chunk in chunks:
            first = chunk
            break
        yield guest_pb2.WriteFileRequest(
            path=path, mode=mode & 0o777, chunk=first, seek_offset=seek_offset
        )
        async for chunk in chunks:
            if chunk:
                yield guest_pb2.WriteFileRequest(chunk=chunk)


class Process:
    """A handle to a process inside an environment.

    Constructed by Env.start_process() or Env.process().
    """

    def __init__(self, env: Env, process_id: str):
        self._env = env
        self._id = process_id

    @property
    def id(self) -> str:
        """The guest-assigned process identifier."""
        return self._id

    @property
    def env(self) -> Env:
        """The environment the process runs in."""
        return self._env

    def __repr__(self) -> str:
        return f"Process({self._id!r})"

    @property
    def _stub(self):
        return self._env._client._processes

    async def info(self) -> ProcessInfo:
        """Retrieve the current state of the process."""
        req = guest_pb2.GetProcessRequest(process_id=self._id)
        try:
            proc = await self._stub.GetProcess(req, metadata=self._env._metadata())
        except grpc.RpcError as e:
            raise map_rpc_error(e) from e
        return _process_info_from_pb(proc)

    async def output(
        self,
        *,
        follow: bool = False,
        stdout_offset: int = 0,
        stderr_offset: int = 0,
    ) -> AsyncIterator[ProcessOutput]:
        """Stream stdout and stderr; the final message carries the exit state.

        With follow=True the stream stays open until the process exits, so on
        a long-lived process it blocks until then; consume it under a timeout
        or cancel the task. Without follow, the output spooled so far is
        returned and the exit message is present only if the process has
        already exited. Breaking out of the loop cancels the underlying RPC.
        The stream raises every failure and does not reopen: pass the bytes
        received so far as the offsets of a new call to resume it.
        """
        req = guest_pb2.StreamProcessOutputRequest(
            process_id=self._id,
            stdout_offset=stdout_offset,
            stderr_offset=stderr_offset,
            follow=follow,
        )
        call = self._stub.StreamProcessOutput(req, metadata=self._env._metadata())
        try:
            async for msg in call:
                yield _process_output_from_pb(msg)
        except grpc.RpcError as e:
            raise map_rpc_error(e) from e
        finally:
            call.cancel()

    async def wait(self) -> ProcessInfo:
        """Block until the process exits and return its final state.

        Follows the output stream with offsets past the end of the spool, so
        no output is transferred, and reopens the stream after a transient
        failure, as Env.shell() does. If the guest no longer has the process,
        it raises ProcessLostError.
        """
        out = await follow_output(self, offset=_SKIP_ALL)
        assert out.exit is not None
        return out.exit

    async def write_input(self, data: _ByteSource, *, close: bool = False) -> int:
        """Write to the process's stdin; returns the number of bytes written.

        The process must have been started with stdin=True. stdin stays open
        across calls until one sets close=True (EOF). data may be bytes-like
        or a sync/async iterable of bytes chunks.
        """
        _validate_byte_source(data, "write_input")
        try:
            resp = await self._stub.WriteProcessInput(
                self._input_requests(data, close), metadata=self._env._metadata()
            )
        except grpc.RpcError as e:
            raise map_rpc_error(e) from e
        return resp.bytes_written

    async def close_input(self) -> None:
        """Close the process's stdin, delivering EOF."""
        await self.write_input(b"", close=True)

    async def _input_requests(
        self, data: _ByteSource, close: bool
    ) -> AsyncIterator[guest_pb2.WriteProcessInputRequest]:
        first = True
        async for chunk in _chunk_stream(data):
            if not chunk:
                continue
            req = guest_pb2.WriteProcessInputRequest(data=chunk)
            if first:
                req.process_id = self._id
                first = False
            yield req
        if first or close:
            # Either nothing was sent (the first message must name the
            # process) or EOF was requested; both need a final message.
            yield guest_pb2.WriteProcessInputRequest(
                process_id=self._id if first else "", close=close
            )

    async def signal(self, sig: Signal) -> None:
        """Deliver a signal to the process and its process group."""
        req = guest_pb2.SignalProcessRequest(process_id=self._id, signal=int(sig))
        try:
            await self._stub.SignalProcess(req, metadata=self._env._metadata())
        except grpc.RpcError as e:
            raise map_rpc_error(e) from e

    async def kill(self) -> ProcessInfo:
        """Send SIGKILL and wait for the process to exit.

        Killing a process that has already exited is not an error.
        """
        try:
            await self.signal(Signal.KILL)
        except ProcessExitedError:
            pass
        return await self.wait()


def _validate_byte_source(data: object, what: str) -> None:
    # Validate eagerly: errors raised inside a request generator are
    # swallowed by grpc.aio and surface as an opaque CancelledError.
    if isinstance(data, str):
        raise TypeError(f"ate_env_rl: {what} expects bytes, not str; encode it first")
    if not isinstance(data, (bytes, bytearray, memoryview, Iterable, AsyncIterable)):
        raise TypeError(f"ate_env_rl: unsupported {what} data type: {type(data)!r}")


async def _chunk_stream(data: _ByteSource) -> AsyncIterator[bytes]:
    if isinstance(data, (bytes, bytearray, memoryview)):
        buf = bytes(data)
        for i in range(0, len(buf), _CHUNK_SIZE):
            yield buf[i : i + _CHUNK_SIZE]
    elif isinstance(data, AsyncIterable):
        async for chunk in data:
            yield bytes(chunk)
    elif isinstance(data, Iterable):
        for chunk in data:
            yield bytes(chunk)
    else:
        raise TypeError(f"ate_env_rl: unsupported data type: {type(data)!r}")
