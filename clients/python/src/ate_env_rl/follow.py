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

"""Follow a process's output and resume a broken stream (docs/plans/resumable-exec).

Env.shell(), Process.wait() and the argv path of
SubstrateEnvClientRuntime.exec_async call follow_output. The Go client's
clients/go/follow.go does the same, and
proto/testdata/client-parity/output_resume.json pins both.
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import grpc

from ._gen.ateenv.v1alpha import guest_pb2
from .errors import (
    ProcessLostError,
    RpcError,
    SandboxStartError,
    map_rpc_error,
)
from .telemetry.tracing import set_attributes
from .types import ProcessInfo, _process_info_from_pb

if TYPE_CHECKING:
    from .env import Process

__all__: list[str] = []

# How many StreamProcessOutput attempts in a row may deliver no message before
# a follow fails: the first open and 10 reopens, as in the Go client.
_OUTPUT_ATTEMPTS = 11
# How long a follow stream stays open before the client ends and reopens it,
# below the router's default five-minute route timeout.
_OUTPUT_WINDOW_S = 240.0
# The wait before a reopen doubles from the first value to the second.
_BACKOFF_S = (0.05, 2.0)
_MAX_OFFSET = 2**63 - 1

_STREAM_ENDED = "ate_env_rl: output stream ended before the process exited"

_RESUMABLE_CODES = frozenset(
    {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
        grpc.StatusCode.INTERNAL,
        grpc.StatusCode.ABORTED,
        grpc.StatusCode.CANCELLED,
        grpc.StatusCode.UNKNOWN,
    }
)


@dataclass
class FollowedOutput:
    """What follow_output received: the output and the exit state."""

    stdout: bytearray = field(default_factory=bytearray)
    stderr: bytearray = field(default_factory=bytearray)
    exit: ProcessInfo | None = None
    # The reopens after a failure, the span's ate_env.output_resumes.
    resumes: int = 0


async def follow_output(proc: Process, *, offset: int, span: Any = None) -> FollowedOutput:
    """Follow proc's output from offset on both streams until the exit message.

    After a resumable failure it reopens StreamProcessOutput from the bytes
    received per stream, at most _OUTPUT_ATTEMPTS times in a row without a
    message, waiting 50 ms doubling to 2 s with ±20% jitter. It ends a stream
    itself once the window has passed and the response headers have arrived,
    and reopens it at once. A message or a window end resets the count and
    the wait. asyncio.CancelledError always propagates, and no call gets a
    deadline of its own. When span is set and a reopen after a failure
    happened, span gets ate_env.output_resumes, also when the call fails.
    """
    out = FollowedOutput()
    req = guest_pb2.StreamProcessOutputRequest(
        process_id=proc.id, follow=True, stdout_offset=offset, stderr_offset=offset
    )
    received = 0

    def on_msg(msg: guest_pb2.ProcessOutput) -> bool:
        nonlocal received
        which = msg.WhichOneof("output")
        if which == "stdout":
            out.stdout.extend(msg.stdout)
            req.stdout_offset = min(req.stdout_offset + len(msg.stdout), _MAX_OFFSET)
            received += len(msg.stdout)
        elif which == "stderr":
            out.stderr.extend(msg.stderr)
            req.stderr_offset = min(req.stderr_offset + len(msg.stderr), _MAX_OFFSET)
            received += len(msg.stderr)
        elif which == "exit":
            out.exit = _process_info_from_pb(msg.exit)
            return True
        return False

    min_wait, max_wait = _BACKOFF_S
    failed, wait = 0, min_wait
    try:
        while True:
            progress, window_ended, err = await _attempt(proc, req, on_msg)
            if out.exit is not None:
                return out
            if window_ended:
                failed, wait = 0, min_wait
                continue
            stop = _unresumable(proc, err, received)
            if stop is not None:
                raise stop from err
            if progress:
                failed, wait = 0, min_wait
            else:
                failed += 1
            if failed >= _OUTPUT_ATTEMPTS:
                raise _budget_error(proc, err, failed) from err
            out.resumes += 1
            await asyncio.sleep(_jittered(wait))
            wait = min(wait * 2, max_wait)
    finally:
        if out.resumes:
            set_attributes(span, {"ate_env.output_resumes": out.resumes})


def _closed_channel_error(err: grpc.aio.UsageError | str) -> grpc.aio.AioRpcError:
    """Status a closed channel leaves on an attempt, matching Go."""
    return grpc.aio.AioRpcError(
        grpc.StatusCode.CANCELLED, grpc.aio.Metadata(), grpc.aio.Metadata(), details=str(err)
    )


async def _attempt(
    proc: Process,
    req: guest_pb2.StreamProcessOutputRequest,
    on_msg: Callable[[guest_pb2.ProcessOutput], bool],
) -> tuple[bool, bool, grpc.RpcError | None]:
    """Open one StreamProcessOutput and pass each message to on_msg.

    Returns (progress, window_ended, err): whether a message arrived, whether
    the client ended the stream at its window, and the stream's failure, None
    when it ended or on_msg reported the exit. The client never ends a stream
    before its response headers, because until then ate-env-api may still
    wait for a wake that belongs to this attempt. initial_metadata() also
    resolves, with the call done, for a status without headers: that is the
    call's failure, which the read then reports.
    """
    if proc._env._client._channel.get_state() == grpc.ChannelConnectivity.SHUTDOWN:
        return False, False, _closed_channel_error("Channel is closed.")
    loop = asyncio.get_running_loop()
    try:
        call = proc._stub.StreamProcessOutput(req, metadata=proc._env._metadata())
    except grpc.aio.UsageError as e:
        # The channel closed before the open, as during a backoff: its
        # status, as Go's open of a closed connection reports it.
        return False, False, _closed_channel_error(e)
    window_end = loop.time() + _OUTPUT_WINDOW_S
    headers = asyncio.create_task(call.initial_metadata())
    read: asyncio.Future | None = None
    progress = False
    try:
        while True:
            if read is None:
                read = asyncio.create_task(call.read())
            remaining = window_end - loop.time()
            if remaining > 0:
                await asyncio.wait({read}, timeout=remaining)
            elif not read.done():
                if not headers.done():
                    await asyncio.wait({read, headers}, return_when=asyncio.FIRST_COMPLETED)
                if not read.done() and call.done():
                    await asyncio.wait({read})  # a status: the read reports it
                if not read.done():
                    return progress, True, None
            if not read.done():
                continue
            try:
                msg = read.result()
            except asyncio.CancelledError:
                # Only the read was cancelled: the channel closed under it.
                return progress, False, await _call_error(call)
            except grpc.aio.UsageError as e:
                # Intercepted channels (auth or tracing) run the interceptor
                # chain inside the call task, so a closed channel surfaces here
                # rather than on StreamProcessOutput().
                return progress, False, _closed_channel_error(e)
            except grpc.RpcError as e:
                return progress, False, e
            read = None
            if msg is grpc.aio.EOF:
                return progress, False, None
            progress = True
            if on_msg(msg):
                return progress, False, None
    finally:
        if headers.done() and not headers.cancelled():
            headers.exception()  # retrieved, so asyncio logs nothing
        headers.cancel()
        if read is not None:
            read.cancel()
        call.cancel()


async def _call_error(call) -> grpc.RpcError:
    """The status of a call that ended under a pending read, as an error."""
    return grpc.aio.AioRpcError(
        await call.code(),
        grpc.aio.Metadata(),
        grpc.aio.Metadata(),
        details=await call.details(),
    )


def _unresumable(proc: Process, err: grpc.RpcError | None, received: int) -> BaseException | None:
    """The error that ends a follow after err, or None when a reopen may resume it.

    err None is a stream that ended without an exit message. In order: a
    start failure, a closed channel, NOT_FOUND for the environment (its
    mapped error) or for the process (ProcessLostError), then every code but
    UNAVAILABLE, DEADLINE_EXCEEDED, INTERNAL, ABORTED, CANCELLED and UNKNOWN.
    The caller's cancel never gets here: asyncio.CancelledError propagates.
    """
    mapped = map_rpc_error(err) if err is not None else None
    if isinstance(mapped, SandboxStartError):
        return mapped
    # Closing a channel fails its calls with CANCELLED, which is resumable
    # from a live channel.
    if proc._env._client._channel.get_state() == grpc.ChannelConnectivity.SHUTDOWN:
        return mapped if mapped is not None else RuntimeError(_STREAM_ENDED)
    if err is None:
        return None
    code = err.code()
    if code == grpc.StatusCode.NOT_FOUND:
        details = err.details() or ""
        # The rule of Go's namesEnvironment, so both SDKs agree.
        if "environment" in details.lower() or "actor" in details.lower():
            return mapped
        return ProcessLostError(
            f"process {proc.id} lost after {received} output bytes: {details}",
            sandbox_id=proc.env.id,
            status=f"grpc {code.name}",
            process_id=proc.id,
            received=received,
        )
    if code in _RESUMABLE_CODES:
        return None
    return mapped


def _budget_error(proc: Process, err: grpc.RpcError | None, attempts: int) -> BaseException:
    """The last failure's mapped error, naming the process and the attempts."""
    note = f" (process {proc.id}: {attempts} output stream attempts in a row delivered nothing)"
    if err is None:
        return RuntimeError(_STREAM_ENDED + note)
    # Every resumable code maps to RpcError.
    mapped = map_rpc_error(err)
    return RpcError(f"{mapped}{note}", err.code())


def _jittered(seconds: float) -> float:
    """seconds scaled by a random factor in [0.8, 1.2], so the clients of one
    ate-env-api rollout do not reopen at the same instant."""
    return seconds * random.uniform(0.8, 1.2)
