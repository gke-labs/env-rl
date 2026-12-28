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
import pickle
import threading
from datetime import timedelta

import grpc
import pytest

from ate_env_rl import (
    Client,
    FailedPreconditionError,
    InfrastructureError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    Process,
    ProcessExitedError,
    ProcessLostError,
    ProcessState,
    RpcError,
    SandboxProtocolError,
    SandboxStartError,
    ShellResult,
    Signal,
    follow,
)
from ate_env_rl._gen.ateenv.v1alpha import guest_pb2
from ate_env_rl.runtime.substrate_env_client import SubstrateEnvClientRuntime

from .fakes import FakeProc


async def test_metadata_injected(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1", atespace="team-a")
    await env.start_process(["true"])
    assert fakes.processes.last_env == ("dev1", "team-a")


async def test_missing_metadata_rejected(fake_stack):
    client, _ = fake_stack
    # Bypass the Env handle to call the raw stub without metadata, like a
    # misbehaving client would; the server contract is INVALID_ARGUMENT.
    with pytest.raises(InvalidArgumentError, match="x-env-id header is required"):
        try:
            await client._processes.StartProcess(guest_pb2.StartProcessRequest(command=["true"]))
        except Exception as e:
            from ate_env_rl import map_rpc_error

            raise map_rpc_error(e) from e


async def test_start_process_passthrough(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    proc = await env.start_process(
        ["pytest", "tests/"], cwd="/workspace", env={"CI": "1"}, stdin=True, timeout=90
    )
    assert isinstance(proc, Process)
    assert proc.env is env
    fake = fakes.processes.procs[proc.id]
    assert fake.command == ["pytest", "tests/"]
    assert fake.cwd == "/workspace"
    assert fake.env == {"CI": "1"}
    assert fake.stdin is True
    assert fake.timeout_seconds == 90


async def test_start_process_timeout_timedelta_and_default(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    proc = await env.start_process(["job"], timeout=timedelta(minutes=2))
    assert fakes.processes.procs[proc.id].timeout_seconds == 120
    proc = await env.start_process(["job"])
    assert fakes.processes.procs[proc.id].timeout_seconds is None
    assert fakes.processes.procs[proc.id].stdin is False


async def test_info_missing(fake_stack):
    client, _ = fake_stack
    env = client.env("dev1")
    with pytest.raises(NotFoundError, match='process "nope" not found'):
        await env.process("nope").info()


async def test_info_running_then_exited(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(FakeProc(exit_code=4, running_polls=1))
    proc = await env.start_process(["job"])
    info = await proc.info()
    assert info.state == ProcessState.RUNNING and info.running
    assert info.command == ("job",)
    assert info.pid > 0
    assert info.finished_at is None
    info = await proc.info()
    assert info.state == ProcessState.EXITED and not info.running
    assert info.exit_code == 4
    assert info.started_at is not None and info.started_at.tzinfo is not None
    assert info.finished_at is not None and info.finished_at.tzinfo is not None


async def test_output_follow_yields_chunks_then_exit(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(
        FakeProc(chunks=[("stdout", b"out1"), ("stderr", b"err1"), ("stdout", b"out2")], exit_code=2)
    )
    proc = await env.start_process(["job"])
    outputs = [out async for out in proc.output(follow=True)]
    assert [(o.stdout, o.stderr) for o in outputs[:-1]] == [
        (b"out1", None),
        (None, b"err1"),
        (b"out2", None),
    ]
    assert outputs[-1].exit is not None
    assert outputs[-1].exit.exit_code == 2
    assert outputs[-1].exit.state == ProcessState.EXITED


async def test_output_snapshot_of_running_process_has_no_exit(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(FakeProc(chunks=[("stdout", b"partial")], running_polls=5))
    proc = await env.start_process(["job"])
    outputs = [out async for out in proc.output()]
    assert [o.stdout for o in outputs] == [b"partial"]
    assert all(o.exit is None for o in outputs)


async def test_output_respects_offsets(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(
        FakeProc(chunks=[("stdout", b"abcdef"), ("stderr", b"123456")])
    )
    proc = await env.start_process(["job"])
    outputs = [
        (o.stdout, o.stderr)
        async for o in proc.output(stdout_offset=4, stderr_offset=2)
        if o.exit is None
    ]
    assert outputs == [(b"ef", None), (None, b"3456")]


async def test_output_consumer_break_cancels(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(
        FakeProc(chunks=[("stdout", b"a"), ("stdout", b"b"), ("stdout", b"c")])
    )
    proc = await env.start_process(["job"])
    seen = []
    async for out in proc.output():
        seen.append(out.stdout)
        break
    assert seen == [b"a"]


async def test_wait_skips_output(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(
        FakeProc(chunks=[("stdout", b"lots of output")], exit_code=5, running_polls=3)
    )
    proc = await env.start_process(["job"])
    info = await proc.wait()
    assert info.state == ProcessState.EXITED
    assert info.exit_code == 5


async def test_shell_collects_output_and_exit_code(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(
        FakeProc(
            chunks=[("stdout", b"hello "), ("stderr", b"warn\n"), ("stdout", b"world\n")],
            exit_code=3,
            running_polls=2,
        )
    )
    result = await env.shell("echo hello world; warn", cwd="/w", env={"A": "1"})
    fake = fakes.processes.procs["proc-1"]
    assert fake.command == ["sh", "-c", "echo hello world; warn"]
    assert fake.cwd == "/w" and fake.env == {"A": "1"}
    assert fake.stdin is False
    assert result == ShellResult(stdout="hello world\n", stderr="warn\n", exit_code=3)


async def test_shell_with_stdin(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(FakeProc(echo_stdin=True))
    result = await env.shell("cat", stdin="typed in\n")
    fake = fakes.processes.procs["proc-1"]
    assert fake.stdin is True
    assert bytes(fake.stdin_data) == b"typed in\n"
    assert fake.stdin_closed
    assert result.stdout == "typed in\n"
    assert result.exit_code == 0


async def test_shell_killed_by_signal(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(FakeProc(signal=guest_pb2.SIGNAL_KILL))
    result = await env.shell("sleep 30", timeout=0.5)
    assert result.exit_code == 137
    assert fakes.processes.procs["proc-1"].timeout_seconds == 0.5


async def test_shell_reports_guest_timed_out(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(FakeProc(signal=guest_pb2.SIGNAL_KILL, timed_out=True))
    fakes.processes.next_procs.append(FakeProc(signal=guest_pb2.SIGNAL_KILL))
    result = await env.shell("sleep 30", timeout=0.5)
    assert result.exit_code == 137
    assert result.timed_out is True
    # A guest that predates Process.timed_out does not report it.
    old = await env.shell("sleep 30", timeout=0.5)
    assert old.exit_code == 137
    assert old.timed_out is None


async def test_wait_and_info_report_guest_timed_out(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(FakeProc(signal=guest_pb2.SIGNAL_KILL, timed_out=True))
    proc = await env.start_process(["sleep", "30"], timeout=0.5)
    info = await proc.wait()
    assert info.exit_code == 137
    assert info.timed_out is True
    assert (await proc.info()).timed_out is True


async def test_shell_empty_output(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(FakeProc(chunks=[], exit_code=0))
    result = await env.shell("true")
    assert result == ShellResult(stdout="", stderr="", exit_code=0)


async def test_wait_for_output_eof(fake_stack):
    """WF-28: wait_for_output_eof defaults to False and forwards True across Env, runtime, hooks, and handle."""
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.runtime.base import RuntimeGuestHook
    from ate_env_rl.runtime.mock import MockRuntimeHook
    from ate_env_rl.runtime.substrate_env_client import SubstrateEnvClientRuntime
    from ate_env_rl.types import ExecResult

    client, fakes = fake_stack
    env = client.env("dev1")

    proc_default = await env.start_process(["echo", "a"])
    assert fakes.processes.procs[proc_default.id].wait_for_output_eof is False

    proc_eof = await env.start_process(["echo", "b"], wait_for_output_eof=True)
    assert fakes.processes.procs[proc_eof.id].wait_for_output_eof is True

    await env.shell("echo c")
    assert fakes.processes.procs["proc-3"].wait_for_output_eof is False

    await env.shell("echo d", wait_for_output_eof=True)
    assert fakes.processes.procs["proc-4"].wait_for_output_eof is True

    rt = SubstrateEnvClientRuntime(env=env, env_id="dev1")
    handle = SandboxHandle(
        sandbox_id="dev1",
        endpoint=None,
        task=None,
        run_id="test-wf28",
        backend=None,
        runtime=rt,
    )
    try:
        await handle.exec_async("echo e", wait_for_output_eof=True)
        assert fakes.processes.procs["proc-5"].wait_for_output_eof is True

        await handle.exec_async(["echo", "f"], wait_for_output_eof=True)
        assert fakes.processes.procs["proc-6"].wait_for_output_eof is True

        await handle.exec_async("echo g")
        assert fakes.processes.procs["proc-7"].wait_for_output_eof is False
    finally:
        await rt.close_async()

    # Sync paths use a runtime with its own endpoint/LoopRunner so grpc.aio
    # channels stay bound to LoopRunner's event loop.
    sync_rt = SubstrateEnvClientRuntime(endpoint=client.endpoint, env_id="dev1")
    sync_handle = SandboxHandle(
        sandbox_id="dev1",
        endpoint=client.endpoint,
        task=None,
        run_id="test-wf28-sync",
        backend=None,
        runtime=sync_rt,
    )
    try:
        await asyncio.to_thread(sync_rt.exec, "echo h", wait_for_output_eof=True)
        assert fakes.processes.procs["proc-8"].wait_for_output_eof is True

        await asyncio.to_thread(sync_rt.exec, ["echo", "i"], wait_for_output_eof=True)
        assert fakes.processes.procs["proc-9"].wait_for_output_eof is True

        await asyncio.to_thread(sync_rt.exec, "echo j")
        assert fakes.processes.procs["proc-10"].wait_for_output_eof is False

        await asyncio.to_thread(sync_handle.exec, "echo k", wait_for_output_eof=True)
        assert fakes.processes.procs["proc-11"].wait_for_output_eof is True

        await asyncio.to_thread(sync_handle.exec, ["echo", "l"], wait_for_output_eof=True)
        assert fakes.processes.procs["proc-12"].wait_for_output_eof is True

        await asyncio.to_thread(sync_handle.exec, "echo m")
        assert fakes.processes.procs["proc-13"].wait_for_output_eof is False
    finally:
        await asyncio.to_thread(sync_rt.close)

    # MockRuntimeHook accepts wait_for_output_eof on both sync and default exec_async.
    mock_rt = MockRuntimeHook(sandbox_id="mock-1")
    assert mock_rt.exec("echo m1", wait_for_output_eof=True).exit_code == 0
    assert (await mock_rt.exec_async("echo m2", wait_for_output_eof=True)).exit_code == 0
    assert (await mock_rt.exec_async("echo m3")).exit_code == 0

    # Custom RuntimeGuestHook subclass that accepts wait_for_output_eof via default exec_async.
    seen_flags: list[bool] = []

    class _ModernHook(RuntimeGuestHook):
        def exec(self, command, cwd="", env=None, timeout_s=120.0, *, wait_for_output_eof=False):
            seen_flags.append(wait_for_output_eof)
            return ExecResult(exit_code=0, stdout="ok", stderr="", duration_s=0.0)

        def stream_process(self, argv, cwd="", env=None):
            return iter(())

        def write_file(self, path, content):
            pass

        def read_file_bytes(self, path):
            return b""

    modern = _ModernHook()
    await modern.exec_async("echo x")
    await modern.exec_async("echo y", wait_for_output_eof=True)
    assert seen_flags == [False, True]

    # Legacy RuntimeGuestHook subclass omitting wait_for_output_eof stays compatible
    # when False, and raises TypeError when True.
    class _LegacyHook(RuntimeGuestHook):
        def exec(self, command, cwd="", env=None, timeout_s=120.0):
            return ExecResult(exit_code=0, stdout="legacy", stderr="", duration_s=0.0)

        def stream_process(self, argv, cwd="", env=None):
            return iter(())

        def write_file(self, path, content):
            pass

        def read_file_bytes(self, path):
            return b""

    legacy = _LegacyHook()
    legacy_handle = SandboxHandle(
        sandbox_id="legacy-1",
        endpoint=None,
        task=None,
        run_id="test-wf28-legacy",
        backend=None,
        runtime=legacy,
    )
    assert (await legacy.exec_async("echo a")).stdout == "legacy"
    assert legacy_handle.exec("echo b").stdout == "legacy"
    assert (await legacy_handle.exec_async("echo c")).stdout == "legacy"

    with pytest.raises(TypeError):
        await legacy.exec_async("echo d", wait_for_output_eof=True)
    with pytest.raises(TypeError):
        legacy_handle.exec("echo e", wait_for_output_eof=True)
    with pytest.raises(TypeError):
        await legacy_handle.exec_async("echo f", wait_for_output_eof=True)


async def test_shell_invalid_utf8_replaced(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(FakeProc(chunks=[("stdout", b"ok\xff\xfe")], exit_code=0))
    result = await env.shell("binary")
    assert result.stdout == "ok��"


async def test_concurrent_shells(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    for i in range(5):
        fakes.processes.next_procs.append(
            FakeProc(chunks=[("stdout", f"job-{i}\n".encode())], exit_code=i, running_polls=1)
        )
    results = await asyncio.gather(*(env.shell(f"job {i}") for i in range(5)))
    # StartProcess order over one channel is not guaranteed; match by output.
    assert sorted(r.stdout for r in results) == [f"job-{i}\n" for i in range(5)]
    assert sorted(r.exit_code for r in results) == list(range(5))


async def test_write_input_incremental_and_close(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    proc = await env.start_process(["cat"], stdin=True)
    fake = fakes.processes.procs[proc.id]

    assert await proc.write_input(b"first ") == 6
    assert not fake.stdin_closed
    assert await proc.write_input([b"sec", b"ond"]) == 6

    async def gen():
        yield b" th"
        yield b"ird"

    assert await proc.write_input(gen(), close=True) == 6
    assert bytes(fake.stdin_data) == b"first second third"
    assert fake.stdin_closed

    with pytest.raises(FailedPreconditionError, match="is closed"):
        await proc.write_input(b"late")


async def test_write_input_chunked(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    proc = await env.start_process(["cat"], stdin=True)
    data = bytes(range(256)) * 1024  # 256 KiB: several chunks on the wire
    assert await proc.write_input(data) == len(data)
    assert bytes(fakes.processes.procs[proc.id].stdin_data) == data


async def test_close_input_only(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    proc = await env.start_process(["cat"], stdin=True)
    await proc.close_input()
    fake = fakes.processes.procs[proc.id]
    assert fake.stdin_closed and bytes(fake.stdin_data) == b""


async def test_write_input_without_stdin_rejected(fake_stack):
    client, _ = fake_stack
    env = client.env("dev1")
    proc = await env.start_process(["cat"])
    with pytest.raises(FailedPreconditionError, match="without stdin"):
        await proc.write_input(b"x")


async def test_write_input_rejects_str(fake_stack):
    client, _ = fake_stack
    env = client.env("dev1")
    proc = await env.start_process(["cat"], stdin=True)
    with pytest.raises(TypeError, match="encode it first"):
        await proc.write_input("text")  # type: ignore[arg-type]


async def test_write_input_missing_process(fake_stack):
    client, _ = fake_stack
    env = client.env("dev1")
    with pytest.raises(NotFoundError, match='process "nope" not found'):
        await env.process("nope").write_input(b"x")


async def test_signal_passthrough(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(FakeProc(running_polls=10**9))
    proc = await env.start_process(["server"])
    await proc.signal(Signal.HUP)
    await proc.signal(Signal.USR1)
    assert fakes.processes.procs[proc.id].signals == [guest_pb2.SIGNAL_HUP, guest_pb2.SIGNAL_USR1]
    info = await proc.info()
    assert info.running


async def test_signal_term_then_wait(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(FakeProc(running_polls=10**9))
    proc = await env.start_process(["sleep", "infinity"])
    await proc.signal(Signal.TERM)
    info = await proc.wait()
    assert info.exit_code == 143
    with pytest.raises(ProcessExitedError):
        await proc.signal(Signal.KILL)


async def test_kill_is_idempotent(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(FakeProc(running_polls=10**9))
    proc = await env.start_process(["sleep", "infinity"])
    info = await proc.kill()
    assert info.exit_code == 137
    info = await proc.kill()
    assert info.exit_code == 137


async def test_kill_missing_process(fake_stack):
    client, _ = fake_stack
    env = client.env("dev1")
    with pytest.raises(NotFoundError, match='process "nope" not found'):
        await env.process("nope").kill()


async def test_wait_cancellable(fake_stack):
    client, fakes = fake_stack
    env = client.env("dev1")
    fakes.processes.next_procs.append(FakeProc(hang_follow=True))  # never exits
    proc = await env.start_process(["sleep", "infinity"])
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await proc.wait()


# --- resume of a broken output stream (docs/plans/resumable-exec) ---

_MAX_OFFSET = 2**63 - 1
UNAVAILABLE = {"code": 14, "message": "router: upstream reset"}
NOT_FOUND_PROC = {"code": 5, "message": 'process "proc-1" not found'}
HOLD_WITH_HEADER = {"hold": True, "header": True}


def stdout_then(stdout: str, end: dict) -> dict:
    """An attempt that sends stdout and then ends with end."""
    return {"messages": [{"stdout": stdout}], "end": end}


def exit_with(stdout: str, exit_code: int) -> dict:
    """An attempt that sends stdout, then the exit message."""
    msgs = [{"stdout": stdout}] if stdout else []
    return {"messages": [*msgs, {"exit_code": exit_code}], "end": {"eof": True}}


@pytest.fixture
def fast_resume(monkeypatch):
    """Reopens wait 1 ms at first, backing off to 5 ms."""
    monkeypatch.setattr(follow, "_BACKOFF_S", (0.001, 0.005))


async def test_shell_resumes_from_offsets(fake_stack, fast_resume):
    """RS-18: a break after output reopens with follow and the bytes received
    per stream as offsets, and the result is that of one unbroken stream."""
    client, fakes = fake_stack
    fakes.processes.output_script = [
        {"messages": [{"stdout": "ab"}, {"stderr": "e"}], "end": UNAVAILABLE},
        {"messages": [{"stdout": "c"}, {"exit_code": 2, "timed_out": False}], "end": {"eof": True}},
    ]
    result = await client.env("dev1").shell("x")
    assert result == ShellResult(stdout="abc", stderr="e", exit_code=2, timed_out=False)
    assert fakes.processes.output_offsets() == [[0, 0], [2, 1]]
    assert all(r.follow and r.process_id == "proc-1" for r in fakes.processes.output_reqs)


async def test_shell_first_open_resumes(fake_stack, fast_resume):
    """RS-18: a failed first open reopens with both offsets at 0."""
    client, fakes = fake_stack
    fakes.processes.output_script = [{"end": UNAVAILABLE}, exit_with("a", 0)]
    result = await client.env("dev1").shell("x")
    assert result.stdout == "a" and result.exit_code == 0
    assert fakes.processes.output_offsets() == [[0, 0], [0, 0]]


@pytest.mark.parametrize(
    "end",
    [
        {"code": 14, "message": "upstream request timeout"},
        {"code": 4, "message": "deadline"},
        {"code": 13, "message": "stream terminated by RST_STREAM with error code: INTERNAL_ERROR"},
        {"code": 10, "message": "aborted"},
        {"code": 1, "message": "reset"},
        {"code": 2, "message": "unknown"},
        {"eof": True},
    ],
    ids=["unavailable", "deadline_exceeded", "internal", "aborted", "cancelled", "unknown", "eof"],
)
async def test_shell_resumable_codes(fake_stack, fast_resume, end):
    """RS-19: each resumable code, and a stream without an exit, reopens."""
    client, fakes = fake_stack
    fakes.processes.output_script = [stdout_then("a", end), exit_with("b", 0)]
    result = await client.env("dev1").shell("x")
    assert result.stdout == "ab"
    assert fakes.processes.output_offsets() == [[0, 0], [1, 0]]


@pytest.mark.parametrize(
    "code, want",
    [
        (3, InvalidArgumentError),
        (7, PermissionDeniedError),
        (16, RpcError),
        (9, FailedPreconditionError),
        (8, RpcError),
        (12, RpcError),
        (11, RpcError),
        (15, RpcError),
    ],
)
async def test_shell_non_resumable_codes(fake_stack, fast_resume, code, want):
    """RS-19: every other code raises its mapped error at once."""
    client, fakes = fake_stack
    fakes.processes.output_script = [stdout_then("a", {"code": code, "message": "no"}), exit_with("b", 0)]
    with pytest.raises(want) as exc_info:
        await client.env("dev1").shell("x")
    if want is RpcError:
        assert exc_info.value.code.value[0] == code
    assert len(fakes.processes.output_reqs) == 1


@pytest.mark.parametrize("code", [14, 9])
async def test_shell_start_error_not_resumed(fake_stack, fast_resume, code):
    """RS-19: a SandboxStartError raises at once, whatever its code."""
    client, fakes = fake_stack
    fakes.processes.output_script = [
        {"end": {"code": code, "message": "environment cannot start", "trailer": "crashed"}},
        exit_with("b", 0),
    ]
    with pytest.raises(SandboxStartError) as exc_info:
        await client.env("dev1").shell("x")
    assert exc_info.value.reason == "crashed"
    assert len(fakes.processes.output_reqs) == 1


async def test_shell_cancel_during_resume(fake_stack, monkeypatch):
    """RS-20: asyncio.CancelledError propagates during a stream and during a
    backoff, with no further call."""
    client, fakes = fake_stack
    env = client.env("dev1")
    monkeypatch.setattr(follow, "_BACKOFF_S", (0.001, 0.005))
    fakes.processes.output_script = [
        stdout_then("a", UNAVAILABLE),
        stdout_then("b", {"cancel": True}),
        exit_with("c", 0),
    ]
    task = asyncio.ensure_future(env.shell("x"))
    fakes.processes.on_hold = lambda end: task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(0.02)
    assert len(fakes.processes.output_reqs) == 2

    # A timeout that fires inside a one-second backoff.
    monkeypatch.setattr(follow, "_BACKOFF_S", (1.0, 1.0))
    fakes.processes.output_reqs.clear()
    fakes.processes.output_script = [{"end": UNAVAILABLE}, exit_with("b", 0)]
    loop = asyncio.get_running_loop()
    began = loop.time()
    with pytest.raises((TimeoutError, asyncio.TimeoutError)):
        await asyncio.wait_for(env.shell("x"), 0.1)
    assert loop.time() - began < 0.5
    await asyncio.sleep(0.02)
    assert len(fakes.processes.output_reqs) == 1


async def test_shell_closed_channel_not_resumed(fake_stack, fast_resume):
    """RS-20: a client closed during the stream raises the close's CANCELLED
    error with no reopen."""
    client, fakes = fake_stack
    fakes.processes.output_script = [stdout_then("a", {"close": True}), exit_with("b", 0)]
    fakes.processes.on_hold = lambda end: asyncio.ensure_future(client.close())
    with pytest.raises(RpcError) as exc_info:
        await client.env("dev1").shell("x")
    assert exc_info.value.code == grpc.StatusCode.CANCELLED
    assert "attempts" not in str(exc_info.value)
    assert len(fakes.processes.output_reqs) == 1


async def test_shell_resume_budget(fake_stack, fast_resume):
    """RS-21: 11 attempts without a message raise the last failure's mapped
    type with its code, naming the process and the attempts."""
    client, fakes = fake_stack
    fakes.processes.output_script = [{"end": UNAVAILABLE, "repeat": 11}, exit_with("never", 0)]
    with pytest.raises(RpcError) as exc_info:
        await client.env("dev1").shell("x")
    assert exc_info.value.code == grpc.StatusCode.UNAVAILABLE
    msg = str(exc_info.value)
    assert "proc-1" in msg and "11 " in msg and "router: upstream reset" in msg
    assert len(fakes.processes.output_reqs) == 11


async def test_shell_resume_budget_resets_on_progress(fake_stack, monkeypatch):
    """RS-21: a delivered message resets the count and the wait, so 20 breaks
    each after a message succeed and every gap stays at the first wait."""
    client, fakes = fake_stack
    monkeypatch.setattr(follow, "_BACKOFF_S", (0.02, 1.0))
    script = [stdout_then(f"{i},", UNAVAILABLE) for i in range(20)]
    fakes.processes.output_script = [*script, exit_with("end", 0)]
    result = await client.env("dev1").shell("x")
    assert result.stdout == "".join(f"{i}," for i in range(20)) + "end"
    times = fakes.processes.output_times
    assert len(times) == 21
    for i, (a, b) in enumerate(zip(times, times[1:]), 1):
        assert b - a <= 0.02 * 1.2 + 0.15, f"wait before reopen {i} = {b - a:.3f}s"


async def test_shell_resume_backoff_jitter(fake_stack, monkeypatch):
    """RS-45: each wait before a reopen lies within ±20% of the doubling
    sequence: the jitter's bounds and spread, and the gaps between reopens
    against the sequence 50, 100, 200, 200 ms."""
    draws = [follow._jittered(0.1) for _ in range(1000)]
    assert all(0.08 <= d <= 0.12 for d in draws)
    assert min(draws) <= 0.085 and max(draws) >= 0.115

    client, fakes = fake_stack
    monkeypatch.setattr(follow, "_BACKOFF_S", (0.05, 0.2))
    fakes.processes.output_script = [{"end": UNAVAILABLE, "repeat": 4}, exit_with("", 0)]
    await client.env("dev1").shell("x")
    times = fakes.processes.output_times
    assert len(times) == 5
    for i, want in enumerate([0.05, 0.1, 0.2, 0.2]):
        gap = times[i + 1] - times[i]
        # The gap holds the wait plus one failed call.
        assert want * 0.8 <= gap <= want * 1.2 + 0.05, f"wait {i + 1} = {gap:.3f}s, want ~{want}"


async def test_shell_process_lost(fake_stack, fast_resume):
    """RS-22: a NOT_FOUND for the process raises a retryable ProcessLostError
    with the bytes received, whose message names neither environment nor actor."""
    client, fakes = fake_stack
    fakes.processes.output_script = [
        {"messages": [{"stdout": "abc"}, {"stderr": "de"}], "end": UNAVAILABLE},
        {"end": NOT_FOUND_PROC},
    ]
    with pytest.raises(ProcessLostError) as exc_info:
        await client.env("dev1").shell("x")
    err = exc_info.value
    assert isinstance(err, InfrastructureError) and isinstance(err, NotFoundError)
    assert err.retryable is True
    assert err.received == 5 and err.process_id == "proc-1" and err.sandbox_id == "dev1"
    assert "5 output bytes" in str(err)
    assert "environment" not in str(err).lower() and "actor" not in str(err).lower()
    assert fakes.processes.output_offsets() == [[0, 0], [3, 2]]


async def test_shell_process_lost_empty_details(fake_stack, fast_resume):
    """RS-22: a NOT_FOUND with empty details names neither the environment
    nor the actor, so it raises ProcessLostError."""
    client, fakes = fake_stack
    fakes.processes.output_script = [{"end": {"code": 5, "message": ""}}]
    with pytest.raises(ProcessLostError) as exc_info:
        await client.env("dev1").shell("x")
    assert exc_info.value.process_id == "proc-1" and exc_info.value.received == 0
    assert len(fakes.processes.output_reqs) == 1


async def test_unresumable_not_found_without_details(fake_stack):
    """RS-22: a NOT_FOUND whose details() is None is a lost process."""
    client, _ = fake_stack
    err = grpc.aio.AioRpcError(
        grpc.StatusCode.NOT_FOUND, grpc.aio.Metadata(), grpc.aio.Metadata(), details=None
    )
    got = follow._unresumable(client.env("dev1").process("proc-1"), err, 0)
    assert isinstance(got, ProcessLostError) and got.process_id == "proc-1"


def test_process_lost_error_pickles():
    """RS-22: ProcessLostError keeps its fields across pickle."""
    err = ProcessLostError(
        "process proc-1 lost after 5 output bytes",
        sandbox_id="dev1",
        status="grpc NOT_FOUND",
        process_id="proc-1",
        received=5,
    )
    got = pickle.loads(pickle.dumps(err))
    assert type(got) is ProcessLostError and str(got) == str(err)
    assert (got.sandbox_id, got.status, got.retryable, got.process_id, got.received) == (
        "dev1",
        "grpc NOT_FOUND",
        True,
        "proc-1",
        5,
    )


@pytest.mark.parametrize(
    "message",
    [
        "environment ate-env/dev1 not found",
        "actor ate-env/dev1 not found",
        "Environment ate-env/dev1 not found",
        "ACTOR ate-env/dev1 not found",
    ],
)
async def test_shell_environment_not_found(fake_stack, fast_resume, message):
    """RS-22: a NOT_FOUND naming the environment or the actor raises the
    existing environment error with no reopen."""
    client, fakes = fake_stack
    fakes.processes.output_script = [stdout_then("a", {"code": 5, "message": message})]
    with pytest.raises(NotFoundError, match=message) as exc_info:
        await client.env("dev1").shell("x")
    assert not isinstance(exc_info.value, ProcessLostError)
    assert len(fakes.processes.output_reqs) == 1


async def test_shell_exit_then_failure(fake_stack, fast_resume):
    """RS-23: a failure after the exit message is ignored, with no reopen."""
    client, fakes = fake_stack
    fakes.processes.output_script = [
        {"messages": [{"stdout": "a"}, {"exit_code": 3}], "end": UNAVAILABLE}
    ]
    result = await client.env("dev1").shell("x")
    assert result.stdout == "a" and result.exit_code == 3
    assert len(fakes.processes.output_reqs) == 1


async def test_shell_window_reopens(fake_stack, fast_resume, monkeypatch):
    """RS-24: a follow stream still open once the window has passed is ended
    by the client and reopened at once from the received offsets, outside
    the budget."""
    client, fakes = fake_stack
    window = 0.1
    monkeypatch.setattr(follow, "_OUTPUT_WINDOW_S", window)
    fakes.processes.output_script = [
        stdout_then("a", HOLD_WITH_HEADER),
        {"end": HOLD_WITH_HEADER, "repeat": 12},
        exit_with("b", 0),
    ]
    result = await client.env("dev1").shell("x")
    assert result.stdout == "ab"
    assert fakes.processes.output_offsets() == [[0, 0]] + [[1, 0]] * 13
    await asyncio.sleep(0.01)
    holds = fakes.processes.holds
    assert len(holds) == 13
    # Measured from the arrival of each call: the window starts at the open.
    times = fakes.processes.output_times
    for i, h in enumerate(holds):
        assert h["ended"] - times[i] >= window / 2, f"attempt {i} ended early"


async def test_shell_window_waits_for_headers(fake_stack, fast_resume, monkeypatch):
    """RS-24: the client never ends a stream before its response headers;
    when they arrive after the window, it ends the stream once they arrive."""
    client, fakes = fake_stack
    loop = asyncio.get_running_loop()
    window = 0.02
    monkeypatch.setattr(follow, "_OUTPUT_WINDOW_S", window)
    release = asyncio.Event()
    fakes.processes.output_script = [
        {"end": {"hold": True, "header": True, "header_gate": release}},
        exit_with("a", 0),
    ]
    shell = asyncio.create_task(client.env("dev1").shell("x"))

    async def opened():
        while not fakes.processes.output_reqs:
            await asyncio.sleep(0.001)

    try:
        await asyncio.wait_for(opened(), 10)
        # The client opened the call before the fake saw it, so its window has
        # passed once this sleep returns.
        await asyncio.sleep(window * 2)
        # Freeze the loop clock, so no timer fires from here on: the client can
        # end the first stream only when the headers arrive, and the reopen
        # never reaches its window.
        now = loop.time()

        async def finish():
            release.set()
            await shell
            while not fakes.processes.holds:
                await asyncio.sleep(0)

        with monkeypatch.context() as frozen:
            frozen.setattr(loop, "time", lambda: now)
            done = asyncio.create_task(finish())
            # A thread timer, since loop timers no longer fire.
            watchdog = threading.Timer(10, loop.call_soon_threadsafe, (done.cancel,))
            watchdog.start()
            try:
                await done
            except asyncio.CancelledError:
                pytest.fail("the client did not end the stream once its headers arrived")
            finally:
                watchdog.cancel()
    finally:
        # A failure above can leave the shell call pending; cancel it so the
        # test fails without a pending-task warning.
        if not shell.done():
            shell.cancel()
            await asyncio.gather(shell, return_exceptions=True)
    holds = fakes.processes.holds
    assert len(holds) == 1 and not holds[0]["ended_before_header"]
    assert len(fakes.processes.output_reqs) == 2


async def test_shell_headerless_failure_after_window_counts(fake_stack, fast_resume, monkeypatch):
    """RS-24, RS-21: an attempt that outlives the window and then fails before
    its headers (the route timeout of a silent stream on an older ate-env-api)
    counts against the budget."""
    client, fakes = fake_stack
    monkeypatch.setattr(follow, "_OUTPUT_WINDOW_S", 0.01)
    fakes.processes.output_script = [
        {"end": {"code": 14, "message": "upstream request timeout", "delay": 0.04}, "repeat": 11},
        exit_with("never", 0),
    ]
    with pytest.raises(RpcError) as exc_info:
        await client.env("dev1").shell("x")
    assert exc_info.value.code == grpc.StatusCode.UNAVAILABLE
    assert len(fakes.processes.output_reqs) == 11


async def test_wait_resumes(fake_stack, fast_resume):
    """RS-25, RS-18: wait() reopens with both offsets at 2**63 - 1, where they
    stay (clamped) when output arrives anyway, and returns the exit state."""
    client, fakes = fake_stack
    fakes.processes.output_script = [
        stdout_then("x", UNAVAILABLE),
        {"end": {"eof": True}},
        exit_with("", 4),
    ]
    info = await client.env("dev1").process("p9").wait()
    assert info.exit_code == 4 and info.state == ProcessState.EXITED
    assert fakes.processes.output_offsets() == [[_MAX_OFFSET, _MAX_OFFSET]] * 3
    assert all(r.process_id == "p9" for r in fakes.processes.output_reqs)


async def test_kill_wait_resumes(fake_stack, fast_resume):
    """RS-25: kill() waits through the same resume."""
    client, fakes = fake_stack
    fakes.processes.next_procs.append(FakeProc(running_polls=10**9))
    proc = await client.env("dev1").start_process(["sleep", "infinity"])
    fakes.processes.output_script = [{"end": UNAVAILABLE}, exit_with("", 137)]
    info = await proc.kill()
    assert info.exit_code == 137
    assert fakes.processes.procs[proc.id].signals == [guest_pb2.SIGNAL_KILL]
    assert len(fakes.processes.output_reqs) == 2


async def test_wait_process_lost(fake_stack, fast_resume):
    """RS-25: a NOT_FOUND for the process raises ProcessLostError."""
    client, fakes = fake_stack
    fakes.processes.output_script = [
        {"end": UNAVAILABLE},
        {"end": {"code": 5, "message": 'process "p9" not found'}},
    ]
    with pytest.raises(ProcessLostError) as exc_info:
        await client.env("dev1").process("p9").wait()
    assert exc_info.value.process_id == "p9" and exc_info.value.received == 0


async def test_wait_silent_stream_survives_spaced_breaks(fake_stack, fast_resume, monkeypatch):
    """RS-38: a silent wait survives 15 breaks when each comes after a
    reopened attempt that reached its window end, which resets the budget."""
    client, fakes = fake_stack
    monkeypatch.setattr(follow, "_OUTPUT_WINDOW_S", 0.01)
    script = []
    for _ in range(15):
        script += [{"end": HOLD_WITH_HEADER}, {"end": UNAVAILABLE}]
    fakes.processes.output_script = [*script, exit_with("", 0)]
    info = await client.env("dev1").process("p1").wait()
    assert info.exit_code == 0
    assert len(fakes.processes.output_reqs) == 31


async def test_shell_does_not_retry_start_process(fake_stack, fast_resume):
    """RS-27: shell() sends one StartProcess while the output reopens."""
    client, fakes = fake_stack
    fakes.processes.output_script = [
        {"end": UNAVAILABLE},
        stdout_then("a", UNAVAILABLE),
        exit_with("b", 0),
    ]
    result = await client.env("dev1").shell("x")
    assert result.stdout == "ab"
    assert fakes.processes.start_calls == 1
    assert len(fakes.processes.output_reqs) == 3


async def test_output_does_not_resume(fake_stack, fast_resume):
    """RS-27: the raw output() stream raises a failure with no reopen."""
    client, fakes = fake_stack
    fakes.processes.output_script = [stdout_then("a", UNAVAILABLE), exit_with("b", 0)]
    seen = []
    with pytest.raises(RpcError) as exc_info:
        async for out in client.env("dev1").process("p1").output(follow=True):
            seen.append(out.stdout)
    assert seen == [b"a"]
    assert exc_info.value.code == grpc.StatusCode.UNAVAILABLE
    assert len(fakes.processes.output_reqs) == 1


async def test_shell_closed_channel_during_backoff_not_resumed(fake_stack, monkeypatch):
    """RS-20: a client closed during a backoff raises the close's CANCELLED
    error with no further call."""
    client, fakes = fake_stack
    monkeypatch.setattr(follow, "_BACKOFF_S", (0.2, 0.2))
    fakes.processes.output_script = [{"end": UNAVAILABLE}, exit_with("b", 0)]
    task = asyncio.ensure_future(client.env("dev1").shell("x"))
    await asyncio.sleep(0.1)
    await client.close()
    with pytest.raises(RpcError) as exc_info:
        await task
    assert exc_info.value.code == grpc.StatusCode.CANCELLED
    assert len(fakes.processes.output_reqs) == 1


@pytest.mark.parametrize("kind", ["shell", "wait", "exec_async_string", "exec_async_argv"])
async def test_authenticated_client_closed_during_backoff_not_resumed(
    fake_stack, monkeypatch, kind
):
    """RS-20: an authenticated Client (intercepted channel) closed during a
    backoff raises CANCELLED RpcError in shell/wait and non-retryable
    SandboxProtocolError in exec_async, never raw grpc.aio.UsageError."""
    base_client, fakes = fake_stack
    monkeypatch.setattr(follow, "_BACKOFF_S", (0.2, 0.2))
    auth_client = Client(base_client.endpoint, auth_token="tok")
    try:
        fakes.processes.output_script = [{"end": UNAVAILABLE}, exit_with("b", 0)]
        if kind == "shell":
            coro = auth_client.env("dev1").shell("x")
        elif kind == "wait":
            proc = await auth_client.env("dev1").start_process(["x"])
            coro = proc.wait()
        elif kind == "exec_async_string":
            rt = SubstrateEnvClientRuntime(client=auth_client, env_id="dev1")
            coro = rt.exec_async("x")
        else:
            rt = SubstrateEnvClientRuntime(client=auth_client, env_id="dev1")
            coro = rt.exec_async(["x"])

        task = asyncio.ensure_future(coro)
        await asyncio.sleep(0.1)
        await auth_client.close()
        if kind in ("shell", "wait"):
            with pytest.raises(RpcError) as exc_info:
                await task
            assert exc_info.value.code == grpc.StatusCode.CANCELLED
        else:
            with pytest.raises(SandboxProtocolError) as exc_info:
                await task
            assert exc_info.value.retryable is False
            assert exc_info.value.status == "grpc CANCELLED"
        assert len(fakes.processes.output_reqs) == 1
    finally:
        await auth_client.close()


async def test_intercepted_channel_close_race_during_open_raises_cancelled(fake_stack):
    """RS-20: if an intercepted channel closes after StreamProcessOutput()
    returns and before the interceptor opens the RPC, read.result() catches
    grpc.aio.UsageError and converts it to CANCELLED RpcError."""
    base_client, fakes = fake_stack
    channel_ref: list[grpc.aio.Channel] = []

    class _CloseOnOpen(grpc.aio.UnaryStreamClientInterceptor):
        async def intercept_unary_stream(self, continuation, client_call_details, request):
            await channel_ref[0].close()
            return await continuation(client_call_details, request)

    channel = grpc.aio.insecure_channel(base_client.endpoint, interceptors=[_CloseOnOpen()])
    channel_ref.append(channel)
    client = Client(base_client.endpoint, channel=channel)
    try:
        fakes.processes.output_script = [exit_with("ok", 0)]
        with pytest.raises(RpcError) as exc_info:
            await client.env("dev1").process("proc-1").wait()
        assert exc_info.value.code == grpc.StatusCode.CANCELLED
        assert len(fakes.processes.output_reqs) == 0
    finally:
        await channel.close()
