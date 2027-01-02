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
"""Provider tests against the in-process fake Substrate environment API (clients/python/tests/fakes.py)."""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import re
import sys
import tempfile
import time
import uuid
from pathlib import Path
from types import ModuleType, SimpleNamespace

import grpc
import pytest
from ate_env_rl._gen.ateenv.v1alpha import env_pb2
from ate_env_rl.errors import (
    CommandStartError,
    FailedPreconditionError,
    InfrastructureError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    ProcessExitedError,
    RpcError,
    SandboxLostError,
    SandboxProtocolError,
    SandboxStartError,
    SandboxUnavailableError,
    map_rpc_error,
)
from ate_env_rl.types import (
    EnvironmentInfo,
    EnvironmentStatus,
    GuestProbe,
    ProbeResult,
    ProcessInfo,
    ProcessOutput,
    ProcessState,
)
from hypothesis import given, settings
from hypothesis import strategies as st
from uni_agent.tools.shell import SandboxShell

from uni_agent_substrate import provider as prov
from uni_agent_substrate.provider import AteEnvSandbox, resolve_image

from ._stack import serve_fakes
from .fakes import FakeFileSystemService, FakeProc

PINNED = "registry.example/repo/numpy_final@sha256:" + "a" * 64


async def _noop(*_a, **_kw):
    return None


def _sandbox(fake_client, **kw) -> AteEnvSandbox:
    sb = AteEnvSandbox(image=PINNED, endpoint="fake", **kw)
    import asyncio

    prov._CLIENTS.clear()
    prov._CLIENTS[asyncio.get_running_loop()] = {("fake", "", None): fake_client}
    return sb


def test_resolve_image_requires_digest(tmp_path):
    with pytest.raises(RuntimeError):
        resolve_image("namanjain12/numpy_final:abc", {})
    assert resolve_image(PINNED, {}) == PINNED
    assert resolve_image("namanjain12/numpy_final:abc", {"namanjain12/numpy_final:abc": PINNED}) == PINNED
    assert resolve_image("namanjain12/numpy_final:abc", {"docker.io/namanjain12/numpy_final:abc": PINNED}) == PINNED


async def test_start_creates_pinned_env_and_probes(fake_stack):
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    assert sb.env_id and sb.env_id.startswith("ua-")
    env = fakes.environments.environments[("ate-env", sb.env_id)]
    assert env.template.name.startswith("swe-2c6g-")  # derived template from the digest
    probe = next(iter(fakes.processes.procs.values()))
    assert probe.command == ["true"]
    assert await sb.is_alive()
    await sb.stop()
    assert ("ate-env", sb.env_id) not in fakes.environments.environments
    await sb.stop()  # idempotent


async def test_failed_start_deletes_the_environment(fake_stack):
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=7))  # the wake-up probe fails
    with pytest.raises(RuntimeError):
        await sb.start()
    assert not any(k[1].startswith("ua-") for k in fakes.environments.environments)  # nothing left booked
    assert sb._env is None


def _capacity_error():
    from ate_env_rl.errors import RpcError

    return RpcError(
        "environment ate-env/ua-x did not answer within the wake budget of 2m0s while SUSPENDED (19 attempts): "
        "rpc error: code = Unavailable desc = actor ate-env/ua-x unavailable: no worker has room for the actor",
        grpc.StatusCode.UNAVAILABLE,
    )


async def test_start_waits_for_capacity_then_succeeds(fake_stack, monkeypatch):
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=60)
    monkeypatch.setattr(prov.asyncio, "sleep", _noop)
    calls = {"n": 0}
    real_exec = sb._exec

    async def flaky_exec(argv, **kw):
        calls["n"] += 1
        if calls["n"] <= 2:
            raise _capacity_error()
        return await real_exec(argv, **kw)

    monkeypatch.setattr(sb, "_exec", flaky_exec)
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    assert calls["n"] == 3 and sb.env_id is not None
    live = [k for k in fakes.environments.environments if k[1].startswith("ua-")]
    assert live == [("ate-env", sb.env_id)]  # the two environments that never woke were deleted
    await sb.stop()


async def test_start_gives_up_on_capacity_after_start_wait(fake_stack, monkeypatch):
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=0)

    async def always_full(argv, **kw):
        raise _capacity_error()

    monkeypatch.setattr(sb, "_exec", always_full)
    from ate_env_rl.errors import RpcError

    with pytest.raises(RpcError):
        await sb.start()
    assert not any(k[1].startswith("ua-") for k in fakes.environments.environments)


async def test_start_does_not_retry_non_capacity_errors(fake_stack, monkeypatch):
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=60)
    calls = {"n": 0}

    async def broken(argv, **kw):
        calls["n"] += 1
        raise RuntimeError("guest crashed")

    monkeypatch.setattr(sb, "_exec", broken)
    with pytest.raises(RuntimeError):
        await sb.start()
    assert calls["n"] == 1
    assert not any(k[1].startswith("ua-") for k in fakes.environments.environments)


def _slow_wake_error():
    from ate_env_rl.errors import RpcError

    return RpcError(
        "environment ate-env/ua-x did not answer within the wake budget of 2m0s while RESUMING (17 attempts): "
        "rpc error: code = Unavailable desc = ",
        grpc.StatusCode.UNAVAILABLE,
    )


async def test_slow_wake_keeps_the_same_environment(fake_stack, monkeypatch):
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=60)
    monkeypatch.setattr(prov.asyncio, "sleep", _noop)
    calls = {"n": 0}
    real_exec = sb._exec

    async def slow_exec(argv, **kw):
        calls["n"] += 1
        if calls["n"] <= 2:
            raise _slow_wake_error()
        return await real_exec(argv, **kw)

    monkeypatch.setattr(sb, "_exec", slow_exec)
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    created = len(fakes.environments.environments)
    await sb.start()
    assert calls["n"] == 3
    assert len(fakes.environments.environments) == created + 1  # one environment, probed three times, never deleted
    assert ("ate-env", sb.env_id) in fakes.environments.environments
    await sb.stop()


async def test_slow_wake_gives_up_at_start_wait(fake_stack, monkeypatch):
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=0)

    async def never_wakes(argv, **kw):
        raise _slow_wake_error()

    monkeypatch.setattr(sb, "_exec", never_wakes)
    from ate_env_rl.errors import RpcError

    with pytest.raises(RpcError):
        await sb.start()
    assert not any(k[1].startswith("ua-") for k in fakes.environments.environments)  # deleted on giving up


def _busy_error():
    import grpc
    from ate_env_rl.errors import RpcError

    return RpcError('ate: suspending "ua-x": rpc error: code = Aborted desc = another operation is in progress for this actor',
                    grpc.StatusCode.ABORTED)


async def test_stop_retries_while_the_actor_is_busy(fake_stack, monkeypatch):
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    monkeypatch.setattr(prov.asyncio, "sleep", _noop)
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    env, calls = sb._env, {"n": 0}
    real_delete = env.delete

    async def busy_then_ok():
        calls["n"] += 1
        if calls["n"] <= 2:
            raise _busy_error()
        await real_delete()

    monkeypatch.setattr(env, "delete", busy_then_ok)
    await sb.stop()
    assert calls["n"] == 3
    assert ("ate-env", sb.env_id) not in fakes.environments.environments


async def test_stop_gives_up_after_stop_retry_budget(fake_stack, monkeypatch, caplog):
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env", stop_retry_s=0)
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    env, calls = sb._env, {"n": 0}

    async def always_busy():
        calls["n"] += 1
        raise _busy_error()

    monkeypatch.setattr(env, "delete", always_busy)
    with caplog.at_level("WARNING"):
        await sb.stop()
    assert calls["n"] == 1 and sb._env is None
    assert "delete failed" in caplog.text


async def test_start_gate_bounds_concurrency_and_expires_leases():
    import asyncio

    gate = prov._SandboxCoordinator(limit=2, lease_s=0.05, recheck_s=0.01)
    await gate.acquire("a")
    await gate.acquire("b")
    third = asyncio.create_task(gate.acquire("c"))
    await asyncio.sleep(0)
    assert not third.done() and gate.held() == 2
    await gate.release("a")
    await asyncio.wait_for(third, 1.0)  # released slot handed over
    assert gate.held() == 2
    await asyncio.sleep(0.08)  # leases expire: a crashed holder frees its slot
    assert gate.held() == 0
    await gate.acquire("d")
    assert gate.held() == 1


class _RecordingClient:
    def __init__(self, endpoint, auth_token=None):
        self.auth_token = auth_token

    async def delete(self, env_id, *, atespace):
        pass


async def test_a_custom_token_env_that_is_unset_sends_no_token(monkeypatch):
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "ambient")
    monkeypatch.delenv("MY_TOKEN", raising=False)
    monkeypatch.setattr(prov, "Client", _RecordingClient)
    prov._CLIENTS.clear()
    sb = AteEnvSandbox(image=PINNED, endpoint="fake", auth_token_env="MY_TOKEN")
    assert sb._token is None
    assert prov._client_for("fake", sb._token).auth_token == ""
    coord = prov._SandboxCoordinator(limit=0, lease_s=1, endpoint="fake", token=sb._token, sweep_s=3600)
    coord.abandon("ua-x")
    coord._sweeper.cancel()
    assert await coord.sweep() == 1
    assert coord._client.auth_token == ""
    prov._CLIENTS.clear()


def test_the_token_env_is_stripped(monkeypatch):
    monkeypatch.setenv("MY_TOKEN", "  tok\n")
    assert AteEnvSandbox(image=PINNED, endpoint="fake", auth_token_env="MY_TOKEN")._token == "tok"
    monkeypatch.setenv("MY_TOKEN", " \n")
    assert AteEnvSandbox(image=PINNED, endpoint="fake", auth_token_env="MY_TOKEN")._token is None


class _FakeDeleteClient:
    def __init__(self, fail=None):
        self.deleted, self.fail = [], dict(fail or {})

    async def delete(self, env_id, *, atespace):
        exc = self.fail.get(env_id)
        if exc:
            if isinstance(exc, list):
                if exc:
                    raise exc.pop(0)
            else:
                raise exc
        self.deleted.append((atespace, env_id))


async def test_coordinator_reclaims_expired_and_abandoned_environments():
    import asyncio

    from ate_env_rl.errors import FailedPreconditionError, NotFoundError

    coord = prov._SandboxCoordinator(limit=0, lease_s=1, atespace="ate-env", sweep_s=3600)
    client = coord._client = _FakeDeleteClient(fail={"ua-busy": [_busy_error()], "ua-gone": NotFoundError("gone")})
    coord.track("ua-live", 60)            # owner alive: never touched
    coord.track("ua-stale", 0)            # lease expired: owner never got ready or died
    coord.track("ua-busy", 0)
    coord.track("ua-gone", 0)
    coord.track("ua-kept", 0)
    coord.heartbeat("ua-kept", 60)        # renewed in time
    coord.abandon("ua-failed")            # delete failed in stop(): due immediately
    coord.abandon("ua-crashed")           # CRASHED actor: suspend prerequisite fails for good
    client.fail["ua-crashed"] = FailedPreconditionError("MarkSuspending prerequisite not met")
    coord.untrack("ua-done")              # cleanly deleted by its owner
    await asyncio.sleep(0)
    coord._sweeper.cancel()
    assert await coord.sweep() == 2
    assert sorted(e for _, e in client.deleted) == ["ua-failed", "ua-stale"]
    assert coord.pending() == {"ua-busy": 1}   # mid-operation: retried next round; the CRASHED one was dropped at once
    assert await coord.sweep() == 1 and coord.pending() == {}
    assert "ua-live" in coord._tracked and "ua-kept" in coord._tracked


async def test_coordinator_sweep_bounds_each_delete():
    import asyncio

    class Hanging:
        async def delete(self, env_id, *, atespace):
            await asyncio.sleep(3600)

    coord = prov._SandboxCoordinator(limit=0, lease_s=1, sweep_s=3600, delete_timeout_s=0.01)
    coord._client = Hanging()
    coord.abandon("ua-hang")
    coord._sweeper.cancel()
    assert await asyncio.wait_for(coord.sweep(), 2.0) == 0   # a hung control plane cannot wedge the sweeper
    assert coord.pending() == {"ua-hang": 1}


async def test_coordinator_gate_disabled_when_limit_is_zero():
    coord = prov._SandboxCoordinator(limit=0, lease_s=1)
    await coord.acquire("a")
    await coord.acquire("b")
    assert coord.held() == 0


def test_missing_coordinator_is_logged_once(monkeypatch, caplog):
    import builtins

    real_import = builtins.__import__

    def no_ray(name, *args, **kwargs):
        if name == "ray":
            raise ImportError("no ray here")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", no_ray)
    prov._warn_no_coordinator.cache_clear()
    with caplog.at_level("WARNING"):
        assert prov._coordinator("ua", 4, 1.0, "fake", "ate-env", None) is None
        assert prov._coordinator("ua", 4, 1.0, "fake", "ate-env", None) is None
    assert caplog.text.count("sandbox coordinator unavailable") == 1


def _route_error():
    import grpc
    from ate_env_rl.errors import RpcError

    return RpcError("environment ate-env/ua-x did not answer within the running budget of 20s while RUNNING (7 attempts): "
                    "rpc error: code = Unavailable desc = upstream connect error or disconnect/reset before headers",
                    grpc.StatusCode.UNAVAILABLE)


async def test_exec_retries_a_transient_route_error_at_start(fake_stack, monkeypatch):
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    monkeypatch.setattr(prov.asyncio, "sleep", _noop)
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    env, calls = sb._env, {"n": 0}
    real_start = env.start_process

    async def flaky_start(*a, **kw):
        calls["n"] += 1
        if calls["n"] <= 2:
            raise _route_error()
        return await real_start(*a, **kw)

    monkeypatch.setattr(env, "start_process", flaky_start)
    fakes.processes.next_procs.append(FakeProc(chunks=[("stdout", b"ok\n")], exit_code=0))
    res = await sb._exec(["echo", "ok"])
    assert calls["n"] == 3 and res.exit_code == 0 and res.stdout == "ok\n"

    async def always_down(*a, **kw):
        raise _route_error()

    monkeypatch.setattr(env, "start_process", always_down)
    with pytest.raises(SandboxUnavailableError):
        await sb._exec(["true"])
    await sb.stop()


def test_error_classification():
    from ate_env_rl.errors import RpcError

    assert prov._is_pool_full(_capacity_error()) and not prov._is_slow_wake(_capacity_error())
    assert prov._is_slow_wake(_slow_wake_error()) and not prov._is_pool_full(_slow_wake_error())
    assert prov._is_busy(_busy_error()) and prov._is_busy(RpcError("another operation is in progress for this actor"))
    assert not prov._is_busy(RuntimeError("guest crashed"))
    assert prov._is_transient_route_error(_route_error()) and not prov._is_transient_route_error(_slow_wake_error())


def _fast_exec_clock(monkeypatch, *, factor: float = 100.0) -> None:
    real_monotonic = time.monotonic
    t0 = real_monotonic()
    monkeypatch.setattr(prov, "time", SimpleNamespace(monotonic=lambda: t0 + (real_monotonic() - t0) * factor))


async def test_exec_collects_output_and_exit(fake_stack):
    client, fakes = fake_stack
    sb = _sandbox(client)
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    fakes.processes.next_procs.append(FakeProc(chunks=[("stdout", b"hello "), ("stderr", b"warn"), ("stdout", b"world")], exit_code=3))
    res = await sb.exec(["sh", "-c", "x"], workdir="/testbed", env={"A": "1"}, timeout=10)
    assert (res.exit_code, res.stdout, res.stderr) == (3, "hello world", "warn")
    started = list(fakes.processes.procs.values())[-1]
    assert started.cwd == "/testbed" and started.env == {"A": "1"} and started.timeout_seconds == 10


async def test_exec_reattaches_after_stream_window(fake_stack):
    client, fakes = fake_stack
    sb = _sandbox(client, stream_window_s=0.2)
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    # running_polls keeps the process alive across follow streams; the fake ends a follow
    # stream only after replaying chunks, so a window that expires first forces a re-attach.
    fakes.processes.next_procs.append(FakeProc(chunks=[("stdout", b"part1-"), ("stdout", b"part2")], exit_code=0, hang_follow=True))
    proc_script = fakes.processes.next_procs[-1]

    async def unhang():
        import asyncio

        await asyncio.sleep(0.5)
        proc_script.hang_follow = False

    import asyncio

    asyncio.get_running_loop().create_task(unhang())
    res = await sb.exec(["long"], timeout=10)
    assert res.exit_code == 0
    assert res.stdout.count("part1-") == 1 and res.stdout.endswith("part2")


async def test_exec_timeout_returns_minus_one(fake_stack):
    client, fakes = fake_stack
    sb = _sandbox(client, stream_window_s=0.2)
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    fakes.processes.next_procs.append(FakeProc(hang_follow=True))
    res = await sb.exec(["sleep", "999"], timeout=0.3)
    assert res.exit_code == -1
    proc = list(fakes.processes.procs.values())[-1]
    assert 9 in proc.signals  # killed


async def test_files_roundtrip(fake_stack):
    client, fakes = fake_stack
    sb = _sandbox(client)
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    await sb.write_file("/tmp/dir/a.txt", "héllo")
    assert await sb.read_file("/tmp/dir/a.txt") == "héllo".encode()
    mk = [p for p in fakes.processes.procs.values() if p.command[:2] == ["mkdir", "-p"]]
    assert mk and mk[-1].command[2] == "/tmp/dir"


async def test_shell_persists_state_script(fake_stack):
    client, fakes = fake_stack
    sb = _sandbox(client)
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    shell = await sb.open_shell(cwd="/testbed", env={"FOO": "bar"})
    fakes.processes.next_procs.append(FakeProc(chunks=[("stdout", b"ok")], exit_code=0))
    res = await shell.run("cd src && export X=1", timeout=5)
    assert res.exit_code == 0 and res.stdout == "ok"
    proc = list(fakes.processes.procs.values())[-1]
    assert proc.command[:2] == ["bash", "-c"] and proc.env == {"FOO": "bar"}
    script = proc.command[2]
    assert "cd src && export X=1" in script and "declare -px" in script and "/testbed" in script
    await shell.close()


def test_from_config_rejects_image_mounts():
    from uni_agent.sandbox.base import SandboxConfig

    cfg = SandboxConfig(provider="ate_env", image=PINNED, sandbox_kwargs={"template": "swe-2c6g"})
    sb = AteEnvSandbox.from_config(cfg)
    assert sb.template == "swe-2c6g" and sb.image == PINNED
    assert json.dumps(sb._digests) == "{}"


class _StubRpcError(grpc.RpcError):
    def __init__(self, code: grpc.StatusCode, details: str, trailing: tuple[tuple[str, str], ...] = ()):
        self._code = code
        self._details = details
        self._trailing = trailing

    def code(self):
        return self._code

    def details(self):
        return self._details

    def trailing_metadata(self):
        return self._trailing


def _exit_output(command, exit_code: int = 0):
    async def _output(**_kw):
        yield ProcessOutput(
            exit=ProcessInfo(
                process_id="p1",
                command=tuple(command),
                pid=1,
                state=ProcessState.EXITED,
                exit_code=exit_code,
                started_at=None,
                finished_at=None,
            )
        )

    return _output


def _make_stub_env(*, start_process, read_file_bytes, write_file, status=EnvironmentStatus.RUNNING):
    async def _info():
        return EnvironmentInfo(id="ua-running1", atespace="ate-env", template=None, status=status)

    async def _probe(timeout=None):
        guest = GuestProbe.REACHABLE if status == EnvironmentStatus.RUNNING else GuestProbe.NOT_PROBED
        return ProbeResult(
            status=status,
            crash_reason="",
            guest=guest,
            uid="uid-stub-1",
            guest_boot_id="0" * 32 if guest == GuestProbe.REACHABLE else "",
        )

    async def _is_alive(timeout=None):
        return status not in (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING)

    return SimpleNamespace(
        id="ua-running1",
        atespace="ate-env",
        info=_info,
        probe=_probe,
        is_alive=_is_alive,
        _identity_mismatch=lambda _uid, _boot: (False, False),
        start_process=start_process,
        read_file_bytes=read_file_bytes,
        write_file=write_file,
    )


async def test_ua1_public_exec_and_shell_run_raise_when_actor_running(fake_stack, monkeypatch):
    """UA-1: public exec and shell.run raise lost-sandbox errors even while actor status reads RUNNING."""
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    assert await sb.is_alive() is True

    shell = await sb.open_shell(cwd="/testbed")
    fakes.processes.start_failure = (grpc.StatusCode.FAILED_PRECONDITION, "environment crashed", "crashed")
    assert await sb.is_alive() is True

    with pytest.raises(SandboxLostError) as exc_exec:
        await sb.exec(["echo", "hi"])
    assert exc_exec.value.reason == "crashed" and exc_exec.value.retryable is True
    assert exc_exec.value.sandbox_id == sb.env_id
    assert isinstance(exc_exec.value.__cause__, SandboxStartError)

    with pytest.raises(SandboxLostError) as exc_shell:
        await shell.run("echo hi")
    assert exc_shell.value.reason == "crashed" and exc_shell.value.retryable is True
    assert exc_shell.value.sandbox_id == sb.env_id
    assert isinstance(exc_shell.value.__cause__, SandboxStartError)

    fakes.processes.start_failure = None
    env = sb._env
    monkeypatch.setattr(prov.asyncio, "sleep", _noop)

    for err in (
        RpcError("upstream connect error", grpc.StatusCode.UNAVAILABLE),
        NotFoundError(f'environment "{sb.env_id}" not found'),
        NotFoundError(f"actor ate-env/{sb.env_id} not found"),
    ):
        async def fail_start(*_a, _err=err, **_kw):
            raise _err

        monkeypatch.setattr(env, "start_process", fail_start)
        assert await sb.is_alive() is True
        with pytest.raises(SandboxUnavailableError) as e_exec:
            await sb.exec(["echo", "hi"])
        assert e_exec.value.sandbox_id == sb.env_id
        with pytest.raises(SandboxUnavailableError) as e_shell:
            await shell.run("echo hi")
        assert e_shell.value.sandbox_id == sb.env_id

    async def fail_stream_start(command, **_kw):
        async def _output(**_okw):
            if False:
                yield None
            raise RpcError("stream reset", grpc.StatusCode.UNAVAILABLE)

        return SimpleNamespace(output=_output, signal=_noop)

    monkeypatch.setattr(env, "start_process", fail_stream_start)
    assert await sb.is_alive() is True
    with pytest.raises(SandboxUnavailableError):
        await sb.exec(["echo", "hi"])
    with pytest.raises(SandboxUnavailableError):
        await shell.run("echo hi")
    await sb.stop()


async def test_ua1_exec_maps_lost_sandbox_via_guest_infra_error(fake_stack, monkeypatch):
    """UA-1: exec maps EnvError variants via guest_infra_error and excludes ProcessExitedError."""
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    monkeypatch.setattr(prov.asyncio, "sleep", _noop)
    env = sb._env
    assert await sb.is_alive() is True

    cases = [
        (NotFoundError(f'environment "{sb.env_id}" not found'), SandboxUnavailableError, True),
        (NotFoundError(f"actor ate-env/{sb.env_id} not found"), SandboxUnavailableError, True),
        (RpcError("unavailable", grpc.StatusCode.UNAVAILABLE), SandboxUnavailableError, True),
        (RpcError("deadline", grpc.StatusCode.DEADLINE_EXCEEDED), SandboxUnavailableError, True),
        (RpcError("internal", grpc.StatusCode.INTERNAL), SandboxUnavailableError, True),
        (RpcError("stream broken", grpc.StatusCode.INTERNAL), SandboxUnavailableError, True),
        (RpcError("creating stdout log: no space left on device", grpc.StatusCode.INTERNAL), SandboxUnavailableError, True),
        (RpcError("aborted", grpc.StatusCode.ABORTED), SandboxUnavailableError, True),
        (RpcError("not found", grpc.StatusCode.NOT_FOUND), SandboxUnavailableError, True),
        (
            map_rpc_error(_StubRpcError(grpc.StatusCode.FAILED_PRECONDITION, "crashed", (("ate-env-start-failure", "crashed"),))),
            SandboxLostError,
            True,
        ),
        (InvalidArgumentError("bad cmd"), SandboxProtocolError, False),
        (PermissionDeniedError("denied"), SandboxProtocolError, False),
        (FailedPreconditionError("not ready"), SandboxProtocolError, False),
        (NotFoundError('process "p1" not found'), CommandStartError, False),
        (RpcError("quota exceeded", grpc.StatusCode.RESOURCE_EXHAUSTED), SandboxProtocolError, False),
    ]
    for raw_exc, expected_cls, expected_retryable in cases:
        async def fail_start(*_a, _exc=raw_exc, **_kw):
            raise _exc

        monkeypatch.setattr(env, "start_process", fail_start)
        with pytest.raises(expected_cls) as exc_info:
            await sb.exec(["echo", "hi"])
        assert exc_info.value.retryable is expected_retryable
        assert exc_info.value.sandbox_id == sb.env_id
        if expected_cls is SandboxLostError:
            assert exc_info.value.reason == "crashed"

    async def fail_exited(*_a, **_kw):
        raise ProcessExitedError('process "p1" has exited')

    monkeypatch.setattr(env, "start_process", fail_exited)
    with pytest.raises(ProcessExitedError):
        await sb._exec(["echo", "hi"])
    res = await sb.exec(["echo", "hi"])
    assert res.exit_code == 127 and "has exited" in res.stderr

    shell = await sb.open_shell(cwd="/testbed")
    for passthrough_exc, needle in (
        (
            RpcError("starting process: chdir /missing: no such file or directory", grpc.StatusCode.INTERNAL),
            "starting process:",
        ),
        (
            RpcError(
                "maximum concurrent processes limit reached (10); wait for running processes to exit or signal them",
                grpc.StatusCode.RESOURCE_EXHAUSTED,
            ),
            "maximum concurrent processes limit reached",
        ),
    ):
        async def fail_passthrough(*_a, _exc=passthrough_exc, **_kw):
            raise _exc

        monkeypatch.setattr(env, "start_process", fail_passthrough)
        # Internal _exec without passthrough maps to InfrastructureError (for start()/mkdir probes).
        with pytest.raises(InfrastructureError):
            await sb._exec(["echo", "hi"])
        with pytest.raises(RpcError) as raw_exc:
            await sb._exec(["echo", "hi"], allow_process_start_passthrough=True)
        assert not isinstance(raw_exc.value, InfrastructureError)

        res_alive = await sb.exec(["echo", "hi"])
        assert res_alive.exit_code == 127 and needle in res_alive.stderr
        res_shell = await shell.run("echo hi")
        assert res_shell.exit_code == 127 and needle in res_shell.stderr

        with monkeypatch.context() as mp:
            async def dead_is_alive():
                return False

            mp.setattr(sb, "is_alive", dead_is_alive)
            with pytest.raises(RpcError, match=needle):
                await sb.exec(["echo", "hi"])
            with pytest.raises(RpcError, match=needle):
                await shell.run("echo hi")
    await sb.stop()


async def test_ua1_exec_failed_or_timed_out_in_live_sandbox_is_a_result(fake_stack, monkeypatch):
    """UA-1: non-zero exit codes and in-guest command timeouts return results without raising InfrastructureError."""
    client, fakes = fake_stack
    sb = _sandbox(client, stream_window_s=0.05)
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    shell = await sb.open_shell(cwd="/testbed")

    for code in (2, 127):
        fakes.processes.next_procs.append(FakeProc(chunks=[("stderr", b"boom")], exit_code=code))
        res = await sb.exec(["false"])
        assert res.exit_code == code and res.stderr == "boom"

        fakes.processes.next_procs.append(FakeProc(chunks=[("stderr", b"boom")], exit_code=code))
        sres = await shell.run("false")
        assert sres.exit_code == code and sres.stderr == "boom"

    with monkeypatch.context() as mp:
        _fast_exec_clock(mp)
        fakes.processes.next_procs.append(FakeProc(hang_follow=True))
        tres = await sb.exec(["sleep", "99"], timeout=0.15)
        assert tres.exit_code == -1

        fakes.processes.next_procs.append(FakeProc(hang_follow=True))
        tsres = await shell.run("sleep 99", timeout=0.15)
        assert tsres.exit_code == -1

        fakes.processes.next_procs.append(FakeProc(hang_follow=True))
        wrapped_res = await SandboxShell(shell).run("sleep 99", timeout=0.15)
        assert wrapped_res.timed_out is False and wrapped_res.exit_code == -1
    await sb.stop()


async def test_ua2_file_ops_map_lost_sandbox_via_guest_infra_error(fake_stack, tmp_path, monkeypatch):
    """UA-2: read_file, write_file, upload_file, and download_file map lost-sandbox and protocol errors."""
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    monkeypatch.setattr(prov.asyncio, "sleep", _noop)
    local_in = tmp_path / "in.txt"
    local_in.write_bytes(b"hello")
    local_out = tmp_path / "out.txt"

    # Crashed trailer through the real gRPC stack across all four file operations.
    fakes.filesystem.start_failure = (grpc.StatusCode.FAILED_PRECONDITION, "environment crashed", "crashed")
    with pytest.raises(SandboxLostError) as e_read:
        await sb.read_file("/tmp/a.txt")
    assert e_read.value.reason == "crashed" and e_read.value.sandbox_id == sb.env_id
    with pytest.raises(SandboxLostError) as e_dl:
        await sb.download_file("/tmp/a.txt", local_out)
    assert e_dl.value.reason == "crashed" and e_dl.value.sandbox_id == sb.env_id
    with pytest.raises(SandboxLostError) as e_write_root:
        await sb.write_file("/a.txt", "data")
    assert e_write_root.value.reason == "crashed" and e_write_root.value.sandbox_id == sb.env_id
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    with pytest.raises(SandboxLostError) as e_write_nested:
        await sb.write_file("/tmp/dir/a.txt", "data")
    assert e_write_nested.value.reason == "crashed" and e_write_nested.value.sandbox_id == sb.env_id
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    with pytest.raises(SandboxLostError) as e_ul:
        await sb.upload_file(local_in, "/tmp/dir/a.txt")
    assert e_ul.value.reason == "crashed" and e_ul.value.sandbox_id == sb.env_id
    fakes.filesystem.start_failure = None

    # Crashed on mkdir inside write_file / upload_file with a nested parent.
    fakes.processes.start_failure = (grpc.StatusCode.FAILED_PRECONDITION, "environment crashed", "crashed")
    with pytest.raises(SandboxLostError) as e_mk_write:
        await sb.write_file("/tmp/dir/a.txt", "data")
    assert e_mk_write.value.reason == "crashed"
    with pytest.raises(SandboxLostError) as e_mk_ul:
        await sb.upload_file(local_in, "/tmp/dir/a.txt")
    assert e_mk_ul.value.reason == "crashed"
    fakes.processes.start_failure = None

    env = sb._env
    cases = [
        (NotFoundError(f'environment "{sb.env_id}" not found'), SandboxUnavailableError, True),
        (NotFoundError(f"actor ate-env/{sb.env_id} not found"), SandboxUnavailableError, True),
        (RpcError("unavailable", grpc.StatusCode.UNAVAILABLE), SandboxUnavailableError, True),
        (RpcError("deadline", grpc.StatusCode.DEADLINE_EXCEEDED), SandboxUnavailableError, True),
        (RpcError("internal", grpc.StatusCode.INTERNAL), SandboxUnavailableError, True),
        (RpcError("aborted", grpc.StatusCode.ABORTED), SandboxUnavailableError, True),
        (InvalidArgumentError("bad path"), SandboxProtocolError, False),
        (PermissionDeniedError("outside root"), SandboxProtocolError, False),
        (FailedPreconditionError("wrong state"), SandboxProtocolError, False),
    ]
    for raw_exc, expected_cls, expected_retryable in cases:
        async def fail_read(_path, _exc=raw_exc):
            raise _exc

        async def fail_write(_path, _data, _exc=raw_exc):
            raise _exc

        monkeypatch.setattr(env, "read_file_bytes", fail_read)
        monkeypatch.setattr(env, "write_file", fail_write)

        for op, needs_mkdir in (
            (lambda: sb.read_file("/tmp/a.txt"), False),
            (lambda: sb.download_file("/tmp/a.txt", local_out), False),
            (lambda: sb.write_file("/a.txt", "data"), False),
            (lambda: sb.write_file("/tmp/dir/a.txt", "data"), True),
            (lambda: sb.upload_file(local_in, "/tmp/dir/a.txt"), True),
        ):
            if needs_mkdir:
                fakes.processes.next_procs.append(FakeProc(exit_code=0))
            with pytest.raises(expected_cls) as exc_info:
                await op()
            assert exc_info.value.retryable is expected_retryable
            assert exc_info.value.sandbox_id == sb.env_id

    async def fail_exited(*_a, **_kw):
        raise ProcessExitedError('process "p1" has exited')

    monkeypatch.setattr(env, "read_file_bytes", fail_exited)
    monkeypatch.setattr(env, "write_file", fail_exited)
    with pytest.raises(ProcessExitedError):
        await sb.read_file("/tmp/a.txt")
    with pytest.raises(ProcessExitedError):
        await sb.write_file("/a.txt", "data")

    for msg in (
        'failed to open file "/tmp": is a directory',
        'failed to read file "/x": io error',
        'failed to create file "/ro/x": read-only file system',
    ):
        async def fail_guest_fs_read(_path, _msg=msg):
            raise RpcError(_msg, grpc.StatusCode.INTERNAL)

        async def fail_guest_fs_write(_path, _data, _msg=msg):
            raise RpcError(_msg, grpc.StatusCode.INTERNAL)

        monkeypatch.setattr(env, "read_file_bytes", fail_guest_fs_read)
        monkeypatch.setattr(env, "write_file", fail_guest_fs_write)
        with pytest.raises(RpcError) as r_err:
            await sb.read_file("/x")
        assert not isinstance(r_err.value, InfrastructureError)
        with pytest.raises(RpcError) as w_err:
            await sb.write_file("/x", "data")
        assert not isinstance(w_err.value, InfrastructureError)

    async def fail_transport_internal_read(_path):
        raise RpcError("stream broken", grpc.StatusCode.INTERNAL)

    async def fail_transport_internal_write(_path, _data):
        raise RpcError("stream broken", grpc.StatusCode.INTERNAL)

    monkeypatch.setattr(env, "read_file_bytes", fail_transport_internal_read)
    monkeypatch.setattr(env, "write_file", fail_transport_internal_write)
    with pytest.raises(SandboxUnavailableError) as r_unavail:
        await sb.read_file("/x")
    assert r_unavail.value.retryable is True
    with pytest.raises(SandboxUnavailableError) as w_unavail:
        await sb.write_file("/x", "data")
    assert w_unavail.value.retryable is True

    # Guest filesystem PermissionDeniedError and InvalidArgumentError path rejections stay non-infrastructure,
    # while API-level rejections map to SandboxProtocolError(retryable=False).
    for guest_exc in (
        PermissionDeniedError('access denied: path "../secret" is outside sandbox root directory "/workspace"'),
        PermissionDeniedError('permission denied reading "/root/.ssh/id_rsa"'),
        PermissionDeniedError('permission denied opening "/ro/x": permission denied'),
        InvalidArgumentError("file path cannot be empty"),
        InvalidArgumentError("seek_offset cannot be negative"),
        InvalidArgumentError("no file data received"),
        InvalidArgumentError("expected_sha256 must be 64 lowercase hexadecimal characters"),
        InvalidArgumentError("cannot overwrite sandbox root directory"),
        InvalidArgumentError("target path is a directory"),
        FailedPreconditionError("target path is not a regular file or directory"),
    ):
        async def fail_guest_fs_exc(*_a, _exc=guest_exc, **_kw):
            raise _exc

        monkeypatch.setattr(env, "read_file_bytes", fail_guest_fs_exc)
        monkeypatch.setattr(env, "write_file", fail_guest_fs_exc)
        with pytest.raises(type(guest_exc)) as r_raw:
            await sb.read_file("/x")
        assert not isinstance(r_raw.value, InfrastructureError)
        with pytest.raises(type(guest_exc)) as w_raw:
            await sb.write_file("/x", "data")
        assert not isinstance(w_raw.value, InfrastructureError)

    for proto_exc in (
        PermissionDeniedError("token rejected"),
        InvalidArgumentError("bad env id"),
        FailedPreconditionError("wrong state"),
    ):
        async def fail_proto_exc(*_a, _exc=proto_exc, **_kw):
            raise _exc

        monkeypatch.setattr(env, "read_file_bytes", fail_proto_exc)
        monkeypatch.setattr(env, "write_file", fail_proto_exc)
        with pytest.raises(SandboxProtocolError) as r_proto:
            await sb.read_file("/x")
        assert r_proto.value.retryable is False
        with pytest.raises(SandboxProtocolError) as w_proto:
            await sb.write_file("/x", "data")
        assert w_proto.value.retryable is False
    await sb.stop()


async def test_ua2_read_missing_file_with_actor_in_path_stays_not_found(tmp_path, monkeypatch):
    """UA-2: guest missing-file NotFoundError stays NotFoundError even when path contains actor or environment."""

    class _GuestFormatFS(FakeFileSystemService):
        async def ReadFile(self, request, context):
            await context.abort(grpc.StatusCode.NOT_FOUND, f"file {json.dumps(request.path)} not found")

    async with serve_fakes(fs_servicer=_GuestFormatFS()) as (client, fakes):
        sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
        fakes.processes.next_procs.append(FakeProc(exit_code=0))
        await sb.start()

        for missing_path in (
            "/testbed/factory.py",
            "/workspace/environment/cfg.py",
            '/tmp/my"actor.py',
        ):
            with pytest.raises(NotFoundError) as exc_info:
                await sb.read_file(missing_path)
            assert not isinstance(exc_info.value, InfrastructureError)

            with pytest.raises(NotFoundError) as dl_exc:
                await sb.download_file(missing_path, tmp_path / "missing.py")
            assert not isinstance(dl_exc.value, InfrastructureError)

        for lost_msg in (f"actor ate-env/{sb.env_id} not found", f'environment "{sb.env_id}" not found'):
            async def fail_lost(_path, _msg=lost_msg):
                raise NotFoundError(_msg)

            monkeypatch.setattr(sb._env, "read_file_bytes", fail_lost)
            with pytest.raises(SandboxUnavailableError):
                await sb.read_file("/testbed/factory.py")
        await sb.stop()


async def test_ua3_no_second_call_after_crashed_start_error(fake_stack, monkeypatch):
    """UA-3: zero retries and zero sleeps after SandboxStartError(reason='crashed') on start or stream."""
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()

    sleeps: list[float] = []

    async def record_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(prov.asyncio, "sleep", record_sleep)

    # Path 1: start_process returns ate-env-start-failure: crashed via real gRPC stack.
    fakes.processes.start_failure = (grpc.StatusCode.FAILED_PRECONDITION, "environment crashed", "crashed")
    env = sb._env
    real_start_process = env.start_process
    start_calls = {"n": 0}

    async def counted_start(*a, **kw):
        start_calls["n"] += 1
        return await real_start_process(*a, **kw)

    monkeypatch.setattr(env, "start_process", counted_start)
    with pytest.raises(SandboxLostError) as exc_start:
        await sb.exec(["echo", "hi"])
    assert exc_start.value.reason == "crashed"
    assert start_calls["n"] == 1
    assert sleeps == []

    # Path 2: proc.output raises SandboxStartError(reason="crashed").
    fakes.processes.start_failure = None
    stream_calls = {"n": 0}

    async def stream_crashes(*_a, **_kw):
        async def _output(**_okw):
            stream_calls["n"] += 1
            if False:
                yield None
            raise SandboxStartError("environment crashed", reason="crashed")

        return SimpleNamespace(output=_output, signal=_noop)

    monkeypatch.setattr(env, "start_process", stream_crashes)
    with pytest.raises(SandboxLostError) as exc_stream:
        await sb.exec(["echo", "hi"])
    assert exc_stream.value.reason == "crashed"
    assert stream_calls["n"] == 1
    assert sleeps == []
    await sb.stop()


async def test_ua3_transient_route_and_stream_retry_bounds(fake_stack, monkeypatch):
    """UA-3: transient route errors cap at 3 attempts (5s+10s) and stream reattaches cap at 3 retries (2s+4s+6s)."""
    client, fakes = fake_stack
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()

    sleeps: list[float] = []

    async def record_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(prov.asyncio, "sleep", record_sleep)
    env = sb._env

    start_calls = {"n": 0}

    async def always_route_error(*_a, **_kw):
        start_calls["n"] += 1
        raise _route_error()

    monkeypatch.setattr(env, "start_process", always_route_error)
    with pytest.raises(SandboxUnavailableError):
        await sb.exec(["true"])
    assert start_calls["n"] == 3
    assert sleeps == [5.0, 10.0]

    sleeps.clear()
    stream_calls = {"n": 0}

    async def stream_always_unavailable(*_a, **_kw):
        async def _output(**_okw):
            stream_calls["n"] += 1
            if False:
                yield None
            raise RpcError("stream dropped", grpc.StatusCode.UNAVAILABLE)

        return SimpleNamespace(output=_output, signal=_noop)

    monkeypatch.setattr(env, "start_process", stream_always_unavailable)
    with pytest.raises(SandboxUnavailableError):
        await sb.exec(["true"])
    assert stream_calls["n"] == 4
    assert sleeps == [2.0, 4.0, 6.0]
    await sb.stop()


async def test_ua4_start_raises_infrastructure_error_on_lost_sandbox(fake_stack, monkeypatch):
    """UA-4: start maps crashed, deleted, being-deleted, unreachable, and probe timeout to InfrastructureError."""
    client, fakes = fake_stack
    monkeypatch.setattr(prov.asyncio, "sleep", _noop)

    # 1. Crashed during readiness probe (zero retries even with start_wait_s=60).
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=60)
    fakes.processes.start_failure = (grpc.StatusCode.FAILED_PRECONDITION, "environment crashed", "crashed")
    real_create = client.create
    crashed_start_calls = {"n": 0}

    async def create_counting_start(*a, **kw):
        env = await real_create(*a, **kw)
        real_start_process = env.start_process

        async def counted_start(*sa, **skw):
            crashed_start_calls["n"] += 1
            return await real_start_process(*sa, **skw)

        monkeypatch.setattr(env, "start_process", counted_start)
        return env

    with monkeypatch.context() as mp:
        mp.setattr(client, "create", create_counting_start)
        with pytest.raises(SandboxStartError) as exc_crash:
            await sb.start()
    assert exc_crash.value.reason == "crashed"
    assert crashed_start_calls["n"] == 1
    assert sb._env is None and not any(k[1].startswith("ua-") for k in fakes.environments.environments)
    fakes.processes.start_failure = None

    # 1b. Crashed trailer + capacity marker still fails fast with zero retries and zero sleeps.
    sleeps: list[float] = []

    async def record_start_sleep(seconds):
        sleeps.append(seconds)

    with monkeypatch.context() as mp:
        mp.setattr(prov.asyncio, "sleep", record_start_sleep)
        sb_cap = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=60)
        fakes.processes.start_failure = (
            grpc.StatusCode.UNAVAILABLE,
            "actor failed: no worker has room for the actor",
            "crashed",
        )
        cap_start_calls = {"n": 0}

        async def create_counting_cap(*a, **kw):
            env = await real_create(*a, **kw)
            real_start_process = env.start_process

            async def counted_start(*sa, **skw):
                cap_start_calls["n"] += 1
                return await real_start_process(*sa, **skw)

            mp.setattr(env, "start_process", counted_start)
            return env

        mp.setattr(client, "create", create_counting_cap)
        with pytest.raises(SandboxStartError) as exc_cap_crash:
            await sb_cap.start()
    assert exc_cap_crash.value.reason == "crashed"
    assert cap_start_calls["n"] == 1
    assert sleeps == []
    assert sb_cap._env is None and not any(k[1].startswith("ua-") for k in fakes.environments.environments)
    fakes.processes.start_failure = None

    # 2. Deleted, being deleted, unreachable, or starting-process INTERNAL during readiness probe (runs real sb._exec).
    for raw_exc in (
        NotFoundError('environment "ua-x" not found'),
        NotFoundError("environment ate-env/ua-x is being deleted"),
        RpcError("upstream unavailable", grpc.StatusCode.UNAVAILABLE),
        RpcError("deadline exceeded", grpc.StatusCode.DEADLINE_EXCEEDED),
        RpcError('starting process: exec: "true": executable file not found', grpc.StatusCode.INTERNAL),
    ):
        sb = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=60)

        async def create_failing_probe(*a, _exc=raw_exc, **kw):
            env = await real_create(*a, **kw)

            async def fail_start(*_sa, **_skw):
                raise _exc

            monkeypatch.setattr(env, "start_process", fail_start)
            return env

        with monkeypatch.context() as mp:
            mp.setattr(client, "create", create_failing_probe)
            with pytest.raises(SandboxUnavailableError) as exc_unavail:
                await sb.start()
        assert exc_unavail.value.sandbox_id == sb.env_id
        assert sb._env is None and not any(k[1].startswith("ua-") for k in fakes.environments.environments)

    # 2b. Pool-full and slow-wake markers injected at env.start_process still retry through real _exec,
    # and raise mapped SandboxUnavailableError once start_wait_s expires.
    pool_full_attempts = {"n": 0}
    sb_pool = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=60)

    async def create_pool_full_then_ok(*a, **kw):
        env = await real_create(*a, **kw)
        real_sp = env.start_process

        async def pool_full_sp(*sa, **skw):
            pool_full_attempts["n"] += 1
            if pool_full_attempts["n"] <= 2:
                raise _capacity_error()
            return await real_sp(*sa, **skw)

        monkeypatch.setattr(env, "start_process", pool_full_sp)
        return env

    with monkeypatch.context() as mp:
        mp.setattr(client, "create", create_pool_full_then_ok)
        fakes.processes.next_procs.append(FakeProc(exit_code=0))
        await sb_pool.start()
    assert pool_full_attempts["n"] == 3 and sb_pool.env_id is not None
    assert [k for k in fakes.environments.environments if k[1].startswith("ua-")] == [("ate-env", sb_pool.env_id)]
    await sb_pool.stop()

    slow_wake_attempts = {"n": 0}
    seen_env_ids: set[str] = set()
    sb_wake = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=60)

    async def create_slow_wake_then_ok(*a, **kw):
        env = await real_create(*a, **kw)
        seen_env_ids.add(env.id)
        real_sp = env.start_process

        async def slow_wake_sp(*sa, **skw):
            slow_wake_attempts["n"] += 1
            if slow_wake_attempts["n"] <= 2:
                raise _slow_wake_error()
            return await real_sp(*sa, **skw)

        monkeypatch.setattr(env, "start_process", slow_wake_sp)
        return env

    with monkeypatch.context() as mp:
        mp.setattr(client, "create", create_slow_wake_then_ok)
        fakes.processes.next_procs.append(FakeProc(exit_code=0))
        await sb_wake.start()
    assert slow_wake_attempts["n"] == 3 and len(seen_env_ids) == 1
    await sb_wake.stop()

    for expired_err in (_capacity_error(), _slow_wake_error()):
        sb_exp = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=0)

        async def create_always_cap(*a, _err=expired_err, **kw):
            env = await real_create(*a, **kw)

            async def always_cap_sp(*_sa, **_skw):
                raise _err

            monkeypatch.setattr(env, "start_process", always_cap_sp)
            return env

        with monkeypatch.context() as mp:
            mp.setattr(client, "create", create_always_cap)
            with pytest.raises(SandboxUnavailableError) as exp_exc:
                await sb_exp.start()
        assert exp_exc.value.sandbox_id
        assert sb_exp._env is None and not any(k[1].startswith("ua-") for k in fakes.environments.environments)

    # 3. Startup readiness probe timeout becomes SandboxUnavailableError, not raw TimeoutError.
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env", runtime_timeout=0.1, start_wait_s=60, stream_window_s=0.05)
    fakes.processes.next_procs.append(FakeProc(hang_follow=True))
    with monkeypatch.context() as mp:
        _fast_exec_clock(mp)
        with pytest.raises(SandboxUnavailableError) as exc_to:
            await sb.start()
    assert exc_to.value.sandbox_id
    assert sb._env is None and not any(k[1].startswith("ua-") for k in fakes.environments.environments)

    # 4. create() errors map without applying guest-call heuristics.
    for create_exc, expected_cls, expected_retryable, expected_reason in (
        (NotFoundError("actor template 'missing' not found"), SandboxStartError, False, None),
        (InvalidArgumentError("bad template"), SandboxStartError, False, None),
        (PermissionDeniedError("denied"), SandboxStartError, False, None),
        (FailedPreconditionError("bad state"), SandboxStartError, False, None),
        (RpcError("unavailable", grpc.StatusCode.UNAVAILABLE), SandboxUnavailableError, True, None),
        (RpcError("unauthenticated", grpc.StatusCode.UNAUTHENTICATED), SandboxStartError, False, None),
        (SandboxStartError("crashed", reason="crashed"), SandboxStartError, True, "crashed"),
        (TimeoutError("create timed out"), SandboxUnavailableError, True, None),
    ):
        sb = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=60)

        async def fail_create(*_a, _exc=create_exc, **_kw):
            raise _exc

        with monkeypatch.context() as mp:
            mp.setattr(client, "create", fail_create)
            with pytest.raises(expected_cls) as create_err:
                await sb.start()
        assert create_err.value.retryable is expected_retryable
        assert create_err.value.sandbox_id
        if expected_reason is not None:
            assert isinstance(create_err.value, SandboxStartError)
            assert create_err.value.reason == expected_reason

    # 5. Live guest returning non-zero exit code still raises RuntimeError.
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=7))
    with pytest.raises(RuntimeError):
        await sb.start()
    assert sb._env is None and not any(k[1].startswith("ua-") for k in fakes.environments.environments)


_UA5_COMMAND_START_OPS = ("exec", "shell_run")
_UA5_COMMAND_OPS = ("exec", "shell_run", "exec_stream")
_UA5_READ_FILE_OPS = ("read_file", "download_file")
_UA5_WRITE_FILE_OPS = ("write_file", "write_file_root", "upload_file")
_UA5_OP_FAULT_PAIRS = [
    *((op, fk) for op in _UA5_COMMAND_OPS for fk in (
        "crashed",
        "transport_unavailable",
        "missing_env",
        "protocol",
        "non_env_not_found",
        "process_exited",
        "nonzero_exit",
        "timeout",
    )),
    *((op, fk) for op in _UA5_COMMAND_START_OPS for fk in (
        "guest_proc_start_internal",
        "guest_proc_cap",
    )),
    *((op, fk) for op in _UA5_READ_FILE_OPS for fk in (
        "crashed",
        "transport_unavailable",
        "missing_env",
        "protocol",
        "missing_file",
        "guest_fs_internal",
        "guest_fs_perm_denied",
        "guest_fs_invalid_arg",
        "guest_fs_failed_precond",
        "non_env_not_found",
        "process_exited",
    )),
    *((op, fk) for op in _UA5_WRITE_FILE_OPS for fk in (
        "crashed",
        "transport_unavailable",
        "missing_env",
        "protocol",
        "guest_fs_internal",
        "guest_fs_perm_denied",
        "guest_fs_invalid_arg",
        "guest_fs_failed_precond",
        "non_env_not_found",
        "process_exited",
    )),
]


@pytest.mark.parametrize(("op", "fault_kind"), _UA5_OP_FAULT_PAIRS)
@given(
    crashed_code=st.sampled_from(
        [
            grpc.StatusCode.FAILED_PRECONDITION,
            grpc.StatusCode.UNAVAILABLE,
            grpc.StatusCode.INTERNAL,
            grpc.StatusCode.ABORTED,
            grpc.StatusCode.DEADLINE_EXCEEDED,
            grpc.StatusCode.UNKNOWN,
        ]
    ),
    crashed_msg=st.sampled_from(
        [
            "environment crashed",
            "upstream connect error",
            "no worker has room",
            "did not answer within the wake budget",
        ]
    ),
    transport_code=st.sampled_from(
        [
            grpc.StatusCode.UNAVAILABLE,
            grpc.StatusCode.DEADLINE_EXCEEDED,
            grpc.StatusCode.INTERNAL,
            grpc.StatusCode.ABORTED,
            grpc.StatusCode.NOT_FOUND,
        ]
    ),
    missing_env_msg=st.sampled_from(
        [
            'environment "ua-running1" not found',
            "environment ate-env/ua-running1 is being deleted",
            'actor "ua-running1" not found',
            "actor ate-env/ua-running1 not found",
        ]
    ),
    protocol_kind=st.sampled_from(["invalid_arg", "perm_denied", "precondition", "resource_exhausted", "unimplemented"]),
    missing_path=st.one_of(
        st.sampled_from(
            [
                "/testbed/factory.py",
                "/workspace/environment/cfg.py",
                '/tmp/my"actor.py',
                r"/tmp/back\slash/environment.py",
            ]
        ),
        st.builds(
            lambda seg, kw: f"/testbed/{seg}{kw}.py",
            st.text(alphabet='abc123_-/"\\', max_size=12),
            st.sampled_from(["actor", "environment", "factory"]),
        ),
    ),
    exit_code=st.integers(min_value=1, max_value=255),
)
@settings(max_examples=25, deadline=None, derandomize=True)
def test_ua5_prop_error_classification_invariants(
    op,
    fault_kind,
    crashed_code,
    crashed_msg,
    transport_code,
    missing_env_msg,
    protocol_kind,
    missing_path,
    exit_code,
):
    """UA-5: property invariants for lost-sandbox vs non-infrastructure outcomes across all valid (op, fault) pairs."""
    import asyncio

    async def _run_case():
        calls = {"n": 0}
        killed = {"n": 0}

        async def _signal(_sig):
            killed["n"] += 1

        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            local_src = tmp_path / "src.txt"
            local_src.write_bytes(b"payload")
            local_dst = tmp_path / "dst.txt"

            def _build_fault():
                if fault_kind == "crashed":
                    return map_rpc_error(
                        _StubRpcError(crashed_code, crashed_msg, (("ate-env-start-failure", "crashed"),))
                    )
                if fault_kind == "transport_unavailable":
                    if transport_code != grpc.StatusCode.NOT_FOUND:
                        return map_rpc_error(_StubRpcError(transport_code, "transport fault"))
                    return RpcError("not found", grpc.StatusCode.NOT_FOUND)
                if fault_kind == "missing_env":
                    return NotFoundError(missing_env_msg)
                if fault_kind == "protocol":
                    if protocol_kind == "invalid_arg":
                        return InvalidArgumentError("bad arg")
                    if protocol_kind == "perm_denied":
                        return PermissionDeniedError("denied")
                    if protocol_kind == "precondition":
                        return FailedPreconditionError("bad state")
                    if protocol_kind == "resource_exhausted":
                        return RpcError("quota", grpc.StatusCode.RESOURCE_EXHAUSTED)
                    return RpcError("unimplemented", grpc.StatusCode.UNIMPLEMENTED)
                if fault_kind == "missing_file":
                    return NotFoundError(f"file {json.dumps(missing_path)} not found")
                if fault_kind == "guest_fs_internal":
                    return RpcError('failed to open file "/tmp/target": is a directory', grpc.StatusCode.INTERNAL)
                if fault_kind == "guest_fs_perm_denied":
                    return PermissionDeniedError(
                        'access denied: path "../secret" is outside sandbox root directory "/workspace"'
                    )
                if fault_kind == "guest_fs_invalid_arg":
                    return InvalidArgumentError("file path cannot be empty")
                if fault_kind == "guest_fs_failed_precond":
                    return FailedPreconditionError("target path is not a regular file or directory")
                if fault_kind == "guest_proc_start_internal":
                    return RpcError("starting process: chdir /missing: no such file or directory", grpc.StatusCode.INTERNAL)
                if fault_kind == "guest_proc_cap":
                    return RpcError(
                        "maximum concurrent processes limit reached (10); wait for running processes to exit or signal them",
                        grpc.StatusCode.RESOURCE_EXHAUSTED,
                    )
                if fault_kind == "non_env_not_found":
                    return NotFoundError('process "p1" not found')
                if fault_kind == "process_exited":
                    return ProcessExitedError('process "p1" has exited')
                return None

            fault = _build_fault()

            async def _start_process(command, **kw):
                # Nested write_file / upload_file run `mkdir -p` first; let mkdir succeed for file-specific outcomes.
                is_mkdir = command[:2] == ["mkdir", "-p"]
                if is_mkdir and fault_kind in (
                    "missing_file",
                    "guest_fs_internal",
                    "guest_fs_perm_denied",
                    "guest_fs_invalid_arg",
                    "guest_fs_failed_precond",
                    "process_exited",
                    "nonzero_exit",
                    "timeout",
                ):
                    return SimpleNamespace(output=_exit_output(command, 0), signal=_noop)

                if op == "exec_stream":
                    async def _stream_output(**_kw):
                        calls["n"] += 1
                        if fault is not None:
                            raise fault
                        if fault_kind == "timeout":
                            clock[0] += sb.stream_window_s
                            raise TimeoutError("stream timed out")
                        yield ProcessOutput(
                            exit=ProcessInfo(
                                process_id="p1",
                                command=tuple(command),
                                pid=1,
                                state=ProcessState.EXITED,
                                exit_code=exit_code,
                                started_at=None,
                                finished_at=None,
                            )
                        )

                    return SimpleNamespace(output=_stream_output, signal=_signal)

                calls["n"] += 1
                if fault is not None and op in ("exec", "shell_run", "write_file", "upload_file"):
                    raise fault
                if fault_kind == "timeout":
                    raise TimeoutError("command timed out")
                code = exit_code if fault_kind == "nonzero_exit" else 0
                return SimpleNamespace(output=_exit_output(command, code), signal=_noop)

            async def _read_file_bytes(_path):
                calls["n"] += 1
                if fault is not None:
                    raise fault
                return b"ok"

            async def _write_file(_path, _data):
                calls["n"] += 1
                if fault is not None:
                    raise fault
                return 2

            env = _make_stub_env(start_process=_start_process, read_file_bytes=_read_file_bytes, write_file=_write_file)
            sb = AteEnvSandbox(image=PINNED, endpoint="fake", atespace="ate-env", stream_window_s=2.0)
            sb._env = env
            sb.env_id = "ua-running1"
            assert await sb.is_alive() is True

            async def _invoke():
                if op in ("exec", "exec_stream"):
                    return await sb.exec(["echo", "hi"], timeout=5.0)
                if op == "shell_run":
                    shell = await sb.open_shell(cwd="/testbed")
                    return await shell.run("echo hi", timeout=5.0)
                if op == "read_file":
                    return await sb.read_file(missing_path)
                if op == "download_file":
                    return await sb.download_file(missing_path, local_dst)
                if op == "write_file":
                    return await sb.write_file("/tmp/dir/target.txt", "data")
                if op == "write_file_root":
                    return await sb.write_file("/target.txt", "data")
                return await sb.upload_file(local_src, "/tmp/dir/target.txt")

            is_cmd_op = op in ("exec", "shell_run", "exec_stream")
            is_file_op = not is_cmd_op

            if fault_kind == "crashed":
                with pytest.raises(SandboxLostError) as exc_info:
                    await _invoke()
                assert exc_info.value.reason == "crashed" and exc_info.value.retryable is True
                assert exc_info.value.crash_reason == ""
                assert isinstance(exc_info.value.__cause__, SandboxStartError)
                assert exc_info.value.sandbox_id == "ua-running1"
                assert calls["n"] == 1
            elif fault_kind in ("transport_unavailable", "missing_env"):
                with pytest.raises(SandboxUnavailableError) as exc_info:
                    await _invoke()
                assert exc_info.value.retryable is True
                assert exc_info.value.sandbox_id == "ua-running1"
                if fault_kind == "transport_unavailable":
                    if op == "exec_stream":
                        assert calls["n"] == 4
                    else:
                        assert calls["n"] == 1
                else:
                    assert calls["n"] == 1
            elif fault_kind == "protocol":
                with pytest.raises(SandboxProtocolError) as exc_info:
                    await _invoke()
                assert exc_info.value.retryable is False
                assert exc_info.value.sandbox_id == "ua-running1"
                expected_calls = (
                    4 if (op == "exec_stream" and protocol_kind in ("resource_exhausted", "unimplemented")) else 1
                )
                assert calls["n"] == expected_calls
            elif fault_kind == "missing_file":
                with pytest.raises(NotFoundError) as exc_info:
                    await _invoke()
                assert not isinstance(exc_info.value, InfrastructureError)
            elif fault_kind == "guest_fs_internal":
                with pytest.raises(RpcError) as exc_info:
                    await _invoke()
                assert exc_info.value.code == grpc.StatusCode.INTERNAL
                assert not isinstance(exc_info.value, InfrastructureError)
            elif fault_kind == "guest_fs_perm_denied":
                with pytest.raises(PermissionDeniedError) as exc_info:
                    await _invoke()
                assert not isinstance(exc_info.value, InfrastructureError)
            elif fault_kind == "guest_fs_invalid_arg":
                with pytest.raises(InvalidArgumentError) as exc_info:
                    await _invoke()
                assert not isinstance(exc_info.value, InfrastructureError)
            elif fault_kind == "guest_fs_failed_precond":
                with pytest.raises(FailedPreconditionError) as exc_info:
                    await _invoke()
                assert not isinstance(exc_info.value, InfrastructureError)
            elif fault_kind in ("guest_proc_start_internal", "guest_proc_cap"):
                needle = "starting process:" if fault_kind == "guest_proc_start_internal" else "maximum concurrent processes limit reached"
                if op == "exec":
                    with pytest.raises(InfrastructureError):
                        await sb._exec(["echo", "hi"], timeout=5.0)
                    with pytest.raises(RpcError) as raw_exc:
                        await sb._exec(["echo", "hi"], timeout=5.0, allow_process_start_passthrough=True)
                    assert not isinstance(raw_exc.value, InfrastructureError)
                res = await _invoke()
                assert res.exit_code == 127
                assert needle in res.stderr
            elif fault_kind == "non_env_not_found":
                with pytest.raises(CommandStartError) as exc_info:
                    await _invoke()
                assert exc_info.value.retryable is False
                assert exc_info.value.sandbox_id == "ua-running1"
                assert calls["n"] == 1
            elif fault_kind == "process_exited":
                if is_file_op:
                    with pytest.raises(ProcessExitedError) as exc_info:
                        await _invoke()
                    assert not isinstance(exc_info.value, InfrastructureError)
                else:
                    if op == "exec":
                        with pytest.raises(ProcessExitedError):
                            await sb._exec(["echo", "hi"], timeout=5.0)
                    res = await _invoke()
                    assert res.exit_code == 127
            elif fault_kind == "nonzero_exit":
                res = await _invoke()
                assert res.exit_code == exit_code
            elif fault_kind == "timeout":
                res = await _invoke()
                assert res.exit_code == -1
                if op == "exec_stream":
                    assert calls["n"] == 5
                    assert killed["n"] == 1

    clock = [0.0]
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(prov.asyncio, "sleep", _noop)
        mp.setattr(prov, "time", SimpleNamespace(monotonic=lambda: clock[0]))
        asyncio.run(_run_case())


def test_ua2_guest_filesystem_regexes_match_service_go():
    """UA-2: pin _MISSING_FILE_NOT_FOUND_RE and _GUEST_FS_INTERNAL_RE to guest/filesystem/service.go."""
    service_go = Path(__file__).resolve().parents[3] / "guest" / "filesystem" / "service.go"
    if not service_go.exists():
        pytest.skip("guest/filesystem/service.go not present outside monorepo checkout")
    src = service_go.read_text()

    not_found_fmts = re.findall(r'status\.Errorf\(codes\.NotFound,\s*"([^"]+)"', src)
    assert not_found_fmts, "expected codes.NotFound format in guest/filesystem/service.go"
    for fmt in not_found_fmts:
        sample = fmt.replace("%q", '"/testbed/actor/file.py"')
        assert prov._MISSING_FILE_NOT_FOUND_RE.match(sample), f"unmatched NotFound format: {fmt!r}"

    internal_fmts = re.findall(r'status\.Errorf\(codes\.Internal,\s*"([^"]+)"', src)
    assert internal_fmts, "expected codes.Internal formats in guest/filesystem/service.go"
    for fmt in internal_fmts:
        sample = fmt.replace("%q", '"/testbed/file.py"').replace("%v", "read-only file system")
        assert prov._GUEST_FS_INTERNAL_RE.match(sample), f"unmatched Internal format: {fmt!r}"

    perm_fmts = re.findall(r'status\.Errorf\(codes\.PermissionDenied,\s*\n?\s*"([^"]+)"', src)
    assert perm_fmts, "expected codes.PermissionDenied formats in guest/filesystem/service.go"
    for fmt in perm_fmts:
        sample = fmt.replace("%q", '"/testbed/file.py"').replace("%v", "permission denied")
        assert prov._GUEST_FS_PERMISSION_DENIED_RE.match(sample), f"unmatched PermissionDenied format: {fmt!r}"

    invalid_fmts = re.findall(r'status\.Errorf?\(codes\.InvalidArgument,\s*"([^"]+)"', src)
    assert invalid_fmts, "expected codes.InvalidArgument formats in guest/filesystem/service.go"
    for fmt in invalid_fmts:
        assert prov._GUEST_FS_INVALID_ARG_RE.match(fmt), f"unmatched InvalidArgument format: {fmt!r}"

    failed_precond_fmts = re.findall(r'status\.Errorf?\(codes\.FailedPrecondition,\s*"([^"]+)"', src)
    assert failed_precond_fmts, "expected codes.FailedPrecondition formats in guest/filesystem/service.go"
    for fmt in failed_precond_fmts:
        assert prov._GUEST_FS_FAILED_PRECONDITION_RE.match(fmt), f"unmatched FailedPrecondition format: {fmt!r}"
        assert not prov._GUEST_FS_FAILED_PRECONDITION_RE.match(fmt + "\n"), (
            f"trailing newline should not match FailedPrecondition format: {fmt!r}"
        )
    assert not prov._GUEST_FS_FAILED_PRECONDITION_RE.match("bad state")


def test_ua1_guest_process_start_regex_matches_tracker_go():
    """UA-1: pin _GUEST_PROCESS_START_INTERNAL_RE and _GUEST_PROCESS_CAP_RE to guest/process."""
    tracker_go = Path(__file__).resolve().parents[3] / "guest" / "process" / "tracker.go"
    service_go = Path(__file__).resolve().parents[3] / "guest" / "process" / "service.go"
    if not tracker_go.exists() or not service_go.exists():
        pytest.skip("guest/process Go files not present outside monorepo checkout")
    src = tracker_go.read_text()
    match = re.search(r"func \(t \*Tracker\) Start\(.*?\n\}\n", src, re.DOTALL)
    assert match, "expected Tracker.Start in guest/process/tracker.go"

    start_fmts = re.findall(r'fmt\.Errorf\("([^"]+): %w"', match.group(0))
    assert "starting process" in start_fmts
    assert prov._GUEST_PROCESS_START_INTERNAL_RE.match("starting process: chdir /missing: no such file or directory")
    for infra_prefix in start_fmts:
        if infra_prefix != "starting process":
            sample = f"{infra_prefix}: no space left on device"
            assert not prov._GUEST_PROCESS_START_INTERNAL_RE.match(sample)

    err_match = re.search(r'ErrTooManyProcesses\s*=\s*errors\.New\("([^"]+)"\)', src)
    assert err_match, "expected ErrTooManyProcesses in guest/process/tracker.go"
    assert re.search(r'fmt\.Errorf\("%w \(%d\)",\s*ErrTooManyProcesses', match.group(0))
    svc_src = service_go.read_text()
    cap_match = re.search(
        r'case\s+errors\.Is\(err,\s*ErrTooManyProcesses\):\s*\n\s*return\s+status\.Errorf\(codes\.ResourceExhausted,\s*"([^"]+)",\s*err\)',
        svc_src,
    )
    assert cap_match, "expected ResourceExhausted ErrTooManyProcesses mapping in guest/process/service.go"
    cap_msg = cap_match.group(1).replace("%v", f"{err_match.group(1)} (10)")
    assert prov._GUEST_PROCESS_CAP_RE.match(cap_msg)
    assert not prov._GUEST_PROCESS_CAP_RE.match("quota exceeded")


# ---------------------------------------------------------------------------
# UA-7 to UA-10: Liveness probe, identity recording, and SandboxLostError
# ---------------------------------------------------------------------------


async def test_ua7_is_alive_uses_probe(fake_stack, monkeypatch):
    """UA-7: is_alive calls Env.is_alive with a 10 s deadline, handles suspended without waking, and returns False before start and after stop."""
    client, fakes = fake_stack
    server = fakes.environments
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")

    # Before start: False without sending a probe.
    assert await sb.is_alive() is False
    assert server.probe_calls == 0

    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    key = ("ate-env", sb.env_id)

    # Ensure is_alive uses Env.is_alive (ProbeEnvironment), not env.info (GetEnvironment).
    async def fail_info():
        raise AssertionError("is_alive should not call env.info when ProbeEnvironment works")

    monkeypatch.setattr(sb._env, "info", fail_info)
    server.probe_calls = 0
    server.probe_deadlines.clear()

    assert await sb.is_alive() is True
    assert server.probe_calls == 1
    assert 5.0 < server.probe_deadlines[-1] <= 10.5

    # Suspended and paused answer True without waking the sandbox or starting a guest process.
    procs_before = len(fakes.processes.procs)
    for st_val in (env_pb2.ENVIRONMENT_STATUS_SUSPENDED, env_pb2.ENVIRONMENT_STATUS_PAUSED):
        server.environments[key].status = st_val
        assert await sb.is_alive() is True
        assert server.environments[key].status == st_val
        assert len(fakes.processes.procs) == procs_before

    # CRASHED, DELETING, and missing (NotFound) answer False.
    server.crash(sb.env_id, "oom")
    assert await sb.is_alive() is False

    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_DELETING
    assert await sb.is_alive() is False

    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_RUNNING
    await sb.stop()

    calls_after_stop = server.probe_calls
    assert await sb.is_alive() is False
    assert server.probe_calls == calls_after_stop

    # Out-of-band deletion (NotFound) while handle is still started answers False.
    sb2 = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb2.start()
    await client.delete(sb2.env_id, atespace="ate-env")
    assert await sb2.is_alive() is False
    await sb2.stop()


async def test_ua7_is_alive_dead_guest_and_identity(fake_stack):
    """UA-7: is_alive answers False for a dead guest behind a RUNNING actor and for a replaced or restarted sandbox."""
    client, fakes = fake_stack
    server = fakes.environments
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    key = ("ate-env", sb.env_id)
    orig_boot = server.guest_boot_ids[key]

    # Dead guest behind RUNNING actor.
    server.probe_guest[key] = env_pb2.GUEST_PROBE_UNREACHABLE
    assert server.environments[key].status == env_pb2.ENVIRONMENT_STATUS_RUNNING
    assert await sb.is_alive() is False

    server.probe_guest.pop(key, None)
    assert await sb.is_alive() is True

    # Restarted guest (same uid, new guest_boot_id).
    server.guest_boot_ids[key] = "ffffffffffffffffffffffffffffffff"
    assert await sb.is_alive() is False

    # Replaced sandbox (delete and recreate under the same id -> new uid, even with the original boot ID).
    server.guest_boot_ids[key] = orig_boot
    assert await sb.is_alive() is True
    await client.delete(sb.env_id, atespace="ate-env")
    await client.create(sb.env_id, atespace="ate-env", template_name="swe-2c6g")
    server.guest_boot_ids[key] = orig_boot
    assert await sb.is_alive() is False
    await sb.stop()


async def test_ua7_is_alive_false_on_probe_error(fake_stack):
    """UA-7: is_alive returns False when the probe fails with an RPC or client error."""
    client, fakes = fake_stack
    server = fakes.environments
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()

    for code in (
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
        grpc.StatusCode.INTERNAL,
        grpc.StatusCode.PERMISSION_DENIED,
        grpc.StatusCode.INVALID_ARGUMENT,
    ):
        server.probe_fail = (code, f"injected {code.name}")
        assert await sb.is_alive() is False

    server.probe_fail = None
    assert await sb.is_alive() is True
    await sb.stop()


async def test_ua7_is_alive_unimplemented_reads_status(fake_stack, monkeypatch):
    """UA-7: when ProbeEnvironment answers Unimplemented, is_alive reads environment status with the 10 s deadline."""
    client, fakes = fake_stack
    server = fakes.environments
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    key = ("ate-env", sb.env_id)

    server.probe_unimplemented = True
    wait_timeouts: list[float | None] = []
    real_wait_for = asyncio.wait_for

    async def recording_wait_for(aw, timeout):
        wait_timeouts.append(timeout)
        return await real_wait_for(aw, timeout)

    monkeypatch.setattr(prov.asyncio, "wait_for", recording_wait_for)

    assert await sb.is_alive() is True
    assert wait_timeouts[-1] == 10.0

    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_SUSPENDED
    assert await sb.is_alive() is True

    server.crash(sb.env_id, "oom")
    assert await sb.is_alive() is False

    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_DELETING
    assert await sb.is_alive() is False

    # Status read error answers False.
    async def fail_info():
        raise RpcError("control plane down", grpc.StatusCode.UNAVAILABLE)

    with monkeypatch.context() as mp:
        mp.setattr(sb._env, "info", fail_info)
        assert await sb.is_alive() is False

    # Hanging status read is cut at the deadline and answers False.
    async def hanging_info():
        await asyncio.sleep(60.0)

    with monkeypatch.context() as mp:
        mp.setattr(prov, "_PROBE_TIMEOUT_S", 0.05)
        mp.setattr(sb._env, "info", hanging_info)
        assert await asyncio.wait_for(sb.is_alive(), 2.0) is False
        assert wait_timeouts[-1] == 0.05

    # Missing environment on status read answers False.
    await client.delete(sb.env_id, atespace="ate-env")
    assert await sb.is_alive() is False
    await sb.stop()


def _local_coordinator_proxy(gate: prov._SandboxCoordinator):
    """Expose a ``_SandboxCoordinator`` via the ``.remote(...)`` call shape used by Ray."""

    class _RemoteMethod:
        def __init__(self, fn):
            self._fn = fn

        def remote(self, *args):
            result = self._fn(*args)
            if asyncio.iscoroutine(result):
                return result
            fut = asyncio.get_running_loop().create_future()
            fut.set_result(result)
            return fut

    class _Proxy:
        def __getattr__(self, name: str):
            return _RemoteMethod(getattr(gate, name))

    return _Proxy()


async def test_ua8_start_records_identity(fake_stack, monkeypatch):
    """UA-8: start probes once with a 10 s deadline after readiness succeeds, outside _startup_slot and start_wait_s."""
    client, fakes = fake_stack
    server = fakes.environments
    gate = prov._SandboxCoordinator(limit=1, lease_s=60.0, sweep_s=3600.0)
    held_during_readiness: list[int] = []
    held_during_probe: list[int] = []

    real_probe = client.probe

    async def recording_probe(*a, **kw):
        held_during_probe.append(gate.held())
        return await real_probe(*a, **kw)

    monkeypatch.setattr(client, "probe", recording_probe)
    monkeypatch.setattr(server, "probe_delay_s", 0.05)

    try:
        sb = _sandbox(client, template="swe-2c6g", atespace="ate-env", startup_concurrency=1, start_wait_s=0)
        monkeypatch.setattr(sb, "_coord", _local_coordinator_proxy(gate))
        real_exec = sb._exec

        async def recording_exec(*a, **kw):
            held_during_readiness.append(gate.held())
            return await real_exec(*a, **kw)

        monkeypatch.setattr(sb, "_exec", recording_exec)
        fakes.processes.next_procs.append(FakeProc(exit_code=0))
        await sb.start()
        key = ("ate-env", sb.env_id)

        assert held_during_readiness == [1]
        assert held_during_probe == [0]
        assert gate.held() == 0
        assert server.probe_calls == 1
        assert len(server.probe_deadlines) == 1
        assert 5.0 < server.probe_deadlines[0] <= 10.5
        assert sb._env._uid == server.env_uids[key] and sb._env._uid
        assert sb._env._guest_boot_id == server.guest_boot_ids[key] and sb._env._guest_boot_id

        # Cold boot before any other probe is detected immediately by the first is_alive().
        server.guest_boot_ids[key] = "11111111111111111111111111111111"
        assert await sb.is_alive() is False
        await sb.stop()

        # Replacement before any other probe is detected immediately by the first is_alive().
        server.probe_calls = 0
        server.probe_deadlines.clear()
        sb2 = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=0)
        fakes.processes.next_procs.append(FakeProc(exit_code=0))
        await sb2.start()
        key2 = ("ate-env", sb2.env_id)
        orig_boot2 = server.guest_boot_ids[key2]
        assert server.probe_calls == 1

        await client.delete(sb2.env_id, atespace="ate-env")
        await client.create(sb2.env_id, atespace="ate-env", template_name="swe-2c6g")
        server.guest_boot_ids[key2] = orig_boot2
        assert await sb2.is_alive() is False
        await sb2.stop()

        # If stop() runs while _startup_slot() yields in release(), start() returns without probing.
        server.probe_calls = 0
        sb3 = _sandbox(client, template="swe-2c6g", atespace="ate-env", startup_concurrency=1, start_wait_s=0)
        real_release = gate.release

        async def release_then_stop(token: str) -> None:
            await real_release(token)
            await sb3.stop()

        monkeypatch.setattr(gate, "release", release_then_stop)
        monkeypatch.setattr(sb3, "_coord", _local_coordinator_proxy(gate))
        fakes.processes.next_procs.append(FakeProc(exit_code=0))
        await sb3.start()
        assert sb3._env is None
        assert server.probe_calls == 0
    finally:
        if gate._sweeper is not None:
            gate._sweeper.cancel()


async def test_ua8_start_cancel_during_probe_stops_env(fake_stack, monkeypatch):
    """UA-8: cancelling start while the identity probe blocks deletes the environment, clears _env, and holds no startup slot."""
    client, fakes = fake_stack
    server = fakes.environments
    gate = prov._SandboxCoordinator(limit=1, lease_s=60.0, sweep_s=3600.0)
    probe_started = asyncio.Event()
    held_during_probe: list[int] = []
    held_during_stop: list[int] = []

    real_probe = client.probe

    async def blocking_probe(*a, **kw):
        held_during_probe.append(gate.held())
        probe_started.set()
        return await real_probe(*a, **kw)

    monkeypatch.setattr(client, "probe", blocking_probe)
    monkeypatch.setattr(server, "probe_delay_s", 10.0)

    try:
        sb = _sandbox(client, template="swe-2c6g", atespace="ate-env", startup_concurrency=1, start_wait_s=0)
        monkeypatch.setattr(sb, "_coord", _local_coordinator_proxy(gate))
        real_stop = sb.stop

        async def recording_stop():
            held_during_stop.append(gate.held())
            await real_stop()

        monkeypatch.setattr(sb, "stop", recording_stop)
        fakes.processes.next_procs.append(FakeProc(exit_code=0))

        task = asyncio.create_task(sb.start())
        await asyncio.wait_for(probe_started.wait(), 5.0)
        async def _wait_for_probe_rpc():
            while server.probe_calls == 0:
                await asyncio.sleep(0.005)
        await asyncio.wait_for(_wait_for_probe_rpc(), 5.0)
        created_id = sb.env_id
        assert created_id is not None
        assert ("ate-env", created_id) in server.environments
        assert gate.held() == 0

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert sb._env is None
        assert ("ate-env", created_id) not in server.environments
        assert held_during_probe == [0]
        assert held_during_stop == [0]
        assert gate.held() == 0
    finally:
        if gate._sweeper is not None:
            gate._sweeper.cancel()


async def test_ua8_start_ignores_probe_failure(fake_stack):
    """UA-8: a failed identity probe does not fail start, and the first later probe records the identity."""
    client, fakes = fake_stack
    server = fakes.environments

    # Transient probe failure during start.
    server.probe_fail = (grpc.StatusCode.UNAVAILABLE, "probe unavailable")
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    key = ("ate-env", sb.env_id)
    assert server.probe_calls == 1
    assert sb._env._uid == "" and sb._env._guest_boot_id == ""

    # First later probe records uid and guest_boot_id, and later changes are then detected.
    server.probe_fail = None
    assert await sb.is_alive() is True
    assert sb._env._uid == server.env_uids[key]
    assert sb._env._guest_boot_id == server.guest_boot_ids[key]

    server.guest_boot_ids[key] = "22222222222222222222222222222222"
    assert await sb.is_alive() is False
    await sb.stop()

    # Unimplemented probe during start also succeeds, and a later probe records identity once supported.
    server.probe_calls = 0
    server.probe_unimplemented = True
    sb2 = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb2.start()
    key2 = ("ate-env", sb2.env_id)
    assert server.probe_calls == 1
    assert sb2._env._uid == "" and sb2._env._guest_boot_id == ""

    server.probe_unimplemented = False
    assert await sb2.is_alive() is True
    orig_boot2 = server.guest_boot_ids[key2]
    assert sb2._env._uid == server.env_uids[key2]
    assert sb2._env._guest_boot_id == orig_boot2

    await client.delete(sb2.env_id, atespace="ate-env")
    await client.create(sb2.env_id, atespace="ate-env", template_name="swe-2c6g")
    server.guest_boot_ids[key2] = orig_boot2
    assert await sb2.is_alive() is False
    await sb2.stop()


async def test_ua9_unavailable_becomes_lost_by_reason(fake_stack, monkeypatch):
    """UA-9: post-start SandboxUnavailableError (after UA-3 retries) probes once and raises SandboxLostError for each reason."""
    client, fakes = fake_stack
    server = fakes.environments
    monkeypatch.setattr(prov.asyncio, "sleep", _noop)

    async def _setup_reason(reason_case: str):
        sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
        fakes.processes.next_procs.append(FakeProc(exit_code=0))
        await sb.start()
        key = ("ate-env", sb.env_id)
        if reason_case == "crashed":
            server.crash(sb.env_id, "oom kill")
            want_reason, want_crash = "crashed", "oom kill"
        elif reason_case == "deleting":
            server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_DELETING
            want_reason, want_crash = "deleted", ""
        elif reason_case == "not_found":
            await client.delete(sb.env_id, atespace="ate-env")
            want_reason, want_crash = "deleted", ""
        elif reason_case == "unreachable":
            server.probe_guest[key] = env_pb2.GUEST_PROBE_UNREACHABLE
            want_reason, want_crash = "unreachable", ""
        elif reason_case == "replaced":
            orig_boot = server.guest_boot_ids[key]
            await client.delete(sb.env_id, atespace="ate-env")
            await client.create(sb.env_id, atespace="ate-env", template_name="swe-2c6g")
            server.guest_boot_ids[key] = orig_boot
            want_reason, want_crash = "replaced", ""
        elif reason_case == "restarted":
            server.guest_boot_ids[key] = "33333333333333333333333333333333"
            want_reason, want_crash = "restarted", ""
        else:
            raise AssertionError(reason_case)
        return sb, want_reason, want_crash

    for reason_case in ("crashed", "deleting", "not_found", "unreachable", "replaced", "restarted"):
        sb, want_reason, want_crash = await _setup_reason(reason_case)
        shell = await sb.open_shell(cwd="/testbed")
        env = sb._env

        # 1. Transient route error on start_process: retries 3 times (UA-3), then probes once.
        start_calls = {"n": 0}

        async def route_fail(*_a, **_kw):
            start_calls["n"] += 1
            raise _route_error()

        monkeypatch.setattr(env, "start_process", route_fail)
        server.probe_calls = 0
        server.probe_deadlines.clear()
        with pytest.raises(SandboxLostError) as exc_exec:
            await sb.exec(["echo", "hi"])
        assert start_calls["n"] == 3
        assert server.probe_calls == 1
        assert 5.0 < server.probe_deadlines[-1] <= 10.5
        err = exc_exec.value
        assert err.reason == want_reason
        assert err.crash_reason == want_crash
        assert err.sandbox_id == sb.env_id
        assert err.status == "grpc UNAVAILABLE"
        assert err.retryable is True
        assert isinstance(err.__cause__, SandboxUnavailableError)

        # 2. AteEnvShell.run hits the same path.
        server.probe_calls = 0
        with pytest.raises(SandboxLostError) as exc_shell:
            await shell.run("echo hi")
        assert server.probe_calls == 1
        assert exc_shell.value.reason == want_reason
        assert exc_shell.value.crash_reason == want_crash
        assert exc_shell.value.status == "grpc UNAVAILABLE"
        assert isinstance(exc_shell.value.__cause__, SandboxUnavailableError)

        # 3. Output stream RpcError: retries 3 times (4 stream calls, UA-3), then probes once.
        stream_calls = {"n": 0}

        async def stream_fail(*_a, **_kw):
            async def _output(**_okw):
                stream_calls["n"] += 1
                if False:
                    yield None
                raise RpcError("stream reset", grpc.StatusCode.UNAVAILABLE)

            return SimpleNamespace(output=_output, signal=_noop)

        monkeypatch.setattr(env, "start_process", stream_fail)
        server.probe_calls = 0
        with pytest.raises(SandboxLostError) as exc_stream:
            await sb.exec(["echo", "hi"])
        assert stream_calls["n"] == 4
        assert server.probe_calls == 1
        assert exc_stream.value.reason == want_reason
        assert exc_stream.value.crash_reason == want_crash
        assert exc_stream.value.status == "grpc UNAVAILABLE"
        assert isinstance(exc_stream.value.__cause__, SandboxUnavailableError)

        await sb.stop()

    # Non-qualifying errors (protocol error, ordinary start_process NotFound, non-zero exit) send zero probes.
    sb_ok = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb_ok.start()
    server.probe_calls = 0

    fakes.processes.next_procs.append(FakeProc(exit_code=2))
    res = await sb_ok.exec(["false"])
    assert res.exit_code == 2 and server.probe_calls == 0

    for raw_exc, want_cls in (
        (InvalidArgumentError("bad cmd"), SandboxProtocolError),
        (PermissionDeniedError("denied"), SandboxProtocolError),
        (NotFoundError('binary "missing" not found'), CommandStartError),
    ):
        async def fail_other(*_a, _exc=raw_exc, **_kw):
            raise _exc

        monkeypatch.setattr(sb_ok._env, "start_process", fail_other)
        with pytest.raises(want_cls):
            await sb_ok.exec(["echo", "hi"])
        assert server.probe_calls == 0
    await sb_ok.stop()


async def test_ua9_unknown_process_becomes_lost_when_restarted(fake_stack, monkeypatch):
    """UA-9: output stream NotFound for a started process probes once and raises SandboxLostError(reason='restarted') on cold boot."""
    client, fakes = fake_stack
    server = fakes.environments
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    key = ("ate-env", sb.env_id)
    orig_boot = server.guest_boot_ids[key]
    real_start_process = sb._env.start_process

    # Cold boot right after start_process: guest process table is empty and boot ID changes.
    async def cold_boot_after_start(*a, **kw):
        proc = await real_start_process(*a, **kw)
        fakes.processes.procs.clear()
        server.guest_boot_ids[key] = "44444444444444444444444444444444"
        return proc

    monkeypatch.setattr(sb._env, "start_process", cold_boot_after_start)
    server.probe_calls = 0
    server.probe_deadlines.clear()
    with pytest.raises(SandboxLostError) as exc_exec:
        await sb.exec(["echo", "hi"])
    assert server.probe_calls == 1
    assert 5.0 < server.probe_deadlines[-1] <= 10.5
    assert exc_exec.value.reason == "restarted"
    assert exc_exec.value.crash_reason == ""
    assert exc_exec.value.sandbox_id == sb.env_id
    assert exc_exec.value.retryable is True
    assert isinstance(exc_exec.value.__cause__, CommandStartError)

    # Same through AteEnvShell.run.
    shell = await sb.open_shell(cwd="/testbed")
    server.probe_calls = 0
    with pytest.raises(SandboxLostError) as exc_shell:
        await shell.run("echo hi")
    assert server.probe_calls == 1
    assert exc_shell.value.reason == "restarted"
    assert isinstance(exc_shell.value.__cause__, CommandStartError)

    # When the process is missing on the stream but the guest kept its identity, CommandStartError stays unchanged.
    server.guest_boot_ids[key] = orig_boot

    async def vanish_without_restart(*a, **kw):
        proc = await real_start_process(*a, **kw)
        fakes.processes.procs.clear()
        return proc

    monkeypatch.setattr(sb._env, "start_process", vanish_without_restart)
    server.probe_calls = 0
    with pytest.raises(CommandStartError):
        await sb.exec(["echo", "hi"])
    assert server.probe_calls == 1

    # Ordinary CommandStartError on start_process (process never started) sends zero probes.
    async def start_not_found(*_a, **_kw):
        raise NotFoundError('process "p1" not found')

    monkeypatch.setattr(sb._env, "start_process", start_not_found)
    server.probe_calls = 0
    with pytest.raises(CommandStartError):
        await sb.exec(["echo", "hi"])
    assert server.probe_calls == 0
    await sb.stop()


async def test_ua9_none_or_unimplemented_keeps_first_error(fake_stack, monkeypatch):
    """UA-9: when lost_sandbox_error returns None or raises Unimplemented or another permanent probe error, the first error is raised unchanged."""
    client, fakes = fake_stack
    server = fakes.environments
    monkeypatch.setattr(prov.asyncio, "sleep", _noop)
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    real_start_process = sb._env.start_process

    modes: list[tuple[str, tuple[grpc.StatusCode, str] | None, bool]] = [
        ("alive", None, False),
        ("probe_fail", (grpc.StatusCode.UNAVAILABLE, "probe error"), False),
        ("unimplemented", None, True),
        ("permission_denied", (grpc.StatusCode.PERMISSION_DENIED, "denied"), False),
        ("failed_precondition", (grpc.StatusCode.FAILED_PRECONDITION, "bad state"), False),
        ("invalid_argument", (grpc.StatusCode.INVALID_ARGUMENT, "bad arg"), False),
        ("unauthenticated", (grpc.StatusCode.UNAUTHENTICATED, "no auth"), False),
    ]
    for mode, probe_fail, unimplemented in modes:
        server.probe_fail = probe_fail
        server.probe_unimplemented = unimplemented

        # SandboxUnavailableError from RpcError stays exact SandboxUnavailableError (not SandboxLostError).
        async def fail_unavail(*_a, **_kw):
            raise RpcError("transient down", grpc.StatusCode.UNAVAILABLE)

        monkeypatch.setattr(sb._env, "start_process", fail_unavail)
        server.probe_calls = 0
        with pytest.raises(SandboxUnavailableError) as exc_unavail:
            await sb.exec(["echo", "hi"])
        assert type(exc_unavail.value) is SandboxUnavailableError, mode
        assert server.probe_calls == 1, mode

        # Stream CommandStartError stays CommandStartError.
        async def vanish_proc(*a, **kw):
            proc = await real_start_process(*a, **kw)
            fakes.processes.procs.clear()
            return proc

        monkeypatch.setattr(sb._env, "start_process", vanish_proc)
        server.probe_calls = 0
        with pytest.raises(CommandStartError) as exc_cmd:
            await sb.exec(["echo", "hi"])
        assert type(exc_cmd.value) is CommandStartError, mode
        assert server.probe_calls == 1, mode

    # Cancellation and non-EnvError programming/timeout errors stay visible.
    for non_env_exc in (
        asyncio.CancelledError(),
        TypeError("bad timeout type"),
        ValueError("bad timeout value"),
        AttributeError("missing _identity_mismatch"),
    ):
        async def raise_non_env(_env, *, cause=None, timeout=None, _exc=non_env_exc):
            raise _exc

        with monkeypatch.context() as mp:
            mp.setattr(prov, "lost_sandbox_error", raise_non_env)
            with pytest.raises(type(non_env_exc)):
                await prov._probe_lost_sandbox(sb._env, RuntimeError("cause"))

    server.probe_fail = None
    server.probe_unimplemented = False
    await sb.stop()


async def test_ua9_file_calls_probe_once(fake_stack, tmp_path, monkeypatch):
    """UA-9: read_file, write_file, upload_file, and download_file probe once on SandboxUnavailableError and raise SandboxLostError."""
    client, fakes = fake_stack
    server = fakes.environments
    monkeypatch.setattr(prov.asyncio, "sleep", _noop)
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    key = ("ate-env", sb.env_id)

    local_in = tmp_path / "in.txt"
    local_in.write_bytes(b"payload")
    local_out = tmp_path / "out.txt"

    server.probe_guest[key] = env_pb2.GUEST_PROBE_UNREACHABLE

    async def fail_read(_path):
        raise RpcError("stream reset", grpc.StatusCode.UNAVAILABLE)

    async def fail_write(_path, _data):
        raise RpcError("stream reset", grpc.StatusCode.UNAVAILABLE)

    monkeypatch.setattr(sb._env, "read_file_bytes", fail_read)
    monkeypatch.setattr(sb._env, "write_file", fail_write)

    for label, call in (
        ("read_file", lambda: sb.read_file("/tmp/a.txt")),
        ("download_file", lambda: sb.download_file("/tmp/a.txt", local_out)),
        ("write_file_root", lambda: sb.write_file("/a.txt", "data")),
        ("write_file_nested", lambda: sb.write_file("/tmp/dir/a.txt", "data")),
        ("upload_file", lambda: sb.upload_file(local_in, "/tmp/dir/a.txt")),
    ):
        if label in ("write_file_nested", "upload_file"):
            fakes.processes.next_procs.append(FakeProc(exit_code=0))
        server.probe_calls = 0
        server.probe_deadlines.clear()
        with pytest.raises(SandboxLostError) as exc_info:
            await call()
        assert server.probe_calls == 1, label
        assert 5.0 < server.probe_deadlines[-1] <= 10.5, label
        assert exc_info.value.reason == "unreachable", label
        assert exc_info.value.status == "grpc UNAVAILABLE", label
        assert exc_info.value.sandbox_id == sb.env_id, label
        assert isinstance(exc_info.value.__cause__, SandboxUnavailableError), label

    # Nested write_file / upload_file failing in mkdir also probes once and skips env.write_file.
    async def fail_mkdir(*_a, **_kw):
        raise NotFoundError(f'environment "{sb.env_id}" not found')

    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_DELETING
    server.probe_guest.pop(key, None)
    monkeypatch.setattr(sb._env, "start_process", fail_mkdir)
    for call in (
        lambda: sb.write_file("/tmp/dir/a.txt", "data"),
        lambda: sb.upload_file(local_in, "/tmp/dir/a.txt"),
    ):
        server.probe_calls = 0
        with pytest.raises(SandboxLostError) as exc_mk:
            await call()
        assert server.probe_calls == 1
        assert exc_mk.value.reason == "deleted"
        assert isinstance(exc_mk.value.__cause__, SandboxUnavailableError)

    # Missing file, guest FS error, protocol error, and non-env NotFound on file ops send zero probes.
    for exc_obj, want_cls in (
        (NotFoundError('file "/tmp/missing.txt" not found'), NotFoundError),
        (RpcError('failed to open file "/tmp": is a directory', grpc.StatusCode.INTERNAL), RpcError),
        (InvalidArgumentError("bad env id"), SandboxProtocolError),
        (NotFoundError('process "p1" not found'), CommandStartError),
    ):
        async def fail_file(*_a, _exc=exc_obj, **_kw):
            raise _exc

        monkeypatch.setattr(sb._env, "read_file_bytes", fail_file)
        monkeypatch.setattr(sb._env, "write_file", fail_file)
        server.probe_calls = 0
        with pytest.raises(want_cls):
            await sb.read_file("/tmp/missing.txt")
        assert server.probe_calls == 0
        if want_cls is not NotFoundError:
            with pytest.raises(want_cls):
                await sb.write_file("/a.txt", "data")
            assert server.probe_calls == 0
    await sb.stop()


async def test_ua9_start_sends_no_probe(fake_stack, monkeypatch):
    """UA-9: start sends no lost-sandbox probe on failure or on capacity retries."""
    client, fakes = fake_stack
    server = fakes.environments
    monkeypatch.setattr(prov.asyncio, "sleep", _noop)
    real_create = client.create

    # 1. Pool-full capacity retries: zero probes during retries, then 1 UA-8 probe once ready.
    attempts = {"n": 0}
    probes_during_retries: list[int] = []

    async def create_pool_full_then_ok(*a, **kw):
        env = await real_create(*a, **kw)
        real_sp = env.start_process

        async def sp(*sa, **skw):
            probes_during_retries.append(server.probe_calls)
            attempts["n"] += 1
            if attempts["n"] <= 2:
                raise _capacity_error()
            return await real_sp(*sa, **skw)

        monkeypatch.setattr(env, "start_process", sp)
        return env

    server.probe_calls = 0
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=60)
    with monkeypatch.context() as mp:
        mp.setattr(client, "create", create_pool_full_then_ok)
        fakes.processes.next_procs.append(FakeProc(exit_code=0))
        await sb.start()
    assert attempts["n"] == 3
    assert probes_during_retries == [0, 0, 0]
    assert server.probe_calls == 1  # only the UA-8 identity probe after readiness succeeded
    await sb.stop()

    # 2. Slow-wake capacity retries: zero probes during retries, then 1 UA-8 probe once ready.
    attempts["n"] = 0
    probes_during_retries.clear()

    async def create_slow_wake_then_ok(*a, **kw):
        env = await real_create(*a, **kw)
        real_sp = env.start_process

        async def sp(*sa, **skw):
            probes_during_retries.append(server.probe_calls)
            attempts["n"] += 1
            if attempts["n"] <= 2:
                raise _slow_wake_error()
            return await real_sp(*sa, **skw)

        monkeypatch.setattr(env, "start_process", sp)
        return env

    server.probe_calls = 0
    sb_wake = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=60)
    with monkeypatch.context() as mp:
        mp.setattr(client, "create", create_slow_wake_then_ok)
        fakes.processes.next_procs.append(FakeProc(exit_code=0))
        await sb_wake.start()
    assert attempts["n"] == 3
    assert probes_during_retries == [0, 0, 0]
    assert server.probe_calls == 1
    await sb_wake.stop()

    # 3. Exhausted capacity retries and lost-sandbox readiness failures send zero probes and never raise SandboxLostError.
    for raw_exc in (
        _capacity_error(),
        _slow_wake_error(),
        RpcError("unavailable", grpc.StatusCode.UNAVAILABLE),
        NotFoundError('environment "ua-x" not found'),
    ):
        server.probe_calls = 0
        sb_fail = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=0)

        async def create_failing(*a, _exc=raw_exc, **kw):
            env = await real_create(*a, **kw)
            server.probe_guest[("ate-env", env.id)] = env_pb2.GUEST_PROBE_UNREACHABLE

            async def fail_sp(*_sa, **_skw):
                raise _exc

            monkeypatch.setattr(env, "start_process", fail_sp)
            return env

        with monkeypatch.context() as mp:
            mp.setattr(client, "create", create_failing)
            with pytest.raises(SandboxUnavailableError) as exc_info:
                await sb_fail.start()
        assert type(exc_info.value) is SandboxUnavailableError
        assert server.probe_calls == 0

    # 4. Non-zero readiness exit code sends zero probes.
    server.probe_calls = 0
    sb_nz = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=1))
    with pytest.raises(RuntimeError):
        await sb_nz.start()
    assert server.probe_calls == 0


async def test_ua10_crashed_start_error_becomes_lost(fake_stack, tmp_path, monkeypatch):
    """UA-10: post-start SandboxStartError(reason='crashed') raises SandboxLostError(reason='crashed') with crash_reason from one probe and zero retries."""
    client, fakes = fake_stack
    server = fakes.environments
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    shell = await sb.open_shell(cwd="/testbed")

    sleeps: list[float] = []

    async def record_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(prov.asyncio, "sleep", record_sleep)
    server.crash(sb.env_id, "oom killed container")

    local_in = tmp_path / "in.txt"
    local_in.write_bytes(b"hello")
    local_out = tmp_path / "out.txt"

    # Process start crashed via real gRPC stack (exec, shell.run, nested write_file mkdir, upload_file mkdir).
    fakes.processes.start_failure = (grpc.StatusCode.FAILED_PRECONDITION, "environment crashed", "crashed")
    for call in (
        lambda: sb.exec(["echo", "hi"]),
        lambda: shell.run("echo hi"),
        lambda: sb.write_file("/tmp/dir/a.txt", "data"),
        lambda: sb.upload_file(local_in, "/tmp/dir/a.txt"),
    ):
        server.probe_calls = 0
        server.probe_deadlines.clear()
        with pytest.raises(SandboxLostError) as exc_info:
            await call()
        err = exc_info.value
        assert err.reason == "crashed"
        assert err.crash_reason == "oom killed container"
        assert err.sandbox_id == sb.env_id
        assert err.status == "grpc FAILED_PRECONDITION"
        assert err.retryable is True
        assert isinstance(err.__cause__, SandboxStartError)
        assert err.__cause__.reason == "crashed"
        assert server.probe_calls == 1
        assert 5.0 < server.probe_deadlines[-1] <= 10.5
        assert sleeps == []
    fakes.processes.start_failure = None

    # Output stream crashed with zero retries.
    stream_calls = {"n": 0}

    async def stream_crashes(*_a, **_kw):
        async def _output(**_okw):
            stream_calls["n"] += 1
            if False:
                yield None
            raise SandboxStartError("environment crashed", status="grpc FAILED_PRECONDITION", reason="crashed")

        return SimpleNamespace(output=_output, signal=_noop)

    with monkeypatch.context() as mp:
        mp.setattr(sb._env, "start_process", stream_crashes)
        server.probe_calls = 0
        with pytest.raises(SandboxLostError) as exc_stream:
            await sb.exec(["echo", "hi"])
    assert stream_calls["n"] == 1
    assert server.probe_calls == 1
    assert sleeps == []
    assert exc_stream.value.reason == "crashed"
    assert exc_stream.value.crash_reason == "oom killed container"
    assert isinstance(exc_stream.value.__cause__, SandboxStartError)

    # Filesystem crashed via real gRPC stack (read_file, download_file, write_file root/nested, upload_file).
    fakes.filesystem.start_failure = (grpc.StatusCode.FAILED_PRECONDITION, "environment crashed", "crashed")
    for needs_mkdir, call in (
        (False, lambda: sb.read_file("/tmp/a.txt")),
        (False, lambda: sb.download_file("/tmp/a.txt", local_out)),
        (False, lambda: sb.write_file("/a.txt", "data")),
        (True, lambda: sb.write_file("/tmp/dir/a.txt", "data")),
        (True, lambda: sb.upload_file(local_in, "/tmp/dir/a.txt")),
    ):
        if needs_mkdir:
            fakes.processes.next_procs.append(FakeProc(exit_code=0))
        server.probe_calls = 0
        with pytest.raises(SandboxLostError) as exc_fs:
            await call()
        assert server.probe_calls == 1
        assert exc_fs.value.reason == "crashed"
        assert exc_fs.value.crash_reason == "oom killed container"
        assert exc_fs.value.status == "grpc FAILED_PRECONDITION"
        assert isinstance(exc_fs.value.__cause__, SandboxStartError)
    fakes.filesystem.start_failure = None
    await sb.stop()


async def test_ua10_crash_reason_empty_when_probe_fails(fake_stack):
    """UA-10: crash_reason stays empty when the probe fails, answers Unimplemented or another permanent error, or returns a non-crashed result."""
    client, fakes = fake_stack
    server = fakes.environments
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    key = ("ate-env", sb.env_id)

    fakes.processes.start_failure = (grpc.StatusCode.FAILED_PRECONDITION, "environment crashed", "crashed")
    fakes.filesystem.start_failure = (grpc.StatusCode.FAILED_PRECONDITION, "environment crashed", "crashed")

    modes: list[tuple[str, tuple[grpc.StatusCode, str] | None, bool, int]] = [
        ("probe_fail", (grpc.StatusCode.UNAVAILABLE, "probe failed"), False, env_pb2.ENVIRONMENT_STATUS_RUNNING),
        ("unimplemented", None, True, env_pb2.ENVIRONMENT_STATUS_RUNNING),
        ("permission_denied", (grpc.StatusCode.PERMISSION_DENIED, "denied"), False, env_pb2.ENVIRONMENT_STATUS_RUNNING),
        (
            "failed_precondition",
            (grpc.StatusCode.FAILED_PRECONDITION, "bad state"),
            False,
            env_pb2.ENVIRONMENT_STATUS_RUNNING,
        ),
        ("invalid_argument", (grpc.StatusCode.INVALID_ARGUMENT, "bad arg"), False, env_pb2.ENVIRONMENT_STATUS_RUNNING),
        ("unauthenticated", (grpc.StatusCode.UNAUTHENTICATED, "no auth"), False, env_pb2.ENVIRONMENT_STATUS_RUNNING),
        ("still_running", None, False, env_pb2.ENVIRONMENT_STATUS_RUNNING),
        ("deleting", None, False, env_pb2.ENVIRONMENT_STATUS_DELETING),
    ]
    for mode, probe_fail, unimplemented, status in modes:
        server.probe_fail = probe_fail
        server.probe_unimplemented = unimplemented
        server.environments[key].status = status

        for call in (
            lambda: sb.exec(["echo", "hi"]),
            lambda: sb.read_file("/a.txt"),
            lambda: sb.write_file("/a.txt", "data"),
        ):
            server.probe_calls = 0
            with pytest.raises(SandboxLostError) as exc_info:
                await call()
            err = exc_info.value
            assert server.probe_calls == 1, mode
            assert str(err) == f"sandbox {sb.env_id} crashed", mode
            assert err.reason == "crashed", mode
            assert err.crash_reason == "", mode
            assert err.sandbox_id == sb.env_id, mode
            assert err.status == "grpc FAILED_PRECONDITION", mode
            assert err.retryable is True, mode
            assert isinstance(err.__cause__, SandboxStartError), mode
            assert err.__cause__.reason == "crashed", mode

    server.probe_fail = None
    server.probe_unimplemented = False
    fakes.processes.start_failure = None
    fakes.filesystem.start_failure = None
    await sb.stop()


async def test_ua10_no_capacity_start_error_unchanged(fake_stack, monkeypatch):
    """UA-10: a SandboxStartError with a reason other than 'crashed' is raised unchanged with zero probes."""
    client, fakes = fake_stack
    server = fakes.environments
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env")
    fakes.processes.next_procs.append(FakeProc(exit_code=0))
    await sb.start()
    shell = await sb.open_shell(cwd="/testbed")

    # Real gRPC trailer ate-env-start-failure: no-capacity on exec, shell.run, read_file, write_file.
    fakes.processes.start_failure = (grpc.StatusCode.RESOURCE_EXHAUSTED, "no worker has room", "no-capacity")
    fakes.filesystem.start_failure = (grpc.StatusCode.RESOURCE_EXHAUSTED, "no worker has room", "no-capacity")
    for call in (
        lambda: sb.exec(["echo", "hi"]),
        lambda: shell.run("echo hi"),
        lambda: sb.read_file("/a.txt"),
        lambda: sb.write_file("/a.txt", "data"),
    ):
        server.probe_calls = 0
        with pytest.raises(SandboxStartError) as exc_info:
            await call()
        assert type(exc_info.value) is SandboxStartError
        assert exc_info.value.reason == "no-capacity"
        assert server.probe_calls == 0
    fakes.processes.start_failure = None
    fakes.filesystem.start_failure = None

    # SandboxStartError with reason=None also stays unchanged with zero probes.
    async def fail_other_start(*_a, **_kw):
        raise SandboxStartError("other start error", reason=None)

    monkeypatch.setattr(sb._env, "start_process", fail_other_start)
    server.probe_calls = 0
    with pytest.raises(SandboxStartError) as exc_none:
        await sb.exec(["echo", "hi"])
    assert type(exc_none.value) is SandboxStartError
    assert exc_none.value.reason is None
    assert server.probe_calls == 0
    await sb.stop()


async def test_ua10_start_still_raises_start_error(fake_stack, monkeypatch):
    """UA-10: during start, a crashed environment still raises SandboxStartError(reason='crashed') with zero probes."""
    client, fakes = fake_stack
    server = fakes.environments
    real_create = client.create

    # 1. Crashed during readiness probe.
    server.probe_calls = 0
    sb = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=60)
    fakes.processes.start_failure = (grpc.StatusCode.FAILED_PRECONDITION, "environment crashed", "crashed")

    async def create_and_crash(*a, **kw):
        env = await real_create(*a, **kw)
        server.crash(env.id, "oom during boot")
        return env

    with monkeypatch.context() as mp:
        mp.setattr(client, "create", create_and_crash)
        with pytest.raises(SandboxStartError) as exc_info:
            await sb.start()
    assert type(exc_info.value) is SandboxStartError
    assert exc_info.value.reason == "crashed"
    assert server.probe_calls == 0
    assert sb._env is None
    fakes.processes.start_failure = None

    # 2. Crashed during client.create.
    server.probe_calls = 0
    sb2 = _sandbox(client, template="swe-2c6g", atespace="ate-env", start_wait_s=60)

    async def fail_create(*_a, **_kw):
        raise SandboxStartError("crashed on create", reason="crashed")

    with monkeypatch.context() as mp:
        mp.setattr(client, "create", fail_create)
        with pytest.raises(SandboxStartError) as exc_create:
            await sb2.start()
    assert type(exc_create.value) is SandboxStartError
    assert exc_create.value.reason == "crashed"
    assert server.probe_calls == 0


def _atomic_write(path: Path, text: str) -> None:
    tmp = path.parent / f".{path.name}.tmp.{uuid.uuid4().hex}"
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def test_ua16_default_auth_env_resolves_token_file_and_errors(tmp_path, monkeypatch):
    """UA-16: default auth_token_env resolves via resolve_auth_token_source() and validates eagerly."""
    # 1) Unset -> both None.
    sb_none = AteEnvSandbox(image=PINNED, endpoint="fake")
    assert sb_none._token is None
    assert sb_none._token_file is None

    # 2) Static SUBSTRATE_ENV_AUTH_TOKEN (trimmed; whitespace-only -> None).
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "  static-tok \n")
    sb_static = AteEnvSandbox(image=PINNED, endpoint="fake")
    assert sb_static._token == "static-tok"
    assert sb_static._token_file is None

    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", " \t\n ")
    sb_blank = AteEnvSandbox(image=PINNED, endpoint="fake")
    assert sb_blank._token is None
    assert sb_blank._token_file is None
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)

    # 3) File-backed SUBSTRATE_ENV_AUTH_TOKEN_FILE -> _token=None, _token_file=plain str path.
    tok_file = tmp_path / "token"
    tok_file.write_text("  file-secret \n", encoding="utf-8")
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", f"  {tok_file} \n")
    sb_file = AteEnvSandbox(image=PINNED, endpoint="fake")
    assert sb_file._token is None
    assert sb_file._token_file == str(tok_file)
    assert type(sb_file._token_file) is str

    # Whitespace-only SUBSTRATE_ENV_AUTH_TOKEN_FILE -> both None.
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", " \t\n ")
    sb_blank_file = AteEnvSandbox(image=PINNED, endpoint="fake")
    assert sb_blank_file._token is None
    assert sb_blank_file._token_file is None
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tok_file))

    # 4) Conflict: both SUBSTRATE_ENV_AUTH_TOKEN and SUBSTRATE_ENV_AUTH_TOKEN_FILE set.
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "static-tok")
    with pytest.raises(ValueError, match="cannot both be set"):
        AteEnvSandbox(image=PINNED, endpoint="fake")
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)

    # 5) Invalid token files: missing, unreadable (directory), non-UTF-8, empty, control, non-ASCII.
    unreadable_dir = tmp_path / "a-dir"
    unreadable_dir.mkdir()
    non_utf8 = tmp_path / "non_utf8"
    non_utf8.write_bytes(b"\xff\xfe")
    empty_file = tmp_path / "empty"
    empty_file.write_text("   \n", encoding="utf-8")
    ctrl_file = tmp_path / "ctrl"
    ctrl_file.write_text("tok\x00bad\n", encoding="utf-8")
    multiline_file = tmp_path / "multi"
    multiline_file.write_text("line1\nline2\n", encoding="utf-8")
    non_ascii_file = tmp_path / "non_ascii"
    non_ascii_file.write_text("tök\n", encoding="utf-8")

    for bad_path, pattern in (
        (tmp_path / "missing", "ate_env_rl: reading SUBSTRATE_ENV_AUTH_TOKEN_FILE"),
        (unreadable_dir, "ate_env_rl: reading SUBSTRATE_ENV_AUTH_TOKEN_FILE"),
        (non_utf8, "ate_env_rl: reading SUBSTRATE_ENV_AUTH_TOKEN_FILE"),
        (empty_file, "is empty"),
        (ctrl_file, "control or non-ASCII"),
        (multiline_file, "control or non-ASCII"),
        (non_ascii_file, "control or non-ASCII"),
    ):
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(bad_path))
        with pytest.raises(ValueError, match=pattern):
            AteEnvSandbox(image=PINNED, endpoint="fake")
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)

    # 6) Invalid SUBSTRATE_ENV_AUTH_TOKEN values (control / non-ASCII).
    for bad_val in ("tok\x01bad", "tok\rbad", "line1\nline2", "tök"):
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", bad_val)
        with pytest.raises(ValueError, match="control or non-ASCII"):
            AteEnvSandbox(image=PINNED, endpoint="fake")


def test_ua16_custom_auth_token_env_ignores_default_token_file(tmp_path, monkeypatch):
    """UA-16: a custom auth_token_env reads only that variable and ignores both default vars."""
    valid_file = tmp_path / "valid-token"
    valid_file.write_text("default-file-secret\n", encoding="utf-8")

    # Even when default env vars conflict AND point to a missing file, custom env ignores both.
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "default-inline")
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tmp_path / "missing-token"))
    monkeypatch.delenv("CUSTOM_TOKEN", raising=False)
    sb_unset = AteEnvSandbox(image=PINNED, endpoint="fake", auth_token_env="CUSTOM_TOKEN")
    assert sb_unset._token is None
    assert sb_unset._token_file is None

    monkeypatch.setenv("CUSTOM_TOKEN", "  \t\n ")
    sb_ws = AteEnvSandbox(image=PINNED, endpoint="fake", auth_token_env="CUSTOM_TOKEN")
    assert sb_ws._token is None
    assert sb_ws._token_file is None

    monkeypatch.setenv("CUSTOM_TOKEN", "  custom-tok \n")
    sb_set = AteEnvSandbox(image=PINNED, endpoint="fake", auth_token_env="CUSTOM_TOKEN")
    assert sb_set._token == "custom-tok"
    assert sb_set._token_file is None

    # Valid SUBSTRATE_ENV_AUTH_TOKEN_FILE alone is also ignored when custom auth_token_env is used.
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(valid_file))
    monkeypatch.delenv("CUSTOM_TOKEN", raising=False)
    sb_valid_ignored = AteEnvSandbox(image=PINNED, endpoint="fake", auth_token_env="CUSTOM_TOKEN")
    assert sb_valid_ignored._token is None
    assert sb_valid_ignored._token_file is None


async def test_ua17_client_for_and_coordinator_forward_token_file(fake_stack, tmp_path, monkeypatch):
    """UA-17: _client_for, _SandboxCoordinator, _coordinator, and AteEnvSandbox support
    token_file, reject conflicts before side effects, and reload rotated token files."""
    import builtins

    _, fakes = fake_stack
    tok_file = tmp_path / "tok"
    tok_file.write_text("tok-v1\n", encoding="utf-8")

    class _StrSub(str):
        pass

    coord: prov._SandboxCoordinator | None = None
    coord_noauth: prov._SandboxCoordinator | None = None
    coord_static: prov._SandboxCoordinator | None = None
    prov._CLIENTS.clear()
    prov._COORDINATORS.clear()
    try:
        # 1) _client_for rejects conflicts (including ""), invalid token_file, and unreadable paths
        # (including missing files and embedded NUL bytes) without mutating _CLIENTS.
        for tok in ("static", ""):
            with pytest.raises(ValueError, match="not both"):
                prov._client_for(fakes.endpoint, tok, token_file=str(tok_file))
        with pytest.raises(ValueError, match="must not be empty"):
            prov._client_for(fakes.endpoint, None, token_file="")
        for bad_tf in (b"/tmp/tok", bytearray(b"/tmp/tok"), tok_file, 123):
            with pytest.raises(TypeError, match="token_file must be a str"):
                prov._client_for(fakes.endpoint, None, token_file=bad_tf)  # type: ignore[arg-type]
        for bad_path in (str(tmp_path / "missing-token"), f"{tmp_path}/bad\x00tok"):
            with pytest.raises(ValueError, match="ate_env_rl: reading auth_token_file"):
                prov._client_for(fakes.endpoint, None, token_file=bad_path)
        assert len(prov._CLIENTS) == 0

        # 2) _client_for keys by (endpoint, token or "", token_file) and reloads on atomic replace.
        c_file = prov._client_for(fakes.endpoint, None, token_file=str(tok_file))
        assert prov._client_for(fakes.endpoint, None, token_file=_StrSub(str(tok_file))) is c_file
        loop = asyncio.get_running_loop()
        assert (fakes.endpoint, "", str(tok_file)) in prov._CLIENTS[loop]

        # Conflict still fails even when a matching entry is already cached.
        with pytest.raises(ValueError, match="not both"):
            prov._client_for(fakes.endpoint, "", token_file=str(tok_file))

        # Send RPC with v1, atomically replace with v2, send RPC with v2 on the same cached client.
        fakes.grpc_auth.clear()
        await c_file.create("ua-rot-1", atespace="ate-env", template_name="swe-2c6g", rootfs_image=PINNED)
        assert fakes.grpc_auth[-1][1] == ["Bearer tok-v1"]

        _atomic_write(tok_file, "tok-v2\n")
        await c_file.get("ua-rot-1", atespace="ate-env")
        assert fakes.grpc_auth[-1][1] == ["Bearer tok-v2"]
        await c_file.delete("ua-rot-1", atespace="ate-env")

        # 3) token_file=None ignores both ambient env vars (even when conflicting) and caches under (endpoint, "", None).
        with monkeypatch.context() as mp:
            mp.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "ambient-tok")
            mp.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tok_file))
            c_noauth = prov._client_for(fakes.endpoint, None)
            assert c_noauth is not c_file
            assert (fakes.endpoint, "", None) in prov._CLIENTS[loop]
            fakes.grpc_auth.clear()
            await c_noauth.create("ua-noauth-1", atespace="ate-env", template_name="swe-2c6g", rootfs_image=PINNED)
            assert fakes.grpc_auth[-1][1] == []
            await c_noauth.delete("ua-noauth-1", atespace="ate-env")

        c_static = prov._client_for(fakes.endpoint, "static-tok")
        assert (fakes.endpoint, "static-tok", None) in prov._CLIENTS[loop]
        fakes.grpc_auth.clear()
        await c_static.create("ua-static-1", atespace="ate-env", template_name="swe-2c6g", rootfs_image=PINNED)
        assert fakes.grpc_auth[-1][1] == ["Bearer static-tok"]
        await c_static.delete("ua-static-1", atespace="ate-env")

        # 4) Keyword-only token_file, preserved positional params, and conflict/validation checks.
        coord_init_sig = inspect.signature(prov._SandboxCoordinator.__init__)
        assert [
            p.name
            for p in coord_init_sig.parameters.values()
            if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ] == [
            "self", "limit", "lease_s", "endpoint", "atespace",
            "token", "recheck_s", "sweep_s", "delete_timeout_s",
        ]
        assert coord_init_sig.parameters["token_file"].kind == inspect.Parameter.KEYWORD_ONLY
        coord_fn_sig = inspect.signature(prov._coordinator)
        assert [
            p.name
            for p in coord_fn_sig.parameters.values()
            if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ] == ["prefix", "limit", "lease_s", "endpoint", "atespace", "token"]
        assert coord_fn_sig.parameters["token_file"].kind == inspect.Parameter.KEYWORD_ONLY
        with pytest.raises(TypeError):
            prov._coordinator("ua", 1, 1.0, fakes.endpoint, "ate-env", None, str(tok_file))  # type: ignore[misc]

        for tok in ("static", ""):
            with pytest.raises(ValueError, match="not both"):
                prov._SandboxCoordinator(
                    limit=0, lease_s=1.0, endpoint=fakes.endpoint, token=tok, token_file=str(tok_file)
                )
        with pytest.raises(ValueError, match="must not be empty"):
            prov._SandboxCoordinator(limit=0, lease_s=1.0, endpoint=fakes.endpoint, token_file="")
        for bad_tf in (b"/tmp/tok", bytearray(b"/tmp/tok"), tok_file, 123):
            with pytest.raises(TypeError, match="token_file must be a str"):
                prov._SandboxCoordinator(
                    limit=0, lease_s=1.0, endpoint=fakes.endpoint, token_file=bad_tf  # type: ignore[arg-type]
                )

        # _coordinator checks conflicts and validation BEFORE importing ray or touching _COORDINATORS
        # (both when _COORDINATORS is empty and when a matching coordinator is already cached).
        real_import = builtins.__import__

        def fail_ray_import(name, *args, **kwargs):
            if name == "ray":
                raise AssertionError("ray should not be imported when token_file args are invalid")
            return real_import(name, *args, **kwargs)

        with monkeypatch.context() as mp:
            mp.setattr(builtins, "__import__", fail_ray_import)
            for cached in (False, True):
                prov._COORDINATORS.clear()
                if cached:
                    prov._COORDINATORS["ua-sandbox-coordinator"] = object()
                for tok in ("static", ""):
                    with pytest.raises(ValueError, match="not both"):
                        prov._coordinator(
                            "ua", 1, 1.0, fakes.endpoint, "ate-env", tok, token_file=str(tok_file)
                        )
                with pytest.raises(ValueError, match="must not be empty"):
                    prov._coordinator("ua", 1, 1.0, fakes.endpoint, "ate-env", None, token_file="")
                with pytest.raises(TypeError, match="token_file must be a str"):
                    prov._coordinator(
                        "ua", 1, 1.0, fakes.endpoint, "ate-env", None, token_file=tok_file  # type: ignore[arg-type]
                    )
        prov._COORDINATORS.clear()

        # 5) _SandboxCoordinator.sweep() uses auth_token_file (reloading on rotation) or auth_token="".
        await c_file.create("ua-sweep-1", atespace="ate-env", template_name="swe-2c6g", rootfs_image=PINNED)
        await c_file.create("ua-sweep-2", atespace="ate-env", template_name="swe-2c6g", rootfs_image=PINNED)
        coord = prov._SandboxCoordinator(
            limit=0, lease_s=1.0, endpoint=fakes.endpoint, atespace="ate-env",
            sweep_s=3600.0, token_file=_StrSub(str(tok_file)),
        )
        assert type(coord._token_file) is str
        coord.abandon("ua-sweep-1")
        coord._sweeper.cancel()
        fakes.grpc_auth.clear()
        assert await coord.sweep() == 1
        assert fakes.grpc_auth[-1][1] == ["Bearer tok-v2"]

        _atomic_write(tok_file, "tok-v3\n")
        coord.abandon("ua-sweep-2")
        coord._sweeper.cancel()
        fakes.grpc_auth.clear()
        assert await coord.sweep() == 1
        assert fakes.grpc_auth[-1][1] == ["Bearer tok-v3"]

        # Unauthenticated coordinator ignores both ambient default auth env vars (even conflicting).
        await c_file.create("ua-sweep-3", atespace="ate-env", template_name="swe-2c6g", rootfs_image=PINNED)
        with monkeypatch.context() as mp:
            mp.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "ambient-tok")
            mp.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tok_file))
            coord_noauth = prov._SandboxCoordinator(
                limit=0, lease_s=1.0, endpoint=fakes.endpoint, atespace="ate-env", sweep_s=3600.0
            )
            coord_noauth.abandon("ua-sweep-3")
            coord_noauth._sweeper.cancel()
            fakes.grpc_auth.clear()
            assert await coord_noauth.sweep() == 1
            assert fakes.grpc_auth[-1][1] == []

        # Static-token coordinator sends its bearer token on sweep.
        await c_file.create("ua-sweep-4", atespace="ate-env", template_name="swe-2c6g", rootfs_image=PINNED)
        coord_static = prov._SandboxCoordinator(
            limit=0, lease_s=1.0, endpoint=fakes.endpoint, atespace="ate-env",
            token="static-tok", sweep_s=3600.0,
        )
        coord_static.abandon("ua-sweep-4")
        coord_static._sweeper.cancel()
        fakes.grpc_auth.clear()
        assert await coord_static.sweep() == 1
        assert fakes.grpc_auth[-1][1] == ["Bearer static-tok"]

        # 6) AteEnvSandbox and _coordinator forward plain-str token_file to _client_for and .remote().
        remote_calls: list[tuple[tuple, dict]] = []

        class _FakeActorHandle:
            def __getattr__(self, _name):
                class _Method:
                    def remote(self, *_a, **_kw):
                        fut = asyncio.get_running_loop().create_future()
                        fut.set_result(None)
                        return fut

                return _Method()

        class _FakeRemoteClass:
            def options(self, **_kw):
                return self

            def remote(self, *args, **kwargs):
                coord_init_sig.bind(None, *args, **kwargs)
                remote_calls.append((args, kwargs))
                return _FakeActorHandle()

        fake_ray = ModuleType("ray")
        fake_ray.is_initialized = lambda: True  # type: ignore[attr-defined]
        fake_ray.remote = lambda **_kw: (lambda _cls: _FakeRemoteClass())  # type: ignore[attr-defined]

        with monkeypatch.context() as mp:
            mp.setitem(sys.modules, "ray", fake_ray)
            prov._coordinator(
                "ua-sub", 0, 10.0, fakes.endpoint, "ate-env", None, token_file=_StrSub(str(tok_file))
            )
            assert len(remote_calls) == 1
            assert remote_calls[0][1] == {"token_file": str(tok_file)}
            assert type(remote_calls[0][1]["token_file"]) is str
            remote_calls.clear()

            mp.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tok_file))
            sb = AteEnvSandbox(
                image=PINNED,
                endpoint=fakes.endpoint,
                atespace="ate-env",
                template="swe-2c6g",
                actor_prefix="ua-tf",
                startup_concurrency=0,
            )
            assert sb._token is None and sb._token_file == str(tok_file)
            fakes.processes.next_procs.append(FakeProc(exit_code=0))
            fakes.grpc_auth.clear()
            await sb.start()
            assert remote_calls == [
                ((0, sb.start_wait_s + 600.0, fakes.endpoint, "ate-env", None), {"token_file": str(tok_file)})
            ]
            assert any(
                method.endswith("/CreateEnvironment") and vals == ["Bearer tok-v3"]
                for method, vals in fakes.grpc_auth
            )
            await sb.stop()
    finally:
        clients_to_close: list = []
        for per_loop in prov._CLIENTS.values():
            clients_to_close.extend(per_loop.values())
        for c_obj in (coord, coord_noauth, coord_static):
            if c_obj is None:
                continue
            if c_obj._sweeper is not None and not c_obj._sweeper.done():
                c_obj._sweeper.cancel()
            if c_obj._client is not None:
                clients_to_close.append(c_obj._client)
        prov._CLIENTS.clear()
        prov._COORDINATORS.clear()
        seen_ids: set[int] = set()
        for c in clients_to_close:
            if c is not None and id(c) not in seen_ids:
                seen_ids.add(id(c))
                await c.close()


async def test_ua19_default_endpoint_uses_https_and_allows_plaintext_override(
    fake_stack, monkeypatch
):
    """UA-19: default endpoint is https://ate-env-api.ate-env.svc:7777; explicit plaintext still works."""
    from uni_agent.sandbox.base import SandboxConfig

    expected_https = "https://ate-env-api.ate-env.svc:7777"
    assert prov.DEFAULT_ENDPOINT == expected_https

    sb_default = AteEnvSandbox(image=PINNED, startup_concurrency=0)
    assert sb_default.endpoint == expected_https

    sb_from_cfg = AteEnvSandbox.from_config(SandboxConfig(provider="ate_env", image=PINNED))
    assert sb_from_cfg.endpoint == expected_https

    # Explicit plaintext override for --api-tls=off callers.
    plaintext = "ate-env-api.ate-env.svc:7777"
    sb_plain = AteEnvSandbox(image=PINNED, endpoint=plaintext, startup_concurrency=0)
    assert sb_plain.endpoint == plaintext
    sb_plain_cfg = AteEnvSandbox.from_config(
        SandboxConfig(provider="ate_env", image=PINNED, sandbox_kwargs={"endpoint": plaintext})
    )
    assert sb_plain_cfg.endpoint == plaintext

    fake_client, fakes = fake_stack
    prov._CLIENTS.clear()
    prov._COORDINATORS.clear()
    created_clients: list = []
    try:
        # Verify AteEnvSandbox.start() forwards the default https:// endpoint to _client_for.
        client_for_endpoints: list[str] = []
        sb_start = AteEnvSandbox(
            image=PINNED, atespace="ate-env", template="swe-2c6g", startup_concurrency=0
        )

        def _spy_client_for(endpoint, token, token_file=None):
            client_for_endpoints.append(endpoint)
            return fake_client

        with monkeypatch.context() as mp:
            mp.setattr(prov, "_client_for", _spy_client_for)
            fakes.processes.next_procs.append(FakeProc(exit_code=0))
            await sb_start.start()
            assert client_for_endpoints == [expected_https]
            await sb_start.stop()

        # Verify real _client_for dials TLS via grpc.aio.secure_channel without requiring openssl.
        with monkeypatch.context() as mp:
            secure_targets: list[str] = []
            real_secure_channel = grpc.aio.secure_channel

            def _spy_secure_channel(target, *args, **kwargs):
                secure_targets.append(target)
                return real_secure_channel(target, *args, **kwargs)

            mp.setattr(grpc.aio, "secure_channel", _spy_secure_channel)
            tls_client = prov._client_for(sb_default.endpoint, None)
            created_clients.append(tls_client)
            assert tls_client._target == "ate-env-api.ate-env.svc:7777"
            assert secure_targets == ["ate-env-api.ate-env.svc:7777"]

        # Verify _coordinator() forwards the default https:// endpoint.
        remote_calls: list[tuple[tuple, dict]] = []

        class _FakeRemoteClass:
            def options(self, **_kw):
                return self

            def remote(self, *args, **kwargs):
                remote_calls.append((args, kwargs))
                return object()

        fake_ray = ModuleType("ray")
        fake_ray.is_initialized = lambda: True  # type: ignore[attr-defined]
        fake_ray.remote = lambda **_kw: (lambda _cls: _FakeRemoteClass())  # type: ignore[attr-defined]

        with monkeypatch.context() as mp:
            mp.setitem(sys.modules, "ray", fake_ray)
            sb_default._coordinator()
            assert len(remote_calls) == 1
            assert remote_calls[0][0][2] == expected_https

        # Explicit plaintext endpoint works end-to-end against the plaintext fake_stack.
        sb_live_plain = AteEnvSandbox(
            image=PINNED,
            endpoint=fakes.endpoint,
            atespace="ate-env",
            template="swe-2c6g",
            startup_concurrency=0,
        )
        assert not fakes.endpoint.startswith("https://")
        fakes.processes.next_procs.append(FakeProc(exit_code=0))
        await sb_live_plain.start()
        assert await sb_live_plain.is_alive()
        await sb_live_plain.stop()
    finally:
        for per_loop in prov._CLIENTS.values():
            created_clients.extend(per_loop.values())
        prov._CLIENTS.clear()
        prov._COORDINATORS.clear()
        seen_ids: set[int] = set()
        for c in created_clients:
            if c is not None and id(c) not in seen_ids:
                seen_ids.add(id(c))
                await c.close()


async def test_ua19_default_endpoint_accepts_tls_ca_file(monkeypatch, tmp_path):
    """UA-19: default https:// endpoint accepts SUBSTRATE_ENV_TLS_CA_FILE; plaintext rejects it (CA-12)."""
    import shutil
    import subprocess

    if shutil.which("openssl") is None:
        pytest.skip("openssl is not installed")
    ca_file = tmp_path / "ca.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-keyout",
            str(tmp_path / "ca.key"),
            "-out",
            str(ca_file),
            "-days",
            "1",
            "-nodes",
            "-subj",
            "/CN=test-ca",
        ],
        check=True,
        capture_output=True,
    )

    prov._CLIENTS.clear()
    created_clients: list = []
    try:
        with monkeypatch.context() as mp:
            mp.setenv("SUBSTRATE_ENV_TLS_CA_FILE", str(ca_file))
            secure_targets: list[str] = []
            real_secure_channel = grpc.aio.secure_channel

            def _spy_secure_channel(target, *args, **kwargs):
                secure_targets.append(target)
                return real_secure_channel(target, *args, **kwargs)

            mp.setattr(grpc.aio, "secure_channel", _spy_secure_channel)
            tls_client = prov._client_for(prov.DEFAULT_ENDPOINT, None)
            created_clients.append(tls_client)
            assert tls_client._target == "ate-env-api.ate-env.svc:7777"
            assert secure_targets == ["ate-env-api.ate-env.svc:7777"]

            with pytest.raises(ValueError, match="https://"):
                prov._client_for("ate-env-api.ate-env.svc:7777", None)
    finally:
        for per_loop in prov._CLIENTS.values():
            created_clients.extend(per_loop.values())
        prov._CLIENTS.clear()
        seen_ids: set[int] = set()
        for c in created_clients:
            if c is not None and id(c) not in seen_ids:
                seen_ids.add(id(c))
                await c.close()
