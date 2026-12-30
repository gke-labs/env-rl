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

"""Interactive attach through the ate-env CLI (AT-29 to AT-32, AT-42, HB-5)."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import textwrap
from pathlib import Path
from typing import Any

import pytest
from harbor.models.task.config import EnvironmentConfig

import ate_env_harbor.environment as env_module

from .conftest import ALPINE

_FAKE_CLI = "/opt/bin/ate-env"
_RELEASES_URL = "https://github.com/gke-labs/env-rl/releases"
_EXPECTED_SHELL_SCRIPT = "if command -v bash >/dev/null 2>&1; then exec bash; else exec sh; fi"
_AUTH_AND_TLS_VARS = (
    "SUBSTRATE_ENV_AUTH_TOKEN",
    "SUBSTRATE_ENV_AUTH_TOKEN_FILE",
    "SUBSTRATE_ENV_TLS_CA_FILE",
    "SUBSTRATE_ENV_TLS_SERVER_NAME",
    "SUBSTRATE_ENV_TLS_CLIENT_CERT",
)
_TLS_SAMPLE = {
    "SUBSTRATE_ENV_TLS_CA_FILE": "/etc/ssl/ate-ca.pem",
    "SUBSTRATE_ENV_TLS_SERVER_NAME": "ate-env-api.ate-env.svc",
    "SUBSTRATE_ENV_TLS_CLIENT_CERT": "/etc/ssl/ate-client.pem",
}


class _FakeProcess:
    def __init__(
        self,
        exit_code: int = 0,
        *,
        on_wait: Any = None,
        gate: asyncio.Event | None = None,
        wait_error: BaseException | None = None,
        ignore_terminate: bool = False,
        terminate_error: BaseException | None = None,
        kill_error: BaseException | None = None,
    ) -> None:
        self._exit_code = exit_code
        self._on_wait = on_wait
        self._gate = gate
        self._wait_error = wait_error
        self._ignore_terminate = ignore_terminate
        self._terminate_error = terminate_error
        self._kill_error = kill_error
        self.returncode: int | None = None
        self.wait_started = asyncio.Event()
        self.waited = 0
        self.terminated = 0
        self.killed = 0
        self._stopped = asyncio.Event()

    async def wait(self) -> int:
        self.wait_started.set()
        if self._on_wait is not None:
            self._on_wait()
        if self._wait_error is not None:
            err, self._wait_error = self._wait_error, None
            raise err
        if self._gate is not None:
            await self._gate.wait()
        if self._ignore_terminate and self.terminated and not self.killed:
            await self._stopped.wait()
        self.waited += 1
        if self.returncode is None:
            self.returncode = self._exit_code
        return self.returncode

    def terminate(self) -> None:
        self.terminated += 1
        if self._terminate_error is not None:
            if self._gate is not None:
                self._gate.set()
            raise self._terminate_error
        if not self._ignore_terminate:
            self.returncode = -signal.SIGTERM
            if self._gate is not None:
                self._gate.set()

    def kill(self) -> None:
        self.killed += 1
        if self._gate is not None:
            self._gate.set()
        self._stopped.set()
        if self._kill_error is not None:
            raise self._kill_error
        self.returncode = -signal.SIGKILL


_AttachCall = tuple[tuple[Any, ...], dict[str, Any], _FakeProcess]


def _patch_attach(
    mp: pytest.MonkeyPatch,
    *,
    cli: str | None = _FAKE_CLI,
    proc_factory: Any = None,
    handlers: dict[signal.Signals, Any] | None = None,
) -> tuple[list[_AttachCall], list[str], dict[signal.Signals, Any]]:
    calls: list[_AttachCall] = []
    which_calls: list[str] = []
    active = (
        handlers
        if handlers is not None
        else {signal.SIGINT: object(), signal.SIGHUP: object()}
    )

    def fake_which(name: str) -> str | None:
        which_calls.append(name)
        return cli

    def fake_signal(sig: signal.Signals, handler: Any) -> Any:
        if handler is None:
            raise TypeError("signal handler must be SIG_IGN, SIG_DFL, or a callable object")
        prev = active[sig]
        active[sig] = handler
        return prev

    async def fake_exec(*args: Any, **kwargs: Any) -> _FakeProcess:
        proc = proc_factory() if proc_factory is not None else _FakeProcess()
        calls.append((args, kwargs, proc))
        return proc

    def forbid_execvp(*args: Any, **kwargs: Any) -> None:
        raise AssertionError(f"os.execvp must not be called: {args!r} {kwargs!r}")

    mp.setattr(shutil, "which", fake_which)
    mp.setattr(signal, "signal", fake_signal)
    mp.setattr(asyncio, "create_subprocess_exec", fake_exec)
    mp.setattr(os, "execvp", forbid_execvp)
    return calls, which_calls, active


def _clear_auth_and_tls(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in _AUTH_AND_TLS_VARS:
        monkeypatch.delenv(var, raising=False)


def _empty_env_dir(tmp_path: Path, name: str) -> Path:
    path = tmp_path / name / "environment"
    path.mkdir(parents=True)
    return path


async def _cleanup_task(task: asyncio.Task[Any]) -> None:
    if not task.done():
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


@pytest.mark.parametrize("exit_code", [0, 1, 7, 137, -signal.SIGKILL, -signal.SIGHUP])
async def test_attach_runs_the_cli_attach_command(fake, make_env, tmp_path, monkeypatch, exit_code):
    """AT-29, HB-5: attach() runs ate-env as a child, inherits stdio, waits, and returns."""
    _clear_auth_and_tls(monkeypatch)
    cfg = EnvironmentConfig(docker_image=ALPINE, workdir=None)
    env = make_env(
        config=cfg,
        environment_dir=_empty_env_dir(tmp_path, "no-wd"),
        atespace="custom-ns",
    )
    await env.start(force_build=False)
    try:
        gate = asyncio.Event()
        with monkeypatch.context() as mp:
            calls, which_calls, _ = _patch_attach(
                mp, proc_factory=lambda: _FakeProcess(exit_code=exit_code, gate=gate)
            )
            task = asyncio.create_task(env.attach())
            try:
                await asyncio.sleep(0)
                assert len(calls) == 1
                args, kwargs, proc = calls[0]
                await asyncio.wait_for(proc.wait_started.wait(), timeout=2.0)
                assert not task.done(), "attach() must wait for the child to exit"
                gate.set()
                assert await task is None
            finally:
                gate.set()
                await _cleanup_task(task)

        assert which_calls == ["ate-env"]
        assert list(args) == [
            _FAKE_CLI,
            env.env_id,
            "attach",
            "--api",
            fake.addr,
            "--atespace",
            "custom-ns",
        ]
        assert kwargs.get("stdin") is None
        assert kwargs.get("stdout") is None
        assert kwargs.get("stderr") is None
        assert not kwargs.get("start_new_session", False)
        assert proc.waited == 1
        assert proc.terminated == 0 and proc.killed == 0
    finally:
        await env.stop(delete=True)
    assert fake.state.deletes == [env.env_id]


async def test_attach_passes_the_task_workdir(fake, make_env, tmp_path, monkeypatch):
    """AT-42: --cwd uses task workdir, else Dockerfile WORKDIR, else kwarg, else is omitted."""
    _clear_auth_and_tls(monkeypatch)
    task_wd = str(tmp_path / "task-wd")
    df_base = tmp_path / "df-wd"
    df_wd = str(df_base / "sub")
    kwarg_wd = str(tmp_path / "kwarg-wd")
    dockerfile = (
        "FROM alpine:3.20\nWORKDIR /ignored-stage\n"
        f"FROM alpine:3.20\nWORKDIR {df_base}\nWORKDIR sub\n"
    )

    cases = [
        ("task-wins", task_wd, dockerfile, kwarg_wd, task_wd),
        ("dockerfile-wins", None, dockerfile, kwarg_wd, df_wd),
        ("empty-task-uses-dockerfile", "", dockerfile, kwarg_wd, df_wd),
        ("kwarg-wins-no-dockerfile", None, None, kwarg_wd, kwarg_wd),
        ("kwarg-wins-dockerfile-without-workdir", None, "FROM alpine:3.20\n", kwarg_wd, kwarg_wd),
        ("none-set", None, None, None, None),
        ("empty-kwarg-omitted", "", None, "", None),
    ]
    for name, cfg_wd, df_text, kw_wd, expected in cases:
        env_dir = _empty_env_dir(tmp_path, name)
        if df_text is not None:
            (env_dir / "Dockerfile").write_text(df_text)
        cfg = EnvironmentConfig(docker_image=ALPINE, workdir=cfg_wd)
        env = make_env(config=cfg, environment_dir=env_dir, workdir=kw_wd)
        await env.start(force_build=False)
        try:
            with monkeypatch.context() as mp:
                calls, _, _ = _patch_attach(mp)
                await env.attach()
            argv = list(calls[0][0])
            base = [_FAKE_CLI, env.env_id, "attach", "--api", fake.addr, "--atespace", "ate-env"]
            if expected is None:
                assert argv == base, name
            else:
                assert argv == [*base, "--cwd", expected], name
            # Matches exec() with no cwd argument.
            await env.exec("true")
            assert fake.state.execs[-1]["cwd"] == (expected or ""), name
        finally:
            await env.stop(delete=True)


async def test_attach_puts_tool_paths_first_on_path(fake, make_env, tmp_path, monkeypatch):
    """AT-42: tool_paths prepends a quoted PATH prefix before the default shell script."""
    _clear_auth_and_tls(monkeypatch)
    first = tmp_path / "layer one" / "bin"
    second = tmp_path / "layer'two$x" / "bin"
    first.mkdir(parents=True)
    second.mkdir(parents=True)
    stub_bash = first / "bash"
    stub_bash.write_text('#!/bin/sh\nprintf "%s" "$PATH"\n')
    stub_bash.chmod(0o755)

    for tool_paths in ([str(first), str(second)], f"{first}:{second}"):
        env = make_env(tool_paths=tool_paths)
        await env.start(force_build=False)
        try:
            with monkeypatch.context() as mp:
                calls, _, _ = _patch_attach(mp)
                await env.attach()
            argv = list(calls[0][0])
            joined = f"{first}:{second}"
            expected_script = (
                f"PATH={shlex.quote(joined)}${{PATH:+:$PATH}}; export PATH; "
                f"{_EXPECTED_SHELL_SCRIPT}"
            )
            assert expected_script == env._tooled(_EXPECTED_SHELL_SCRIPT)
            assert argv == [
                _FAKE_CLI,
                env.env_id,
                "attach",
                "--api",
                fake.addr,
                "--atespace",
                "ate-env",
                "--cwd",
                str(make_env.work),
                "--",
                "/bin/sh",
                "-c",
                expected_script,
            ]
            # Verify /bin/sh runs the script with the tool paths first and no trailing colon.
            with_path = subprocess.run(
                argv[-3:],
                env={"PATH": "/usr/bin:/bin"},
                capture_output=True,
                text=True,
                check=True,
                timeout=10,
            )
            assert with_path.stdout == f"{joined}:/usr/bin:/bin"
            empty_path = subprocess.run(
                argv[-3:],
                env={"PATH": ""},
                capture_output=True,
                text=True,
                check=True,
                timeout=10,
            )
            assert empty_path.stdout == joined
        finally:
            await env.stop(delete=True)

    # With tool_paths and no workdir, -- follows --atespace directly with no --cwd.
    no_wd = make_env(
        config=EnvironmentConfig(docker_image=ALPINE, workdir=None),
        environment_dir=_empty_env_dir(tmp_path, "tools-no-wd"),
        tool_paths=[str(first)],
    )
    await no_wd.start(force_build=False)
    try:
        with monkeypatch.context() as mp:
            calls, _, _ = _patch_attach(mp)
            await no_wd.attach()
        assert list(calls[0][0]) == [
            _FAKE_CLI,
            no_wd.env_id,
            "attach",
            "--api",
            fake.addr,
            "--atespace",
            "ate-env",
            "--",
            "/bin/sh",
            "-c",
            f"PATH={shlex.quote(str(first))}${{PATH:+:$PATH}}; export PATH; "
            f"{_EXPECTED_SHELL_SCRIPT}",
        ]
    finally:
        await no_wd.stop(delete=True)

    for empty in (None, "", []):
        env = make_env(tool_paths=empty)
        await env.start(force_build=False)
        try:
            with monkeypatch.context() as mp:
                calls, _, _ = _patch_attach(mp)
                await env.attach()
            argv = list(calls[0][0])
            assert "--" not in argv
            assert argv[-2:] == ["--cwd", str(make_env.work)]
        finally:
            await env.stop(delete=True)


def test_attach_default_command_matches_the_cli():
    """AT-42: pin the provider's default attach shell script to cmd/ate-env/attach.go."""
    attach_go = Path(__file__).resolve().parents[3] / "cmd" / "ate-env" / "attach.go"
    src = attach_go.read_text(encoding="utf-8")
    match = re.search(
        r'^\s*defaultAttachShellScript\s*=\s*"((?:[^"\\]|\\.)*)"\s*$',
        src,
        re.MULTILINE,
    )
    assert match is not None, "expected defaultAttachShellScript in cmd/ate-env/attach.go"
    cli_script = json.loads(f'"{match.group(1)}"')
    assert env_module._DEFAULT_ATTACH_SHELL_SCRIPT == cli_script
    assert '[]string{"/bin/sh", "-c", defaultAttachShellScript}' in src


async def test_attach_passes_the_token_in_the_environment(fake, make_env, monkeypatch, caplog):
    """AT-30: a provider token goes in the child env, drops the token file, and stays off argv."""
    _clear_auth_and_tls(monkeypatch)

    # Explicit api_token kwarg overrides parent token and drops SUBSTRATE_ENV_AUTH_TOKEN_FILE.
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "parent-other")
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", "/tmp/parent.token")
    env = make_env(api_token="kwarg-secret")
    await env.start(force_build=False)
    try:
        with monkeypatch.context() as mp, caplog.at_level(logging.DEBUG):
            for key, value in _TLS_SAMPLE.items():
                mp.setenv(key, value)
            mp.setenv("TERM", "screen-256color")
            parent_before = dict(os.environ)
            calls, _, _ = _patch_attach(mp)
            await env.attach()
            assert dict(os.environ) == parent_before
        args, kwargs, _ = calls[0]
        child_env = kwargs["env"]
        assert child_env is not os.environ
        expected = dict(parent_before)
        expected["SUBSTRATE_ENV_AUTH_TOKEN"] = "kwarg-secret"
        del expected["SUBSTRATE_ENV_AUTH_TOKEN_FILE"]
        assert child_env == expected
        assert "SUBSTRATE_ENV_AUTH_TOKEN_FILE" not in child_env
        assert all("kwarg-secret" not in str(a) and "parent-other" not in str(a) for a in args)
        assert "kwarg-secret" not in caplog.text

        # Also succeeds when SUBSTRATE_ENV_AUTH_TOKEN_FILE is absent from the parent.
        with monkeypatch.context() as mp:
            mp.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)
            parent_before = dict(os.environ)
            calls, _, _ = _patch_attach(mp)
            await env.attach()
            assert dict(os.environ) == parent_before
        child_env = calls[0][1]["env"]
        assert child_env == {**parent_before, "SUBSTRATE_ENV_AUTH_TOKEN": "kwarg-secret"}
        assert "SUBSTRATE_ENV_AUTH_TOKEN_FILE" not in child_env
    finally:
        await env.stop(delete=True)

    # Token read from SUBSTRATE_ENV_AUTH_TOKEN at construction (with api_token=None or "").
    for api_token in (None, ""):
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "env-secret")
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", "/tmp/parent.token")
        env = make_env(api_token=api_token)
        await env.start(force_build=False)
        try:
            with monkeypatch.context() as mp:
                mp.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "later-parent")
                for key, value in _TLS_SAMPLE.items():
                    mp.setenv(key, value)
                parent_before = dict(os.environ)
                calls, _, _ = _patch_attach(mp)
                await env.attach()
                assert dict(os.environ) == parent_before
            args, kwargs, _ = calls[0]
            child_env = kwargs["env"]
            assert child_env is not os.environ
            expected = dict(parent_before)
            expected["SUBSTRATE_ENV_AUTH_TOKEN"] = "env-secret"
            del expected["SUBSTRATE_ENV_AUTH_TOKEN_FILE"]
            assert child_env == expected
            assert all("env-secret" not in str(a) and "later-parent" not in str(a) for a in args)
        finally:
            await env.stop(delete=True)


@pytest.mark.parametrize(
    ("api_token", "init_env_token"),
    [(None, None), ("", None), (None, "")],
    ids=["unset", "empty-kwarg", "empty-env"],
)
async def test_attach_without_token_keeps_the_environment(
    fake, make_env, tmp_path, monkeypatch, api_token, init_env_token
):
    """AT-30: without a provider token, the child environment equals the parent's."""
    _clear_auth_and_tls(monkeypatch)
    token_file = tmp_path / "token"
    token_file.write_text("file-secret\n")
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(token_file))
    if init_env_token is not None:
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", init_env_token)

    env = make_env(api_token=api_token)
    await env.start(force_build=False)
    try:
        # TLS variables and SUBSTRATE_ENV_AUTH_TOKEN_FILE pass through unchanged.
        with monkeypatch.context() as mp:
            for key, value in _TLS_SAMPLE.items():
                mp.setenv(key, value)
            parent_before = dict(os.environ)
            calls, _, _ = _patch_attach(mp)
            await env.attach()
            assert dict(os.environ) == parent_before
        args, kwargs, _ = calls[0]
        assert kwargs["env"] is not os.environ
        assert kwargs["env"] == parent_before
        assert all("file-secret" not in str(a) for a in args)

        # A parent SUBSTRATE_ENV_AUTH_TOKEN added after construction also passes through unchanged.
        with monkeypatch.context() as mp:
            mp.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "late-parent-secret")
            for key, value in _TLS_SAMPLE.items():
                mp.setenv(key, value)
            parent_before = dict(os.environ)
            calls, _, _ = _patch_attach(mp)
            await env.attach()
            assert dict(os.environ) == parent_before
        args, kwargs, _ = calls[0]
        assert kwargs["env"] is not os.environ
        assert kwargs["env"] == parent_before
        assert all("late-parent-secret" not in str(a) for a in args)
    finally:
        await env.stop(delete=True)


async def test_attach_ignores_hangup_while_the_cli_runs(fake, make_env, monkeypatch):
    """AT-31: SIGINT and SIGHUP are ignored while the child runs and restored on every exit."""
    _clear_auth_and_tls(monkeypatch)
    env = make_env()
    await env.start(force_build=False)
    try:
        # Normal return restores custom handlers, SIG_DFL (falsy 0), and SIG_IGN.
        def prev_int(_s: int, _f: Any) -> None:
            pass

        def prev_hup(_s: int, _f: Any) -> None:
            pass

        for initial, exit_code in (
            ({signal.SIGINT: prev_int, signal.SIGHUP: signal.SIG_DFL}, 0),
            ({signal.SIGINT: signal.SIG_DFL, signal.SIGHUP: signal.SIG_IGN}, 7),
        ):
            active = dict(initial)
            seen_at_spawn: list[dict[signal.Signals, Any]] = []
            seen_at_wait: list[dict[signal.Signals, Any]] = []

            def make_proc() -> _FakeProcess:
                seen_at_spawn.append(dict(active))
                return _FakeProcess(
                    exit_code=exit_code,
                    on_wait=lambda: seen_at_wait.append(dict(active)),
                )

            with monkeypatch.context() as mp:
                _patch_attach(mp, proc_factory=make_proc, handlers=active)
                await env.attach()
            ignored = {signal.SIGINT: signal.SIG_IGN, signal.SIGHUP: signal.SIG_IGN}
            assert seen_at_spawn == [ignored]
            assert seen_at_wait == [ignored]
            assert active == initial

        # A C-level previous handler (None) is restored as SIG_DFL instead of raising TypeError.
        active = {signal.SIGINT: None, signal.SIGHUP: prev_int}
        with monkeypatch.context() as mp:
            _patch_attach(mp, handlers=active)
            await env.attach()
        assert active == {signal.SIGINT: signal.SIG_DFL, signal.SIGHUP: prev_int}

        # Failure installing the second handler restores the first and spawns no child.
        active = {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}
        sig_calls: list[tuple[signal.Signals, Any]] = []
        with monkeypatch.context() as mp:
            calls, _, _ = _patch_attach(mp, handlers=active)

            def fail_second(sig: signal.Signals, handler: Any) -> Any:
                sig_calls.append((sig, handler))
                if sig == signal.SIGHUP:
                    raise OSError("cannot install SIGHUP")
                prev = active[sig]
                active[sig] = handler
                return prev

            mp.setattr(signal, "signal", fail_second)
            with pytest.raises(OSError, match="cannot install SIGHUP"):
                await env.attach()
        assert calls == []
        assert active == {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}
        assert sig_calls == [
            (signal.SIGINT, signal.SIG_IGN),
            (signal.SIGHUP, signal.SIG_IGN),
            (signal.SIGINT, prev_int),
        ]

        # Failure restoring SIGHUP still restores SIGINT.
        active = {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}
        with monkeypatch.context() as mp:
            _patch_attach(mp, handlers=active)

            def fail_restore_hup(sig: signal.Signals, handler: Any) -> Any:
                if sig == signal.SIGHUP and handler is prev_hup:
                    raise OSError("cannot restore SIGHUP")
                prev = active[sig]
                active[sig] = handler
                return prev

            mp.setattr(signal, "signal", fail_restore_hup)
            with pytest.raises(OSError, match="cannot restore SIGHUP"):
                await env.attach()
        assert active[signal.SIGINT] is prev_int

        # Failure spawning the child restores both handlers.
        active = {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}
        with monkeypatch.context() as mp:
            _patch_attach(mp, handlers=active)

            async def fail_spawn(*_args: Any, **_kwargs: Any) -> Any:
                raise PermissionError("cannot exec ate-env")

            mp.setattr(asyncio, "create_subprocess_exec", fail_spawn)
            with pytest.raises(PermissionError, match="cannot exec ate-env"):
                await env.attach()
        assert active == {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}

        # Failure waiting on the child restores both handlers.
        active = {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}
        with monkeypatch.context() as mp:
            _patch_attach(
                mp,
                proc_factory=lambda: _FakeProcess(wait_error=RuntimeError("wait boom")),
                handlers=active,
            )
            with pytest.raises(RuntimeError, match="wait boom"):
                await env.attach()
        assert active == {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}

        ignored = {signal.SIGINT: signal.SIG_IGN, signal.SIGHUP: signal.SIG_IGN}

        async def cancel_running(
            proc: _FakeProcess,
            active: dict[signal.Signals, Any],
            *,
            terminate_timeout: float = 5.0,
            double_cancel: bool = False,
        ) -> asyncio.CancelledError:
            with monkeypatch.context() as mp:
                mp.setattr(env_module, "_ATTACH_TERMINATE_TIMEOUT", terminate_timeout)
                _patch_attach(mp, proc_factory=lambda: proc, handlers=active)
                task = asyncio.create_task(env.attach())
                try:
                    await asyncio.wait_for(proc.wait_started.wait(), timeout=2.0)
                    proc.wait_started.clear()
                    task.cancel("first")
                    if double_cancel:
                        # Wait until attach() sends SIGTERM and enters the bounded wait_for().
                        await asyncio.wait_for(proc.wait_started.wait(), timeout=2.0)
                        assert proc.terminated == 1 and not task.done()
                        task.cancel("second")
                    with pytest.raises(asyncio.CancelledError) as exc_info:
                        await task
                    return exc_info.value
                finally:
                    await _cleanup_task(task)

        # Cancellation terminates the child, waits while signals stay ignored, and restores both.
        active = {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}
        seen_on_wait: list[dict[signal.Signals, Any]] = []
        proc = _FakeProcess(
            gate=asyncio.Event(), on_wait=lambda: seen_on_wait.append(dict(active))
        )
        await cancel_running(proc, active)
        assert proc.terminated == 1 and proc.killed == 0 and proc.waited == 1
        assert seen_on_wait == [ignored, ignored]
        assert active == {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}

        # Cancellation kills a child that ignores SIGTERM past the bound and restores both.
        active = {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}
        seen_on_wait = []
        proc = _FakeProcess(
            gate=asyncio.Event(),
            ignore_terminate=True,
            on_wait=lambda: seen_on_wait.append(dict(active)),
        )
        await cancel_running(proc, active, terminate_timeout=0.01)
        assert proc.terminated == 1 and proc.killed == 1 and proc.waited == 1
        assert seen_on_wait == [ignored, ignored, ignored]
        assert active == {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}

        # A second cancellation during the SIGTERM wait kills, waits, and preserves the cancel.
        active = {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}
        seen_on_wait = []
        proc = _FakeProcess(
            gate=asyncio.Event(),
            ignore_terminate=True,
            on_wait=lambda: seen_on_wait.append(dict(active)),
        )
        exc = await cancel_running(proc, active, double_cancel=True)
        assert exc.args == ("second",)
        assert proc.terminated == 1 and proc.killed == 1 and proc.waited == 1
        assert seen_on_wait == [ignored, ignored, ignored]
        assert active == {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}

        # Cancellation handles a child that already exited before terminate() runs.
        active = {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}
        proc = _FakeProcess(gate=asyncio.Event(), terminate_error=ProcessLookupError())
        await cancel_running(proc, active)
        assert proc.terminated == 1 and proc.killed == 0 and proc.waited == 1
        assert active == {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}

        # Cancellation handles a child that exits right before kill() runs.
        active = {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}
        proc = _FakeProcess(
            gate=asyncio.Event(), ignore_terminate=True, kill_error=ProcessLookupError()
        )
        await cancel_running(proc, active, terminate_timeout=0.01)
        assert proc.terminated == 1 and proc.killed == 1 and proc.waited == 1
        assert active == {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}

        # Cancellation skips terminate() when returncode is already set.
        active = {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}
        exited = _FakeProcess(wait_error=asyncio.CancelledError())
        exited.returncode = 0
        with monkeypatch.context() as mp:
            _patch_attach(mp, proc_factory=lambda: exited, handlers=active)
            with pytest.raises(asyncio.CancelledError):
                await env.attach()
        assert exited.terminated == 0 and exited.killed == 0
        assert active == {signal.SIGINT: prev_int, signal.SIGHUP: prev_hup}

        # Calling attach() off the main thread propagates ValueError and spawns no child.
        real_signal = signal.signal
        with monkeypatch.context() as mp:
            calls, _, _ = _patch_attach(mp)
            mp.setattr(signal, "signal", real_signal)
            with pytest.raises(ValueError, match="main thread"):
                await asyncio.to_thread(lambda: asyncio.run(env.attach()))
        assert calls == []
    finally:
        await env.stop(delete=True)


async def test_attach_without_the_cli_raises_not_implemented(fake, make_env, monkeypatch):
    """AT-32, HB-5: missing ate-env raises NotImplementedError naming the release URL."""
    _clear_auth_and_tls(monkeypatch)
    env = make_env()
    await env.start(force_build=False)
    try:
        sig_calls: list[Any] = []
        with monkeypatch.context() as mp:
            calls, which_calls, _ = _patch_attach(mp, cli=None)
            mp.setattr(signal, "signal", lambda *a: sig_calls.append(a))
            with pytest.raises(NotImplementedError) as exc_info:
                await env.attach()
        msg = str(exc_info.value)
        assert "ate-env" in msg
        assert _RELEASES_URL in msg
        # Harbor prints NotImplementedError through Rich markup (`[red]...[/red]`).
        assert "[" not in msg and "]" not in msg
        assert which_calls == ["ate-env"]
        assert calls == []
        assert sig_calls == []
    finally:
        await env.stop(delete=True)


async def test_attach_before_start_raises(fake, make_env, monkeypatch):
    """AT-32, HB-5: attach() raises RuntimeError before start and after stop."""
    _clear_auth_and_tls(monkeypatch)
    env = make_env()
    for cli in (_FAKE_CLI, None):
        sig_calls: list[Any] = []
        with monkeypatch.context() as mp:
            calls, which_calls, _ = _patch_attach(mp, cli=cli)
            mp.setattr(signal, "signal", lambda *a: sig_calls.append(a))
            with pytest.raises(RuntimeError, match="not started"):
                await env.attach()
        assert which_calls == []
        assert calls == []
        assert sig_calls == []

    for delete in (True, False):
        started = make_env()
        await started.start(force_build=False)
        await started.stop(delete=delete)
        sig_calls = []
        with monkeypatch.context() as mp:
            calls, which_calls, _ = _patch_attach(mp)
            mp.setattr(signal, "signal", lambda *a: sig_calls.append(a))
            with pytest.raises(RuntimeError, match="not started"):
                await started.attach()
        assert which_calls == []
        assert calls == []
        assert sig_calls == []


async def test_attach_real_child_inherits_stdio_env_and_handles_cancel(
    fake, make_env, tmp_path, monkeypatch
):
    """AT-29, AT-30, AT-31: real subprocess inherits stdio, env, and pgrp, and exits on cancel."""
    _clear_auth_and_tls(monkeypatch)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    report = tmp_path / "report.json"
    ready = tmp_path / "ready"
    termed = tmp_path / "termed"
    stub_py = tmp_path / "stub.py"
    stub_py.write_text(
        textwrap.dedent(
            """\
            import json, os, pathlib, signal, sys, time
            mode = os.environ["STUB_MODE"]
            got_term = False
            if mode == "ignore-term":
                def _on_term(_s, _f):
                    global got_term
                    got_term = True
                signal.signal(signal.SIGTERM, _on_term)
            fds = [[os.fstat(fd).st_dev, os.fstat(fd).st_ino] for fd in (0, 1, 2)]
            data = {
                "argv": sys.argv[1:],
                "fds": fds,
                "pgrp": os.getpgrp(),
                "pid": os.getpid(),
                "token": os.environ.get("SUBSTRATE_ENV_AUTH_TOKEN"),
                "has_token_file": "SUBSTRATE_ENV_AUTH_TOKEN_FILE" in os.environ,
                "tls_ca": os.environ.get("SUBSTRATE_ENV_TLS_CA_FILE"),
            }
            pathlib.Path(os.environ["STUB_REPORT"]).write_text(json.dumps(data))
            pathlib.Path(os.environ["STUB_READY"]).write_text("ready")
            if mode == "kill":
                os.kill(os.getpid(), signal.SIGKILL)
            if mode in ("sleep", "ignore-term"):
                termed_path = pathlib.Path(os.environ["STUB_TERMED"])
                end = time.monotonic() + 30.0
                while time.monotonic() < end:
                    if got_term and not termed_path.exists():
                        termed_path.write_text("termed")
                    time.sleep(0.02)
            sys.exit(int(mode))
            """
        )
    )
    stub = bin_dir / "ate-env"
    # Use /bin/sh to exec sys.executable so long or space-containing venv paths work.
    stub.write_text(
        f'#!/bin/sh\nexec {shlex.quote(sys.executable)} {shlex.quote(str(stub_py))} "$0" "$@"\n'
    )
    stub.chmod(0o755)

    async def wait_for_file(path: Path, task: asyncio.Task[Any], label: str) -> None:
        deadline = asyncio.get_running_loop().time() + 10.0
        while not path.exists():
            if task.done():
                await task
                raise AssertionError(f"stub exited before {label}")
            assert asyncio.get_running_loop().time() < deadline, f"timed out waiting for {label}"
            await asyncio.sleep(0.01)

    got_hup: list[int] = []

    def record_hup(signum: int, _frame: Any) -> None:
        got_hup.append(signum)

    env = make_env(api_token="real-secret")
    await env.start(force_build=False)
    # Install a non-SIG_IGN SIGHUP handler so the check is non-vacuous under nohup/daemons.
    orig_hup = signal.signal(signal.SIGHUP, record_hup)
    try:
        parent_fds = [[os.fstat(fd).st_dev, os.fstat(fd).st_ino] for fd in (0, 1, 2)]
        raw_int = signal.getsignal(signal.SIGINT)
        expected_int = signal.SIG_DFL if raw_int is None else raw_int

        for mode in ("7", "kill"):
            report.unlink(missing_ok=True)
            ready.unlink(missing_ok=True)
            with monkeypatch.context() as mp:
                mp.setenv("PATH", str(bin_dir))
                mp.setenv("STUB_REPORT", str(report))
                mp.setenv("STUB_READY", str(ready))
                mp.setenv("STUB_TERMED", str(termed))
                mp.setenv("STUB_MODE", mode)
                mp.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", "/tmp/ignored.token")
                mp.setenv("SUBSTRATE_ENV_TLS_CA_FILE", "/etc/ssl/ate-ca.pem")
                assert await env.attach() is None
            data = json.loads(report.read_text())
            assert data["argv"] == [
                str(stub),
                env.env_id,
                "attach",
                "--api",
                fake.addr,
                "--atespace",
                "ate-env",
                "--cwd",
                str(make_env.work),
            ]
            assert data["fds"] == parent_fds
            assert data["pgrp"] == os.getpgrp()
            assert data["token"] == "real-secret"
            assert data["has_token_file"] is False
            assert data["tls_ca"] == "/etc/ssl/ate-ca.pem"
            assert signal.getsignal(signal.SIGINT) == expected_int
            assert signal.getsignal(signal.SIGHUP) is record_hup

        # Real SIGHUP is ignored while running; cancel, timeout, and double cancel all reap.
        for mode, terminate_timeout, double_cancel in (
            ("sleep", 10.0, False),
            ("ignore-term", 0.05, False),
            ("ignore-term", 10.0, True),
        ):
            report.unlink(missing_ok=True)
            ready.unlink(missing_ok=True)
            termed.unlink(missing_ok=True)
            with monkeypatch.context() as mp:
                mp.setattr(env_module, "_ATTACH_TERMINATE_TIMEOUT", terminate_timeout)
                mp.setenv("PATH", str(bin_dir))
                mp.setenv("STUB_REPORT", str(report))
                mp.setenv("STUB_READY", str(ready))
                mp.setenv("STUB_TERMED", str(termed))
                mp.setenv("STUB_MODE", mode)
                task = asyncio.create_task(env.attach())
                try:
                    await wait_for_file(ready, task, "ready")
                    assert signal.getsignal(signal.SIGINT) == signal.SIG_IGN
                    assert signal.getsignal(signal.SIGHUP) == signal.SIG_IGN
                    if mode == "sleep":
                        signal.raise_signal(signal.SIGHUP)
                        assert got_hup == []
                    pid = json.loads(report.read_text())["pid"]
                    task.cancel("first")
                    if double_cancel:
                        await wait_for_file(termed, task, "SIGTERM")
                        task.cancel("second")
                    with pytest.raises(asyncio.CancelledError) as exc_info:
                        await task
                    if double_cancel:
                        assert exc_info.value.args == ("second",)
                finally:
                    await _cleanup_task(task)
            assert signal.getsignal(signal.SIGINT) == expected_int
            assert signal.getsignal(signal.SIGHUP) is record_hup
            with pytest.raises(ChildProcessError):
                os.waitpid(pid, os.WNOHANG)

        signal.raise_signal(signal.SIGHUP)
        assert got_hup == [signal.SIGHUP]
    finally:
        signal.signal(signal.SIGHUP, signal.SIG_DFL if orig_hup is None else orig_hup)
        await env.stop(delete=True)
