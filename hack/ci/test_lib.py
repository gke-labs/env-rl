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

"""Unit tests for hack/ci/lib.py helpers, without a cluster."""

from __future__ import annotations

import io
import os
import signal
import socket
import subprocess
import sys
import tempfile
import textwrap
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

import lib


class _FakeProc:
    """Minimal Popen double that records the port-forward log path and signals."""

    def __init__(self, cmd: list[str], log_path: str) -> None:
        self.cmd = cmd
        self.log_path = Path(log_path)
        self.returncode: int | None = None
        self.terminated = False

    def poll(self) -> int | None:
        return self.returncode

    def terminate(self) -> None:
        self.terminated = True
        self.returncode = -15

    def wait(self, timeout: float | None = None) -> int:
        assert self.returncode is not None
        return self.returncode

    def kill(self) -> None:
        self.returncode = -9


class _FakeDiagProc:
    """Minimal Popen double for a diagnostic kubectl command."""

    def __init__(self, pid: int, cmd: list[str], stdout, handler, record: dict) -> None:
        self.pid = pid
        self.cmd = cmd
        self.stdout = stdout
        self.handler = handler
        self.record = record
        self.killed = False

    def wait(self, timeout: float | None = None) -> int:
        if self.killed:
            return -9
        self.record["timeout"] = timeout
        return self.handler(self.cmd, self.stdout)

    def kill(self) -> None:
        self.killed = True


def _install_fake_forward(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    port_states: list[bool] | None = None,
    diag_handler=None,
):
    """Installs fake Popen, killpg, port_open, and tempdir.

    Returns (port_forward_procs, diag_calls, killed_pgids).
    """
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    procs: list[_FakeProc] = []
    calls: list[tuple[list[str], dict]] = []
    killed_pgids: list[tuple[int, int]] = []
    handler = diag_handler if diag_handler is not None else _ok_diag

    def fake_popen(cmd, **kwargs):
        argv = list(cmd)
        if "port-forward" in argv:
            proc = _FakeProc(argv, kwargs["stdout"].name)
            procs.append(proc)
            return proc
        record = dict(kwargs)
        calls.append((argv, record))
        return _FakeDiagProc(1000 + len(calls), argv, kwargs["stdout"], handler, record)

    states = list(port_states if port_states is not None else [False, True])
    monkeypatch.setattr(lib.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(lib.os, "killpg", lambda pid, sig: killed_pgids.append((pid, sig)))
    monkeypatch.setattr(lib, "port_open", lambda _host, _port, timeout=0.5: states.pop(0) if states else False)
    return procs, calls, killed_pgids


def _expected_diag_cmds(context: str, namespace: str, svc: str) -> list[list[str]]:
    kctl = ["kubectl", f"--context={context}", "-n", namespace]
    log_args = [
        "logs",
        svc,
        "--all-pods",
        "--all-containers",
        "--ignore-errors",
        "--pod-running-timeout=5s",
        "--tail=100",
    ]
    return [
        [*kctl, "get", "pods", "-o", "wide"],
        [*kctl, *log_args],
        [*kctl, *log_args, "--previous"],
    ]


def _ok_diag(cmd: list[str], stdout) -> int:
    if "get" in cmd:
        stdout.write("NAME              READY   STATUS    RESTARTS\nate-env-api-abc   1/1     Running   1 (20s ago)\n")
    elif "--previous" in cmd:
        stdout.write("[pod/ate-env-api-abc/ate-env-api] panic: boom\n")
    else:
        stdout.write("[pod/ate-env-api-abc/ate-env-api] listening on :7777\n")
    return 0


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.mark.parametrize("raise_in_body", [False, True])
def test_live_port_forward_stops_quietly_and_removes_log(monkeypatch, tmp_path, capsys, raise_in_body):
    procs, calls, _ = _install_fake_forward(monkeypatch, tmp_path)

    if raise_in_body:
        with (
            pytest.raises(RuntimeError, match="test assertion failed"),
            lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", 17777),
        ):
            procs[0].log_path.write_text("Handling connection for 17777\n")
            raise RuntimeError("test assertion failed")
    else:
        with lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", 17777) as addr:
            assert addr == "127.0.0.1:17777"
            procs[0].log_path.write_text("Handling connection for 17777\n")

    captured = capsys.readouterr()
    assert procs[0].terminated
    assert calls == []
    assert captured.out == ""
    assert captured.err == ""
    assert not procs[0].log_path.exists()
    assert list(tmp_path.glob("pf-*.log")) == []


def test_startup_exit_reports_once_in_exception(monkeypatch, tmp_path, capsys):
    procs, calls, _ = _install_fake_forward(monkeypatch, tmp_path, port_states=[False])
    real_popen = lib.subprocess.Popen

    def dead_popen(cmd, **kwargs):
        proc = real_popen(cmd, **kwargs)
        if "port-forward" in cmd:
            proc.log_path.write_bytes(b"error: service not found \xff\n")
            proc.returncode = 1
        return proc

    monkeypatch.setattr(lib.subprocess, "Popen", dead_popen)

    with (
        pytest.raises(RuntimeError, match=r"port-forward exited early \(1\):\nerror: service not found \ufffd"),
        lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", 17777),
    ):
        raise AssertionError("body must not run")

    captured = capsys.readouterr()
    assert calls == []
    assert captured.out == ""
    assert captured.err == ""
    assert not procs[0].log_path.exists()


def test_exit_between_last_startup_check_and_timeout_prints_diagnostics(monkeypatch, tmp_path, capsys):
    procs, calls, _ = _install_fake_forward(monkeypatch, tmp_path, port_states=[False, False])

    def fake_wait_until(pred, timeout=30.0, interval=0.5, what="condition"):
        assert not pred()
        procs[0].log_path.write_text("error: lost connection to pod\n")
        procs[0].returncode = 1
        raise TimeoutError(f"Timed out waiting for {what} after {timeout}s")

    monkeypatch.setattr(lib, "wait_until", fake_wait_until)

    with (
        pytest.raises(TimeoutError, match="port-forward 17777"),
        lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", 17777),
    ):
        raise AssertionError("body must not run")

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "exited before startup finished (exit code 1)" in captured.err
    assert "error: lost connection to pod" in captured.err
    assert [cmd for cmd, _ in calls] == _expected_diag_cmds("kind-test", "ate-env", "svc/ate-env-api")
    assert not procs[0].log_path.exists()


@pytest.mark.parametrize("exit_code", [0, 1, -9])
def test_mid_run_exit_with_body_error_prints_diagnostics_and_keeps_error(
    monkeypatch, tmp_path, capsys, exit_code
):
    procs, calls, _ = _install_fake_forward(monkeypatch, tmp_path)

    with (
        pytest.raises(RuntimeError, match="go test failed"),
        lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", 57029),
    ):
        procs[0].log_path.write_bytes(
            b"Forwarding from 127.0.0.1:57029 -> 7777\n"
            b"E1223 An error occurred forwarding \xff\n"
            b"error: lost connection to pod\n"
        )
        procs[0].returncode = exit_code
        raise RuntimeError("go test failed")

    captured = capsys.readouterr()
    assert not procs[0].terminated
    assert captured.out == ""
    assert (
        "port-forward to svc/ate-env-api in namespace 'ate-env' "
        "(context 'kind-test', 127.0.0.1:57029 -> 7777) "
        f"exited mid-run (exit code {exit_code})"
    ) in captured.err
    assert "E1223 An error occurred forwarding \ufffd" in captured.err
    assert "error: lost connection to pod" in captured.err
    assert "ate-env-api-abc   1/1     Running   1 (20s ago)" in captured.err
    assert "[pod/ate-env-api-abc/ate-env-api] listening on :7777" in captured.err
    assert "[pod/ate-env-api-abc/ate-env-api] panic: boom" in captured.err
    assert captured.err.index("error: lost connection to pod") < captured.err.index("get pods -o wide")

    assert [cmd for cmd, _ in calls] == _expected_diag_cmds("kind-test", "ate-env", "svc/ate-env-api")
    for _, kwargs in calls:
        assert kwargs["timeout"] == 10.0
        assert kwargs["stdin"] == subprocess.DEVNULL
        assert kwargs["stderr"] == subprocess.STDOUT
        assert kwargs["start_new_session"] is True
    assert not procs[0].log_path.exists()
    assert list(tmp_path.glob("pf-*.log")) == []


def test_mid_run_exit_without_body_error_and_custom_target(monkeypatch, tmp_path, capsys):
    procs, calls, _ = _install_fake_forward(monkeypatch, tmp_path)

    with lib.port_forward("kind-test", "ate-system", "svc/api", 41859, target_port=443):
        procs[0].returncode = 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert (
        "port-forward to svc/api in namespace 'ate-system' "
        "(context 'kind-test', 127.0.0.1:41859 -> 443) "
        "exited mid-run (exit code 1)"
    ) in captured.err
    assert "--- kubectl port-forward log ---\n(empty)\n" in captured.err
    assert [cmd for cmd, _ in calls] == _expected_diag_cmds("kind-test", "ate-system", "svc/api")
    assert not procs[0].log_path.exists()


def test_mid_run_exit_tails_long_port_forward_log(monkeypatch, tmp_path, capsys):
    procs, _, _ = _install_fake_forward(monkeypatch, tmp_path)
    lines = [f"line-{i}\n" for i in range(205)]

    with lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", 17777):
        procs[0].log_path.write_text("".join(lines))
        procs[0].returncode = 1

    err = capsys.readouterr().err
    assert "... (5 earlier lines omitted)\nline-5\n" in err
    assert "line-4\n" not in err
    assert "line-204\n" in err


def test_diagnostic_failures_never_mask_original_error(monkeypatch, tmp_path, capsys):
    def failing_diag(cmd: list[str], stdout) -> int:
        if "get" in cmd:
            stdout.write("partial pod line\n")
            raise subprocess.TimeoutExpired(cmd, 10.0)
        stdout.write("Error from server: forbidden\n")
        return 1

    procs, calls, killed_pgids = _install_fake_forward(monkeypatch, tmp_path, diag_handler=failing_diag)
    base_popen = lib.subprocess.Popen

    def popen_missing_previous(cmd, **kwargs):
        if "--previous" in cmd:
            calls.append((list(cmd), dict(kwargs)))
            raise FileNotFoundError("kubectl missing")
        return base_popen(cmd, **kwargs)

    monkeypatch.setattr(lib.subprocess, "Popen", popen_missing_previous)

    with (
        pytest.raises(RuntimeError, match="original failure"),
        lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", 17777),
    ):
        procs[0].log_path.unlink()
        procs[0].returncode = 1
        raise RuntimeError("original failure")

    err = capsys.readouterr().err
    assert len(calls) == 3
    assert killed_pgids == [(1001, signal.SIGKILL)]
    assert f"(could not read {procs[0].log_path}:" in err
    assert "partial pod line\n(timed out after 10s)" in err
    assert "Error from server: forbidden\n(exit code 1)" in err
    assert "(failed to run: kubectl missing)" in err
    assert list(tmp_path.glob("pf-*.log")) == []


def test_keyboard_interrupt_skips_diagnostics_and_system_exit_prints(monkeypatch, tmp_path, capsys):
    for exit_code in (0, -2):
        procs, calls, _ = _install_fake_forward(monkeypatch, tmp_path)
        with (
            pytest.raises(KeyboardInterrupt),
            lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", 17777),
        ):
            procs[0].returncode = exit_code
            raise KeyboardInterrupt
        captured = capsys.readouterr()
        assert calls == []
        assert captured.out == ""
        assert captured.err == ""
        assert not procs[0].log_path.exists()

    procs, calls, _ = _install_fake_forward(monkeypatch, tmp_path)
    with (
        pytest.raises(SystemExit) as exc_info,
        lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", 17777),
    ):
        procs[0].returncode = 1
        raise SystemExit(2)
    assert exc_info.value.code == 2
    assert len(calls) == 3
    assert "exited mid-run (exit code 1)" in capsys.readouterr().err
    assert not procs[0].log_path.exists()


def test_interrupt_during_diag_kills_process_group_and_removes_log(monkeypatch, tmp_path):
    def interrupt_diag(_cmd: list[str], _stdout) -> int:
        raise KeyboardInterrupt

    procs, calls, killed_pgids = _install_fake_forward(monkeypatch, tmp_path, diag_handler=interrupt_diag)
    with (
        pytest.raises(KeyboardInterrupt),
        lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", 17777),
    ):
        procs[0].returncode = 1
    assert len(calls) == 1
    assert killed_pgids == [(1001, signal.SIGKILL)]
    assert not procs[0].log_path.exists()


def test_stop_process_error_still_removes_log(monkeypatch, tmp_path):
    procs, calls, _ = _install_fake_forward(monkeypatch, tmp_path)

    def fail_stop(_proc):
        raise PermissionError("denied")

    monkeypatch.setattr(lib, "stop_process", fail_stop)
    with (
        pytest.raises(PermissionError, match="denied"),
        lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", 17777),
    ):
        pass
    assert calls == []
    assert not procs[0].log_path.exists()


def test_bad_stderr_and_unexpected_diag_error_keep_original_error(monkeypatch, tmp_path, capsys):
    procs, _, _ = _install_fake_forward(monkeypatch, tmp_path)

    def boom(*_args, **_kwargs):
        raise KeyError("unexpected")

    with monkeypatch.context() as mp:
        mp.setattr(lib, "_dump_port_forward_diagnostics", boom)
        with (
            pytest.raises(RuntimeError, match="original failure"),
            lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", 17777),
        ):
            procs[0].returncode = 1
            raise RuntimeError("original failure")
    assert "port-forward diagnostics failed: 'unexpected'" in capsys.readouterr().err
    assert not procs[0].log_path.exists()

    closed = io.StringIO()
    closed.close()
    for bad_stderr in (closed, object(), None):
        procs, calls, _ = _install_fake_forward(monkeypatch, tmp_path)
        with monkeypatch.context() as mp:
            mp.setattr(sys, "stderr", bad_stderr)
            with (
                pytest.raises(RuntimeError, match="original failure"),
                lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", 17777),
            ):
                procs[0].returncode = 1
                raise RuntimeError("original failure")
        assert calls == []
        assert capsys.readouterr().out == ""
        assert not procs[0].log_path.exists()

    procs, _, _ = _install_fake_forward(monkeypatch, tmp_path)
    with monkeypatch.context() as mp:
        mp.setattr(lib, "_dump_port_forward_diagnostics", boom)
        mp.setattr(sys, "stderr", None)
        with (
            pytest.raises(RuntimeError, match="original failure"),
            lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", 17777),
        ):
            procs[0].returncode = 1
            raise RuntimeError("original failure")
    assert capsys.readouterr().out == ""
    assert not procs[0].log_path.exists()


def test_real_subprocess_mid_run_exit_and_timeout_with_child(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    monkeypatch.setattr(lib, "_PF_DIAG_TIMEOUT", 2.0)
    stop_flag = tmp_path / "stop"
    child_pid_file = tmp_path / "child.pid"
    pf_helper = tmp_path / "pf_helper.py"
    pf_helper.write_text(
        textwrap.dedent(
            """\
            import os, socket, sys, time
            from pathlib import Path

            local_port = int(sys.argv[-1].split(":")[0])
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", local_port))
            sock.listen(4)
            print(f"Forwarding from 127.0.0.1:{local_port} -> 7777", flush=True)
            stop_flag = Path(os.environ["PF_STOP_FLAG"])
            while not stop_flag.exists():
                time.sleep(0.02)
            print("error: lost connection to pod", file=sys.stderr, flush=True)
            sock.close()
            sys.exit(1)
            """
        )
    )
    fake_kubectl = tmp_path / "kubectl"
    fake_kubectl.write_text(
        textwrap.dedent(
            """\
            #!/bin/sh
            case " $* " in
              *" port-forward "*) exec "$PF_PYTHON" "$PF_HELPER" "$@" ;;
              *" get "*) echo "ate-env-api-1 1/1 Running 0"; exit 0 ;;
              *" --previous "*)
                # Simulate a credential plugin child that keeps stderr open.
                sleep 30 &
                echo "$!" > "$PF_CHILD_PID"
                echo "before hang"
                exec sleep 30
                ;;
              *) printf '[pod/ate-env-api-1/ate-env-api] ok \\377\\n'; exit 0 ;;
            esac
            """
        )
    )
    fake_kubectl.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("PF_PYTHON", sys.executable)
    monkeypatch.setenv("PF_HELPER", str(pf_helper))
    monkeypatch.setenv("PF_STOP_FLAG", str(stop_flag))
    monkeypatch.setenv("PF_CHILD_PID", str(child_pid_file))

    real_popen = subprocess.Popen
    pf_procs: list[subprocess.Popen] = []

    def tracking_popen(cmd, *args, **kwargs):
        proc = real_popen(cmd, *args, **kwargs)
        if "port-forward" in cmd:
            pf_procs.append(proc)
        return proc

    monkeypatch.setattr(lib.subprocess, "Popen", tracking_popen)

    port = _free_port()
    t0 = 0.0
    try:
        with (
            pytest.raises(RuntimeError, match="suite failed"),
            lib.port_forward("kind-test", "ate-env", "svc/ate-env-api", port),
        ):
            stop_flag.write_text("1")
            assert pf_procs[0].wait(timeout=5.0) == 1
            t0 = time.monotonic()
            raise RuntimeError("suite failed")
        elapsed = time.monotonic() - t0
    finally:
        if child_pid_file.exists():
            try:
                os.kill(int(child_pid_file.read_text().strip()), signal.SIGKILL)
            except (ProcessLookupError, ValueError):
                pass

    captured = capsys.readouterr()
    assert elapsed < 15.0
    assert child_pid_file.read_text().strip().isdigit()
    assert captured.out == ""
    assert "exited mid-run (exit code 1)" in captured.err
    assert "error: lost connection to pod" in captured.err
    assert "ate-env-api-1 1/1 Running 0" in captured.err
    assert "[pod/ate-env-api-1/ate-env-api] ok \ufffd" in captured.err
    assert "before hang\n(timed out after 2s)" in captured.err
    assert list(tmp_path.glob("pf-*.log")) == []


def test_run_timeout_raises_runtime_error_with_stderr():
    with pytest.raises(RuntimeError, match=r"Command timed out after 0\.5s:.*\nbefore stall$") as exc_info:
        lib.run(
            sys.executable,
            "-S",
            "-c",
            "import os, time; os.write(2, b'before stall\\n'); time.sleep(10)",
            timeout=0.5,
            check=False,
        )
    assert isinstance(exc_info.value.__cause__, subprocess.TimeoutExpired)
