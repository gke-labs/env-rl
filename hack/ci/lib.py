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

"""Shared Python test and automation helpers for sandboxenv-rl CI scripts.

What it does:
  1. Provides `run()`: executes commands with text output, stream capture, and error details.
  2. Provides `pipe()`: pipes output of process 1 into process 2 with exit code validation.
  3. Provides `port_open()`: tests TCP socket accessibility with configurable timeout.
  4. Provides `wait_until()`: polls predicate callable until condition is met or timeout.
  5. Provides `port_forward()`: context manager running `kubectl port-forward` in the background.
  6. Provides `step()`: prints formatted stage announcement banner.

When it runs:
  Imported as a library module by hack/ci/e2e.py and hack/ci/test_smoke.py.

How to run:
  Not directly executable. Imported in Python scripts:
    import lib
    lib.run("kubectl", "get", "pods")
    with lib.port_forward(ctx, ns, svc, local_port): ...

Prerequisites:
  - Python 3.10+.
  - kubectl on PATH (for port_forward helper, 1.31+ for --all-pods in exit diagnostics).

Environment variables:
  None read directly by lib.py; callers may pass custom env dictionaries to `run()` or `pipe()`.

Outputs / exit codes:
  - Helper functions return CompletedProcess or yield address string.
  - Raises RuntimeError on command/pipe failures or TimeoutError on polling timeouts.

Troubleshooting:
  - See docs/chores/troubleshooting.md#port-forward-startup-failures for port-forward
    diagnostics and debugging.

See also:
  hack/ci/e2e.py, hack/ci/test_smoke.py.
"""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from collections import deque
from collections.abc import Callable
from contextlib import contextmanager
from typing import Any


def step(msg: str) -> None:
    print(f"==> {msg}", flush=True)


def run(
    *argv: Any,
    input: str | None = None,
    cwd: str | None = None,
    env: dict[str, str] | None = None,
    capture: bool = True,
    check: bool = True,
    timeout: float | None = None,
) -> subprocess.CompletedProcess[str]:
    cmd = [str(a) for a in argv]
    try:
        res = subprocess.run(
            cmd,
            input=input,
            text=True,
            cwd=cwd,
            env=env,
            stdout=subprocess.PIPE if capture else None,
            stderr=subprocess.PIPE if capture else None,
            check=False,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        err = f"Command timed out after {timeout:g}s: {' '.join(cmd)}"
        if capture and exc.stderr:
            stderr = exc.stderr.decode("utf-8", errors="replace") if isinstance(exc.stderr, bytes) else exc.stderr
            if stderr.strip():
                err += f"\n{stderr.strip()}"
        raise RuntimeError(err) from exc
    if check and res.returncode != 0:
        err = f"Command failed ({res.returncode}): {' '.join(cmd)}"
        if capture and res.stderr:
            err += f"\n{res.stderr.strip()}"
        raise RuntimeError(err)
    return res


def pipe(p_argv: list[Any], c_argv: list[Any], cwd: str | None = None, env: dict[str, str] | None = None, capture: bool = False, check: bool = True) -> subprocess.CompletedProcess[str]:
    p1 = subprocess.Popen([str(a) for a in p_argv], stdout=subprocess.PIPE, text=True, cwd=cwd, env=env)
    p2 = subprocess.Popen([str(a) for a in c_argv], stdin=p1.stdout, stdout=subprocess.PIPE if capture else None, stderr=subprocess.PIPE if capture else None, text=True, cwd=cwd, env=env)
    if p1.stdout:
        p1.stdout.close()
    out, err = p2.communicate()
    p1_code = p1.wait()
    if check and (p1_code != 0 or p2.returncode != 0):
        raise RuntimeError(f"Pipe failed: {' '.join(str(x) for x in p_argv)} | {' '.join(str(x) for x in c_argv)}\n{err or ''}")
    return subprocess.CompletedProcess([str(a) for a in c_argv], p2.returncode, stdout=out, stderr=err)


def port_open(host: str, port: int, timeout: float = 0.5) -> bool:
    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except OSError:
        return False


def wait_until(pred: Callable[[], Any], timeout: float = 30.0, interval: float = 0.5, what: str = "condition") -> Any:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if res := pred():
            return res
        time.sleep(interval)
    raise TimeoutError(f"Timed out waiting for {what} after {timeout}s")


def stop_process(proc: subprocess.Popen, grace: float = 10.0) -> None:
    """Terminates proc, and kills it when it has not exited after grace seconds.

    A process that stalls in its shutdown would otherwise hold the run until
    the job's timeout, and the teardown after it would not run.
    """
    proc.terminate()
    try:
        proc.wait(timeout=grace)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


_PF_DIAG_TIMEOUT = 10.0
_PF_LOG_TAIL = 200
_PF_POD_LOG_TAIL = 100


def _read_log_tail(log_path: str) -> str:
    """Reads the last _PF_LOG_TAIL lines of log_path without raising on I/O errors."""
    try:
        tail: deque[str] = deque(maxlen=_PF_LOG_TAIL)
        total = 0
        with open(log_path, encoding="utf-8", errors="replace") as lf:
            for line in lf:
                total += 1
                tail.append(line)
    except OSError as exc:
        return f"(could not read {log_path}: {exc})"
    if not tail:
        return "(empty)"
    body = "".join(tail).rstrip("\n")
    omitted = total - len(tail)
    if omitted > 0:
        return f"... ({omitted} earlier lines omitted)\n{body}"
    return body or "(empty)"


def _kill_process_group(proc: subprocess.Popen) -> None:
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    finally:
        proc.kill()
        proc.wait()


def _run_diag(cmd: list[str]) -> str:
    """Runs one bounded diagnostic command and returns its combined output.

    Output goes to a temporary file so a child holding stderr open does not
    stall return until the timeout or keep the caller's stderr open. The
    command runs in its own session so a timeout or interrupt kills its
    process group.
    """
    timeout = _PF_DIAG_TIMEOUT
    try:
        with tempfile.TemporaryFile(mode="w+", encoding="utf-8", errors="replace") as out_f:
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=out_f,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            try:
                rc = proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                _kill_process_group(proc)
                out_f.seek(0)
                partial = out_f.read().rstrip("\n")
                note = f"(timed out after {timeout:g}s)"
                return f"{partial}\n{note}" if partial else note
            except BaseException:
                _kill_process_group(proc)
                raise
            out_f.seek(0)
            out = out_f.read().rstrip("\n")
    except OSError as exc:
        return f"(failed to run: {exc})"
    if rc != 0:
        note = f"(exit code {rc})"
        return f"{out}\n{note}" if out else note
    return out or "(empty)"


def _dump_port_forward_diagnostics(
    context: str,
    namespace: str,
    svc: str,
    host: str,
    local_port: int,
    target_port: int,
    returncode: int,
    log_path: str,
    *,
    started: bool,
) -> None:
    """Prints port-forward exit details, its log tail, and target pod diagnostics to stderr."""
    # print(..., file=None) writes to sys.stdout, so skip when stderr is absent.
    if sys.stderr is None:
        return
    when = "mid-run" if started else "before startup finished"
    print(
        f"==> port-forward to {svc} in namespace '{namespace}' "
        f"(context '{context}', {host}:{local_port} -> {target_port}) "
        f"exited {when} (exit code {returncode})",
        file=sys.stderr,
        flush=True,
    )
    print("--- kubectl port-forward log ---", file=sys.stderr, flush=True)
    print(_read_log_tail(log_path), file=sys.stderr, flush=True)

    kctl = ["kubectl", f"--context={context}", "-n", namespace]
    # --ignore-errors keeps reading when a pod or container (such as a sidecar
    # or an ephemeral probe container) has no previous instance or fails.
    # --pod-running-timeout stops kubectl from watching past _PF_DIAG_TIMEOUT
    # when no pod matches the target.
    log_args = [
        "logs",
        svc,
        "--all-pods",
        "--all-containers",
        "--ignore-errors",
        "--pod-running-timeout=5s",
        f"--tail={_PF_POD_LOG_TAIL}",
    ]
    for cmd in (
        [*kctl, "get", "pods", "-o", "wide"],
        [*kctl, *log_args],
        [*kctl, *log_args, "--previous"],
    ):
        print(f"--- {' '.join(cmd)} ---", file=sys.stderr, flush=True)
        print(_run_diag(cmd), file=sys.stderr, flush=True)


@contextmanager
def port_forward(
    context: str,
    namespace: str,
    svc: str,
    local_port: int,
    target_port: int = 7777,
):
    """Starts `kubectl port-forward` in the background as a context manager.

    Refuses to start if local_port is already in use. Callers that wish to reuse
    an existing listener should check port_open beforehand. If `kubectl` exits
    on its own before teardown (after startup, or after the last startup check),
    prints its exit code, the tail of its log, and best-effort pod status and
    target logs (current and previous) to stderr before removing the log file.
    """
    host = "127.0.0.1"
    if port_open(host, local_port):
        raise RuntimeError(
            f"Port {host}:{local_port} is already in use. "
            f"Cannot start port-forward to {svc} in namespace '{namespace}' (context '{context}'). "
            "Stop the process using the port, or pick a free port."
        )

    cmd = ["kubectl", f"--context={context}", "-n", namespace, "port-forward", svc, f"{local_port}:{target_port}"]
    with tempfile.NamedTemporaryFile(mode="w+", delete=False, prefix="pf-", suffix=".log") as f:
        log_path = f.name
        proc = subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, text=True)
    started = False
    startup_exit_reported = False
    interrupted = False
    try:
        def check():
            nonlocal startup_exit_reported
            if proc.poll() is not None:
                with open(log_path, encoding="utf-8", errors="replace") as lf:
                    log_text = lf.read()
                startup_exit_reported = True
                raise RuntimeError(f"port-forward exited early ({proc.returncode}):\n{log_text}")
            return port_open(host, local_port)
        wait_until(check, timeout=30.0, interval=0.5, what=f"port-forward {local_port}")
        started = True
        yield f"{host}:{local_port}"
    except KeyboardInterrupt:
        # SIGINT also hits kubectl in this process group; skip exit diagnostics.
        interrupted = True
        raise
    finally:
        try:
            rc = proc.poll()
            if rc is None:
                stop_process(proc)
            elif not startup_exit_reported and not interrupted:
                try:
                    _dump_port_forward_diagnostics(
                        context,
                        namespace,
                        svc,
                        host,
                        local_port,
                        target_port,
                        rc,
                        log_path,
                        started=started,
                    )
                except Exception as exc:  # noqa: BLE001 - diagnostics must preserve the caller's error
                    if sys.stderr is not None:
                        try:
                            print(f"port-forward diagnostics failed: {exc}", file=sys.stderr, flush=True)
                        except Exception:  # noqa: BLE001, S110 - diagnostics must preserve the caller's error
                            pass
        finally:
            try:
                os.unlink(log_path)
            except OSError:
                pass
