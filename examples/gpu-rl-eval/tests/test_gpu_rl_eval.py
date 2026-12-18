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

"""Offline unit tests for examples/gpu-rl-eval (no GPU or cluster required)."""

from __future__ import annotations

import asyncio
import os
import re
import shlex
import stat
import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace

import ate_env_rl
import grpc
import pytest
from ate_env_rl import (
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    RpcError,
    SandboxProtocolError,
    SandboxStartError,
    SandboxUnavailableError,
)
from ate_env_rl.errors import START_FAILURE_CRASHED, START_FAILURE_NO_CAPACITY

EXAMPLE_DIR = Path(__file__).resolve().parents[1]
if str(EXAMPLE_DIR) not in sys.path:
    sys.path.insert(0, str(EXAMPLE_DIR))

import _gpu_rl_common  # noqa: E402
import mle_bench_eval  # noqa: E402
import rsi_bench_pdhg  # noqa: E402

SAMPLE_RSI_DIGEST = "example.com/rsi@sha256:" + "a" * 64
SAMPLE_MLE_DIGEST = "example.com/mle@sha256:" + "b" * 64
SAMPLE_GUEST_DIGEST = "example.com/guest@sha256:" + "c" * 64


def _write_executable(path: Path, content: str) -> Path:
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return path


def _make_stub_ate_env(tmp_path: Path, args_log: Path, *, with_storage: bool = False) -> Path:
    storage_line = "  storageLocation: gs://example-bucket/prefix/\n" if with_storage else ""
    return _write_executable(
        tmp_path / "ate-env",
        "#!/usr/bin/env bash\n"
        f"printf '%s\\n' \"$*\" >> {shlex.quote(str(args_log))}\n"
        "cat <<'YAML'\n"
        "metadata:\n"
        "  name: stub\n"
        "snapshotConfig:\n"
        "  preferredFidelity: SNAPSHOT_FIDELITY_MEMORY\n"
        f"{storage_line}"
        "YAML\n",
    )


def test_patch_template_snapshot_config_rewrites_memory_to_rootfs() -> None:
    rendered = textwrap.dedent(
        """\
        metadata:
          name: gpu-rsi-pdhg
        snapshotConfig:
          preferredFidelity: SNAPSHOT_FIDELITY_MEMORY
        """
    )
    patched = _gpu_rl_common.patch_template_snapshot_config(rendered)
    assert patched == textwrap.dedent(
        """\
        metadata:
          name: gpu-rsi-pdhg
        snapshotConfig:
          goldenSnapshotConfig:
            mode: GOLDEN_SNAPSHOT_MODE_DISABLED
          preferredFidelity: SNAPSHOT_FIDELITY_ROOTFS
        """
    )


@pytest.mark.parametrize("storage_first", [True, False])
def test_patch_template_snapshot_config_preserves_storage_location(storage_first: bool) -> None:
    entries = (
        ["  storageLocation: gs://example-bucket/prefix/\n", "  preferredFidelity: SNAPSHOT_FIDELITY_MEMORY\n"]
        if storage_first
        else ["  preferredFidelity: SNAPSHOT_FIDELITY_MEMORY\n", "  storageLocation: gs://example-bucket/prefix/\n"]
    )
    patched = _gpu_rl_common.patch_template_snapshot_config("snapshotConfig:\n" + "".join(entries))
    assert "  storageLocation: gs://example-bucket/prefix/\n" in patched
    assert "  goldenSnapshotConfig:\n    mode: GOLDEN_SNAPSHOT_MODE_DISABLED\n" in patched
    assert "  preferredFidelity: SNAPSHOT_FIDELITY_ROOTFS\n" in patched


def test_patch_template_snapshot_config_ignores_nested_snapshot_config() -> None:
    rendered = textwrap.dedent(
        """\
        containers:
        - env:
          - name: NOTE
            value: |
              snapshotConfig:
                preferredFidelity: SNAPSHOT_FIDELITY_MEMORY
        snapshotConfig:
          preferredFidelity: SNAPSHOT_FIDELITY_MEMORY
        """
    )
    patched = _gpu_rl_common.patch_template_snapshot_config(rendered)
    assert patched.count("preferredFidelity: SNAPSHOT_FIDELITY_ROOTFS") == 1
    assert "      preferredFidelity: SNAPSHOT_FIDELITY_MEMORY\n" in patched


@pytest.mark.parametrize(
    "bad_yaml",
    [
        "metadata:\n  name: no-snapshot-config\n",
        "snapshotConfig:\n  preferredFidelity: SNAPSHOT_FIDELITY_ROOTFS\n",
        (
            "snapshotConfig:\n"
            "  goldenSnapshotConfig:\n"
            "    mode: GOLDEN_SNAPSHOT_MODE_DISABLED\n"
            "  preferredFidelity: SNAPSHOT_FIDELITY_MEMORY\n"
        ),
        (
            "snapshotConfig:\n"
            "  preferredFidelity: SNAPSHOT_FIDELITY_MEMORY\n"
            "  goldenSnapshotConfig:\n"
            "    mode: GOLDEN_SNAPSHOT_MODE_DISABLED\n"
        ),
        (
            "snapshotConfig:\n"
            "  preferredFidelity: SNAPSHOT_FIDELITY_MEMORY\n"
            "  preferredFidelity: SNAPSHOT_FIDELITY_MEMORY\n"
        ),
        "other:\n  preferredFidelity: SNAPSHOT_FIDELITY_MEMORY\n",
        "nested:\n  snapshotConfig:\n    preferredFidelity: SNAPSHOT_FIDELITY_MEMORY\n",
    ],
)
def test_patch_template_snapshot_config_rejects_unexpected_input(bad_yaml: str) -> None:
    with pytest.raises(ValueError):
        _gpu_rl_common.patch_template_snapshot_config(bad_yaml)


def test_patch_template_snapshot_config_preserves_crlf() -> None:
    rendered = "snapshotConfig:\r\n  preferredFidelity: SNAPSHOT_FIDELITY_MEMORY\r\n"
    patched = _gpu_rl_common.patch_template_snapshot_config(rendered)
    assert patched == (
        "snapshotConfig:\r\n"
        "  goldenSnapshotConfig:\r\n"
        "    mode: GOLDEN_SNAPSHOT_MODE_DISABLED\r\n"
        "  preferredFidelity: SNAPSHOT_FIDELITY_ROOTFS\r\n"
    )
    assert "\n" not in patched.replace("\r\n", "")


def test_patch_solver_applies_all_hunks() -> None:
    src = textwrap.dedent(
        """\
        def solve():
            next_checkpoint = time.monotonic() + 1
            while True:
                step_sum = 0.0
                for _ in range(1):
                    step_sum += used_step.item()
                    fraction = used_step.item() / step_sum
                    if True:
                        next_checkpoint = time.monotonic() + 1
                    if iteration <= 10 or iteration % 50 == 0:
                        pass
        """
    )
    patched = rsi_bench_pdhg.patch_solver(src)
    assert "step_sum = cost.new_tensor(0.0)" in patched
    assert "step_sum = step_sum + used_step" in patched
    assert "fraction = used_step / step_sum" in patched
    assert "iteration % 200 == 0" in patched
    assert patched.count("next_checkpoint = time.monotonic() + 2") == 2


def test_patch_solver_rejects_missing_duplicate_or_prefix_hunks() -> None:
    with pytest.raises(ValueError, match="hunk 1"):
        rsi_bench_pdhg.patch_solver("step_sum = 1.0\n")

    # + 10 must not match the + 1 hunk and turn into + 20.
    prefix_src = (
        "step_sum = 0.0\n"
        "            step_sum += used_step.item()\n"
        "            fraction = used_step.item() / step_sum\n"
        "if iteration <= 10 or iteration % 50 == 0:\n"
        "next_checkpoint = time.monotonic() + 1\n"
        "next_checkpoint = time.monotonic() + 10\n"
    )
    with pytest.raises(ValueError, match="hunk 4"):
        rsi_bench_pdhg.patch_solver(prefix_src)

    dup_src = (
        "step_sum = 0.0\nstep_sum = 0.0\n"
        "            step_sum += used_step.item()\n"
        "            fraction = used_step.item() / step_sum\n"
        "if iteration <= 10 or iteration % 50 == 0:\n"
        "next_checkpoint = time.monotonic() + 1\n"
        "next_checkpoint = time.monotonic() + 1\n"
    )
    with pytest.raises(ValueError, match="hunk 1"):
        rsi_bench_pdhg.patch_solver(dup_src)


def test_parse_boot_id() -> None:
    assert _gpu_rl_common.parse_boot_id("READY\n11111111-2222-3333-4444-555555555555\n") == (
        "11111111-2222-3333-4444-555555555555"
    )
    with pytest.raises(ValueError):
        _gpu_rl_common.parse_boot_id("READY\n")
    with pytest.raises(ValueError):
        _gpu_rl_common.parse_boot_id("NOT_READY\nabc\n")


def test_workerpool_yaml_renders_placeholders() -> None:
    raw = (EXAMPLE_DIR / "workerpool.yaml").read_text(encoding="utf-8")
    values = {
        "WORKERPOOL": "gpu-rl-eval",
        "NAMESPACE": "ate-env",
        "WORKER_IMAGE": "example.com/ateworker-gvisor@sha256:" + "d" * 64,
    }
    rendered = re.sub(r"\$\{([A-Z_]+)\}", lambda m: values[m.group(1)], raw)
    assert "${" not in rendered
    assert "apiVersion: ate.dev/v1" in rendered
    assert "kind: WorkerPool" in rendered
    assert "ate-env/workerpool: gpu-rl-eval" in rendered
    assert "name: gvisor" in rendered
    assert 'nvidia.com/gpu: "1"' in rendered
    assert "key: nvidia.com/gpu" in rendered


def test_register_templates_dry_run_with_stub_cli(tmp_path: Path) -> None:
    args_log = tmp_path / "args.log"
    stub = _make_stub_ate_env(tmp_path, args_log)
    env = {
        "PATH": os.environ.get("PATH", ""),
        "RSI_IMAGE": SAMPLE_RSI_DIGEST,
        "MLE_IMAGE": SAMPLE_MLE_DIGEST,
        "GUEST_IMAGE": SAMPLE_GUEST_DIGEST,
        "ATE_ENV": str(stub),
        "PYTHON": sys.executable,
    }
    proc = subprocess.run(
        ["bash", str(EXAMPLE_DIR / "register-templates.sh"), "--dry-run"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    docs = [doc for doc in proc.stdout.split("\n---\n") if doc.strip()]
    assert len(docs) == 2
    assert all("preferredFidelity: SNAPSHOT_FIDELITY_ROOTFS" in doc for doc in docs)
    assert all("mode: GOLDEN_SNAPSHOT_MODE_DISABLED" in doc for doc in docs)
    recorded = args_log.read_text(encoding="utf-8").splitlines()
    assert len(recorded) == 2
    for cap in ("SETUID", "SETGID", "CHOWN", "DAC_OVERRIDE", "FOWNER"):
        assert f"--add-capability {cap}" in recorded[0]
    assert f"--guest-image {SAMPLE_GUEST_DIGEST}" in recorded[0]
    assert "--env COMPETITION_ID=aerial-cactus-identification" in recorded[1]


def test_register_templates_applies_with_context_preview_and_omitted_guest(tmp_path: Path) -> None:
    ate_log = tmp_path / "ate.log"
    k_log = tmp_path / "kubectl.log"
    stdin_dump = tmp_path / "stdin.yaml"
    ate_stub = _make_stub_ate_env(tmp_path, ate_log, with_storage=True)
    k_stub = _write_executable(
        tmp_path / "kubectl-ate",
        "#!/usr/bin/env bash\n"
        f"printf '%s\\n' \"$*\" >> {shlex.quote(str(k_log))}\n"
        f"cat > {shlex.quote(str(stdin_dump))}\n",
    )
    env = {
        "PATH": os.environ.get("PATH", ""),
        "MLE_IMAGE": SAMPLE_MLE_DIGEST,
        "SNAPSHOTS_BUCKET": "gs://example-bucket/prefix/",
        "KUBECTL_CONTEXT": "gpu-ctx",
        "ATE_ENV": str(ate_stub),
        "KUBECTL_ATE": str(k_stub),
        "PYTHON": sys.executable,
    }
    proc = subprocess.run(
        ["bash", str(EXAMPLE_DIR / "register-templates.sh")],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "registered ate-env/gpu-mle-bench" in proc.stdout
    ate_args = ate_log.read_text(encoding="utf-8")
    assert "--guest-image" not in ate_args
    assert "--snapshots-bucket gs://example-bucket/prefix/" in ate_args
    assert k_log.read_text(encoding="utf-8").strip() == "--context gpu-ctx --preview create actor-template -f -"
    dumped = stdin_dump.read_text(encoding="utf-8")
    assert "preferredFidelity: SNAPSHOT_FIDELITY_ROOTFS" in dumped
    assert "storageLocation: gs://example-bucket/prefix/" in dumped


def test_register_templates_aborts_before_kubectl_on_patch_failure(tmp_path: Path) -> None:
    k_marker = tmp_path / "kubectl-called"
    ate_stub = _write_executable(
        tmp_path / "ate-env",
        "#!/usr/bin/env bash\nprintf 'metadata:\\n  name: broken\\n'\n",
    )
    k_stub = _write_executable(
        tmp_path / "kubectl-ate",
        f"#!/usr/bin/env bash\ntouch {shlex.quote(str(k_marker))}\n",
    )
    proc = subprocess.run(
        ["bash", str(EXAMPLE_DIR / "register-templates.sh")],
        env={
            "PATH": os.environ.get("PATH", ""),
            "RSI_IMAGE": SAMPLE_RSI_DIGEST,
            "ATE_ENV": str(ate_stub),
            "KUBECTL_ATE": str(k_stub),
            "PYTHON": sys.executable,
        },
        capture_output=True,
        text=True,
    )
    assert proc.returncode != 0
    assert not k_marker.exists()


@pytest.mark.parametrize("argv", [["--dry-run"], ["--unknown"]])
def test_register_templates_rejects_bad_invocation(argv: list[str]) -> None:
    proc = subprocess.run(
        ["bash", str(EXAMPLE_DIR / "register-templates.sh"), *argv],
        env={"PATH": os.environ.get("PATH", "")},
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 2


class _FakeEnv:
    def __init__(
        self,
        responses: list[object],
        *,
        sleep_s: float = 0.0,
        write_sleep_s: float = 0.0,
        read_sleep_s: float = 0.0,
        files: dict[str, bytes] | None = None,
    ) -> None:
        self.id = "env-test"
        self._responses = list(responses)
        self._sleep_s = sleep_s
        self._write_sleep_s = write_sleep_s
        self._read_sleep_s = read_sleep_s
        self._files = dict(files or {})
        self.calls = 0
        self.written: list[tuple[str, bytes, int]] = []
        self.commands: list[tuple[str, str, float | None]] = []

    async def write_file(self, path: str, data: bytes, *, mode: int = 0o644) -> int:
        if self._write_sleep_s:
            await asyncio.sleep(self._write_sleep_s)
        self.written.append((path, data, mode))
        return len(data)

    async def read_file_bytes(self, path: str) -> bytes:
        if self._read_sleep_s:
            await asyncio.sleep(self._read_sleep_s)
        return self._files[path]

    async def shell(
        self, command_line: str, *, cwd: str = "", timeout: float | None = None
    ) -> SimpleNamespace:
        self.calls += 1
        self.commands.append((command_line, cwd, timeout))
        if self._sleep_s:
            await asyncio.sleep(self._sleep_s)
        item = self._responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        assert isinstance(item, SimpleNamespace)
        return item


def test_wait_ready_retries_transient_errors_and_bad_stdout() -> None:
    env = _FakeEnv(
        [
            RpcError("transient", grpc.StatusCode.UNAVAILABLE),
            SandboxUnavailableError("waking"),
            SandboxStartError("busy", reason=START_FAILURE_NO_CAPACITY),
            SimpleNamespace(exit_code=0, stdout="PARTIAL\n", stderr=""),
            SimpleNamespace(exit_code=0, stdout="READY\nboot-123\n", stderr=""),
        ]
    )
    _, attempts, boot_id = asyncio.run(_gpu_rl_common.wait_ready(env, timeout_s=5.0, poll_interval_s=0.01))
    assert attempts == 5
    assert boot_id == "boot-123"


def _make_lost_error(reason: str) -> SandboxUnavailableError:
    """Build SandboxLostError when present (post-v0.3.0), else an equivalent subclass."""
    lost_cls = getattr(ate_env_rl, "SandboxLostError", None)
    if lost_cls is not None:
        return lost_cls("lost", reason=reason)
    err = SandboxUnavailableError("lost")
    err.reason = reason  # type: ignore[attr-defined]
    return err


@pytest.mark.parametrize(
    "exc",
    [
        SandboxStartError("crashed", reason=START_FAILURE_CRASHED),
        _make_lost_error("crashed"),
        _make_lost_error("deleted"),
        _make_lost_error("replaced"),
        SandboxProtocolError("bad request"),
        PermissionDeniedError("denied"),
        InvalidArgumentError("invalid"),
        RpcError("missing token", grpc.StatusCode.UNAUTHENTICATED),
        ValueError("auth token file unreadable"),
    ],
)
def test_wait_ready_fails_immediately_on_terminal_errors(exc: BaseException) -> None:
    env = _FakeEnv([exc])
    with pytest.raises(type(exc)):
        asyncio.run(_gpu_rl_common.wait_ready(env, timeout_s=5.0, poll_interval_s=0.01))
    assert env.calls == 1


def test_wait_ready_validates_bounds_and_allows_zero_poll_interval() -> None:
    env = _FakeEnv([])
    for bad_timeout in (0, -1, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="timeout_s"):
            asyncio.run(_gpu_rl_common.wait_ready(env, timeout_s=bad_timeout))
    for bad_poll in (-0.1, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="poll_interval_s"):
            asyncio.run(_gpu_rl_common.wait_ready(env, timeout_s=1.0, poll_interval_s=bad_poll))

    retrying = _FakeEnv(
        [
            RpcError("transient", grpc.StatusCode.UNAVAILABLE),
            SimpleNamespace(exit_code=0, stdout="READY\nboot-zero\n", stderr=""),
        ]
    )
    _, attempts, boot_id = asyncio.run(_gpu_rl_common.wait_ready(retrying, timeout_s=2.0, poll_interval_s=0.0))
    assert attempts == 2
    assert boot_id == "boot-zero"


def test_read_json_file_and_result_validation() -> None:
    ok_env = _FakeEnv([], files={"/a.json": b'{"k": 1}'})
    assert asyncio.run(_gpu_rl_common.read_json_file(ok_env, "/a.json")) == {"k": 1}

    for raw in (b"{bad", b"\xff\xfe", b"[1, 2]"):
        bad_env = _FakeEnv([], files={"/a.json": raw})
        with pytest.raises(ValueError, match="env-test.*/a.json"):
            asyncio.run(_gpu_rl_common.read_json_file(bad_env, "/a.json"))

    slow_env = _FakeEnv([], read_sleep_s=1.0, files={"/a.json": b"{}"})
    with pytest.raises(asyncio.TimeoutError):
        asyncio.run(_gpu_rl_common.read_json_file(slow_env, "/a.json", timeout=0.02))

    for payload in (
        b"{}",
        b'{"reward": 0.5}',
        b'{"reward": 0.5, "failed_cases": 0}',
        b'{"reward": true, "failed_cases": 0, "invalid": 0}',
        b'{"reward": 0.5, "failed_cases": 1, "invalid": 0}',
    ):
        env = _FakeEnv(
            [SimpleNamespace(exit_code=0, timed_out=False, stdout="", stderr="")],
            files={"/workspace/reward.json": payload},
        )
        with pytest.raises(RuntimeError):
            asyncio.run(rsi_bench_pdhg._run_validation(env, script_path="/workspace/v.sh", timeout_per_case=1))

    for payload in (b"{}", b'{"valid": false, "score": null}', b'{"valid": true, "score": true}'):
        env = _FakeEnv(
            [SimpleNamespace(exit_code=0, timed_out=False, stdout="", stderr="")],
            files={"/home/grade.json": payload},
        )
        with pytest.raises(RuntimeError):
            asyncio.run(mle_bench_eval._validate_and_grade(env, prefix="true", script_path="/home/g.sh"))


def test_nvsmi_helper_keeps_utilization_when_power_is_na(tmp_path: Path) -> None:
    match = re.search(r"<<'PY'\n(.*?)\nPY\b", _gpu_rl_common.NVSMI_HELPER, re.S)
    assert match is not None
    csv_path = tmp_path / "nvsmi.csv"
    csv_path.write_text("55, 20, 1024, 23034, [N/A]\n60, 25, 1100, 23034, [N/A]\n", encoding="utf-8")
    snippet = match.group(1).replace('Path("/tmp/nvsmi.csv")', f"Path({str(csv_path)!r})")
    proc = subprocess.run([sys.executable, "-c", snippet], capture_output=True, text=True, check=True)
    assert "samples=2" in proc.stdout
    assert "peak_gpu_util=60%" in proc.stdout
    assert "peak_power=N/A" in proc.stdout


def test_bash_run_writes_script_and_enforces_status_and_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    env = _FakeEnv([SimpleNamespace(exit_code=0, timed_out=None, stdout="ok\n", stderr="")])
    out = asyncio.run(_gpu_rl_common.bash_run(env, "echo ok\n", "/workspace/a b.sh", cwd="/workspace", timeout=5.0))
    assert out["rc"] == 0
    assert out["timed_out"] is None
    assert env.written[0][0] == "/workspace/a b.sh"
    assert env.written[0][1].startswith(b"#!/usr/bin/env bash\nset -euo pipefail\n")
    assert env.written[0][2] == 0o755
    assert env.commands[0] == ("bash '/workspace/a b.sh'", "/workspace", 5.0)

    failing = _FakeEnv([SimpleNamespace(exit_code=2, timed_out=False, stdout="", stderr="boom")])
    with pytest.raises(RuntimeError, match="boom"):
        asyncio.run(_gpu_rl_common.bash_run(failing, "exit 2", "/workspace/fail.sh"))

    monkeypatch.setattr(_gpu_rl_common, "_SHELL_TIMEOUT_SLACK_S", 0.02)
    stalled = _FakeEnv([SimpleNamespace(exit_code=0, timed_out=False, stdout="", stderr="")], sleep_s=1.0)
    with pytest.raises(asyncio.TimeoutError):
        asyncio.run(_gpu_rl_common.bash_run(stalled, "sleep 10", "/workspace/hang.sh", timeout=0.02))

    monkeypatch.setattr(_gpu_rl_common, "RPC_TIMEOUT_S", 0.02)
    stalled_write = _FakeEnv([], write_sleep_s=1.0)
    with pytest.raises(asyncio.TimeoutError):
        asyncio.run(_gpu_rl_common.bash_run(stalled_write, "true", "/workspace/hang.sh", timeout=1.0))

    for bad_timeout in (0, -1, float("nan"), _gpu_rl_common.MAX_TIMEOUT_S + 1):
        with pytest.raises(ValueError, match="timeout"):
            asyncio.run(_gpu_rl_common.bash_run(env, "true", "/workspace/x.sh", timeout=bad_timeout))


class _FakeClient:
    def __init__(self, *, delete_exc: BaseException | None = None, probe_env: _FakeEnv | None = None) -> None:
        self._delete_exc = delete_exc
        self._probe_env = probe_env
        self.deleted: list[tuple[str, str, float | None]] = []

    async def create(self, env_id: str, *, atespace: str, template_name: str) -> _FakeEnv:
        assert self._probe_env is not None
        return self._probe_env

    async def delete(self, env_id: str, *, atespace: str, timeout: float | None = None) -> None:
        self.deleted.append((env_id, atespace, timeout))
        if self._delete_exc is not None:
            raise self._delete_exc


def test_delete_if_exists_and_cleanup_env(capsys: pytest.CaptureFixture[str]) -> None:
    missing = _FakeClient(delete_exc=NotFoundError("missing"))
    asyncio.run(_gpu_rl_common.delete_if_exists(missing, "env-1", "ate-env"))
    assert missing.deleted == [("env-1", "ate-env", 30.0)]

    denied = _FakeClient(delete_exc=PermissionDeniedError("forbidden"))
    with pytest.raises(PermissionDeniedError):
        asyncio.run(_gpu_rl_common.delete_if_exists(denied, "env-1", "ate-env"))

    # Normal exit propagates cleanup failure.
    with pytest.raises(PermissionDeniedError):
        asyncio.run(_gpu_rl_common.cleanup_env(denied, "env-1", "ate-env"))

    # Unwinding exception is preserved while cleanup failure is logged.
    async def run_with_primary_failure() -> None:
        try:
            raise KeyError("primary")
        finally:
            await _gpu_rl_common.cleanup_env(denied, "env-1", "ate-env")

    with pytest.raises(KeyError, match="primary"):
        asyncio.run(run_with_primary_failure())
    assert "failed to delete ate-env/env-1" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("exc", "sleep_s"),
    [
        (SandboxStartError("full", reason=START_FAILURE_NO_CAPACITY), 0.0),
        (RpcError("full", grpc.StatusCode.RESOURCE_EXHAUSTED), 0.0),
        (RpcError("deadline", grpc.StatusCode.DEADLINE_EXCEEDED), 0.0),
        (RpcError("did not answer: no worker has room for the actor", grpc.StatusCode.UNAVAILABLE), 0.0),
        (SimpleNamespace(exit_code=0, stdout="late", stderr=""), 1.0),
    ],
)
def test_check_second_env_blocked_accepts_capacity_signals(exc: object, sleep_s: float) -> None:
    client = _FakeClient(delete_exc=NotFoundError("missing"), probe_env=_FakeEnv([exc], sleep_s=sleep_s))
    result = asyncio.run(
        rsi_bench_pdhg._check_second_env_blocked(
            client, probe_id="probe-1", atespace="ate-env", template="gpu-rsi-pdhg", timeout_s=0.05
        )
    )
    assert result["blocked"] is True
    assert len(client.deleted) == 2


def test_check_second_env_blocked_rejects_unrelated_unavailable_or_ready() -> None:
    unrelated = _FakeClient(
        delete_exc=NotFoundError("missing"),
        probe_env=_FakeEnv([RpcError("router down", grpc.StatusCode.UNAVAILABLE)]),
    )
    with pytest.raises(RpcError):
        asyncio.run(
            rsi_bench_pdhg._check_second_env_blocked(
                unrelated, probe_id="probe-1", atespace="ate-env", template="gpu-rsi-pdhg", timeout_s=1.0
            )
        )

    acquired = _FakeClient(
        delete_exc=NotFoundError("missing"),
        probe_env=_FakeEnv([SimpleNamespace(exit_code=0, stdout="UNEXPECTED_READY", stderr="")]),
    )
    with pytest.raises(RuntimeError, match="expected probe-1 to block"):
        asyncio.run(
            rsi_bench_pdhg._check_second_env_blocked(
                acquired, probe_id="probe-1", atespace="ate-env", template="gpu-rsi-pdhg", timeout_s=1.0
            )
        )


def test_parse_args_rejects_invalid_values() -> None:
    for bad in (
        ["--wake-timeout", "0"],
        ["--wake-timeout", "nan"],
        ["--wake-timeout", "inf"],
        ["--wake-timeout", "1e308"],
        ["--run-id", ""],
        ["--run-id", "BAD_ID"],
        ["--run-id", "-bad"],
        ["--run-id", "a" * 57],
    ):
        with pytest.raises(SystemExit):
            mle_bench_eval.parse_args(bad)
        with pytest.raises(SystemExit):
            rsi_bench_pdhg.parse_args(bad)
    for bad in (
        ["--timeout-per-case", "0"],
        ["--timeout-per-case", "100000000000000"],
        ["--concurrency-timeout", "nan"],
        ["--concurrency-timeout", "-1"],
        ["--concurrency-timeout", "1e308"],
    ):
        with pytest.raises(SystemExit):
            rsi_bench_pdhg.parse_args(bad)
    assert rsi_bench_pdhg.parse_args(["--run-id", "gpu-test-1"]).run_id == "gpu-test-1"
    assert mle_bench_eval.parse_args(["--run-id", "gpu-test-1"]).run_id == "gpu-test-1"
