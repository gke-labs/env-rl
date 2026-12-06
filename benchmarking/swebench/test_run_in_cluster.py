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

"""Unit tests for benchmarking/swebench/run-in-cluster.sh."""

from __future__ import annotations

import hashlib
import os
import pathlib
import shutil
import stat
import subprocess
import threading

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPT_SRC = REPO_ROOT / "benchmarking" / "swebench" / "run-in-cluster.sh"
BUNDLE_SRC = REPO_ROOT / "benchmarking" / "swebench" / "bundle-telemetry.sh"
EXCLUSIONS_SRC = REPO_ROOT / "benchmarking" / "swebench" / "offline-exclusions.txt"


def _make_executable(path: pathlib.Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _setup_sandbox(
    tmp_path: pathlib.Path, *, ko_sleep: float = 0.0
) -> dict[str, pathlib.Path]:
    """Create an isolated repo copy and fake kubectl/ko/go stubs."""
    fake_root = tmp_path / "repo"
    sb_dir = fake_root / "benchmarking" / "swebench"
    sb_dir.mkdir(parents=True)
    shutil.copy2(SCRIPT_SRC, sb_dir / "run-in-cluster.sh")
    shutil.copy2(BUNDLE_SRC, sb_dir / "bundle-telemetry.sh")
    shutil.copy2(EXCLUSIONS_SRC, sb_dir / "offline-exclusions.txt")
    (fake_root / "cmd" / "benchmarking" / "swebench-loader").mkdir(parents=True)

    state_dir = tmp_path / "state"
    state_dir.mkdir()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    work_dir = tmp_path / "work"
    work_dir.mkdir()

    # Fake ko: verifies kodata/dataset.jsonl stays constant during build.
    _make_executable(
        bin_dir / "ko",
        f"""#!/usr/bin/env bash
set -euo pipefail
ds="cmd/benchmarking/swebench-loader/kodata/dataset.jsonl"
before="$(cat "$ds")"
if [[ "{ko_sleep}" != "0.0" && "{ko_sleep}" != "0" ]]; then
  sleep {ko_sleep}
fi
after="$(cat "$ds")"
if [[ "$before" != "$after" ]]; then
  echo "kodata race detected: before=$before after=$after" >&2
  exit 99
fi
echo "$before" >> "{state_dir}/ko_seen.log"
echo "gcr.io/fake/swebench-loader@sha256:deadbeef"
""",
    )

    # Fake kubectl: captures applied Job manifest and serves pod/cp queries.
    _make_executable(
        bin_dir / "kubectl",
        f"""#!/usr/bin/env bash
set -euo pipefail
args=("$@")
# Strip optional --context <ctx> and -n <ns>
i=0
while (( i < ${{#args[@]}} )); do
  case "${{args[$i]}}" in
    --context|-n) i=$((i + 2)) ;;
    *) break ;;
  esac
done
cmd="${{args[$i]:-}}"
case "$cmd" in
  config)
    echo "fake-context"
    ;;
  apply)
    manifest="$(cat)"
    job_name="$(printf '%s\\n' "$manifest" | awk '/^  name: /{{print $2; exit}}')"
    printf '%s\\n' "$manifest" > "{state_dir}/job-${{job_name}}.yaml"
    ;;
  get)
    sub="${{args[$((i+1))]:-}}"
    if [[ "$sub" == "pod" ]]; then
      if [[ "$*" == *"job-name="* ]]; then
        echo "fake-pod-0"
      elif [[ "$*" == *"containerStatuses"* && "$*" == *"exitCode"* ]]; then
        echo "0"
      elif [[ "$*" == *"containerStatuses"* && "$*" == *".state"* ]]; then
        echo '{{"terminated":{{"exitCode":0}}}}'
      elif [[ "$*" == *".status.phase"* ]]; then
        echo "Succeeded"
      fi
    fi
    ;;
  logs)
    echo "loader done"
    ;;
  cp)
    dest="${{args[${{#args[@]}}-1]}}"
    echo '{{"event":"run","ok":true}}' > "$dest"
    ;;
  delete)
    ;;
esac
""",
    )

    # Fake go: records report invocations instead of compiling Go code.
    _make_executable(
        bin_dir / "go",
        f"""#!/usr/bin/env bash
set -euo pipefail
echo "$*" >> "{state_dir}/go_calls.log"
""",
    )

    return {
        "root": fake_root,
        "script": sb_dir / "run-in-cluster.sh",
        "bin": bin_dir,
        "state": state_dir,
        "work": work_dir,
    }


def _run_script(
    sandbox: dict[str, pathlib.Path],
    run_id: str,
    dataset: pathlib.Path,
    extra_env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["PATH"] = f"{sandbox['bin']}:{env.get('PATH', '')}"
    env["KO_DOCKER_REPO"] = "gcr.io/fake/repo"
    env["TMPDIR"] = str(sandbox["state"] / "tmp")
    (sandbox["state"] / "tmp").mkdir(exist_ok=True)
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        ["bash", str(sandbox["script"]), run_id, str(dataset), "-mode", "steps"],
        cwd=sandbox["work"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def test_default_resources_and_report_run(tmp_path: pathlib.Path) -> None:
    sb = _setup_sandbox(tmp_path)
    ds = tmp_path / "ds.jsonl"
    ds.write_text('{"id":"a"}\n', encoding="utf-8")

    res = _run_script(sb, "run-default", ds)
    assert res.returncode == 0, res.stderr

    manifest = (sb["state"] / "job-swebench-loader-run-default.yaml").read_text(
        encoding="utf-8"
    )
    assert 'cpu: "2"' in manifest
    assert 'memory: "2Gi"' in manifest
    assert 'memory: "4Gi"' in manifest
    assert (sb["work"] / "run-default.jsonl").is_file()
    go_calls = (sb["state"] / "go_calls.log").read_text(encoding="utf-8")
    assert "swebench-loader report" in go_calls


def test_custom_resources_and_skip_report(tmp_path: pathlib.Path) -> None:
    sb = _setup_sandbox(tmp_path)
    ds = tmp_path / "ds.jsonl"
    ds.write_text('{"id":"b"}\n', encoding="utf-8")

    res = _run_script(
        sb,
        "run-scaled",
        ds,
        extra_env={
            "LOADER_CPU_REQUEST": "4",
            "LOADER_MEM_REQUEST": "4Gi",
            "LOADER_MEM_LIMIT": "16Gi",
            "SKIP_REPORT": "1",
        },
    )
    assert res.returncode == 0, res.stderr

    manifest = (sb["state"] / "job-swebench-loader-run-scaled.yaml").read_text(
        encoding="utf-8"
    )
    assert 'cpu: "4"' in manifest
    assert 'memory: "4Gi"' in manifest
    assert 'memory: "16Gi"' in manifest
    assert (sb["work"] / "run-scaled.jsonl").is_file()
    assert not (sb["state"] / "go_calls.log").exists()


@pytest.mark.parametrize(
    ("var", "bad_value"),
    [
        ("LOADER_CPU_REQUEST", "0"),
        ("LOADER_CPU_REQUEST", "2; rm -rf /"),
        ("LOADER_MEM_REQUEST", "4GB"),
        ("LOADER_MEM_LIMIT", "-1Gi"),
        ("SKIP_REPORT", "yes"),
        ("KODATA_LOCK_TIMEOUT", "0"),
    ],
)
def test_rejects_invalid_env_vars(
    tmp_path: pathlib.Path, var: str, bad_value: str
) -> None:
    sb = _setup_sandbox(tmp_path)
    ds = tmp_path / "ds.jsonl"
    ds.write_text('{"id":"c"}\n', encoding="utf-8")

    res = _run_script(sb, "run-bad", ds, extra_env={var: bad_value})
    assert res.returncode == 2
    assert var in res.stderr


def test_concurrent_invocations_serialize_kodata_without_race(
    tmp_path: pathlib.Path,
) -> None:
    sb = _setup_sandbox(tmp_path, ko_sleep=0.4)
    ds1 = tmp_path / "shard-a.jsonl"
    ds2 = tmp_path / "shard-b.jsonl"
    ds1.write_text('{"shard":"a"}\n', encoding="utf-8")
    ds2.write_text('{"shard":"b"}\n', encoding="utf-8")

    results: list[subprocess.CompletedProcess[str]] = []
    lock = threading.Lock()

    def worker(run_id: str, ds: pathlib.Path) -> None:
        r = _run_script(sb, run_id, ds, extra_env={"SKIP_REPORT": "1"})
        with lock:
            results.append(r)

    t1 = threading.Thread(target=worker, args=("shard-a", ds1))
    t2 = threading.Thread(target=worker, args=("shard-b", ds2))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert len(results) == 2
    for r in results:
        assert r.returncode == 0, f"stderr={r.stderr}\nstdout={r.stdout}"

    seen = sorted(
        (sb["state"] / "ko_seen.log").read_text(encoding="utf-8").splitlines()
    )
    assert seen == ['{"shard":"a"}', '{"shard":"b"}']
    assert not (
        sb["root"] / "cmd" / "benchmarking" / "swebench-loader" / "kodata"
    ).exists()
    root_hash = hashlib.sha256(str(sb["root"]).encode()).hexdigest()[:16]
    assert not (
        sb["state"] / "tmp" / f"swebench-loader-kodata-{root_hash}.lock"
    ).exists()
