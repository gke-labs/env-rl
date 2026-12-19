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
import json
import os
import pathlib
import re
import shutil
import stat
import subprocess
import threading
import time

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPT_SRC = REPO_ROOT / "benchmarking" / "swebench" / "run-in-cluster.sh"
BUNDLE_SRC = REPO_ROOT / "benchmarking" / "swebench" / "bundle-telemetry.sh"
API_TLS_SRC = REPO_ROOT / "benchmarking" / "swebench" / "api-tls.sh"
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
    shutil.copy2(API_TLS_SRC, sb_dir / "api-tls.sh")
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
if [[ -n "${{FAKE_KO_STARTED_FILE:-}}" ]]; then
  printf 'started\\n' > "${{FAKE_KO_STARTED_FILE}}"
fi
sleep_sec="${{FAKE_KO_SLEEP:-{ko_sleep}}}"
if [[ "$sleep_sec" != "0.0" && "$sleep_sec" != "0" ]]; then
  sleep "$sleep_sec"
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


def test_sl31_job_dials_ate_env_api_over_tls_by_default(tmp_path: pathlib.Path) -> None:
    """SL-31: the loader dials https:// and trusts the servicedns bundle the Job projects."""
    sb = _setup_sandbox(tmp_path)
    ds = tmp_path / "ds.jsonl"
    ds.write_text('{"id":"t"}\n', encoding="utf-8")

    res = _run_script(sb, "run-tls", ds, extra_env={"NAMESPACE": "bench"})
    assert res.returncode == 0, res.stderr

    manifest = (sb["state"] / "job-swebench-loader-run-tls.yaml").read_text(encoding="utf-8")
    args = json.loads(re.search(r"^          args: (\[.*\])$", manifest, re.MULTILINE).group(1))
    assert args[:3] == [
        "run",
        "-endpoint=https://ate-env-api.bench.svc:7777",
        "-tls-ca-file=/run/servicedns-ca/trust-bundle.pem",
    ]
    assert (
        "          emptyDir: {}\n"
        "        - name: servicedns-ca\n"
        "          projected:\n"
        "            sources:\n"
        "              - clusterTrustBundle:\n"
        "                  signerName: servicedns.podcert.ate.dev/identity\n"
        "                  labelSelector:\n"
        "                    matchLabels:\n"
        "                      podcert.ate.dev/canarying: live\n"
        "                  path: trust-bundle.pem\n"
    ) in manifest
    loader, keep = manifest.split("        - name: keep\n", 1)
    assert (
        "              mountPath: /work\n"
        "            - name: servicedns-ca\n"
        "              mountPath: /run/servicedns-ca\n"
        "              readOnly: true\n"
    ) in loader
    assert "servicedns" not in keep


def test_sl32_api_tls_off_dials_plaintext(tmp_path: pathlib.Path) -> None:
    """SL-32: API_TLS=off keeps the plaintext address and mounts no bundle."""
    sb = _setup_sandbox(tmp_path)
    ds = tmp_path / "ds.jsonl"
    ds.write_text('{"id":"p"}\n', encoding="utf-8")

    res = _run_script(sb, "run-plain", ds, extra_env={"API_TLS": "off"})
    assert res.returncode == 0, res.stderr

    manifest = (sb["state"] / "job-swebench-loader-run-plain.yaml").read_text(encoding="utf-8")
    args = json.loads(re.search(r"^          args: (\[.*\])$", manifest, re.MULTILINE).group(1))
    assert args[:2] == ["run", "-endpoint=ate-env-api.ate-env.svc:7777"]
    assert not any("tls" in a for a in args)
    assert "servicedns" not in manifest


@pytest.mark.parametrize("value", ["secret", "on", "PODCERT"])
def test_sl32_rejects_other_api_tls_values(tmp_path: pathlib.Path, value: str) -> None:
    """SL-32: an API_TLS other than podcert or off fails before the build."""
    sb = _setup_sandbox(tmp_path)
    ds = tmp_path / "ds.jsonl"
    ds.write_text('{"id":"x"}\n', encoding="utf-8")

    res = _run_script(sb, "run-bad-tls", ds, extra_env={"API_TLS": value})
    assert res.returncode == 2
    assert f"API_TLS must be podcert or off (got '{value}')" in res.stderr
    assert not (sb["state"] / "ko_seen.log").exists()
    assert not list(sb["state"].glob("job-*.yaml"))


@pytest.mark.parametrize(
    ("extra_env", "expected_in_stderr"),
    [
        ({"LOADER_CPU_REQUEST": "0"}, ["LOADER_CPU_REQUEST"]),
        ({"LOADER_CPU_REQUEST": "2; rm -rf /"}, ["LOADER_CPU_REQUEST"]),
        ({"LOADER_CPU_REQUEST": "2Gi"}, ["LOADER_CPU_REQUEST"]),
        ({"LOADER_MEM_REQUEST": "4GB"}, ["LOADER_MEM_REQUEST"]),
        (
            {"LOADER_MEM_REQUEST": "4000m"},
            ["LOADER_MEM_REQUEST", "without 'm' suffix"],
        ),
        ({"LOADER_MEM_LIMIT": "-1Gi"}, ["LOADER_MEM_LIMIT"]),
        (
            {"LOADER_MEM_LIMIT": "4000m"},
            ["LOADER_MEM_LIMIT", "without 'm' suffix"],
        ),
        (
            {"LOADER_MEM_REQUEST": "16Gi"},
            ["LOADER_MEM_REQUEST", "must be less than or equal to"],
        ),
        (
            {"LOADER_MEM_REQUEST": "8Gi", "LOADER_MEM_LIMIT": "4Gi"},
            ["LOADER_MEM_REQUEST", "must be less than or equal to"],
        ),
        (
            {"LOADER_MEM_REQUEST": "4Gi", "LOADER_MEM_LIMIT": "4G"},
            ["LOADER_MEM_REQUEST", "must be less than or equal to"],
        ),
        ({"SKIP_REPORT": "yes"}, ["SKIP_REPORT"]),
        ({"KODATA_LOCK_TIMEOUT": "0"}, ["KODATA_LOCK_TIMEOUT"]),
    ],
)
def test_rejects_invalid_env_vars(
    tmp_path: pathlib.Path,
    extra_env: dict[str, str],
    expected_in_stderr: list[str],
) -> None:
    sb = _setup_sandbox(tmp_path)
    ds = tmp_path / "ds.jsonl"
    ds.write_text('{"id":"c"}\n', encoding="utf-8")

    res = _run_script(sb, "run-bad", ds, extra_env=extra_env)
    assert res.returncode == 2
    for expected in expected_in_stderr:
        assert expected in res.stderr
    assert "Traceback" not in res.stderr
    assert not (sb["state"] / "ko_seen.log").exists()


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


def test_recovers_stale_kodata_lock_after_sigkill(tmp_path: pathlib.Path) -> None:
    sb = _setup_sandbox(tmp_path)
    ds1 = tmp_path / "shard-killed.jsonl"
    ds2 = tmp_path / "shard-next.jsonl"
    ds1.write_text('{"shard":"killed"}\n', encoding="utf-8")
    ds2.write_text('{"shard":"next"}\n', encoding="utf-8")

    started_file = sb["state"] / "ko_started"
    tmp_dir = sb["state"] / "tmp"
    tmp_dir.mkdir(exist_ok=True)
    env = os.environ.copy()
    env["PATH"] = f"{sb['bin']}:{env.get('PATH', '')}"
    env["KO_DOCKER_REPO"] = "gcr.io/fake/repo"
    env["TMPDIR"] = str(tmp_dir)
    env["SKIP_REPORT"] = "1"
    env["FAKE_KO_STARTED_FILE"] = str(started_file)
    env["FAKE_KO_SLEEP"] = "30"

    proc = subprocess.Popen(
        ["bash", str(sb["script"]), "shard-killed", str(ds1), "-mode", "steps"],
        cwd=sb["work"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 10.0
        while not started_file.exists() and time.monotonic() < deadline:
            assert proc.poll() is None, (
                f"first run exited early: {proc.stderr.read() if proc.stderr else ''}"
            )
            time.sleep(0.05)
        assert started_file.exists(), "first run did not reach ko build"
        proc.kill()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    root_hash = hashlib.sha256(str(sb["root"]).encode()).hexdigest()[:16]
    lock_dir = tmp_dir / f"swebench-loader-kodata-{root_hash}.lock"
    assert lock_dir.is_dir(), "SIGKILL should leave the lock directory behind"
    assert (lock_dir / "pid").read_text(encoding="utf-8").strip() == str(proc.pid)

    res = _run_script(
        sb,
        "shard-next",
        ds2,
        extra_env={"SKIP_REPORT": "1", "KODATA_LOCK_TIMEOUT": "5"},
    )
    assert res.returncode == 0, f"stderr={res.stderr}\nstdout={res.stdout}"
    assert "removing stale kodata lock" in res.stderr
    assert (sb["state"] / "ko_seen.log").read_text(encoding="utf-8").splitlines() == [
        '{"shard":"next"}'
    ]
    assert not lock_dir.exists()
    assert not (
        sb["root"] / "cmd" / "benchmarking" / "swebench-loader" / "kodata"
    ).exists()


def test_kodata_lock_timeout_prints_recovery_hint(tmp_path: pathlib.Path) -> None:
    sb = _setup_sandbox(tmp_path)
    ds = tmp_path / "ds.jsonl"
    ds.write_text('{"id":"timeout"}\n', encoding="utf-8")

    tmp_dir = sb["state"] / "tmp"
    tmp_dir.mkdir(exist_ok=True)
    root_hash = hashlib.sha256(str(sb["root"]).encode()).hexdigest()[:16]
    lock_dir = tmp_dir / f"swebench-loader-kodata-{root_hash}.lock"
    lock_dir.mkdir()
    (lock_dir / "pid").write_text(f"{os.getpid()}\n", encoding="utf-8")

    res = _run_script(
        sb,
        "run-timeout",
        ds,
        extra_env={"SKIP_REPORT": "1", "KODATA_LOCK_TIMEOUT": "1"},
    )
    assert res.returncode == 1
    assert "timed out after 1s" in res.stderr
    assert str(lock_dir) in res.stderr
    assert f"{lock_dir}.reclaim" in res.stderr
    assert "rm -rf" in res.stderr
    assert lock_dir.is_dir(), "live owner lock must not be removed on timeout"


def test_recovers_stale_reclaim_dir(tmp_path: pathlib.Path) -> None:
    sb = _setup_sandbox(tmp_path)
    ds = tmp_path / "ds.jsonl"
    ds.write_text('{"id":"reclaim"}\n', encoding="utf-8")

    tmp_dir = sb["state"] / "tmp"
    tmp_dir.mkdir(exist_ok=True)
    root_hash = hashlib.sha256(str(sb["root"]).encode()).hexdigest()[:16]
    lock_dir = tmp_dir / f"swebench-loader-kodata-{root_hash}.lock"
    reclaim_dir = tmp_dir / f"swebench-loader-kodata-{root_hash}.lock.reclaim"
    lock_dir.mkdir()
    # Use a PID that is guaranteed dead by spawning and waiting for a short process.
    dead = subprocess.Popen(["true"])
    dead.wait(timeout=5)
    (lock_dir / "pid").write_text(f"{dead.pid}\n", encoding="utf-8")
    reclaim_dir.mkdir()
    old_ts = time.time() - 30
    os.utime(reclaim_dir, (old_ts, old_ts))

    res = _run_script(
        sb,
        "run-reclaim",
        ds,
        extra_env={"SKIP_REPORT": "1", "KODATA_LOCK_TIMEOUT": "5"},
    )
    assert res.returncode == 0, f"stderr={res.stderr}\nstdout={res.stdout}"
    assert "removing stale kodata lock" in res.stderr
    assert not lock_dir.exists()
    assert not reclaim_dir.exists()


def test_pod_wait_uses_controller_uid_to_avoid_stale_pod(
    tmp_path: pathlib.Path,
) -> None:
    """When kubectl returns the Job UID, pod discovery selects by
    batch.kubernetes.io/controller-uid so a stale Terminating pod from an
    earlier run with the same RUN_ID is ignored."""
    sb = _setup_sandbox(tmp_path)
    state_dir = sb["state"]
    job_uid = "a1b2c3d4-0000-4000-8000-000000000999"
    _make_executable(
        sb["bin"] / "kubectl",
        f"""#!/usr/bin/env bash
set -euo pipefail
args=("$@")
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
    cat >/dev/null
    ;;
  get)
    sub="${{args[$((i+1))]:-}}"
    if [[ "$sub" == "job" ]]; then
      echo "{job_uid}"
    elif [[ "$sub" == "pod" ]]; then
      if [[ "$*" == *"batch.kubernetes.io/controller-uid={job_uid}"* ]]; then
        echo "fresh-pod-1"
      elif [[ "$*" == *"job-name="* ]]; then
        echo "stale-terminating-pod-0"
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
    echo "${{args[$((i+2))]:-}}" > "{state_dir}/logged_pod.txt"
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
    ds = tmp_path / "ds.jsonl"
    ds.write_text('{"id":"uidtest"}\n', encoding="utf-8")

    res = _run_script(sb, "run-reuse-id", ds, extra_env={"SKIP_REPORT": "1"})
    assert res.returncode == 0, res.stderr
    assert "pod fresh-pod-1;" in res.stdout
    assert "stale-terminating-pod-0" not in res.stdout
    assert "falling back to selector" not in res.stderr
    logged = (state_dir / "logged_pod.txt").read_text(encoding="utf-8").strip()
    assert logged == "fresh-pod-1", f"expected logs for fresh-pod-1, got {logged!r}"


def test_pod_wait_retries_transient_get_job_failure(
    tmp_path: pathlib.Path,
) -> None:
    """A transient non-zero exit from `kubectl get job` is retried inside the
    wait loop rather than permanently falling back to job-name= and attaching
    to a stale Terminating pod."""
    sb = _setup_sandbox(tmp_path)
    state_dir = sb["state"]
    job_uid = "b2c3d4e5-1111-4111-8111-111111111999"
    _make_executable(
        sb["bin"] / "kubectl",
        f"""#!/usr/bin/env bash
set -euo pipefail
args=("$@")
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
    cat >/dev/null
    ;;
  get)
    sub="${{args[$((i+1))]:-}}"
    if [[ "$sub" == "job" ]]; then
      count_file="{state_dir}/get_job_calls.txt"
      n=0
      [[ -f "$count_file" ]] && n="$(cat "$count_file")"
      n=$((n + 1))
      echo "$n" > "$count_file"
      if (( n == 1 )); then
        echo "Error from server (ServiceUnavailable): transient API error" >&2
        exit 1
      fi
      echo "{job_uid}"
    elif [[ "$sub" == "pod" ]]; then
      if [[ "$*" == *"batch.kubernetes.io/controller-uid={job_uid}"* ]]; then
        echo "fresh-pod-after-retry"
      elif [[ "$*" == *"job-name="* ]]; then
        echo "stale-terminating-pod-0"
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
    echo "${{args[$((i+2))]:-}}" > "{state_dir}/logged_pod.txt"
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
    ds = tmp_path / "ds.jsonl"
    ds.write_text('{"id":"uidretry"}\n', encoding="utf-8")

    res = _run_script(sb, "run-retry-uid", ds, extra_env={"SKIP_REPORT": "1"})
    assert res.returncode == 0, res.stderr
    assert "pod fresh-pod-after-retry;" in res.stdout
    assert "stale-terminating-pod-0" not in res.stdout
    assert "falling back to selector" not in res.stderr
    assert (state_dir / "logged_pod.txt").read_text(encoding="utf-8").strip() == "fresh-pod-after-retry"
    assert int((state_dir / "get_job_calls.txt").read_text(encoding="utf-8").strip()) == 2


def test_pod_wait_warns_when_job_uid_empty_or_whitespace(tmp_path: pathlib.Path) -> None:
    """When kubectl get job returns an empty or whitespace-only UID,
    run-in-cluster.sh warns on stderr and falls back to job-name=<job> without
    passing an invalid controller-uid selector."""
    sb = _setup_sandbox(tmp_path)
    ds = tmp_path / "ds.jsonl"
    ds.write_text('{"id":"uidwarn"}\n', encoding="utf-8")
    res = _run_script(sb, "run-empty-uid", ds, extra_env={"SKIP_REPORT": "1"})
    assert res.returncode == 0, res.stderr
    assert "could not read valid UID for job" in res.stderr
    assert "falling back to selector job-name=" in res.stderr

    # Whitespace-only UID must also be rejected and fall back cleanly.
    sb_ws = _setup_sandbox(tmp_path / "ws")
    state_ws = sb_ws["state"]
    _make_executable(
        sb_ws["bin"] / "kubectl",
        f"""#!/usr/bin/env bash
set -euo pipefail
args=("$@")
i=0
while (( i < ${{#args[@]}} )); do
  case "${{args[$i]}}" in
    --context|-n) i=$((i + 2)) ;;
    *) break ;;
  esac
done
cmd="${{args[$i]:-}}"
case "$cmd" in
  config) echo "fake-context" ;;
  apply) cat >/dev/null ;;
  get)
    sub="${{args[$((i+1))]:-}}"
    if [[ "$sub" == "job" ]]; then
      printf '   \\n'
    elif [[ "$sub" == "pod" ]]; then
      if [[ "$*" == *"controller-uid="* ]]; then
        echo "BAD_SELECTOR:$*" > "{state_ws}/bad_selector.txt"
        exit 1
      elif [[ "$*" == *"job-name="* ]]; then
        echo "fallback-pod-1"
      elif [[ "$*" == *"containerStatuses"* && "$*" == *"exitCode"* ]]; then
        echo "0"
      elif [[ "$*" == *"containerStatuses"* && "$*" == *".state"* ]]; then
        echo '{{"terminated":{{"exitCode":0}}}}'
      elif [[ "$*" == *".status.phase"* ]]; then
        echo "Succeeded"
      fi
    fi
    ;;
  logs) ;;
  cp)
    dest="${{args[${{#args[@]}}-1]}}"
    echo '{{"event":"run","ok":true}}' > "$dest"
    ;;
  delete) ;;
esac
""",
    )
    res_ws = _run_script(sb_ws, "run-ws-uid", ds, extra_env={"SKIP_REPORT": "1"})
    assert res_ws.returncode == 0, res_ws.stderr
    assert not (state_ws / "bad_selector.txt").exists()
    assert "could not read valid UID for job" in res_ws.stderr
    assert "falling back to selector job-name=" in res_ws.stderr
