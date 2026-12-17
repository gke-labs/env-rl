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

"""Unit tests for benchmarking/swebench/mirror-images.sh (SL-35)."""

from __future__ import annotations

import atexit
import base64
import functools
import json
import os
import pathlib
import shutil
import signal
import stat
import subprocess
import tempfile
import time

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
MIRROR_SRC = REPO_ROOT / "benchmarking" / "swebench" / "mirror-images.sh"
HELPER_SRC = REPO_ROOT / "hack" / "util" / "crane-mirror.sh"

_PY_MODE = (
    "python3 -c 'import os, stat, sys; print(oct(stat.S_IMODE(os.stat(sys.argv[1]).st_mode))[2:])'"
)


def _make_executable(path: pathlib.Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _gcloud_calls(state_dir: pathlib.Path) -> int:
    log = state_dir / "gcloud.log"
    if not log.exists():
        return 0
    return len(log.read_text(encoding="utf-8").splitlines())


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False


@functools.cache
def _filtered_system_path() -> tuple[str, ...]:
    """Return PATH entries (preserving Nix/non-FHS dirs) without crane or gcloud."""
    blocked = {"crane", "gcloud", "docker-credential-gcloud"}
    cache_root = pathlib.Path(tempfile.mkdtemp(prefix="envrl-safe-path-"))
    atexit.register(shutil.rmtree, cache_root, True)
    safe_path: list[str] = []
    seen_dirs: set[str] = set()
    for idx, d_str in enumerate(os.environ.get("PATH", "").split(os.pathsep)):
        if not d_str or d_str in seen_dirs or not os.path.isdir(d_str):
            continue
        seen_dirs.add(d_str)
        if any(os.path.lexists(os.path.join(d_str, name)) for name in blocked):
            filt = cache_root / f"sys_{idx}"
            filt.mkdir()
            for entry in os.listdir(d_str):
                if entry in blocked:
                    continue
                os.symlink(os.path.join(d_str, entry), filt / entry)
            safe_path.append(str(filt))
        else:
            safe_path.append(d_str)
    return tuple(safe_path)


def _setup_env(
    tmp_path: pathlib.Path,
    *,
    crane_body: str = "echo 'unexpected crane call' >&2; exit 99\n",
    docker_config: dict | None = None,
    with_gcloud: bool = True,
) -> tuple[pathlib.Path, pathlib.Path, dict[str, str]]:
    """Create an isolated repo copy, stub bin dir, and subprocess env."""
    fake_root = tmp_path / "repo"
    sb_dir = fake_root / "benchmarking" / "swebench"
    helper_dir = fake_root / "hack" / "util"
    sb_dir.mkdir(parents=True)
    helper_dir.mkdir(parents=True)
    script = sb_dir / "mirror-images.sh"
    shutil.copy2(MIRROR_SRC, script)
    shutil.copy2(HELPER_SRC, helper_dir / "crane-mirror.sh")

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    home_dir = tmp_path / "home"
    home_dir.mkdir()
    if docker_config is not None:
        d = home_dir / ".docker"
        d.mkdir()
        (d / "config.json").write_text(json.dumps(docker_config), encoding="utf-8")

    safe_path = [str(bin_dir), *_filtered_system_path()]

    _make_executable(bin_dir / "crane", "#!/usr/bin/env bash\nset -euo pipefail\n" + crane_body)
    if with_gcloud:
        _make_executable(
            bin_dir / "gcloud",
            f"""#!/usr/bin/env bash
set -euo pipefail
python3 - "{state_dir}/gcloud.log" "{state_dir}/gcloud.test.lock" <<'PY'
import fcntl, os, sys
log_path, lock_path = sys.argv[1:]
fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
try:
    fcntl.flock(fd, fcntl.LOCK_EX)
    n = 0
    if os.path.exists(log_path):
        with open(log_path, encoding="utf-8") as f:
            n = len(f.read().splitlines())
    n += 1
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(f"tok-{{n}}\\n")
    print(f"tok-{{n}}")
finally:
    os.close(fd)
PY
""",
        )
    _make_executable(
        bin_dir / "sleep",
        f'#!/usr/bin/env bash\nprintf "%s\\n" "$*" >> "{state_dir}/sleep.log"\n',
    )

    env = {
        "PATH": ":".join(safe_path),
        "HOME": str(home_dir),
        "STATE_DIR": str(state_dir),
        "TMPDIR": str(tmp_path),
    }
    return script, state_dir, env


def _b64_oauth(token: str) -> str:
    return base64.b64encode(f"oauth2accesstoken:{token}".encode()).decode("ascii")


def test_sl35_shared_token_for_src_and_dst_and_skip_same_digest(tmp_path: pathlib.Path) -> None:
    """SL-35: single gcloud token covers SRC and DST, skips matching digest, deduplicates tags."""
    crane_body = f"""
printf '%s\\n' "${{DOCKER_CONFIG:-}}" > "$STATE_DIR/seen_docker_config.$$"
mv "$STATE_DIR/seen_docker_config.$$" "$STATE_DIR/seen_docker_config"
{_PY_MODE} "${{DOCKER_CONFIG}}" > "$STATE_DIR/dir_mode.$$"
mv "$STATE_DIR/dir_mode.$$" "$STATE_DIR/dir_mode"
{_PY_MODE} "${{DOCKER_CONFIG}}/config.json" > "$STATE_DIR/file_mode.$$"
mv "$STATE_DIR/file_mode.$$" "$STATE_DIR/file_mode"
cp "${{DOCKER_CONFIG}}/config.json" "$STATE_DIR/seen_config.$$.json"
mv "$STATE_DIR/seen_config.$$.json" "$STATE_DIR/seen_config.json"
cmd="$1"
[[ "$2" == "--" ]] || {{ echo "missing --: $*" >&2; exit 2; }}
ref="$3"
if [[ "$cmd" == "digest" ]]; then
  case "$ref" in
    europe-west1-docker.pkg.dev/p/s:same) echo "sha256:111" ;;
    us-central1-docker.pkg.dev/p/d:same) echo "sha256:111" ;;
    europe-west1-docker.pkg.dev/p/s:new) echo "sha256:222" ;;
    us-central1-docker.pkg.dev/p/d:new) echo "MANIFEST_UNKNOWN" >&2; exit 1 ;;
    *) exit 1 ;;
  esac
elif [[ "$cmd" == "copy" ]]; then
  printf '%s\\n' "$*" >> "$STATE_DIR/copies.log"
  exit 0
fi
"""
    orig_cfg = {
        "credHelpers": {
            "europe-west1-docker.pkg.dev": "gcloud",
            "us-central1-docker.pkg.dev": "gcloud",
        }
    }
    script, state_dir, env = _setup_env(tmp_path, crane_body=crane_body, docker_config=orig_cfg)
    tags = tmp_path / "tags.txt"
    tags.write_text("# comment\nsame\n\nnew\nnew\n", encoding="utf-8")
    res = subprocess.run(
        [
            str(script),
            "europe-west1-docker.pkg.dev/p/s/",
            "us-central1-docker.pkg.dev/p/d/",
            str(tags),
            "2",
        ],
        check=False,
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, res.stderr
    assert "skip same (same digest)" in res.stdout.splitlines()
    assert "copied new sha256:222" in res.stdout.splitlines()
    assert (state_dir / "copies.log").read_text(encoding="utf-8").splitlines() == [
        "copy -- europe-west1-docker.pkg.dev/p/s@sha256:222 us-central1-docker.pkg.dev/p/d:new"
    ]
    assert _gcloud_calls(state_dir) == 1
    assert (state_dir / "dir_mode").read_text(encoding="utf-8").strip() == "700"
    assert (state_dir / "file_mode").read_text(encoding="utf-8").strip() == "600"
    seen_cfg = json.loads((state_dir / "seen_config.json").read_text(encoding="utf-8"))
    assert "credHelpers" not in seen_cfg
    assert seen_cfg["auths"] == {
        "europe-west1-docker.pkg.dev": {"auth": _b64_oauth("tok-1")},
        "us-central1-docker.pkg.dev": {"auth": _b64_oauth("tok-1")},
    }
    seen_dir = (state_dir / "seen_docker_config").read_text(encoding="utf-8").strip()
    assert seen_dir and not os.path.exists(seen_dir)
    assert not (state_dir / "sleep.log").exists()


def test_sl35_retries_transient_401_and_dst_403_no_copy(tmp_path: pathlib.Path) -> None:
    """SL-35: refreshes on 401, retries 503/reset, fails DST 403 without copying, exits 1."""
    crane_body = r"""
cmd="$1"
[[ "$2" == "--" ]] || { echo "missing --: $*" >&2; exit 2; }
ref="$3"
printf '%s\n' "${DOCKER_CONFIG:-}" > "$STATE_DIR/seen_docker_config"
if [[ "$cmd" == "digest" ]]; then
  case "$ref" in
    gcr.io/p/s:good) echo "sha256:aaa" ;;
    gcr.io/p/d:good) echo "status code 404 Not Found" >&2; exit 1 ;;
    gcr.io/p/s:bad) echo "DENIED: forbidden" >&2; exit 1 ;;
    gcr.io/p/s:badkw) echo "DENIED: unexpected EOF" >&2; exit 1 ;;
    gcr.io/p/s:baddig) echo "foo:" ;;
    gcr.io/p/s:dst403) echo "sha256:bbb" ;;
    gcr.io/p/d:dst403) echo "DENIED: forbidden" >&2; exit 1 ;;
    *) exit 1 ;;
  esac
elif [[ "$cmd" == "copy" ]]; then
  printf '%s\n' "$*" >> "$STATE_DIR/copies.log"
  n="$(cat "$STATE_DIR/copy.n" 2>/dev/null || echo 0)"
  n=$((n + 1))
  printf '%s\n' "$n" > "$STATE_DIR/copy.n"
  if (( n == 1 )); then echo "status code 401 Unauthorized" >&2; exit 1; fi
  if (( n == 2 )); then echo "status code 503 Service Unavailable" >&2; exit 1; fi
  if (( n == 3 )); then echo "connection reset by peer" >&2; exit 1; fi
  exit 0
fi
"""
    script, state_dir, env = _setup_env(tmp_path, crane_body=crane_body)
    tags = tmp_path / "tags.txt"
    tags.write_text("bad\nbadkw\nbaddig\ndst403\ngood\n", encoding="utf-8")
    env.update({"CRANE_MAX_ATTEMPTS": "4", "CRANE_RETRY_BASE_SEC": "1"})
    res = subprocess.run(
        [str(script), "gcr.io/p/s", "gcr.io/p/d", str(tags), "1"],
        check=False,
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 1
    assert "copied good sha256:aaa" in res.stdout.splitlines()
    assert "FAILED bad" in res.stderr
    assert "FAILED badkw" in res.stderr
    assert "FAILED baddig: invalid digest returned" in res.stderr
    assert "FAILED dst403" in res.stderr
    copies = (state_dir / "copies.log").read_text(encoding="utf-8").splitlines()
    assert all("dst403" not in line and "baddig" not in line for line in copies)
    assert _gcloud_calls(state_dir) == 2
    assert (state_dir / "sleep.log").read_text(encoding="utf-8").splitlines() == ["1", "2"]
    seen_dir = (state_dir / "seen_docker_config").read_text(encoding="utf-8").strip()
    assert seen_dir and not os.path.exists(seen_dir)


def test_sl35_sigterm_reaps_workers_and_removes_docker_config(tmp_path: pathlib.Path) -> None:
    """SL-35: SIGTERM terminates grandchild workers and deletes temp DOCKER_CONFIG."""
    crane_body = r"""
printf '%s\n' "${DOCKER_CONFIG:-}" > "$STATE_DIR/seen_dc"
printf '%s\n' "$$" > "$STATE_DIR/child.pid"
printf 'ready\n' > "$STATE_DIR/ready"
exec python3 -c 'import time; time.sleep(30)'
"""
    script, state_dir, env = _setup_env(tmp_path, crane_body=crane_body)
    tags = tmp_path / "tags.txt"
    tags.write_text("t1\n", encoding="utf-8")
    proc = subprocess.Popen(
        [str(script), "gcr.io/p/s", "gcr.io/p/d", str(tags), "1"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    child_pid: int | None = None
    child_alive_after = True
    try:
        deadline = time.time() + 10.0
        while not (state_dir / "ready").exists():
            assert proc.poll() is None, f"script exited early: {proc.stderr.read()}"
            assert time.time() < deadline, "timed out waiting for worker"
            time.sleep(0.05)
        child_pid = int((state_dir / "child.pid").read_text(encoding="utf-8").strip())
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=10)
        child_alive_after = _pid_alive(child_pid)
    finally:
        if child_pid is not None:
            try:
                os.kill(child_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        if proc.poll() is None:
            proc.wait(timeout=5)

    assert proc.returncode == -signal.SIGTERM
    assert not child_alive_after
    seen_dc = (state_dir / "seen_dc").read_text(encoding="utf-8").strip()
    assert seen_dc and not os.path.exists(seen_dc)


def test_sl35_empty_tags_and_invalid_args(tmp_path: pathlib.Path) -> None:
    """SL-35: empty tags file skips gcloud and exits 0; missing/invalid/dir args exit 2."""
    script, _, env = _setup_env(tmp_path, with_gcloud=False)
    empty = tmp_path / "empty.txt"
    empty.write_text("\n# comment\n", encoding="utf-8")
    ok = subprocess.run(
        [str(script), "gcr.io/p/s", "gcr.io/p/d", str(empty)],
        check=False,
        env=env,
        capture_output=True,
        text=True,
    )
    assert ok.returncode == 0, ok.stderr

    adir = tmp_path / "adir"
    adir.mkdir()
    for args in (
        [],
        ["localhost:5000/s", "localhost:5000/d", str(tmp_path / "nope.txt")],
        ["localhost:5000/s", "localhost:5000/d", str(adir)],
        ["localhost:5000/s", "localhost:5000/d", str(empty), "0"],
        ["///", "localhost:5000/d", str(empty)],
    ):
        bad = subprocess.run(
            [str(script), *args], check=False, env=env, capture_output=True, text=True
        )
        assert bad.returncode == 2
