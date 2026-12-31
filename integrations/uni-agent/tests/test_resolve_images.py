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

"""Unit tests for integrations/uni-agent/scripts/resolve_images.sh (UA-12 to UA-15)."""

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

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]
RESOLVE_SRC = REPO_ROOT / "integrations" / "uni-agent" / "scripts" / "resolve_images.sh"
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
    for idx, d in enumerate(os.environ.get("PATH", "").split(os.pathsep)):
        if not d or d in seen_dirs or not os.path.isdir(d):
            continue
        seen_dirs.add(d)
        if any(os.path.lexists(os.path.join(d, name)) for name in blocked):
            filt = cache_root / f"sys_{idx}"
            filt.mkdir()
            for entry in os.listdir(d):
                if entry in blocked:
                    continue
                os.symlink(os.path.join(d, entry), filt / entry)
            safe_path.append(str(filt))
        else:
            safe_path.append(d)
    return tuple(safe_path)


def _setup_env(
    tmp_path: pathlib.Path,
    *,
    crane_body: str = "echo 'unexpected crane call' >&2; exit 99\n",
    gcloud_body: str | None = None,
    docker_config: dict | str | None = None,
    fake_sleep: bool = True,
    with_crane: bool = True,
    with_gcloud: bool = True,
) -> tuple[pathlib.Path, pathlib.Path, dict[str, str]]:
    """Create an isolated repo copy, stub bin dir, and subprocess env."""
    fake_root = tmp_path / "repo"
    script_dir = fake_root / "integrations" / "uni-agent" / "scripts"
    helper_dir = fake_root / "hack" / "util"
    script_dir.mkdir(parents=True)
    helper_dir.mkdir(parents=True)
    script = script_dir / "resolve_images.sh"
    shutil.copy2(RESOLVE_SRC, script)
    shutil.copy2(HELPER_SRC, helper_dir / "crane-mirror.sh")

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    home_dir = tmp_path / "home"
    home_dir.mkdir()
    orig_docker = home_dir / ".docker"
    if docker_config is not None:
        orig_docker.mkdir()
        raw = docker_config if isinstance(docker_config, str) else json.dumps(docker_config)
        (orig_docker / "config.json").write_text(raw, encoding="utf-8")

    safe_path = [str(bin_dir), *_filtered_system_path()]

    if with_crane:
        _make_executable(bin_dir / "crane", "#!/usr/bin/env bash\nset -euo pipefail\n" + crane_body)

    if with_gcloud:
        if gcloud_body is None:
            # Append atomically under an independent lock so even a broken
            # production lock cannot mask concurrent gcloud invocations.
            gcloud_body = f"""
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
"""
        _make_executable(bin_dir / "gcloud", "#!/usr/bin/env bash\nset -euo pipefail\n" + gcloud_body)

    if fake_sleep:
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


def _write_images(tmp_path: pathlib.Path, lines: list[str], name: str = "images.txt") -> pathlib.Path:
    p = tmp_path / name
    p.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
    return p


def _b64_oauth(token: str) -> str:
    return base64.b64encode(f"oauth2accesstoken:{token}".encode()).decode("ascii")


def test_ua12_mirror_source_prefix_rewrites_and_preserves_keys(tmp_path: pathlib.Path) -> None:
    """UA-12: MIRROR_SOURCE_PREFIX rewrites bare/docker.io refs and keeps original keys."""
    crane_body = r"""
printf '%s\n' "$*" >> "$STATE_DIR/crane.log"
cmd="$1"
[[ "$2" == "--" ]] || { echo "missing --: $*" >&2; exit 2; }
ref="$3"
if [[ "$cmd" == "digest" ]]; then
  case "$ref" in
    mirror.gcr.io/org/app:v1) echo "sha256:111" ;;
    mirror.gcr.io/swebench/inst:latest) echo "sha256:222" ;;
    mirror.gcr.io/library/ubuntu:22.04) echo "sha256:333" ;;
    mirror.gcr.io/library/alpine:latest) echo "sha256:444" ;;
    ghcr.io/team/tool:v2) echo "sha256:555" ;;
    localhost:5000/repo:latest) echo "sha256:666" ;;
    index.docker.io/org/raw:v1) echo "sha256:777" ;;
    *) echo "GET https://$ref: MANIFEST_UNKNOWN" >&2; exit 1 ;;
  esac
elif [[ "$cmd" == "copy" ]]; then
  exit 0
fi
"""
    script, state_dir, env = _setup_env(tmp_path, crane_body=crane_body, with_gcloud=False)
    images = _write_images(
        tmp_path,
        [
            "# comment line",
            "org/app:v1",
            "org/app:v1",  # duplicate should be deduplicated
            "docker.io/swebench/inst:latest",
            "ubuntu:22.04",
            "docker.io/ubuntu:22.04",
            "alpine",
            "ghcr.io/team/tool:v2",
            "localhost:5000/repo",
            "index.docker.io/org/raw:v1",
        ],
    )
    out_json = tmp_path / "out" / "images.json"
    env.update(
        {
            "MODE": "mirror",
            "MIRROR_SOURCE_PREFIX": "mirror.gcr.io///",
            "MIRROR_NAME_SEP": "-",
        }
    )
    res = subprocess.run(
        [str(script), str(images), "localhost:5000/dest/", str(out_json), "1"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, res.stderr
    mapping = json.loads(out_json.read_text(encoding="utf-8"))
    assert mapping == {
        "org/app:v1": "localhost:5000/dest/org-app@sha256:111",
        "docker.io/swebench/inst:latest": "localhost:5000/dest/swebench-inst@sha256:222",
        "ubuntu:22.04": "localhost:5000/dest/ubuntu@sha256:333",
        "docker.io/ubuntu:22.04": "localhost:5000/dest/ubuntu@sha256:333",
        "alpine": "localhost:5000/dest/alpine@sha256:444",
        "ghcr.io/team/tool:v2": "localhost:5000/dest/ghcr.io-team-tool@sha256:555",
        "localhost:5000/repo": "localhost:5000/dest/localhost-5000-repo@sha256:666",
        "index.docker.io/org/raw:v1": "localhost:5000/dest/index.docker.io-org-raw@sha256:777",
    }
    log_lines = (state_dir / "crane.log").read_text(encoding="utf-8").splitlines()
    assert log_lines.count("copy -- mirror.gcr.io/org/app@sha256:111 localhost:5000/dest/org-app:v1") == 1
    assert "copy -- mirror.gcr.io/swebench/inst@sha256:222 localhost:5000/dest/swebench-inst:latest" in log_lines
    assert "copy -- mirror.gcr.io/library/ubuntu@sha256:333 localhost:5000/dest/ubuntu:22.04" in log_lines
    assert "copy -- mirror.gcr.io/library/alpine@sha256:444 localhost:5000/dest/alpine:latest" in log_lines
    assert "copy -- ghcr.io/team/tool@sha256:555 localhost:5000/dest/ghcr.io-team-tool:v2" in log_lines
    assert "copy -- localhost:5000/repo@sha256:666 localhost:5000/dest/localhost-5000-repo:latest" in log_lines
    assert "copy -- index.docker.io/org/raw@sha256:777 localhost:5000/dest/index.docker.io-org-raw:v1" in log_lines
    assert "mirror: 8 copied, 0 skipped, 0 failed" in res.stderr

    # Default MIRROR_NAME_SEP ("/") also replaces ":" in host:port prefixes.
    port_imgs = _write_images(tmp_path, ["localhost:5000/repo"], "port.txt")
    port_out = tmp_path / "port.json"
    env_slash = {k: v for k, v in env.items() if k != "MIRROR_NAME_SEP"}
    res_slash = subprocess.run(
        [str(script), str(port_imgs), "localhost:5000/dest/", str(port_out), "1"],
        env=env_slash,
        capture_output=True,
        text=True,
    )
    assert res_slash.returncode == 0, res_slash.stderr
    assert json.loads(port_out.read_text(encoding="utf-8")) == {
        "localhost:5000/repo": "localhost:5000/dest/localhost-5000/repo@sha256:666",
    }


def test_ua12_rejects_digest_pinned_and_supports_process_substitution(
    tmp_path: pathlib.Path,
) -> None:
    """UA-12: digest-pinned refs fail cleanly; process substitution input works in mirror mode."""
    crane_body = r"""
cmd="$1"
[[ "$2" == "--" ]] || { echo "missing --: $*" >&2; exit 2; }
ref="$3"
if [[ "$cmd" == "digest" ]]; then
  case "$ref" in
    mirror.gcr.io/org/ok:v1) echo "sha256:111" ;;
    localhost:5000/dest/org/ok:v1) echo "MANIFEST_UNKNOWN" >&2; exit 1 ;;
    *) echo "unexpected ref $ref" >&2; exit 1 ;;
  esac
fi
"""
    script, _, env = _setup_env(tmp_path, crane_body=crane_body, with_gcloud=False)
    out_json = tmp_path / "images.json"
    env.update({"MODE": "mirror", "MIRROR_SOURCE_PREFIX": "mirror.gcr.io"})
    res = subprocess.run(
        [
            "bash",
            "-c",
            f'"{script}" <(printf "org/ok:v1\\norg/pin@sha256:deadbeef\\n--help\\n") localhost:5000/dest "{out_json}" 1',
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 1
    assert "digest-pinned reference is not supported" in res.stderr
    assert "invalid image reference (starts with '-'): --help" in res.stderr
    assert "unexpected ref --help" not in res.stderr
    assert json.loads(out_json.read_text(encoding="utf-8")) == {
        "org/ok:v1": "localhost:5000/dest/org/ok@sha256:111"
    }


@pytest.mark.parametrize(
    ("mode", "prefix"),
    [
        ("proxy", "mirror.gcr.io"),
        ("hubapi", "mirror.gcr.io"),
        ("mirror", "mirror.gcr.io /bad"),
        ("mirror", "///"),
    ],
)
def test_ua12_mirror_source_prefix_validation(
    tmp_path: pathlib.Path, mode: str, prefix: str
) -> None:
    """UA-12: reject MIRROR_SOURCE_PREFIX outside MODE=mirror or with bad values."""
    script, _, env = _setup_env(tmp_path, with_gcloud=False)
    images = _write_images(tmp_path, ["org/app:v1"])
    env.update({"MODE": mode, "MIRROR_SOURCE_PREFIX": prefix})
    res = subprocess.run(
        [str(script), str(images), "localhost:5000/dest", str(tmp_path / "out.json")],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 2


def test_ua13_skip_if_present_and_dst_error_handling(tmp_path: pathlib.Path) -> None:
    """UA-13: skip matching digest, copy absent/stale without retrying 404, fail on 403."""
    crane_body = r"""
printf '%s\n' "$*" >> "$STATE_DIR/crane.log"
cmd="$1"
[[ "$2" == "--" ]] || { echo "missing --: $*" >&2; exit 2; }
ref="$3"
if [[ "$cmd" == "digest" ]]; then
  case "$ref" in
    org/same:v1) echo "sha256:aaa" ;;
    localhost:5000/dest/org/same:v1) echo "sha256:aaa" ;;
    org/stale:v1) echo "sha256:new" ;;
    localhost:5000/dest/org/stale:v1) echo "sha256:old" ;;
    org/missing:v1) echo "sha256:bbb" ;;
    localhost:5000/dest/org/missing:v1) echo "GET https://$ref: status code 404 Not Found" >&2; exit 1 ;;
    org/denied:v1) echo "sha256:ccc" ;;
    localhost:5000/dest/org/denied:v1) echo "GET https://localhost:5000/v2/manifest_unknown/manifests/timeout: DENIED: forbidden" >&2; exit 1 ;;
    org/denied_kw:v1) echo "sha256:ddd" ;;
    localhost:5000/dest/org/denied_kw:v1) echo "status code 403 Forbidden: DENIED: backend timeout and unexpected EOF" >&2; exit 1 ;;
    *) exit 1 ;;
  esac
elif [[ "$cmd" == "copy" ]]; then
  printf '%s\n' "$*" >> "$STATE_DIR/copies.log"
  exit 0
fi
"""
    script, state_dir, env = _setup_env(tmp_path, crane_body=crane_body, with_gcloud=False)
    images = _write_images(
        tmp_path,
        ["org/same:v1", "org/stale:v1", "org/missing:v1", "org/denied:v1", "org/denied_kw:v1"],
    )
    out_json = tmp_path / "images.json"
    env.update({"MODE": "mirror", "CRANE_MAX_ATTEMPTS": "4", "CRANE_RETRY_BASE_SEC": "1"})
    res = subprocess.run(
        [str(script), str(images), "localhost:5000/dest", str(out_json), "1"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 1
    assert "mirror: 2 copied, 1 skipped, 2 failed" in res.stderr
    mapping = json.loads(out_json.read_text(encoding="utf-8"))
    assert mapping == {
        "org/same:v1": "localhost:5000/dest/org/same@sha256:aaa",
        "org/stale:v1": "localhost:5000/dest/org/stale@sha256:new",
        "org/missing:v1": "localhost:5000/dest/org/missing@sha256:bbb",
    }
    copies = (state_dir / "copies.log").read_text(encoding="utf-8").splitlines()
    assert copies == [
        "copy -- org/stale@sha256:new localhost:5000/dest/org/stale:v1",
        "copy -- org/missing@sha256:bbb localhost:5000/dest/org/missing:v1",
    ]
    assert not (state_dir / "sleep.log").exists()
    log_lines = (state_dir / "crane.log").read_text(encoding="utf-8").splitlines()
    assert log_lines.count("digest -- localhost:5000/dest/org/missing:v1") == 1
    assert log_lines.count("digest -- localhost:5000/dest/org/denied:v1") == 1
    assert log_lines.count("digest -- localhost:5000/dest/org/denied_kw:v1") == 1


def test_ua14_private_docker_config_strips_gcloud_and_preserves_other_creds(
    tmp_path: pathlib.Path,
) -> None:
    """UA-14: private temp DOCKER_CONFIG strips gcloud helpers, normalizes /v2/, skips mirror.gcr.io and evil host."""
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
  if [[ "$ref" == mirror.gcr.io/* ]]; then
    echo "sha256:abc"
  else
    echo "NAME_UNKNOWN" >&2
    exit 1
  fi
fi
"""
    orig_cfg = {
        "auths": {
            "https://index.docker.io/v1/": {"auth": "dXNlcjpwYXNz"},
            "https://us-central1-docker.pkg.dev/v2/": {"auth": "c3RhbGU="},
            "us-central1-docker.pkg.dev/p/r": {"auth": "cmVwby1zdGFsZQ=="},
        },
        "credHelpers": {
            "https://us-central1-docker.pkg.dev/v2/": "gcloud",
            "https://mirror.gcr.io/v2/": "gcloud",
            "evil.example.com": "gcloud",
            "ghcr.io": "osxkeychain",
        },
        "credsStore": "gcloud",
    }
    script, state_dir, env = _setup_env(tmp_path, crane_body=crane_body, docker_config=orig_cfg)
    images = _write_images(tmp_path, ["org/a:1", "org/b:1", "org/c:1", "org/d:1"])
    out_json = tmp_path / "images.json"
    env.update({"MODE": "mirror", "MIRROR_SOURCE_PREFIX": "mirror.gcr.io"})
    res = subprocess.run(
        [str(script), str(images), "us-central1-docker.pkg.dev/p/r", str(out_json), "4"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, res.stderr
    assert _gcloud_calls(state_dir) == 1
    assert (state_dir / "dir_mode").read_text(encoding="utf-8").strip() == "700"
    assert (state_dir / "file_mode").read_text(encoding="utf-8").strip() == "600"
    seen_cfg = json.loads((state_dir / "seen_config.json").read_text(encoding="utf-8"))
    assert "credsStore" not in seen_cfg
    assert seen_cfg["credHelpers"] == {"ghcr.io": "osxkeychain"}
    assert seen_cfg["auths"] == {
        "https://index.docker.io/v1/": {"auth": "dXNlcjpwYXNz"},
        "us-central1-docker.pkg.dev": {"auth": _b64_oauth("tok-1")},
    }
    assert "mirror.gcr.io" not in seen_cfg["auths"]
    assert "evil.example.com" not in seen_cfg["auths"]
    seen_dir = (state_dir / "seen_docker_config").read_text(encoding="utf-8").strip()
    assert seen_dir and not os.path.exists(seen_dir)
    assert "tok-1" not in res.stdout and "tok-1" not in res.stderr


def test_ua14_non_gcloud_creds_store_sets_empty_helper_override(tmp_path: pathlib.Path) -> None:
    """UA-14: with credsStore=desktop, managed and stripped gcloud hosts map to '' in credHelpers."""
    crane_body = r"""
cp "${DOCKER_CONFIG}/config.json" "$STATE_DIR/seen_config.json"
echo "sha256:ok"
"""
    orig_cfg = {
        "credsStore": "desktop",
        "credHelpers": {
            "us-central1-docker.pkg.dev": "gcloud",
            "mirror.gcr.io": "gcloud",
            "ghcr.io": "osxkeychain",
        },
    }
    script, state_dir, env = _setup_env(tmp_path, crane_body=crane_body, docker_config=orig_cfg)
    images = _write_images(tmp_path, ["org/a:1"])
    env["MODE"] = "proxy"
    res = subprocess.run(
        [str(script), str(images), "us-central1-docker.pkg.dev/p/r", str(tmp_path / "out.json")],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, res.stderr
    seen_cfg = json.loads((state_dir / "seen_config.json").read_text(encoding="utf-8"))
    assert seen_cfg["credsStore"] == "desktop"
    assert seen_cfg["credHelpers"] == {
        "ghcr.io": "osxkeychain",
        "mirror.gcr.io": "",
        "us-central1-docker.pkg.dev": "",
    }
    assert seen_cfg["auths"] == {"us-central1-docker.pkg.dev": {"auth": _b64_oauth("tok-1")}}


def test_ua14_static_auth_and_non_google_skip_gcloud(tmp_path: pathlib.Path) -> None:
    """UA-14: static auth (with /v2/) and non-Google targets (even with gcr.io helper) skip gcloud."""
    crane_body = r"""
printf '%s\n' "$*" >> "$STATE_DIR/crane.log"
echo "GET https://x: status code 401 Unauthorized" >&2
exit 1
"""
    orig_cfg = {"auths": {"https://us-central1-docker.pkg.dev/v2/": {"auth": _b64_oauth("static-tok")}}}
    script, state_dir, env = _setup_env(
        tmp_path, crane_body=crane_body, docker_config=orig_cfg, with_gcloud=False
    )
    images = _write_images(tmp_path, ["org/a:1"])
    env["MODE"] = "proxy"
    res = subprocess.run(
        [str(script), str(images), "us-central1-docker.pkg.dev/p/r", str(tmp_path / "out.json")],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 1
    assert (state_dir / "crane.log").read_text(encoding="utf-8").splitlines() == [
        "digest -- us-central1-docker.pkg.dev/p/r/org/a:1"
    ]

    # Non-Google target with unrelated gcloud credHelper does not invoke gcloud
    # and strips the gcloud helper in the sanitized config.
    sub = tmp_path / "nongoogle"
    sub.mkdir()
    crane_ok = r"""
cp "${DOCKER_CONFIG}/config.json" "$STATE_DIR/seen_config.json"
echo "sha256:ok"
"""
    orig2 = {"credHelpers": {"gcr.io": "gcloud", "evil.example.com": "gcloud"}}
    script2, state2, env2 = _setup_env(sub, crane_body=crane_ok, docker_config=orig2, with_gcloud=False)
    imgs2 = _write_images(sub, ["ubuntu:22.04"])
    env2["MODE"] = "proxy"
    res2 = subprocess.run(
        [str(script2), str(imgs2), "localhost:5000/dest", str(sub / "out.json")],
        env=env2,
        capture_output=True,
        text=True,
    )
    assert res2.returncode == 0, res2.stderr
    seen2 = json.loads((state2 / "seen_config.json").read_text(encoding="utf-8"))
    assert "credHelpers" not in seen2
    assert "auths" not in seen2


def test_ua14_gcloud_failure_and_corrupt_docker_config(tmp_path: pathlib.Path) -> None:
    """UA-14: gcloud refresh failure leaves prior config intact; corrupt Docker config fails."""
    crane_body = r"""
n="$(cat "$STATE_DIR/n" 2>/dev/null || echo 0)"
n=$((n + 1))
printf '%s\n' "$n" > "$STATE_DIR/n"
cp "${DOCKER_CONFIG}/config.json" "$STATE_DIR/cfg_after.json"
if (( n == 1 )); then
  cp "${DOCKER_CONFIG}/config.json" "$STATE_DIR/cfg_before.json"
  echo "status code 401 Unauthorized" >&2
  exit 1
fi
"""
    gcloud_body = r"""
n="$(cat "$STATE_DIR/gn" 2>/dev/null || echo 0)"
n=$((n + 1))
printf '%s\n' "$n" > "$STATE_DIR/gn"
if (( n == 1 )); then
  echo "tok-1"
else
  echo "gcloud auth failed" >&2
  exit 1
fi
"""
    script, state_dir, env = _setup_env(tmp_path, crane_body=crane_body, gcloud_body=gcloud_body)
    images = _write_images(tmp_path, ["org/a:1"])
    env["MODE"] = "proxy"
    res = subprocess.run(
        [str(script), str(images), "us-central1-docker.pkg.dev/p/r", str(tmp_path / "out.json")],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 1
    assert "gcloud auth failed" in res.stderr
    assert (state_dir / "cfg_before.json").read_text() == (state_dir / "cfg_after.json").read_text()

    # Malformed token with whitespace fails loudly.
    sub_ws = tmp_path / "ws"
    sub_ws.mkdir()
    script_ws, _, env_ws = _setup_env(sub_ws, gcloud_body='printf "bad token\\n"\n')
    imgs_ws = _write_images(sub_ws, ["org/a:1"])
    env_ws["MODE"] = "proxy"
    res_ws = subprocess.run(
        [str(script_ws), str(imgs_ws), "us-central1-docker.pkg.dev/p/r", str(sub_ws / "o.json")],
        env=env_ws,
        capture_output=True,
        text=True,
    )
    assert res_ws.returncode == 1

    # Corrupt Docker config fails loudly.
    sub_bad = tmp_path / "badcfg"
    sub_bad.mkdir()
    script_bad, _, env_bad = _setup_env(sub_bad, docker_config="{broken", with_gcloud=False)
    imgs_bad = _write_images(sub_bad, ["org/a:1"])
    env_bad["MODE"] = "proxy"
    res_bad = subprocess.run(
        [str(script_bad), str(imgs_bad), "localhost:5000/dest", str(sub_bad / "o.json")],
        env=env_bad,
        capture_output=True,
        text=True,
    )
    assert res_bad.returncode == 1


def test_ua14_401_refresh_coalesces_and_bounds_retries(tmp_path: pathlib.Path) -> None:
    """UA-14: concurrent 401s coalesce to one gcloud refresh; persistent 401 fails after 1 retry."""
    crane_body = r"""
python3 - "$DOCKER_CONFIG/config.json" "$STATE_DIR" "$1" "$3" <<'PY'
import base64, json, os, sys, time
cfg_path, state_dir, cmd, ref = sys.argv[1:]
cfg = json.load(open(cfg_path))
raw = base64.b64decode(cfg["auths"]["us-central1-docker.pkg.dev"]["auth"]).decode()
tok = raw.split(":", 1)[1]
if "always401" in ref:
    with open(os.path.join(state_dir, "always401.log"), "a") as f:
        f.write(tok + "\n")
    print("UNAUTHORIZED: authentication required", file=sys.stderr)
    sys.exit(1)
if tok == "tok-1":
    arr = os.path.join(state_dir, "arrived")
    open(arr, "a").write("x\n")
    deadline = time.time() + 3.0
    while time.time() < deadline:
        if len(open(arr).read().splitlines()) >= 4:
            break
        time.sleep(0.02)
    print("status code 401 Unauthorized: token expired", file=sys.stderr)
    sys.exit(1)
if tok == "tok-2":
    print("sha256:ok")
    sys.exit(0)
print(f"unexpected token {tok}", file=sys.stderr)
sys.exit(1)
PY
"""
    script, state_dir, env = _setup_env(tmp_path, crane_body=crane_body)
    images = _write_images(tmp_path, ["org/a:1", "org/b:1", "org/c:1", "org/d:1"])
    out_json = tmp_path / "images.json"
    env["MODE"] = "proxy"
    res = subprocess.run(
        [str(script), str(images), "us-central1-docker.pkg.dev/p/r", str(out_json), "4"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, res.stderr
    assert _gcloud_calls(state_dir) == 2

    images2 = _write_images(tmp_path, ["org/always401:1"])
    res2 = subprocess.run(
        [str(script), str(images2), "us-central1-docker.pkg.dev/p/r", str(tmp_path / "o2.json")],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res2.returncode == 1
    assert len((state_dir / "always401.log").read_text(encoding="utf-8").splitlines()) == 2


def test_ua14_periodic_ttl_refresh(tmp_path: pathlib.Path) -> None:
    """UA-14: token refreshes automatically when CRANE_TOKEN_TTL elapses."""
    crane_body = r"""
python3 - "$DOCKER_CONFIG/config.json" "$STATE_DIR" "$3" <<'PY'
import base64, json, os, sys, time
cfg_path, state_dir, ref = sys.argv[1:]
cfg = json.load(open(cfg_path))
tok = base64.b64decode(cfg["auths"]["us-central1-docker.pkg.dev"]["auth"]).decode().split(":", 1)[1]
open(os.path.join(state_dir, "tokens.log"), "a").write(tok + "\n")
if ref.endswith("org/a:1"):
    time.sleep(1.2)
print("sha256:ok")
PY
"""
    script, state_dir, env = _setup_env(tmp_path, crane_body=crane_body, fake_sleep=False)
    images = _write_images(tmp_path, ["org/a:1", "org/b:1"])
    env.update({"MODE": "proxy", "CRANE_TOKEN_TTL": "1"})
    res = subprocess.run(
        [str(script), str(images), "us-central1-docker.pkg.dev/p/r", str(tmp_path / "out.json"), "1"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, res.stderr
    assert (state_dir / "tokens.log").read_text(encoding="utf-8").splitlines() == ["tok-1", "tok-2"]


def test_ua15_transient_retry_backoff_cap_and_permanent_fail(tmp_path: pathlib.Path) -> None:
    """UA-15: exponential backoff (with 0, 60s cap, and >60 base); no retry on permanent errors."""
    crane_body = r"""
ref="$3"
key="$(printf '%s' "$ref" | tr '/:' '__')"
cfile="$STATE_DIR/c_${key}"
n="$(cat "$cfile" 2>/dev/null || echo 0)"
n=$((n + 1))
printf '%s\n' "$n" > "$cfile"
if [[ "$ref" == *"flaky"* ]]; then
  if (( n == 1 )); then echo "status code 429 Too Many Requests" >&2; exit 1; fi
  if (( n == 2 )); then echo "status code 503 Service Unavailable" >&2; exit 1; fi
  if (( n == 3 )); then echo 'Get "https://x/v2/a/b": unexpected EOF' >&2; exit 1; fi
  echo "sha256:ok"
  exit 0
fi
if [[ "$ref" == *"always503"* ]]; then
  echo "status code 503 Service Unavailable" >&2
  exit 1
fi
if [[ "$ref" == *"perm404_eof"* ]]; then
  echo "status code 404 Not Found: unexpected EOF" >&2
  exit 1
fi
if [[ "$ref" == *"perm403_timeout"* ]]; then
  echo "DENIED: timeout while evaluating policy" >&2
  exit 1
fi
if [[ "$ref" == *"perm_json_denied"* ]]; then
  echo '{"errors":[{"code":"DENIED","message":"eof"}]}' >&2
  exit 1
fi
if [[ "$ref" == *"retry429_denied"* ]]; then
  if (( n == 1 )); then echo "status code 429 Too Many Requests: request denied" >&2; exit 1; fi
  echo "sha256+b64u:abc_def-="
  exit 0
fi
if [[ "$ref" == *"bad_colon"* ]]; then echo ":"; exit 0; fi
if [[ "$ref" == *"bad_empty_enc"* ]]; then echo "foo:"; exit 0; fi
if [[ "$ref" == *"bad_empty_alg"* ]]; then echo ":abc"; exit 0; fi
if [[ "$ref" == *"bad_upper_alg"* ]]; then echo "SHA256:abc"; exit 0; fi
if [[ "$ref" == *"bad_char"* ]]; then echo "sha256:abc!"; exit 0; fi
if [[ "$ref" == *"perm"* ]]; then
  echo "NAME_UNKNOWN: not found" >&2
  exit 1
fi
exit 1
"""
    script, state_dir, env = _setup_env(tmp_path, crane_body=crane_body, with_gcloud=False)
    images = _write_images(tmp_path, ["org/flaky:1", "org/perm:1"])
    out_json = tmp_path / "images.json"
    env.update({"MODE": "proxy", "CRANE_MAX_ATTEMPTS": "4", "CRANE_RETRY_BASE_SEC": "1"})
    res = subprocess.run(
        [str(script), str(images), "localhost:5000/dest", str(out_json), "1"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 1
    assert json.loads(out_json.read_text(encoding="utf-8")) == {
        "org/flaky:1": "localhost:5000/dest/org/flaky@sha256:ok"
    }
    assert (state_dir / "sleep.log").read_text(encoding="utf-8").splitlines() == ["1", "2", "4"]
    assert (state_dir / "c_localhost_5000_dest_org_perm_1").read_text().strip() == "1"

    # Cap at 60 s.
    (state_dir / "sleep.log").unlink()
    imgs_cap = _write_images(tmp_path, ["org/always503:1"], "cap.txt")
    env.update({"CRANE_MAX_ATTEMPTS": "5", "CRANE_RETRY_BASE_SEC": "20"})
    res_cap = subprocess.run(
        [str(script), str(imgs_cap), "localhost:5000/dest", str(tmp_path / "c.json"), "1"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res_cap.returncode == 1
    assert (state_dir / "sleep.log").read_text(encoding="utf-8").splitlines() == ["20", "40", "60", "60"]

    # Base > 60 kept without clamping down.
    (state_dir / "sleep.log").unlink()
    env.update({"CRANE_MAX_ATTEMPTS": "3", "CRANE_RETRY_BASE_SEC": "90"})
    res_hi = subprocess.run(
        [str(script), str(imgs_cap), "localhost:5000/dest", str(tmp_path / "c2.json"), "1"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res_hi.returncode == 1
    assert (state_dir / "sleep.log").read_text(encoding="utf-8").splitlines() == ["90", "90"]

    # Base 0 disables sleep entirely.
    (state_dir / "sleep.log").unlink()
    env.update({"CRANE_MAX_ATTEMPTS": "3", "CRANE_RETRY_BASE_SEC": "0"})
    res_zero = subprocess.run(
        [str(script), str(imgs_cap), "localhost:5000/dest", str(tmp_path / "c3.json"), "1"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res_zero.returncode == 1
    assert not (state_dir / "sleep.log").exists()

    # Explicit 404/403/DENIED short-circuit transient keywords; 429 with
    # lowercase "denied" still retries; malformed digests are rejected while
    # OCI algorithm separators and base64url encoded values pass.
    edge_imgs = _write_images(
        tmp_path,
        [
            "org/perm404_eof:1",
            "org/perm403_timeout:1",
            "org/perm_json_denied:1",
            "org/retry429_denied:1",
            "org/bad_colon:1",
            "org/bad_empty_enc:1",
            "org/bad_empty_alg:1",
            "org/bad_upper_alg:1",
            "org/bad_char:1",
        ],
        "edge.txt",
    )
    edge_out = tmp_path / "edge.json"
    env.update({"CRANE_MAX_ATTEMPTS": "4", "CRANE_RETRY_BASE_SEC": "0"})
    res_edge = subprocess.run(
        [str(script), str(edge_imgs), "localhost:5000/dest", str(edge_out), "1"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res_edge.returncode == 1
    assert (state_dir / "c_localhost_5000_dest_org_perm404_eof_1").read_text().strip() == "1"
    assert (state_dir / "c_localhost_5000_dest_org_perm403_timeout_1").read_text().strip() == "1"
    assert (state_dir / "c_localhost_5000_dest_org_perm_json_denied_1").read_text().strip() == "1"
    assert (state_dir / "c_localhost_5000_dest_org_retry429_denied_1").read_text().strip() == "2"
    assert json.loads(edge_out.read_text(encoding="utf-8")) == {
        "org/retry429_denied:1": "localhost:5000/dest/org/retry429_denied@sha256+b64u:abc_def-="
    }
    assert res_edge.stderr.count("invalid digest returned for") == 5


def test_ua15_periodic_checkpoint_sigterm_flush_and_reaps_workers(tmp_path: pathlib.Path) -> None:
    """UA-15: checkpoint writes mid-run, SIGTERM flushes, reaps grandchildren, removes DOCKER_CONFIG."""
    out_json = tmp_path / "images.json"
    out_json.write_text(
        json.dumps({"pre/existing:1": "us-central1-docker.pkg.dev/p/r/pre/existing@sha256:0"}),
        encoding="utf-8",
    )

    crane_body = f"""
ref="$3"
printf '%s\\n' "${{DOCKER_CONFIG:-}}" > "$STATE_DIR/seen_dc"
if [[ "$ref" == *"org/a:1" ]]; then
  echo "sha256:1"
elif [[ "$ref" == *"org/b:1" ]]; then
  echo "sha256:2"
elif [[ "$ref" == *"org/c:1" ]]; then
  cp "{out_json}" "$STATE_DIR/ckpt_before_c.json"
  echo "sha256:3"
elif [[ "$ref" == *"org/d:1" ]]; then
  printf '%s\\n' "$$" > "$STATE_DIR/child.pid"
  printf 'ready\\n' > "$STATE_DIR/at_d"
  exec python3 -c 'import time; time.sleep(30)'
fi
"""
    script, state_dir, env = _setup_env(tmp_path, crane_body=crane_body)
    images = _write_images(tmp_path, ["org/a:1", "org/b:1", "org/c:1", "org/d:1"])
    env.update({"MODE": "proxy", "CHECKPOINT_INTERVAL": "2"})
    proc = subprocess.Popen(
        [str(script), str(images), "us-central1-docker.pkg.dev/p/r", str(out_json), "1"],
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
        while not (state_dir / "at_d").exists():
            assert proc.poll() is None, f"script exited early: {proc.stderr.read()}"
            assert time.time() < deadline, "timed out waiting for worker to reach org/d:1"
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
    # Grandchild python3 sleep was terminated by the supervisor (not by finally).
    assert not child_alive_after
    # Private temp DOCKER_CONFIG was removed on SIGTERM.
    seen_dc = (state_dir / "seen_dc").read_text(encoding="utf-8").strip()
    assert seen_dc and not os.path.exists(seen_dc)
    # Checkpoint ran right after org/b:1 and preserved pre/existing:1.
    ckpt = json.loads((state_dir / "ckpt_before_c.json").read_text(encoding="utf-8"))
    assert ckpt == {
        "pre/existing:1": "us-central1-docker.pkg.dev/p/r/pre/existing@sha256:0",
        "org/a:1": "us-central1-docker.pkg.dev/p/r/org/a@sha256:1",
        "org/b:1": "us-central1-docker.pkg.dev/p/r/org/b@sha256:2",
    }
    # SIGTERM handler flushed org/c:1 before exiting.
    final = json.loads(out_json.read_text(encoding="utf-8"))
    assert final == {
        "pre/existing:1": "us-central1-docker.pkg.dev/p/r/pre/existing@sha256:0",
        "org/a:1": "us-central1-docker.pkg.dev/p/r/org/a@sha256:1",
        "org/b:1": "us-central1-docker.pkg.dev/p/r/org/b@sha256:2",
        "org/c:1": "us-central1-docker.pkg.dev/p/r/org/c@sha256:3",
    }


def test_ua15_checkpoint_interval_zero_and_write_failure_not_double_counted(
    tmp_path: pathlib.Path,
) -> None:
    """UA-15: CHECKPOINT_INTERVAL=0 skips mid-run writes; checkpoint write failure does not mark image failed."""
    out_json = tmp_path / "out.json"
    crane_body = f"""
ref="$3"
if [[ "$ref" == *"org/b:1" && -e "{out_json}" ]]; then
  printf 'premature\\n' > "$STATE_DIR/premature"
fi
echo "sha256:ok"
"""
    script, state_dir, env = _setup_env(tmp_path, crane_body=crane_body, with_gcloud=False)
    images = _write_images(tmp_path, ["org/a:1", "org/b:1"])
    env.update({"MODE": "proxy", "CHECKPOINT_INTERVAL": "0"})
    res = subprocess.run(
        [str(script), str(images), "localhost:5000/dest", str(out_json), "1"],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, res.stderr
    assert not (state_dir / "premature").exists()
    assert len(json.loads(out_json.read_text(encoding="utf-8"))) == 2

    # Checkpoint failure on read-only output directory exits non-zero without
    # counting the succeeded copy as a failed image.
    ro_dir = tmp_path / "ro"
    ro_dir.mkdir()
    ro_dir.chmod(0o555)
    try:
        crane_mirror = r"""
if [[ "$1" == "digest" ]]; then
  if [[ "$3" == localhost:5000/* ]]; then echo "MANIFEST_UNKNOWN" >&2; exit 1; fi
  echo "sha256:111"
fi
"""
        sub = tmp_path / "ro_sub"
        sub.mkdir()
        script_ro, _, env_ro = _setup_env(sub, crane_body=crane_mirror, with_gcloud=False)
        imgs_ro = _write_images(sub, ["org/a:1"])
        env_ro.update({"MODE": "mirror", "CHECKPOINT_INTERVAL": "1"})
        res_ro = subprocess.run(
            [str(script_ro), str(imgs_ro), "localhost:5000/dest", str(ro_dir / "images.json"), "1"],
            env=env_ro,
            capture_output=True,
            text=True,
        )
        assert res_ro.returncode != 0
        assert "FAILED org/a:1" not in res_ro.stderr
        assert "mirror: 1 copied, 0 skipped, 0 failed" in res_ro.stderr
    finally:
        ro_dir.chmod(0o755)


def test_ua15_corrupt_existing_output_fails_before_crane(tmp_path: pathlib.Path) -> None:
    """UA-15: invalid existing images.json fails before calling crane."""
    crane_body = 'printf called > "$STATE_DIR/crane_called"\necho sha256:1\n'
    script, state_dir, env = _setup_env(tmp_path, crane_body=crane_body, with_gcloud=False)
    images = _write_images(tmp_path, ["org/a:1"])
    out_json = tmp_path / "images.json"
    out_json.write_text("{not valid json", encoding="utf-8")
    env["MODE"] = "proxy"
    res = subprocess.run(
        [str(script), str(images), "localhost:5000/dest", str(out_json)],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 1
    assert not (state_dir / "crane_called").exists()


def test_ua14_hubapi_and_empty_input_skip_crane_and_gcloud(tmp_path: pathlib.Path) -> None:
    """UA-14: hubapi and empty/comment-only mirror inputs skip gcloud (and crane for hubapi)."""
    script, _, env = _setup_env(tmp_path, with_crane=False, with_gcloud=False)
    images = _write_images(tmp_path, ["# only comments", "   "])
    out_json = tmp_path / "images.json"
    env["MODE"] = "hubapi"
    res = subprocess.run(
        [str(script), str(images), "us-central1-docker.pkg.dev/p/r", str(out_json)],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, res.stderr
    assert json.loads(out_json.read_text(encoding="utf-8")) == {}

    sub = tmp_path / "empty_mirror"
    sub.mkdir()
    script_m, _, env_m = _setup_env(sub, with_gcloud=False)
    imgs_m = _write_images(sub, ["# empty", ""])
    out_m = sub / "out.json"
    env_m["MODE"] = "mirror"
    res_m = subprocess.run(
        [str(script_m), str(imgs_m), "us-central1-docker.pkg.dev/p/r", str(out_m)],
        env=env_m,
        capture_output=True,
        text=True,
    )
    assert res_m.returncode == 0, res_m.stderr
    assert json.loads(out_m.read_text(encoding="utf-8")) == {}


@pytest.mark.parametrize(
    ("extra_env", "par"),
    [
        ({"MODE": "bogus"}, "1"),
        ({"MODE": "proxy", "CHECKPOINT_INTERVAL": "-1"}, "1"),
        ({"MODE": "proxy", "CHECKPOINT_INTERVAL": "08"}, "1"),
        ({"MODE": "proxy", "CRANE_TOKEN_TTL": "0"}, "1"),
        ({"MODE": "proxy", "CRANE_MAX_ATTEMPTS": "0"}, "1"),
        ({"MODE": "proxy", "CRANE_RETRY_BASE_SEC": "abc"}, "1"),
        ({"MODE": "proxy", "CRANE_RETRY_BASE_SEC": "08"}, "1"),
        ({"MODE": "proxy", "MIRROR_NAME_SEP": "a b"}, "1"),
        ({"MODE": "proxy"}, "0"),
    ],
)
def test_ua15_invalid_config_exits_2(
    tmp_path: pathlib.Path, extra_env: dict[str, str], par: str
) -> None:
    """UA-15: invalid configuration parameters and directory input fail with exit code 2."""
    script, _, env = _setup_env(tmp_path, with_gcloud=False)
    images = _write_images(tmp_path, ["org/a:1"])
    env.update(extra_env)
    res = subprocess.run(
        [str(script), str(images), "localhost:5000/dest", str(tmp_path / "out.json"), par],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 2


def test_ua15_directory_input_exits_2(tmp_path: pathlib.Path) -> None:
    """UA-15: passing a directory as IMAGES_TXT exits 2."""
    script, _, env = _setup_env(tmp_path, with_gcloud=False)
    d = tmp_path / "adir"
    d.mkdir()
    res = subprocess.run(
        [str(script), str(d), "localhost:5000/dest", str(tmp_path / "out.json")],
        env=env,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 2
