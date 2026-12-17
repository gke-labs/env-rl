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

"""Hermetic tests for integrations/openhands/hack/setup.sh (OH-32 to OH-35)."""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest

INTEGRATION_DIR = Path(__file__).resolve().parent.parent
SCRIPT = INTEGRATION_DIR / "hack" / "setup.sh"
LAYER_DIR = INTEGRATION_DIR / "layer"
DEFAULT_ROOTFS = (
    "docker.io/library/debian"
    "@sha256:7ff6ba31527b9e336162fa061746c366c4b2032f4d2cff2078bea43f78efe3f8"
)
GUEST_IMAGE = "example.com/ate-env-guest@sha256:" + "1" * 64
BUILT_DIGEST = "sha256:" + "a" * 64
EXISTING_LAYER = "example.com/oh-agent-server-layer@sha256:" + "b" * 64
PLACEHOLDER_DIGEST = "sha256:" + "0" * 64
SAMPLE_MANIFEST = "metadata:\n  name: oh-agent-server\n  atespace: ate-env\n"
BASH = shutil.which("bash") or "bash"


def _layer_version() -> str:
    for line in (LAYER_DIR / "requirements.in").read_text(encoding="utf-8").splitlines():
        m = re.match(r"^openhands-agent-server==([0-9][0-9A-Za-z._-]*)$", line.strip())
        if m:
            return m.group(1)
    raise AssertionError("openhands-agent-server pin missing from layer/requirements.in")


def _write_exec(path: Path, body: str) -> Path:
    path.write_text(body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def _make_stub(
    bin_dir: Path,
    name: str,
    log_file: Path,
    *,
    extra: str = "",
) -> Path:
    py_path = bin_dir / f".{name}.py"
    py_body = f"""import json, os, sys
from pathlib import Path
stdin_data = sys.stdin.read()
with open({str(log_file)!r}, "a", encoding="utf-8") as f:
    f.write(json.dumps({{
        "bin": {name!r},
        "argv": sys.argv[1:],
        "stdin": stdin_data,
        "secret_env": {{
            k: os.environ[k]
            for k in ("OH_SESSION_KEY", "session_key", "raw_key")
            if k in os.environ
        }},
    }}) + "\\n")
{extra}
"""
    py_path.write_text(py_body, encoding="utf-8")
    shim = f"#!/bin/sh\nexec {shlex.quote(sys.executable)} {shlex.quote(str(py_path))} \"$@\"\n"
    return _write_exec(bin_dir / name, shim)


def _make_stubs(
    tmp_path: Path,
    *,
    docker_extra: str | None = None,
    ate_env_extra: str | None = None,
    kubectl_extra: str | None = None,
) -> tuple[dict[str, str], Path]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    log_file = tmp_path / "calls.jsonl"
    if docker_extra is None:
        docker_extra = f"""
args = sys.argv[1:]
if "--metadata-file" in args:
    meta = Path(args[args.index("--metadata-file") + 1])
    meta.write_text(json.dumps({{"containerimage.digest": {BUILT_DIGEST!r}}}), encoding="utf-8")
print("noisy-docker-stdout")
sys.stderr.write("docker-progress\\n")
"""
    if ate_env_extra is None:
        ate_env_extra = f"sys.stdout.write({SAMPLE_MANIFEST!r})\n"
    if kubectl_extra is None:
        kubectl_extra = 'print("actor-template/oh-agent-server created")\n'
    _make_stub(bin_dir, "docker", log_file, extra=docker_extra)
    _make_stub(bin_dir, "ate-env", log_file, extra=ate_env_extra)
    _make_stub(bin_dir, "kubectl-ate", log_file, extra=kubectl_extra)
    env = {
        "PATH": f"{bin_dir}:{os.environ.get('PATH', '')}",
        "TMPDIR": str(tmp_path),
        "HOME": str(tmp_path),
        "DOCKER": str(bin_dir / "docker"),
        "ATE_ENV": str(bin_dir / "ate-env"),
        "KUBECTL_ATE": str(bin_dir / "kubectl-ate"),
        "PYTHON": sys.executable,
    }
    return env, log_file


def _read_calls(log_file: Path) -> list[dict]:
    if not log_file.exists():
        return []
    return [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines() if line]


def _run(
    args: list[str],
    env: dict[str, str],
    cwd: Path | None = None,
    script: str | Path = SCRIPT,
    stdin_data: str = "",
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [BASH, str(script), *args],
        env=env,
        cwd=cwd,
        input=stdin_data,
        text=True,
        capture_output=True,
        check=False,
    )


def _minimal_path(tmp_path: Path, bin_dir: Path) -> str:
    """Return a PATH containing bin_dir and only the POSIX utilities setup.sh uses."""
    core_dir = tmp_path / "core"
    core_dir.mkdir(exist_ok=True)
    for util in ("dirname", "mktemp", "rm"):
        target = shutil.which(util)
        assert target is not None, f"missing core utility {util}"
        link = core_dir / util
        if not link.exists():
            link.symlink_to(target)
    return f"{bin_dir}:{core_dir}"


def test_oh32_build_and_register_defaults(tmp_path: Path) -> None:
    """OH-32: --layer-repo builds with defaults, renders template, and pipes to kubectl-ate."""
    env, log_file = _make_stubs(tmp_path)
    env["OH_SESSION_KEY"] = "super-secret-key"
    version = _layer_version()

    res = _run(
        ["--layer-repo", "example.com/oh-agent-server-layer", "--guest-image", GUEST_IMAGE],
        env=env,
        cwd=tmp_path,
    )
    assert res.returncode == 0, res.stderr
    assert "noisy-docker-stdout" not in res.stdout
    assert "noisy-docker-stdout" in res.stderr
    assert f"Layer image: example.com/oh-agent-server-layer@{BUILT_DIGEST}" in res.stderr
    assert "super-secret-key" not in res.stdout
    assert "super-secret-key" not in res.stderr

    calls = _read_calls(log_file)
    assert [c["bin"] for c in calls] == ["ate-env", "docker", "ate-env", "kubectl-ate"]

    preflight, docker_call, render, kubectl = calls
    assert f"oh=example.com/oh-agent-server-layer@{PLACEHOLDER_DIGEST}=/opt/oh" in preflight["argv"]
    assert "OH_SESSION_API_KEYS_0=preflight-placeholder" in preflight["argv"]
    assert "super-secret-key" not in " ".join(preflight["argv"])

    d_args = docker_call["argv"]
    assert d_args[:2] == ["buildx", "build"]
    assert d_args[d_args.index("--platform") + 1] == "linux/amd64,linux/arm64"
    assert "--provenance=false" in d_args
    assert "--sbom=false" in d_args
    assert "--push" in d_args
    assert f"AGENT_SERVER_VERSION={version}" in d_args
    assert d_args[d_args.index("-t") + 1] == f"example.com/oh-agent-server-layer:{version}"
    assert Path(d_args[-1]).resolve() == LAYER_DIR.resolve()
    meta_path = Path(d_args[d_args.index("--metadata-file") + 1])
    assert not meta_path.exists()

    assert render["argv"] == [
        "manifest",
        "template",
        "--template",
        "oh-agent-server",
        "--cpu",
        "2",
        "--memory",
        "4Gi",
        "--rootfs-image",
        DEFAULT_ROOTFS,
        "--layer",
        f"oh=example.com/oh-agent-server-layer@{BUILT_DIGEST}=/opt/oh",
        "--sidecar",
        "/opt/oh/python/bin/python3 -m openhands.agent_server --host 0.0.0.0 --port 8000",
        "--sidecar-readyz",
        "http://127.0.0.1:8000/health",
        "--sidecar-env",
        "OH_SESSION_API_KEYS_0=super-secret-key",
        "--guest-image",
        GUEST_IMAGE,
    ]
    assert kubectl["argv"] == ["create", "actor-template", "-f", "-"]
    assert kubectl["stdin"] == SAMPLE_MANIFEST


def test_oh32_single_arch_platform_and_host_port_repo(tmp_path: Path) -> None:
    """OH-32: single-arch platforms, host-port repos, trailing TMPDIR slash, and CDPATH work."""
    env, log_file = _make_stubs(tmp_path)
    env["OH_SESSION_KEY"] = "key-1"
    env["TMPDIR"] = str(tmp_path) + "/"
    env["CDPATH"] = f".:{tmp_path}"
    version = _layer_version()

    repo_root = INTEGRATION_DIR.parent.parent
    res = _run(
        [
            "--layer-repo=localhost:5000/team/oh-layer",
            "--platform",
            "linux/amd64",
            "--guest-image",
            GUEST_IMAGE,
        ],
        env=env,
        cwd=repo_root,
        script="integrations/openhands/hack/setup.sh",
    )
    assert res.returncode == 0, res.stderr
    calls = _read_calls(log_file)
    d_args = calls[1]["argv"]
    assert d_args[d_args.index("--platform") + 1] == "linux/amd64"
    assert d_args[d_args.index("-t") + 1] == f"localhost:5000/team/oh-layer:{version}"
    assert "//" not in d_args[d_args.index("--metadata-file") + 1]
    assert f"oh=localhost:5000/team/oh-layer@{BUILT_DIGEST}=/opt/oh" in calls[2]["argv"]

    env_arm, log_arm = _make_stubs(tmp_path / "arm")
    env_arm["OH_SESSION_KEY"] = "key-1"
    res_arm = _run(
        ["--layer-repo", "example.com/oh", "--platform=linux/arm64", "--print-manifest"],
        env=env_arm,
    )
    assert res_arm.returncode == 0, res_arm.stderr
    d_arm = _read_calls(log_arm)[1]["argv"]
    assert d_arm[d_arm.index("--platform") + 1] == "linux/arm64"
    assert os.access(SCRIPT, os.X_OK)


def test_oh33_layer_image_skips_build_without_docker_or_python(tmp_path: Path) -> None:
    """OH-33: --layer-image skips build and does not require docker or python3 on PATH."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log_file = tmp_path / "calls.jsonl"
    _make_stub(bin_dir, "ate-env", log_file, extra=f"sys.stdout.write({SAMPLE_MANIFEST!r})\n")
    _make_stub(bin_dir, "kubectl-ate", log_file)
    env = {
        "PATH": _minimal_path(tmp_path, bin_dir),
        "TMPDIR": str(tmp_path),
        "HOME": str(tmp_path),
        "OH_SESSION_KEY": "key-2",
    }

    res = _run(["--layer-image", EXISTING_LAYER], env=env)
    assert res.returncode == 0, res.stderr
    calls = _read_calls(log_file)
    assert [c["bin"] for c in calls] == ["ate-env", "kubectl-ate"]
    assert f"oh={EXISTING_LAYER}=/opt/oh" in calls[0]["argv"]
    assert calls[1]["stdin"] == SAMPLE_MANIFEST


def test_oh33_print_manifest_skips_kubectl_and_keeps_stdout_clean(tmp_path: Path) -> None:
    """OH-33: --print-manifest outputs only YAML on stdout and does not require kubectl-ate."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log_file = tmp_path / "calls.jsonl"
    _make_stub(bin_dir, "ate-env", log_file, extra=f"sys.stdout.write({SAMPLE_MANIFEST!r})\n")
    env = {
        "PATH": _minimal_path(tmp_path, bin_dir),
        "TMPDIR": str(tmp_path),
        "HOME": str(tmp_path),
        "OH_SESSION_KEY": "key-3",
    }
    res = _run(["--layer-image", EXISTING_LAYER, "--print-manifest"], env=env)
    assert res.returncode == 0, res.stderr
    assert res.stdout == SAMPLE_MANIFEST
    assert res.stderr == ""
    assert [c["bin"] for c in _read_calls(log_file)] == ["ate-env"]

    env2, log_file2 = _make_stubs(tmp_path / "with-build")
    (tmp_path / "with-build" / "bin" / "kubectl-ate").unlink()
    env2["PATH"] = _minimal_path(tmp_path / "with-build", tmp_path / "with-build" / "bin")
    env2["OH_SESSION_KEY"] = "key-3"
    res2 = _run(["--layer-repo", "example.com/oh", "--print-manifest"], env=env2)
    assert res2.returncode == 0, res2.stderr
    assert res2.stdout == SAMPLE_MANIFEST
    assert "noisy-docker-stdout" in res2.stderr
    assert [c["bin"] for c in _read_calls(log_file2)] == ["ate-env", "docker", "ate-env"]


@pytest.mark.parametrize(
    "bad_port",
    [
        "0",
        "80",
        "08000",
        "65536",
        "-1",
        "abc",
        "",
        "9999999999999999999",
        "18446744073709551617",
        "18446744073709551696",
    ],
)
def test_oh33_port_override_and_validation(tmp_path: Path, bad_port: str) -> None:
    """OH-33: --port rejects invalid/overflow values and updates --sidecar and --sidecar-readyz."""
    env, log_file = _make_stubs(tmp_path)
    env["OH_SESSION_KEY"] = "key-4"

    bad = _run(["--layer-image", EXISTING_LAYER, f"--port={bad_port}"], env=env)
    assert bad.returncode == 2
    if bad_port == "18446744073709551696":
        assert "65535" in bad.stderr
    assert _read_calls(log_file) == []

    good = _run(["--layer-image", EXISTING_LAYER, "--port", "3000", "--print-manifest"], env=env)
    assert good.returncode == 0, good.stderr
    argv = _read_calls(log_file)[0]["argv"]
    assert "/opt/oh/python/bin/python3 -m openhands.agent_server --host 0.0.0.0 --port 3000" in argv
    assert "http://127.0.0.1:3000/health" in argv


def test_oh33_passthrough_flags_override_and_append(tmp_path: Path) -> None:
    """OH-33: pass-through flags stop setup.sh parsing, override/append, and guard --rootfs-image."""
    env, log_file = _make_stubs(tmp_path)
    env["OH_SESSION_KEY"] = "key-5"
    custom_rootfs = "example.com/ubuntu@sha256:" + "c" * 64
    extra_layer = "tools=example.com/tools@sha256:" + "d" * 64 + "=/opt/tools"

    res = _run(
        [
            "--layer-image",
            EXISTING_LAYER,
            "--print-manifest",
            "--template",
            "custom-oh",
            "--cpu",
            "4",
            "--memory",
            "8Gi",
            "--rootfs-image",
            custom_rootfs,
            "--env",
            "LOG_JSON=true",
            "--layer",
            extra_layer,
        ],
        env=env,
    )
    assert res.returncode == 0, res.stderr
    argv = _read_calls(log_file)[0]["argv"]
    assert argv.index("--template") < argv.index("custom-oh")
    assert argv[-12:] == [
        "--template",
        "custom-oh",
        "--cpu",
        "4",
        "--memory",
        "8Gi",
        "--rootfs-image",
        custom_rootfs,
        "--env",
        "LOG_JSON=true",
        "--layer",
        extra_layer,
    ]

    # Once an unrecognized flag starts pass-through, a later setup.sh flag name
    # is forwarded verbatim instead of being swallowed (here --print-manifest).
    env_pt, log_pt = _make_stubs(tmp_path / "pt")
    env_pt["OH_SESSION_KEY"] = "key-5"
    res_pt = _run(
        ["--layer-image", EXISTING_LAYER, "--env", "--print-manifest"],
        env=env_pt,
    )
    assert res_pt.returncode == 0, res_pt.stderr
    calls_pt = _read_calls(log_pt)
    assert [c["bin"] for c in calls_pt] == ["ate-env", "kubectl-ate"]
    assert calls_pt[0]["argv"][-2:] == ["--env", "--print-manifest"]

    # Explicit -- separator forwards everything after it.
    env_dd, log_dd = _make_stubs(tmp_path / "dd")
    env_dd["OH_SESSION_KEY"] = "key-5"
    res_dd = _run(
        ["--layer-image", EXISTING_LAYER, "--print-manifest", "--", "--env", "FOO=--help"],
        env=env_dd,
    )
    assert res_dd.returncode == 0, res_dd.stderr
    assert _read_calls(log_dd)[0]["argv"][-2:] == ["--env", "FOO=--help"]

    for idx, empty_args in enumerate(
        (
            ["--rootfs-image", ""],
            ["--rootfs-image="],
            ["--rootfs-image", "   "],
            ["--rootfs-image"],
        )
    ):
        bad_env, bad_log = _make_stubs(tmp_path / f"empty-{idx}")
        bad_env["OH_SESSION_KEY"] = "key-5"
        bad = _run(["--layer-image", EXISTING_LAYER, *empty_args], env=bad_env)
        assert bad.returncode == 2
        assert "--rootfs-image" in bad.stderr
        assert _read_calls(bad_log) == []


def test_oh34_session_key_sources_and_precedence(tmp_path: Path) -> None:
    """OH-34: --session-key-file wins over OH_SESSION_KEY, trims, and supports literal '-' files."""
    env, log_file = _make_stubs(tmp_path)
    key_file = tmp_path / "key.txt"
    key_file.write_text("  -file-secret-value  \r\n", encoding="utf-8")
    env["OH_SESSION_KEY"] = "env-secret-value"

    res = _run(
        ["--layer-image", EXISTING_LAYER, "--session-key-file", str(key_file), "--print-manifest"],
        env=env,
    )
    assert res.returncode == 0, res.stderr
    argv = _read_calls(log_file)[0]["argv"]
    assert "OH_SESSION_API_KEYS_0=-file-secret-value" in argv
    assert "env-secret-value" not in " ".join(argv)
    assert "-file-secret-value" not in res.stderr

    # Literal file named '-' reads the file, not stdin.
    dash_file = tmp_path / "-"
    dash_file.write_text("from-dash-file\n", encoding="utf-8")
    env_dash, log_dash = _make_stubs(tmp_path / "dash")
    res_dash = _run(
        ["--layer-image", EXISTING_LAYER, "--session-key-file", "-", "--print-manifest"],
        env=env_dash,
        cwd=tmp_path,
        stdin_data="from-stdin\n",
    )
    assert res_dash.returncode == 0, res_dash.stderr
    assert "OH_SESSION_API_KEYS_0=from-dash-file" in _read_calls(log_dash)[0]["argv"]

    # Explicit empty path or empty/whitespace-only file must not fall back to OH_SESSION_KEY.
    empty_file = tmp_path / "empty-key"
    empty_file.write_text("   \n", encoding="utf-8")
    for flag_args in (["--session-key-file="], ["--session-key-file", str(empty_file)]):
        bad = _run(["--layer-image", EXISTING_LAYER, *flag_args], env=env)
        assert bad.returncode == 2
    assert len(_read_calls(log_file)) == 1


def test_oh34_session_key_not_exported_to_children(tmp_path: Path) -> None:
    """OH-34: OH_SESSION_KEY, session_key, and raw_key are stripped from all child environments."""
    env, log_file = _make_stubs(tmp_path / "from-env")
    env["OH_SESSION_KEY"] = "env-secret"
    env["session_key"] = "stale-exported-session-key"
    env["raw_key"] = "stale-exported-raw-key"
    res = _run(["--layer-repo", "example.com/oh"], env=env)
    assert res.returncode == 0, res.stderr
    calls = _read_calls(log_file)
    assert [c["bin"] for c in calls] == ["ate-env", "docker", "ate-env", "kubectl-ate"]
    for call in calls:
        assert call["secret_env"] == {}, f"{call['bin']} inherited {call['secret_env']!r}"

    key_file = tmp_path / "key"
    key_file.write_text("file-secret\n", encoding="utf-8")
    env2, log_file2 = _make_stubs(tmp_path / "from-file")
    env2["OH_SESSION_KEY"] = "overridden-env-secret"
    env2["session_key"] = "pre-exported"
    res2 = _run(
        ["--layer-repo", "example.com/oh", "--session-key-file", str(key_file)],
        env=env2,
    )
    assert res2.returncode == 0, res2.stderr
    for call in _read_calls(log_file2):
        assert call["secret_env"] == {}, f"{call['bin']} inherited {call['secret_env']!r}"


def test_oh34_session_key_validation_and_redaction(tmp_path: Path) -> None:
    """OH-34: rejects missing, empty, multiline, NUL-byte, unreadable keys and --session-key."""
    env, log_file = _make_stubs(tmp_path)

    for bad_env_key, tokens in (
        (None, ()),
        ("", ()),
        ("   \t  ", ()),
        ("line1\nline2", ("line1", "line2")),
        ("line1\rline2", ("line1", "line2")),
    ):
        run_env = dict(env)
        if bad_env_key is not None:
            run_env["OH_SESSION_KEY"] = bad_env_key
        res = _run(["--layer-image", EXISTING_LAYER], env=run_env)
        assert res.returncode == 2
        for tok in tokens:
            assert tok not in res.stderr
            assert tok not in res.stdout

    multiline_file = tmp_path / "multi"
    multiline_file.write_text("secret-a\nsecret-b\n", encoding="utf-8")
    res_multi = _run(["--layer-image", EXISTING_LAYER, "--session-key-file", str(multiline_file)], env=env)
    assert res_multi.returncode == 2
    for tok in ("secret-a", "secret-b"):
        assert tok not in res_multi.stderr
        assert tok not in res_multi.stdout

    nul_file = tmp_path / "nul"
    nul_file.write_bytes(b"abc\x00def\n")
    res_nul = _run(["--layer-image", EXISTING_LAYER, "--session-key-file", str(nul_file)], env=env)
    assert res_nul.returncode == 2
    assert "NUL" in res_nul.stderr
    assert "abc" not in res_nul.stderr and "abc" not in res_nul.stdout

    res_missing = _run(["--layer-image", EXISTING_LAYER, "--session-key-file", str(tmp_path / "nope")], env=env)
    assert res_missing.returncode == 1

    res_dir = _run(["--layer-image", EXISTING_LAYER, "--session-key-file", str(tmp_path)], env=env)
    assert res_dir.returncode == 1

    if os.geteuid() != 0:
        unreadable = tmp_path / "unreadable"
        unreadable.write_text("cant-read\n", encoding="utf-8")
        unreadable.chmod(0)
        try:
            res_unreadable = _run(
                ["--layer-image", EXISTING_LAYER, "--session-key-file", str(unreadable)],
                env=env,
            )
            assert res_unreadable.returncode == 1
        finally:
            unreadable.chmod(0o600)

    sentinel = "NEVER_ECHO_THIS_SECRET"
    for flag_args in (["--session-key", sentinel], [f"--session-key={sentinel}"]):
        res_flag = _run(["--layer-image", EXISTING_LAYER, *flag_args], env=env)
        assert res_flag.returncode == 2
        assert sentinel not in res_flag.stderr
        assert sentinel not in res_flag.stdout

    assert _read_calls(log_file) == []


def test_oh34_help_never_prints_session_key(tmp_path: Path) -> None:
    """OH-34: --help exits 0 and does not leak OH_SESSION_KEY."""
    env, _ = _make_stubs(tmp_path)
    sentinel = "HELP_SENTINEL_SECRET_VALUE"
    env["OH_SESSION_KEY"] = sentinel
    res = _run(["--help"], env=env)
    assert res.returncode == 0
    assert sentinel not in res.stdout
    assert sentinel not in res.stderr
    assert "OH_SESSION_KEY" in res.stdout


@pytest.mark.parametrize(
    "bad_args",
    [
        [],
        ["--layer-repo", "example.com/oh", "--layer-image", EXISTING_LAYER],
        ["--layer-repo"],
        ["--layer-repo="],
        ["--layer-repo", "-flag"],
        ["--layer-repo", "example.com/oh", "--layer-repo", "example.com/oh2"],
        ["--layer-image", EXISTING_LAYER, "--layer-image", EXISTING_LAYER],
        ["--layer-repo", "example.com/oh", "--platform", "linux/amd64", "--platform", "linux/arm64"],
        ["--layer-image", EXISTING_LAYER, "--port", "8000", "--port", "8001"],
        ["--layer-image", EXISTING_LAYER, "--session-key-file", "a", "--session-key-file", "b"],
        ["--layer-repo", "example.com/oh:1.55.0"],
        ["--layer-repo", "localhost:5000/oh:1.55.0"],
        ["--layer-repo", f"example.com/oh@{BUILT_DIGEST}"],
        ["--layer-repo", "example.com/oh/"],
        ["--layer-repo", "/example.com/oh"],
        ["--layer-repo", "example.com//oh"],
        ["--layer-repo", "example.com/oh=bad"],
        ["--layer-image", "example.com/oh:1.55.0"],
        ["--layer-image", "example.com/oh@sha256:not-hex"],
        ["--layer-image", f"@{BUILT_DIGEST}"],
        ["--layer-image", f"example.com/oh=bad@{BUILT_DIGEST}"],
        ["--layer-image", f"example.com/oh/@{BUILT_DIGEST}"],
        ["--layer-image", f"/example.com/oh@{BUILT_DIGEST}"],
        ["--layer-image", f"example.com//oh@{BUILT_DIGEST}"],
        ["--layer-image", EXISTING_LAYER, "--platform", "linux/amd64"],
        ["--layer-repo", "example.com/oh", "--platform="],
        ["--layer-repo", "example.com/oh", "--platform", "linux/386"],
        ["--layer-repo", "example.com/oh", "--platform", "linux/amd64,"],
        ["--layer-repo", "example.com/oh", "--platform", ",linux/amd64"],
        ["--layer-repo", "example.com/oh", "--platform", "linux/amd64,linux/amd64"],
        ["--layer-repo", "example.com/oh", "--", "--help"],
        ["--layer-repo", "example.com/oh", "--", "-h"],
        ["--layer-repo", "example.com/oh", "--", "-h=true"],
        ["--layer-repo", "example.com/oh", "--", "-h=false"],
        ["--layer-repo", "example.com/oh", "--", "-hh"],
        ["--layer-repo", "example.com/oh", "-h=true"],
        ["--layer-repo", "example.com/oh", "-hh"],
        ["--layer-repo", "example.com/oh", "--", "--help=true"],
        ["--layer-image", EXISTING_LAYER, "--template", "--help"],
    ],
)
def test_oh35_rejects_invalid_arguments_before_build(tmp_path: Path, bad_args: list[str]) -> None:
    """OH-35: invalid flags, duplicates, and pass-through --help exit 2 without calling binaries."""
    env, log_file = _make_stubs(tmp_path)
    env["OH_SESSION_KEY"] = "key-6"
    res = _run(bad_args, env=env)
    assert res.returncode == 2, f"args={bad_args!r} rc={res.returncode} stderr={res.stderr!r}"
    assert _read_calls(log_file) == []


def test_oh35_preflight_template_failure_blocks_docker_build(tmp_path: Path) -> None:
    """OH-35: failing or empty pre-build ate-env check aborts before calling docker."""
    for name, ate_extra in (
        ("fail", 'sys.stderr.write("ate-env: --guest-image is required\\n")\nsys.exit(1)\n'),
        ("empty", 'sys.stdout.write("   \\n")\n'),
    ):
        env, log_file = _make_stubs(tmp_path / name, ate_env_extra=ate_extra)
        env["OH_SESSION_KEY"] = "key-7"
        res = _run(["--layer-repo", "example.com/oh"], env=env)
        assert res.returncode == 1
        assert [c["bin"] for c in _read_calls(log_file)] == ["ate-env"]


def test_oh35_docker_failure_and_bad_requirements_abort_cleanly(tmp_path: Path) -> None:
    """OH-35: failed docker build skips render/kubectl and removes metadata; missing pin aborts."""
    env, log_file = _make_stubs(
        tmp_path / "docker-fail",
        docker_extra='sys.stderr.write("build failed\\n")\nsys.exit(1)\n',
    )
    env["OH_SESSION_KEY"] = "key-7b"
    res = _run(["--layer-repo", "example.com/oh"], env=env)
    assert res.returncode == 1
    calls = _read_calls(log_file)
    assert [c["bin"] for c in calls] == ["ate-env", "docker"]
    d_args = calls[1]["argv"]
    assert not Path(d_args[d_args.index("--metadata-file") + 1]).exists()

    # Copy setup.sh beside a layer/requirements.in that omits openhands-agent-server==.
    fake_root = tmp_path / "bad-layer"
    (fake_root / "hack").mkdir(parents=True)
    (fake_root / "layer").mkdir(parents=True)
    copied = fake_root / "hack" / "setup.sh"
    shutil.copy2(SCRIPT, copied)
    (fake_root / "layer" / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")
    (fake_root / "layer" / "requirements.in").write_text("openhands-sdk==1.55.0\n", encoding="utf-8")
    env2, log_file2 = _make_stubs(tmp_path / "bad-pin")
    env2["OH_SESSION_KEY"] = "key-7b"
    res2 = _run(["--layer-repo", "example.com/oh"], env=env2, script=copied)
    assert res2.returncode == 1
    assert "openhands-agent-server" in res2.stderr
    assert _read_calls(log_file2) == []


@pytest.mark.parametrize(
    "meta_payload",
    [
        None,
        "not-json",
        "{}",
        "[]",
        "null",
        json.dumps({"containerimage.digest": "sha256:short"}),
        json.dumps({"containerimage.digest": "sha256:" + "A" * 64}),
        json.dumps({"containerimage.digest": 123}),
        "UNREADABLE",
    ],
)
def test_oh35_missing_or_invalid_digest_blocks_kubectl(tmp_path: Path, meta_payload: str | None) -> None:
    """OH-35: missing, unreadable, or malformed metadata exits 1 without calling kubectl-ate."""
    if meta_payload == "UNREADABLE" and os.geteuid() == 0:
        pytest.skip("root ignores chmod 0")
    if meta_payload is None:
        docker_extra = ""
    elif meta_payload == "UNREADABLE":
        docker_extra = """
args = sys.argv[1:]
p = Path(args[args.index("--metadata-file") + 1])
p.write_text("{}", encoding="utf-8")
p.chmod(0)
"""
    else:
        docker_extra = f"""
args = sys.argv[1:]
Path(args[args.index("--metadata-file") + 1]).write_text({meta_payload!r}, encoding="utf-8")
"""
    env, log_file = _make_stubs(tmp_path, docker_extra=docker_extra)
    env["OH_SESSION_KEY"] = "key-8"
    res = _run(["--layer-repo", "example.com/oh"], env=env)
    assert res.returncode == 1
    assert "containerimage.digest" in res.stderr
    assert [c["bin"] for c in _read_calls(log_file)] == ["ate-env", "docker"]


def test_oh35_missing_required_binaries(tmp_path: Path) -> None:
    """OH-35: missing required tools fail loudly before running downstream steps."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    base_env = {
        "PATH": _minimal_path(tmp_path, bin_dir),
        "TMPDIR": str(tmp_path),
        "HOME": str(tmp_path),
        "OH_SESSION_KEY": "key-9",
    }
    res_no_ate = _run(["--layer-image", EXISTING_LAYER], env=base_env)
    assert res_no_ate.returncode == 1
    assert "ate-env not found on PATH" in res_no_ate.stderr

    res_explicit = _run(
        ["--layer-image", EXISTING_LAYER],
        env={**base_env, "ATE_ENV": str(tmp_path / "missing-ate-env")},
    )
    assert res_explicit.returncode == 1
    assert "not found or not executable" in res_explicit.stderr

    log_file = tmp_path / "calls.jsonl"
    _make_stub(bin_dir, "ate-env", log_file, extra=f"sys.stdout.write({SAMPLE_MANIFEST!r})\n")
    res_no_kubectl = _run(["--layer-image", EXISTING_LAYER], env=base_env)
    assert res_no_kubectl.returncode == 1
    assert "kubectl-ate not found on PATH" in res_no_kubectl.stderr

    res_no_kubectl_repo = _run(["--layer-repo", "example.com/oh"], env=base_env)
    assert res_no_kubectl_repo.returncode == 1
    assert "kubectl-ate not found on PATH" in res_no_kubectl_repo.stderr

    res_no_docker = _run(["--layer-repo", "example.com/oh", "--print-manifest"], env=base_env)
    assert res_no_docker.returncode == 1
    assert "docker not found on PATH" in res_no_docker.stderr

    _make_stub(bin_dir, "docker", log_file)
    res_no_python = _run(["--layer-repo", "example.com/oh", "--print-manifest"], env=base_env)
    assert res_no_python.returncode == 1
    assert "python3 not found on PATH" in res_no_python.stderr
    assert _read_calls(log_file) == []


def test_oh35_render_failure_blocks_kubectl(tmp_path: Path) -> None:
    """OH-35: failing, empty, or whitespace-only render exits 1 without calling kubectl-ate."""
    for name, ate_extra in (
        ("fail", 'sys.stderr.write("boom\\n")\nsys.exit(1)\n'),
        ("empty", ""),
        ("whitespace", 'sys.stdout.write("   \\n")\n'),
    ):
        env, log_file = _make_stubs(tmp_path / name, ate_env_extra=ate_extra)
        env["OH_SESSION_KEY"] = "key-10"
        res = _run(["--layer-image", EXISTING_LAYER], env=env)
        assert res.returncode == 1
        assert [c["bin"] for c in _read_calls(log_file)] == ["ate-env"]
