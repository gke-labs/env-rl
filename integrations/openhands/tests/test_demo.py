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

"""Hermetic tests for the API address and TLS settings of examples/openhands/demo.sh."""

from __future__ import annotations

import json
import os
import shlex
from pathlib import Path

import pytest

from .test_setup import (
    GUEST_IMAGE,
    INTEGRATION_DIR,
    SAMPLE_MANIFEST,
    _make_stub,
    _read_calls,
    _run,
)

DEMO = INTEGRATION_DIR.parent.parent / "examples" / "openhands" / "demo.sh"
SERVER_NAME = "ate-env-api.ate-env.svc"
TEMPLATES = ["oh-agent-server", "oh-agent-server-0123456789ab"]


def demo_env(tmp_path: Path, *, curl: bool = True, server_info_exit: int = 0, **settings: str):
    """The environment for demo.sh with RECREATE=1 on two existing templates,
    and the file its stubs log their calls to."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "calls.jsonl"
    _make_stub(bin_dir, "ate-env", log, extra=f"""
if "server-info" in sys.argv:
    sys.exit({server_info_exit})
if "shell" in sys.argv:
    print("absent")
if "manifest" in sys.argv:
    sys.stdout.write({SAMPLE_MANIFEST!r})
""")
    listing = json.dumps({"actorTemplates": [{"metadata": {"name": name}} for name in TEMPLATES]})
    _make_stub(bin_dir, "kubectl-ate", log, extra=f"""
if sys.argv[1] == "get":
    print({listing!r})
""")
    if curl:
        _make_stub(bin_dir, "curl", log, extra="""
args = sys.argv[1:]
if "%{http_code}" in args:
    print(200 if args[-1].endswith("/health") else 401, end="")
elif "-d" in args:
    print(json.dumps({"stdout": "ok", "exit_code": 0}))
""")
    # Only PATH comes from the caller: a proxy or TLS variable must not leak in.
    env = {
        "PATH": f"{bin_dir}:{os.environ.get('PATH', '')}",
        "HOME": str(tmp_path),
        "TMPDIR": str(tmp_path),
        "GUEST_IMAGE": GUEST_IMAGE,
        "LAYER_IMAGE": "example.com/layer@sha256:" + "2" * 64,
        "IMAGES": "example.com/task@sha256:" + "3" * 64,
        "SESSION_KEY": "key",
        "RECREATE": "1",
        **settings,
    }
    return env, log


def _demo(env):
    return _run([], env, script=DEMO)


def _calls(log: Path, name: str) -> list[list[str]]:
    return [c["argv"] for c in _read_calls(log) if c["bin"] == name]


def _flag(argv: list[str], flag: str) -> str:
    return argv[argv.index(flag) + 1]


@pytest.mark.parametrize("settings, message", [
    ({"API": "127.0.0.1:1", "SUBSTRATE_ENV_TLS_CA_FILE": "ca.pem"}, "use an https:// address"),
    ({"API": "HTTP://127.0.0.1:1", "SUBSTRATE_ENV_TLS_SERVER_NAME": SERVER_NAME}, "use an https:// address"),
    ({"API": "127.0.0.1:1", "SUBSTRATE_ENV_TLS_CLIENT_CERT": "c.pem"}, "use an https:// address"),
    ({"API": "grpc://127.0.0.1:7777"}, "unsupported scheme 'grpc'"),
    ({"API": "https://127.0.0.1:abc"}, "API: Port could not be cast"),
    ({"API": "https://:7777"}, "missing host"),
    ({"API": "https://127.0.0.1:7777/path"}, "want only a scheme, a host and a port"),
    *(({"API": "https://127.0.0.1:1", "SUBSTRATE_ENV_TLS_CLIENT_CERT": "c.pem", token: "t"}, "not both")
      for token in ("API_TOKEN", "SUBSTRATE_ENV_AUTH_TOKEN", "SUBSTRATE_ENV_AUTH_TOKEN_FILE")),
])
def test_demo_rejects_a_bad_setting_before_any_call(tmp_path, settings, message):
    env, log = demo_env(tmp_path, **settings)
    res = _demo(env)
    assert res.returncode == 2, res.stderr
    assert message in res.stderr
    assert "Traceback" not in res.stderr
    assert _read_calls(log) == []


def test_demo_changes_no_template_when_the_api_does_not_answer(tmp_path):
    """A setting only ate-env can judge (a TLS file, the token) costs no template."""
    env, log = demo_env(tmp_path, server_info_exit=1, API="https://127.0.0.1:7777")
    res = _demo(env)
    assert res.returncode == 1
    assert "no template was changed" in res.stderr
    assert _calls(log, "kubectl-ate") == []
    assert _calls(log, "ate-env") == [["--api", "https://127.0.0.1:7777", "server-info"]]


@pytest.mark.parametrize("api, want", [
    ("127.0.0.1:7777", "http://127.0.0.1:7777"),
    ("http://127.0.0.1:7777/", "http://127.0.0.1:7777"),
    ("HTTPS://127.0.0.1:7777", "https://127.0.0.1:7777"),
    ("https://127.0.0.1:7777//", "https://127.0.0.1:7777"),
    ("https://api.example", "https://api.example:443"),
    ("https://[::1]:7777", "https://[::1]:7777"),
])
def test_demo_gives_ate_env_and_curl_one_address(tmp_path, api, want):
    env, log = demo_env(tmp_path, API=api)
    res = _demo(env)
    assert res.returncode == 0, res.stderr
    ate_env = [argv for argv in _calls(log, "ate-env") if "manifest" not in argv]
    assert len(ate_env) == 4  # server-info, create, shell, delete
    assert {_flag(argv, "--api") for argv in ate_env} == {want}
    curl = _calls(log, "curl")
    assert f"{want}/health" in curl[0]
    assert all(any(arg.startswith(f"{want}/") for arg in argv) for argv in curl)
    assert not any("--cacert" in argv or "--connect-to" in argv for argv in curl)
    deleted = [argv[-1] for argv in _calls(log, "kubectl-ate") if argv[0] == "delete"]
    assert deleted == TEMPLATES


def test_demo_passes_the_tls_settings_to_curl(tmp_path):
    """Trimmed as ate-env trims them, a colon escaped for --cert, and no --key."""
    env, log = demo_env(
        tmp_path,
        API="https://127.0.0.1:7777",
        KEEP="1",
        SUBSTRATE_ENV_TLS_CA_FILE=" /dir with spaces/ca.pem ",
        SUBSTRATE_ENV_TLS_CLIENT_CERT="/dir:1/bundle.pem",
        SUBSTRATE_ENV_TLS_SERVER_NAME=f" {SERVER_NAME}\n",
    )
    res = _demo(env)
    assert res.returncode == 0, res.stderr
    want = [
        "--cacert", "/dir with spaces/ca.pem",
        "--cert", "/dir\\:1/bundle.pem",
        "--connect-to", f"{SERVER_NAME}:7777:127.0.0.1:7777",
        "--noproxy", SERVER_NAME,
    ]  # fmt: skip
    curl = _calls(log, "curl")
    assert len(curl) == 4  # health, command, download, the call without the key
    for argv in curl:
        at = argv.index("--cacert")
        assert argv[at:at + len(want)] == want
        assert "--key" not in argv
        assert any(arg.startswith(f"https://{SERVER_NAME}:7777/") for arg in argv)
    # The printed command survives a paste into a shell.
    hint = next(line for line in res.stdout.splitlines() if line.startswith("reach one with: "))
    words = shlex.split(hint.removeprefix("reach one with: "))
    assert words[:1 + len(want)] == ["curl", *want]


@pytest.mark.parametrize("api, no_proxy, server_name, want", [
    ("https://localhost:7777", "", SERVER_NAME, SERVER_NAME),
    ("https://10.0.0.5:7777", "10.0.0.5", SERVER_NAME, SERVER_NAME),
    ("https://10.0.0.5:7777", "", SERVER_NAME, None),
    ("https://[::1]:7777", "", "::1", "::1"),
])
def test_demo_keeps_the_proxy_rule_of_the_address(tmp_path, api, no_proxy, server_name, want):
    env, log = demo_env(tmp_path, API=api, NO_PROXY=no_proxy, SUBSTRATE_ENV_TLS_SERVER_NAME=server_name)
    res = _demo(env)
    assert res.returncode == 0, res.stderr
    argv = _calls(log, "curl")[0]
    assert (_flag(argv, "--noproxy") if "--noproxy" in argv else None) == want
    if server_name == "::1":
        assert _flag(argv, "--connect-to") == "[::1]:7777:[::1]:7777"
        assert "https://[::1]:7777/health" in argv
