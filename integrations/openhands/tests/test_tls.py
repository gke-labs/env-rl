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

"""AteEnvWorkspace against a fake ate-env-api and port proxy that serve TLS."""

from __future__ import annotations

import shutil
import subprocess
import time

import pytest

from .conftest import IMAGE, SESSION_KEY
from .fakes import FakeAteEnv, serve
from .test_workspace import make

SERVER_NAME = "ate-env-api.ate-env.svc"


def _openssl(*args: str) -> None:
    subprocess.run(["openssl", *args], check=True, capture_output=True)


@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    """A test CA and two server certificates from it, one for SERVER_NAME and
    one for another name: {"ca": path, "server": (cert, key), "other": (cert, key)}."""
    if shutil.which("openssl") is None:
        pytest.skip("openssl is not installed")
    d = tmp_path_factory.mktemp("pki")
    _openssl(
        "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=test-ca", "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign",
        "-keyout", str(d / "ca.key"), "-out", str(d / "ca.pem"),
    )  # fmt: skip
    out = {"ca": str(d / "ca.pem")}
    for name, dns in (("server", SERVER_NAME), ("other", "other.ate-env.svc")):
        (d / f"{name}.ext").write_text(f"subjectAltName=DNS:{dns}\nextendedKeyUsage=serverAuth\n")
        _openssl(
            "req", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={name}",
            "-keyout", str(d / f"{name}.key"), "-out", str(d / f"{name}.csr"),
        )  # fmt: skip
        _openssl(
            "x509", "-req", "-in", str(d / f"{name}.csr"), "-CA", str(d / "ca.pem"),
            "-CAkey", str(d / "ca.key"), "-CAcreateserial", "-days", "1",
            "-extfile", str(d / f"{name}.ext"), "-out", str(d / f"{name}.pem"),
        )  # fmt: skip
        out[name] = (str(d / f"{name}.pem"), str(d / f"{name}.key"))
    return out


@pytest.fixture
def tls_env(pki, monkeypatch):
    """The SUBSTRATE_ENV_TLS_* variables that trust the test CA and expect SERVER_NAME."""
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", pki["ca"])
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", SERVER_NAME)


def test_oh22_https_port_proxy(agent_server, pki, tls_env, tmp_path):
    """OH-22: with https:// URLs, the health wait, alive and the SDK's REST client use TLS
    with the SUBSTRATE_ENV_TLS_* roots and server name."""
    state = FakeAteEnv(upstreams={8000: agent_server}, api_token="tok")
    with serve(state, tls=pki["server"]) as (api_url, state):
        assert api_url.startswith("https://") and state.proxy_url.startswith("https://")
        with make(api_url, state, tmp_path, api_token="tok") as ws:
            assert ws.host.startswith("https://")
            result = ws.execute_command("echo hello", timeout=30)
            assert (result.exit_code, result.stdout.strip()) == (0, "hello")
            assert ws.alive
            # A copy opens its own client, with the same TLS.
            assert ws.model_copy().execute_command("echo copy", timeout=30).stdout.strip() == "copy"
        assert state.deletes == [ws.env_id]
        # The proxy got the token over TLS; the agent-server never saw it.
        assert all("X-Env-Authorization" not in r["headers"] for r in state.proxied)
        assert any(r["headers"].get("X-Env-Authorization") == "Bearer tok" for r in state.received)


def test_oh22_certificate_that_does_not_verify_stops_the_wait(agent_server, pki, tls_env, tmp_path):
    """OH-22: a port-proxy certificate that does not verify stops the health wait at once,
    and the workspace deletes the environment it created."""
    state = FakeAteEnv(upstreams={8000: agent_server})
    with serve(state, tls=pki["server"], proxy_tls=pki["other"]) as (api_url, state):
        start = time.monotonic()
        with pytest.raises(ConnectionError, match="SUBSTRATE_ENV_TLS_SERVER_NAME"):
            make(api_url, state, tmp_path, health_check_timeout=60)
        assert time.monotonic() - start < 20
        assert len(state.creates) == 1 and state.deletes == [state.creates[0]["id"]]
        assert state.proxied == []


@pytest.mark.parametrize(
    "var", ["SUBSTRATE_ENV_TLS_CA_FILE", "SUBSTRATE_ENV_TLS_SERVER_NAME", "SUBSTRATE_ENV_TLS_CLIENT_CERT"]
)
def test_oh22_tls_variable_with_a_plaintext_proxy_url(var, stack, tmp_path, monkeypatch):
    """OH-22: a SUBSTRATE_ENV_TLS_* variable with a plaintext proxy URL fails before the create."""
    api_url, state = stack
    monkeypatch.setenv(var, "set")
    with pytest.raises(ValueError, match=rf"an https:// endpoint is required with {var}"):
        make(api_url, state, tmp_path)
    # Also when only api_url is https://: the proxy URL decides the proxy's TLS.
    with pytest.raises(ValueError, match="an https:// endpoint is required"):
        make(f"https://{api_url}", state, tmp_path)
    assert state.creates == []


def test_oh22_bad_tls_file_fails_before_the_create(stack, tmp_path, monkeypatch):
    """OH-22: a TLS file that does not load fails at construction, before the create."""
    api_url, state = stack
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", str(tmp_path / "missing.pem"))
    with pytest.raises(ValueError, match="missing.pem"):
        make(f"https://{api_url}", state, tmp_path, proxy_url=f"https://{api_url}")
    assert state.creates == []


def test_oh22_plaintext_stays_plaintext(stack, tmp_path):
    """OH-22: without https:// and without the variables, nothing changes."""
    api_url, state = stack
    with make(api_url, state, tmp_path, image=IMAGE, api_key=SESSION_KEY) as ws:
        assert ws.host.startswith("http://") and ws._tls is None
        assert ws.execute_command("echo hi", timeout=30).stdout.strip() == "hi"
