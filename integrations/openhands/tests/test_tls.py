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

import contextlib
import http.server
import importlib
import json
import logging
import shutil
import ssl
import subprocess
import threading
import time
import uuid
from types import SimpleNamespace

import httpx
import pytest
from ate_env_rl import InfrastructureError, RpcError

from .conftest import IMAGE, SESSION_KEY
from .fakes import FakeAteEnv, serve
from .test_demo import DEMO, demo_env
from .test_workspace import make


def _capability_in(host: str) -> str:
    """The port capability in the user info of host."""
    return host.split("ate-env-capability:", 1)[1].split("@", 1)[0]


SERVER_NAME = "ate-env-api.ate-env.svc"


def _openssl(*args: str) -> None:
    subprocess.run(["openssl", *args], check=True, capture_output=True)


@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    """A test CA and certificates from it: {"ca": path, name: (cert, key)} for
    "server" (SERVER_NAME), "other" (another name), "ip" (IP 127.0.0.1) and
    "client" (a client certificate in "client-bundle", the key then the chain)."""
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
    for name, ext in (
        ("server", f"subjectAltName=DNS:{SERVER_NAME}\nextendedKeyUsage=serverAuth\n"),
        ("other", "subjectAltName=DNS:other.ate-env.svc\nextendedKeyUsage=serverAuth\n"),
        ("ip", "subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n"),
        ("client", "subjectAltName=URI:spiffe://cluster.local/ns/rl/sa/oh\nextendedKeyUsage=clientAuth\n"),
    ):
        (d / f"{name}.ext").write_text(ext)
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
    (d / "client-bundle.pem").write_bytes((d / "client.key").read_bytes() + (d / "client.pem").read_bytes())
    out["client-bundle"] = str(d / "client-bundle.pem")

    # An expired client certificate signed by the same test CA.
    _openssl(
        "req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=expired-client",
        "-keyout", str(d / "expired-client.key"), "-out", str(d / "expired-client.csr"),
    )  # fmt: skip
    (d / "index.txt").write_text("")
    (d / "serial").write_text("01\n")
    (d / "ca.cnf").write_text(
        f"[ca]\ndefault_ca = c\n[c]\ndatabase = {d}/index.txt\nserial = {d}/serial\n"
        f"new_certs_dir = {d}\ncertificate = {d}/ca.pem\nprivate_key = {d}/ca.key\n"
        "default_md = sha256\npolicy = p\n[p]\ncommonName = supplied\n"
    )
    _openssl(
        "ca", "-batch", "-config", str(d / "ca.cnf"),
        "-startdate", "20200101000000Z", "-enddate", "20200102000000Z",
        "-extfile", str(d / "client.ext"),
        "-in", str(d / "expired-client.csr"), "-out", str(d / "expired-client.pem"),
    )  # fmt: skip
    (d / "expired-client-bundle.pem").write_bytes(
        (d / "expired-client.key").read_bytes() + (d / "expired-client.pem").read_bytes()
    )
    out["expired-client-bundle"] = str(d / "expired-client-bundle.pem")
    return out


@pytest.fixture
def tls_env(pki, monkeypatch):
    """The SUBSTRATE_ENV_TLS_* variables that trust the test CA and expect SERVER_NAME."""
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", pki["ca"])
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", SERVER_NAME)


def test_oh22_https_port_proxy(agent_server, pki, tls_env, tmp_path, monkeypatch):
    """OH-22: with https:// URLs, the health wait, alive and the SDK's REST client use TLS
    with the SUBSTRATE_ENV_TLS_* roots and server name, with a fresh context per httpx client."""
    import httpx

    import ate_env_openhands.workspace as wsmod

    seen_verifies: list[object] = []
    real_get = httpx.get

    def recording_get(url, **kw):
        seen_verifies.append(kw.get("verify"))
        return real_get(url, **kw)

    monkeypatch.setattr(wsmod.httpx, "get", recording_get)
    state = FakeAteEnv(upstreams={8000: agent_server}, api_token="tok", unhealthy_polls=2)
    with serve(state, tls=pki["server"]) as (api_url, state):
        assert api_url.startswith("https://") and state.proxy_url.startswith("https://")
        with make(api_url, state, tmp_path, api_token="tok") as ws:
            assert ws.host.startswith("https://")
            result = ws.execute_command("echo hello", timeout=30)
            assert (result.exit_code, result.stdout.strip()) == (0, "hello")
            assert ws.alive
            # A copy opens its own client, with the same TLS; a deep copy works too.
            assert ws.model_copy().execute_command("echo copy", timeout=30).stdout.strip() == "copy"
            assert ws.model_copy(deep=True).execute_command("echo deep", timeout=30).stdout.strip() == "deep"
        assert len(seen_verifies) == 4  # 2x 503 + 1x 200 during wait + 1x ws.alive
        assert len({id(v) for v in seen_verifies}) == 4
        assert state.deletes == [ws.env_id]
        # The proxy got the token over TLS; the agent-server never saw it.
        assert all("X-Env-Authorization" not in r["headers"] for r in state.proxied)
        assert any(r["headers"].get("X-Env-Authorization") == "Bearer tok" for r in state.received)


def test_oh24_certificate_that_does_not_verify_stops_the_wait(agent_server, pki, tls_env, tmp_path):
    """OH-24: a TLS handshake that a retry cannot fix stops the health wait at once, and the
    workspace deletes the environment it created."""
    state = FakeAteEnv(upstreams={8000: agent_server})
    with serve(state, tls=pki["server"], proxy_tls=pki["other"]) as (api_url, state):
        start = time.monotonic()
        with pytest.raises(ConnectionError, match="TLS to the port proxy failed"):
            make(api_url, state, tmp_path, health_check_timeout=60)
        assert time.monotonic() - start < 20
        assert len(state.creates) == 1 and state.deletes == [state.creates[0]["id"]]
        assert state.proxied == []


@pytest.mark.parametrize(
    "var", ["SUBSTRATE_ENV_TLS_CA_FILE", "SUBSTRATE_ENV_TLS_SERVER_NAME", "SUBSTRATE_ENV_TLS_CLIENT_CERT"]
)
def test_oh25_tls_variable_with_a_plaintext_proxy_url(var, stack, tmp_path, monkeypatch):
    """OH-25: a SUBSTRATE_ENV_TLS_* variable with a plaintext proxy URL fails before the create."""
    api_url, state = stack
    monkeypatch.setenv(var, "set")
    with pytest.raises(ValueError, match=rf"an https:// endpoint is required with {var}"):
        make(api_url, state, tmp_path)
    # Also when only api_url is https://: the proxy URL decides the proxy's TLS.
    with pytest.raises(ValueError, match="an https:// endpoint is required"):
        make(f"https://{api_url}", state, tmp_path)
    assert state.creates == []


def test_oh24_https_to_a_plaintext_proxy_stops_the_wait(agent_server, pki, tls_env, tmp_path):
    """OH-24: https:// to a plaintext port proxy stops the health wait at once."""
    state = FakeAteEnv(upstreams={8000: agent_server})
    with serve(state, tls=pki["server"]) as (api_url, state):
        plain = FakeAteEnv(upstreams={8000: agent_server}, envs=state.envs)
        with serve(plain) as (_, plain):
            start = time.monotonic()
            with pytest.raises(ConnectionError, match="TLS to the port proxy failed"):
                make(api_url, state, tmp_path, health_check_timeout=60,
                     proxy_url=plain.proxy_url.replace("http://", "https://"))
            assert time.monotonic() - start < 20
        assert len(state.creates) == 1 and state.deletes == [state.creates[0]["id"]]


@pytest.mark.parametrize("var", ["SUBSTRATE_ENV_TLS_CA_FILE", "SUBSTRATE_ENV_TLS_CLIENT_CERT"])
def test_oh25_bad_tls_file_fails_before_the_create(var, stack, tmp_path, monkeypatch):
    """OH-25: a TLS file that does not load fails at construction, before the create."""
    api_url, state = stack
    monkeypatch.setenv(var, str(tmp_path / "missing.pem"))
    with pytest.raises(ValueError, match="missing.pem"):
        make(f"https://{api_url}", state, tmp_path, proxy_url=f"https://{api_url}")
    assert state.creates == []


def test_oh22_client_certificate(agent_server, pki, tls_env, tmp_path):
    """OH-22: SUBSTRATE_ENV_TLS_CLIENT_CERT is presented to the port proxy."""
    state = FakeAteEnv(upstreams={8000: agent_server})
    with serve(state, tls=pki["server"], client_ca=pki["ca"]) as (api_url, state):
        with pytest.MonkeyPatch.context() as mp:
            mp.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", pki["client-bundle"])
            with make(api_url, state, tmp_path) as ws:
                assert ws.execute_command("echo mtls", timeout=30).stdout.strip() == "mtls"
                assert ws.alive
        assert state.client_subjects and all(c == {"commonName": "client"} for c in state.client_subjects)


def test_ca74_workspace_mints_with_client_cert(agent_server, pki, tls_env, tmp_path, monkeypatch):
    """CA-74: with SUBSTRATE_ENV_TLS_CLIENT_CERT and no bearer source, a server that lists
    port_capability_mint mints for the certificate at construction, renewal and resume. A
    server without the feature puts no capability in host. Only the mint is covered: this
    proxy requires a client certificate, which the SDK's event WebSocket does not send."""
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", pki["client-bundle"])
    state = FakeAteEnv(upstreams={8000: agent_server}, features=["port_capability_mint"])
    with serve(state, tls=pki["server"], client_ca=pki["ca"], grpc_client_ca=pki["ca"]) as (
            api_url, state):
        with make(api_url, state, tmp_path, ws_capability_ttl=120) as ws:
            assert "ate-env-capability:v2." in ws.host
            seen = [_capability_in(ws.host)]
            ws.renew_ws_capability()
            seen.append(_capability_in(ws.host))
            ws.pause()
            ws.resume()
            seen.append(_capability_in(ws.host))
            # Construction, renew_ws_capability() and resume() each put a new one in host.
            assert len(set(seen)) == 3 and all(c in state.minted for c in seen)
        assert len(state.mints) == 3
        assert all(m["token"] is None and m["client_cn"] == "client" and m["ttl"] == 120.0
                   for m in state.mints)

        state.features = []
        with make(api_url, state, tmp_path) as ws:
            assert "ate-env-capability" not in ws.host
            ws.renew_ws_capability()
            ws.resume()
            assert "ate-env-capability" not in ws.host
        assert len(state.mints) == 3


def test_oh25_client_certificate_with_api_token_fails_before_create(agent_server, pki, tls_env, tmp_path, monkeypatch):
    """OH-25: SUBSTRATE_ENV_TLS_CLIENT_CERT with api_token fails before the create (CA-14)."""
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", pki["client-bundle"])
    state = FakeAteEnv(upstreams={8000: agent_server})
    with serve(state, tls=pki["server"], client_ca=pki["ca"]) as (api_url, state):
        with pytest.raises(ValueError, match="CA-14"):
            make(api_url, state, tmp_path, api_token="tok")
        assert state.creates == []


def test_oh24_expired_client_certificate_stops_the_wait(agent_server, pki, tls_env, tmp_path, monkeypatch):
    """OH-24: an expired client certificate alert stops the health wait at once."""
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", pki["expired-client-bundle"])
    state = FakeAteEnv(upstreams={8000: agent_server})
    with serve(state, tls=pki["server"], client_ca=pki["ca"]) as (api_url, state):
        start = time.monotonic()
        with pytest.raises(ConnectionError, match="TLS to the port proxy failed"):
            make(api_url, state, tmp_path, health_check_timeout=60)
        assert time.monotonic() - start < 20
        assert len(state.creates) == 1 and state.deletes == [state.creates[0]["id"]]


def test_oh23_https_without_vars_uses_system_roots(agent_server, pki, tmp_path, monkeypatch):
    """OH-23: without SUBSTRATE_ENV_TLS_*, https:// verifies against Python's default system
    roots (SSL_CERT_FILE / NIX_SSL_CERT_FILE) instead of certifi."""
    for var in ("SUBSTRATE_ENV_TLS_CA_FILE", "SUBSTRATE_ENV_TLS_SERVER_NAME", "SUBSTRATE_ENV_TLS_CLIENT_CERT"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("SSL_CERT_FILE", pki["ca"])
    monkeypatch.setenv("NIX_SSL_CERT_FILE", pki["ca"])
    state = FakeAteEnv(upstreams={8000: agent_server})
    with serve(state, proxy_tls=pki["ip"]) as (api_url, state):
        with make(api_url, state, tmp_path) as ws:
            assert isinstance(ws._verify(), ssl.SSLContext)
            assert ws.alive
            assert ws.execute_command("echo sysroots", timeout=30).stdout.strip() == "sysroots"


def test_oh25_tls_variable_with_a_plaintext_api_url(agent_server, pki, tmp_path, monkeypatch, caplog):
    """OH-25: a SUBSTRATE_ENV_TLS_* variable with a plaintext api_url and an https:// proxy_url
    fails before the create with no orphan-delete warning, also when a plaintext gRPC client is
    already cached for that (api_url, api_token)."""
    from ate_env_openhands import _runtime

    state = FakeAteEnv(upstreams={8000: agent_server}, api_token="tok")
    with serve(state) as (api_url, state):
        # Populate the shared gRPC client cache for the plaintext (api_url, "tok").
        with make(api_url, state, tmp_path, api_token="tok") as ws:
            assert ws.alive
        creates_before = len(state.creates)
        monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", pki["ca"])
        monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", SERVER_NAME)
        https_proxy = state.proxy_url.replace("http://", "https://")

        # 1. With the plaintext client already cached in _runtime.
        with caplog.at_level(logging.INFO):
            caplog.clear()
            with pytest.raises(ValueError, match="an https:// endpoint is required"):
                make(api_url, state, tmp_path, api_token="tok", proxy_url=https_proxy)
        assert len(state.creates) == creates_before
        assert not [r for r in caplog.records if "Creating environment" in r.getMessage()]
        assert not [r for r in caplog.records if "Error deleting environment" in r.getMessage()]

        # 2. Without a cached client (fresh cache).
        _runtime.close_all()
        with caplog.at_level(logging.INFO):
            caplog.clear()
            with pytest.raises(ValueError, match="an https:// endpoint is required"):
                make(api_url, state, tmp_path, api_token="tok", proxy_url=https_proxy)
        assert len(state.creates) == creates_before
        assert not [r for r in caplog.records if "Creating environment" in r.getMessage()]
        assert not [r for r in caplog.records if "Error deleting environment" in r.getMessage()]


def test_may_exist_after_excludes_value_error():
    """ValueError (client-construction / TLS config refusal) fails before any server create."""
    from ate_env_openhands.workspace import _may_exist_after

    assert _may_exist_after(ValueError("bad tls")) is False


def test_oh27_grpc_client_cache_respects_tls_env(agent_server, pki, tls_env, tmp_path, monkeypatch):
    """OH-27: changing SUBSTRATE_ENV_TLS_SERVER_NAME does not reuse a cached gRPC channel opened
    with the earlier value."""
    state = FakeAteEnv(upstreams={8000: agent_server}, api_token="tok")
    with serve(state, tls=pki["server"]) as (api_url, state):
        with make(api_url, state, tmp_path, api_token="tok") as ws:
            assert ws.alive
        creates_before = len(state.creates)
        # Switch to a server name the certificate does not hold, without close_all().
        monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", "wrong.ate-env.svc")
        with pytest.raises(RpcError):
            make(api_url, state, tmp_path, api_token="tok", create_timeout=5, health_check_timeout=5)
        assert len(state.creates) == creates_before


def test_oh25_alive_raises_on_missing_tls_file(agent_server, pki, tmp_path, monkeypatch):
    """OH-25: alive raises ValueError when a SUBSTRATE_ENV_TLS_* file no longer loads."""
    ca_copy = tmp_path / "ca.pem"
    shutil.copyfile(pki["ca"], ca_copy)
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", str(ca_copy))
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", SERVER_NAME)
    state = FakeAteEnv(upstreams={8000: agent_server})
    with serve(state, tls=pki["server"]) as (api_url, state):
        with make(api_url, state, tmp_path) as ws:
            assert ws.alive
            ca_copy.unlink()
            with pytest.raises(ValueError, match="ca.pem"):
                _ = ws.alive


def test_oh26_conversation_websocket_uses_the_default_context(agent_server, pki, tmp_path, monkeypatch):
    """OH-26 limit: the SDK's event WebSocket uses Python's default context, which follows
    SSL_CERT_FILE and checks the URL's host."""
    pytest.importorskip("openhands.tools")
    from openhands.sdk import LLM, Conversation
    from openhands.tools.preset.default import get_default_agent
    from pydantic import SecretStr

    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", pki["ca"])
    monkeypatch.setenv("SSL_CERT_FILE", pki["ca"])
    # A Python built by Nix (the CI shell) reads NIX_SSL_CERT_FILE before SSL_CERT_FILE.
    monkeypatch.setenv("NIX_SSL_CERT_FILE", pki["ca"])
    llm = LLM(usage_id="agent", model="openai/unused", api_key=SecretStr("x"),
              base_url="http://127.0.0.1:9")  # never called: the conversation is not run
    state = FakeAteEnv(upstreams={8000: agent_server}, api_token="tok")
    with serve(state, tls=pki["ip"]) as (api_url, state):
        with make(api_url, state, tmp_path, api_token="tok") as ws:
            conversation = Conversation(agent=get_default_agent(llm=llm, cli_mode=True), workspace=ws)
            conversation.close()
    assert any(p["headers"].get("Upgrade", "").lower() == "websocket" for p in state.proxied)


def test_oh22_plaintext_stays_plaintext(stack, tmp_path):
    """OH-22: without https:// and without the variables, nothing changes."""
    api_url, state = stack
    with make(api_url, state, tmp_path, image=IMAGE, api_key=SESSION_KEY) as ws:
        assert ws.host.startswith("http://")
        assert ws.execute_command("echo hi", timeout=30).stdout.strip() == "hi"


def test_oh22_rest_client_matches_the_sdk_client(stack, tmp_path):
    """OH-22: the REST client the workspace builds (for its TLS) keeps the SDK's settings, so a
    change in a new openhands-sdk pin fails here."""
    from openhands.sdk.workspace import RemoteWorkspace

    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        sdk = RemoteWorkspace(host=ws.host, working_dir="/w").client
        try:
            assert ws.client.timeout == sdk.timeout
            pool, sdk_pool = ws.client._transport._pool, sdk._transport._pool
            assert pool._max_connections == sdk_pool._max_connections
        finally:
            sdk.close()


def test_oh24_fatal_tls_error_on_shared_client_is_not_misclassified(
    agent_server, pki, tls_env, tmp_path, monkeypatch
):
    """OH-16 / OH-24: fatal TLS verification and mTLS client-certificate alerts on ws.client,
    execute_command, and release_runtime propagate as non-infrastructure TLS errors."""
    import ate_env_openhands.workspace as wsmod

    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", pki["client-bundle"])
    state = FakeAteEnv(upstreams={8000: agent_server})
    with serve(state, tls=pki["server"], client_ca=pki["ca"]) as (api_url, state):
        with make(api_url, state, tmp_path) as ws:
            try:
                # 1) Server certificate verification failure (wrong server name).
                monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", "wrong.ate-env.svc")
                ws.reset_client()
                scoped = ws.model_copy(
                    update={"runtime_conversation_id": uuid.uuid4()}, deep=True
                )
                try:
                    for fn in (
                        lambda: ws.client.get("/health"),
                        lambda: ws.execute_command("echo hi", timeout=10),
                        lambda: scoped.release_runtime(),
                    ):
                        with pytest.raises(httpx.NetworkError) as caught:
                            fn()
                        assert not isinstance(caught.value, InfrastructureError)
                        assert wsmod._tls_failed(caught.value)
                finally:
                    scoped.cleanup()

                # 2) TLS 1.3 mTLS alert on expired client certificate.
                monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", SERVER_NAME)
                monkeypatch.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", pki["expired-client-bundle"])
                ws.reset_client()
                scoped_expired = ws.model_copy(
                    update={"runtime_conversation_id": uuid.uuid4()}, deep=True
                )
                try:
                    for fn in (
                        lambda: ws.client.get("/health"),
                        lambda: ws.execute_command("echo hi", timeout=10),
                        lambda: scoped_expired.release_runtime(),
                    ):
                        with pytest.raises(httpx.NetworkError) as caught:
                            fn()
                        assert not isinstance(caught.value, InfrastructureError)
                        assert wsmod._tls_failed(caught.value)
                finally:
                    scoped_expired.cleanup()
            finally:
                # Restore valid TLS env so cleanup() deletes the environment over gRPC.
                monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", SERVER_NAME)
                monkeypatch.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", pki["client-bundle"])


def test_oh28_alive_tls_error_raised_before_probe(agent_server, pki, tmp_path, monkeypatch):
    """OH-28: alive checks TLS settings first and raises ValueError before probing or calling /health."""
    # 1) Missing TLS CA file on an https:// workspace fails before any probe or /health.
    ca_copy = tmp_path / "ca.pem"
    shutil.copyfile(pki["ca"], ca_copy)
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", str(ca_copy))
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", SERVER_NAME)
    state = FakeAteEnv(upstreams={8000: agent_server})
    with serve(state, tls=pki["server"]) as (api_url, state):
        with make(api_url, state, tmp_path) as ws:
            assert ws.alive
            ca_copy.unlink()
            probes_before = state.probes
            received_before = len(state.received)
            with pytest.raises(ValueError, match="ca.pem"):
                _ = ws.alive
            assert state.probes == probes_before
            assert len(state.received) == received_before

    # 2) Setting a SUBSTRATE_ENV_TLS_* variable with a plaintext proxy_url fails before any probe.
    monkeypatch.delenv("SUBSTRATE_ENV_TLS_CA_FILE", raising=False)
    monkeypatch.delenv("SUBSTRATE_ENV_TLS_SERVER_NAME", raising=False)
    plain_state = FakeAteEnv(upstreams={8000: agent_server})
    with serve(plain_state) as (api_url, plain_state):
        with make(api_url, plain_state, tmp_path) as ws:
            assert ws.alive
            monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", pki["ca"])
            probes_before = plain_state.probes
            received_before = len(plain_state.received)
            try:
                with pytest.raises(ValueError, match="an https:// endpoint is required"):
                    _ = ws.alive
                assert plain_state.probes == probes_before
                assert len(plain_state.received) == received_before
            finally:
                monkeypatch.delenv("SUBSTRATE_ENV_TLS_CA_FILE", raising=False)


def test_oh28_alive_api_url_tls_error_is_raised(agent_server, pki, tmp_path, monkeypatch):
    """OH-28: a ValueError from invalid TLS settings for api_url during alive's probe is raised, not False."""
    for var in (
        "SUBSTRATE_ENV_TLS_CA_FILE",
        "SUBSTRATE_ENV_TLS_SERVER_NAME",
        "SUBSTRATE_ENV_TLS_CLIENT_CERT",
    ):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("SSL_CERT_FILE", pki["ca"])
    monkeypatch.setenv("NIX_SSL_CERT_FILE", pki["ca"])
    state = FakeAteEnv(upstreams={8000: agent_server})
    # Plaintext api_url (gRPC) + https:// proxy_url verified via system roots.
    with serve(state, proxy_tls=pki["ip"]) as (api_url, state):
        assert not api_url.startswith("https://")
        assert state.proxy_url.startswith("https://")
        with make(api_url, state, tmp_path) as ws:
            assert ws.alive
            # Valid CA file passes _verify() for the https:// proxy_url, then fails
            # _ate() because api_url is plaintext.
            monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", pki["ca"])
            probes_before = state.probes
            received_before = len(state.received)
            try:
                with pytest.raises(ValueError, match="an https:// endpoint is required"):
                    _ = ws.alive
                assert state.probes == probes_before
                assert len(state.received) == received_before
            finally:
                monkeypatch.delenv("SUBSTRATE_ENV_TLS_CA_FILE", raising=False)


# -- examples/openhands over TLS ---------------------------------------------


class _AgentServer(http.server.BaseHTTPRequestHandler):
    """The answers demo.sh and run_trajectory.py's ToolRunner need."""

    def _answer(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        keyed = self.path == "/health" or self.headers.get("X-Session-API-Key") == SESSION_KEY
        body = json.dumps({"ok": True, "stdout": "ran", "exit_code": 0}).encode()
        self.send_response(200 if keyed else 401)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_POST = _answer

    def log_message(self, *args):
        pass


@contextlib.contextmanager
def _https_server(cert, client_ca=None):
    """The port of an HTTPS server on 127.0.0.1 with the certificate cert."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(*cert)
    if client_ca:
        ctx.load_verify_locations(cafile=client_ca)
        ctx.verify_mode = ssl.CERT_REQUIRED
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _AgentServer)
    server.socket = ctx.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_address[1]
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.fixture
def tool_runner(monkeypatch):
    """Makes a run_trajectory.ToolRunner on a port of 127.0.0.1."""
    monkeypatch.syspath_prepend(str(DEMO.parent))
    module = importlib.import_module("run_trajectory")

    def make_runner(port):
        workspace = SimpleNamespace(
            port_url=lambda _: f"https://127.0.0.1:{port}",
            proxy_headers=dict,
            file_upload=lambda *a: None,
            execute_command=lambda *a, **kw: SimpleNamespace(exit_code=0, stdout="", stderr=""),
        )
        return module.ToolRunner(workspace, SESSION_KEY)

    return make_runner


def test_run_trajectory_tool_runner_uses_the_tls_settings(pki, tls_env, tool_runner):
    with _https_server(pki["server"]) as port:
        runner = tool_runner(port)
        runner.start()
        assert runner.request("/", {"tool": "file_editor"})["ok"] is True


def test_run_trajectory_tool_runner_stops_on_a_tls_error(pki, tls_env, tool_runner):
    with _https_server(pki["other"]) as port:
        started = time.monotonic()
        with pytest.raises(ConnectionError, match="TLS to ate-env-api"):
            tool_runner(port).start()
        assert time.monotonic() - started < 30  # not the 120 s wait


@pytest.mark.skipif(shutil.which("curl") is None, reason="curl is not installed")
def test_demo_script_over_mutual_tls(pki, tmp_path):
    """demo.sh with the real curl: the combined bundle without --key, a path
    with a colon and a space, the server name, and a proxy variable that does
    not apply to loopback."""
    odd = tmp_path / "a:b c"
    odd.mkdir()
    bundle = shutil.copy(pki["client-bundle"], odd / "bundle.pem")
    with _https_server(pki["server"], client_ca=pki["ca"]) as port:
        env, _ = demo_env(
            tmp_path,
            curl=False,
            API=f"https://127.0.0.1:{port}",
            NO_PROXY="127.0.0.1,localhost",
            https_proxy="http://127.0.0.1:1",
            SUBSTRATE_ENV_TLS_CA_FILE=pki["ca"],
            SUBSTRATE_ENV_TLS_CLIENT_CERT=str(bundle),
            SUBSTRATE_ENV_TLS_SERVER_NAME=SERVER_NAME,
            SESSION_KEY=SESSION_KEY,
        )
        # The health loop retries for 10 minutes; a TLS failure must not.
        res = subprocess.run(["bash", str(DEMO)], env=env, stdin=subprocess.DEVNULL,
                             capture_output=True, text=True, timeout=60)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "HTTP 401" in res.stdout
