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

"""The class against an ate-env-api that serves TLS (docs/plans/caller-auth, I2).

The fake's gRPC listener serves a certificate from a test CA for
SERVER_NAME only, and the endpoint is localhost, as over a port-forward.
"""

from __future__ import annotations

import asyncio
import shutil
import ssl
import subprocess
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import e2b.api.client_async
import e2b.api.client_sync
import grpc
import pytest
from ate_env_rl import DEFAULT_ATESPACE, EnvironmentStatus
from e2b import InvalidArgumentException, SandboxException, TimeoutException

from ate_env_e2b import AsyncSandbox, Sandbox, _core, _methods
from ate_env_e2b._settings import Settings

from .conftest import TOKEN
from .fakes import FakeAteEnv, serve

SERVER_NAME = "ate-env-api.ate-env.svc"
# A name of the test CA that is not SERVER_NAME.
OTHER_NAME = "other.ate-env.svc"
TLS_VARS = (
    "SUBSTRATE_ENV_TLS_CA_FILE",
    "SUBSTRATE_ENV_TLS_SERVER_NAME",
    "SUBSTRATE_ENV_TLS_CLIENT_CERT",
)
ENV_ID = "e2b-tls"


def _openssl(*args: str) -> None:
    subprocess.run(["openssl", *args], check=True, capture_output=True)


@pytest.fixture(scope="module")
def pki(tmp_path_factory) -> dict[str, Path]:
    """A test CA, a server certificate for SERVER_NAME and a client credential bundle."""
    if shutil.which("openssl") is None:
        pytest.skip("openssl is not installed")
    d = tmp_path_factory.mktemp("pki")
    _openssl(
        "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=test-ca", "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign",
        "-keyout", str(d / "ca.key"), "-out", str(d / "ca.pem"),
    )  # fmt: skip
    for name, ext in (
        ("server", f"subjectAltName=DNS:{SERVER_NAME}\nextendedKeyUsage=serverAuth\n"),
        ("other", f"subjectAltName=DNS:{OTHER_NAME}\nextendedKeyUsage=serverAuth\n"),
        ("client", "subjectAltName=URI:spiffe://cluster.local/ns/rl/sa/trainer\nextendedKeyUsage=clientAuth\n"),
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
    # The kubelet's credential bundle shape: the key, then the chain.
    (d / "client-bundle.pem").write_bytes(
        (d / "client.key").read_bytes() + (d / "client.pem").read_bytes()
    )
    return {name: d / f"{name}.pem" for name in ("ca", "server", "other", "client-bundle")} | {
        "server.key": d / "server.key",
        "other.key": d / "other.key",
    }


def _server_credentials(pki: dict[str, Path], mtls: bool) -> grpc.ServerCredentials:
    pair = ((pki["server.key"].read_bytes(), pki["server"].read_bytes()),)
    if not mtls:
        return grpc.ssl_server_credentials(pair)
    return grpc.ssl_server_credentials(
        pair, root_certificates=pki["ca"].read_bytes(), require_client_auth=True
    )


def _http_context(pki: dict[str, Path], mtls: bool, cert: str = "server") -> ssl.SSLContext:
    """The port proxy's TLS: the certificate named cert, a client certificate with mtls."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(pki[cert], pki[f"{cert}.key"])
    if mtls:
        ctx.verify_mode = ssl.CERT_REQUIRED
        ctx.load_verify_locations(pki["ca"])
    return ctx


@pytest.fixture
def clean(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (*TLS_VARS, "SUBSTRATE_ENV_ATESPACE", "SUBSTRATE_ENV_E2B_INTERNET_ACCESS"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(_core, "_features", {})
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", TOKEN)


@dataclass
class TlsAte:
    state: FakeAteEnv
    # The port proxy's https:// URL, E2B's per-call sandbox_url.
    url: str


@pytest.fixture
def tls_ate(pki, clean, request, monkeypatch) -> Iterator[TlsAte]:
    """A fake whose listeners serve TLS. The parameter: whether gRPC and the
    proxy require a client certificate, and the proxy's certificate."""
    grpc_mtls, http_mtls, http_cert = getattr(request, "param", (False, False, "server"))
    with serve(
        FakeAteEnv(require_token=TOKEN),
        _server_credentials(pki, grpc_mtls),
        _http_context(pki, http_mtls, http_cert),
    ) as (target, url, state):
        state.envs[ENV_ID] = {
            "atespace": DEFAULT_ATESPACE,
            "template": "e2b-base",
            "status": int(EnvironmentStatus.RUNNING),
        }
        monkeypatch.setenv("SUBSTRATE_ENV_API", f"https://{target}")
        yield TlsAte(state, url)


def test_e2b84_https_grpc_uses_the_tls_ca_file_and_server_name(tls_ate, pki, monkeypatch):
    """E2B-84: SUBSTRATE_ENV_TLS_CA_FILE and SUBSTRATE_ENV_TLS_SERVER_NAME set the roots and the name."""
    # gRPC's default roots do not trust the test CA.
    with pytest.raises(SandboxException):
        Sandbox.get_info(ENV_ID, request_timeout=10)
    # The certificate names only SERVER_NAME, and the endpoint is localhost.
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", str(pki["ca"]))
    with pytest.raises(SandboxException):
        Sandbox.get_info(ENV_ID, request_timeout=10)
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", SERVER_NAME)
    assert Sandbox.get_info(ENV_ID, request_timeout=10).sandbox_id == ENV_ID
    assert Sandbox.kill(ENV_ID, request_timeout=10) is True
    assert tls_ate.state.deletes == [ENV_ID]
    assert f"Bearer {TOKEN}" in tls_ate.state.header_values


@pytest.mark.parametrize("tls_ate", [(True, False, "server")], indirect=True, ids=["mtls"])
def test_e2b84_https_grpc_presents_the_tls_client_cert(tls_ate, pki, monkeypatch):
    """E2B-84: SUBSTRATE_ENV_TLS_CLIENT_CERT is the client certificate of the gRPC channel."""
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", str(pki["ca"]))
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", SERVER_NAME)
    with pytest.raises(SandboxException):
        Sandbox.get_info(ENV_ID, request_timeout=10)
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", str(pki["client-bundle"]))
    assert Sandbox.get_info(ENV_ID, request_timeout=10).sandbox_id == ENV_ID


@pytest.mark.parametrize("var", TLS_VARS)
@pytest.mark.parametrize("endpoint", ["127.0.0.1:7777", "http://127.0.0.1:7777"])
def test_e2b84_a_tls_variable_with_a_plaintext_endpoint_is_refused(clean, var, endpoint, monkeypatch):
    """E2B-84: a SUBSTRATE_ENV_TLS_* variable with a plaintext endpoint raises
    InvalidArgumentException that names https://, before any call."""
    monkeypatch.setenv("SUBSTRATE_ENV_API", endpoint)
    monkeypatch.setenv(var, "set")
    with pytest.raises(InvalidArgumentException, match=rf"https:// endpoint is required with {var}"):
        Sandbox.create(request_timeout=10)


def test_e2b84_a_bad_tls_ca_file_is_refused(clean, tmp_path, monkeypatch):
    """E2B-84: a SUBSTRATE_ENV_TLS_CA_FILE with no PEM certificate raises InvalidArgumentException."""
    bad = tmp_path / "ca.pem"
    bad.write_text("not a certificate\n")
    monkeypatch.setenv("SUBSTRATE_ENV_API", "https://127.0.0.1:7777")
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", str(bad))
    with pytest.raises(InvalidArgumentException, match="holds no PEM certificate"):
        Sandbox.kill(ENV_ID, request_timeout=10)


def _trust(pki: dict[str, Path], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", str(pki["ca"]))
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", SERVER_NAME)


def test_e2b85_envd_requests_use_the_tls_ca_file_and_server_name(tls_ate, pki, monkeypatch):
    """E2B-85: /health, /init and the root check reach an https:// port proxy
    with SUBSTRATE_ENV_TLS_CA_FILE and SUBSTRATE_ENV_TLS_SERVER_NAME."""
    _trust(pki, monkeypatch)
    sandbox = Sandbox.create(envs={"A": "1"}, sandbox_url=tls_ate.url, request_timeout=20)
    assert [path for _, path, _ in tls_ate.state.requests] == [
        "/health",
        "/init",
        "/process.Process/Start",
    ]
    assert tls_ate.state.inits[sandbox.sandbox_id] == [{"envVars": {"A": "1"}}]
    assert sandbox.is_running() is True
    Sandbox.connect(sandbox.sandbox_id, sandbox_url=tls_ate.url, request_timeout=20)
    assert [path for _, path, _ in tls_ate.state.requests[3:]] == ["/health", "/health"]
    assert sandbox.kill() is True


@pytest.mark.parametrize("tls_ate", [(False, False, "other")], indirect=True, ids=["other-name"])
def test_e2b85_envd_requests_check_the_server_name(tls_ate, pki, monkeypatch):
    """E2B-85: a port proxy certificate without SUBSTRATE_ENV_TLS_SERVER_NAME fails
    the wait for envd, and the create deletes the environment."""
    _trust(pki, monkeypatch)
    # At once, not at the deadline: trying again does not mend it.
    with pytest.raises(SandboxException, match="CERTIFICATE_VERIFY_FAILED") as raised:
        Sandbox.create(sandbox_url=tls_ate.url, request_timeout=60)
    assert not isinstance(raised.value, TimeoutException)
    assert tls_ate.state.requests == []
    assert len(tls_ate.state.deletes) == 1
    # is_running: a TLS setup that fails is a wrong setup, as a refused token is.
    sandbox = _methods._attach(Sandbox, Settings.from_env(tls_ate.url), ENV_ID, {})
    with pytest.raises(SandboxException, match="CERTIFICATE_VERIFY_FAILED"):
        sandbox.is_running()


@pytest.mark.parametrize("tls_ate", [(False, True, "server")], indirect=True, ids=["mtls"])
def test_e2b85_envd_requests_present_the_tls_client_cert(tls_ate, pki, monkeypatch):
    """E2B-85: SUBSTRATE_ENV_TLS_CLIENT_CERT is the client certificate of the envd requests."""
    _trust(pki, monkeypatch)
    # Only the port proxy asks for a client certificate. Its TLS 1.3 alert
    # can come after a reset of the connection, which the wait tries again.
    with pytest.raises(SandboxException, match="CERTIFICATE_REQUIRED"):
        Sandbox.create(sandbox_url=tls_ate.url, request_timeout=20)
    assert tls_ate.state.requests == []
    assert len(tls_ate.state.deletes) == 1
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", str(pki["client-bundle"]))
    sandbox = Sandbox.create(sandbox_url=tls_ate.url, request_timeout=20)
    assert ("GET", "/health", sandbox.sandbox_id) in tls_ate.state.requests


def test_e2b85_async_sandbox_over_tls(tls_ate, pki, monkeypatch):
    """E2B-84, E2B-85: AsyncSandbox reaches gRPC and envd over TLS with the variables."""
    _trust(pki, monkeypatch)

    async def run() -> None:
        sandbox = await AsyncSandbox.create(sandbox_url=tls_ate.url, request_timeout=20)
        assert await sandbox.is_running() is True
        assert (await AsyncSandbox.get_info(ENV_ID, request_timeout=10)).sandbox_id == ENV_ID
        assert await sandbox.kill() is True

    asyncio.run(run())
    assert [path for _, path, _ in tls_ate.state.requests] == [
        "/health",
        "/process.Process/Start",
        "/health",
    ]


def test_e2b84_an_upper_case_scheme_is_the_scheme(clean, monkeypatch):
    """E2B-84: HTTPS:// is https:// and HTTP:// is http://, as before the variables."""
    for endpoint, want in (
        ("HTTPS://h.example", "https://h.example:443"),
        ("HTTP://h.example:7777", "http://h.example:7777"),
    ):
        monkeypatch.setenv("SUBSTRATE_ENV_API", endpoint)
        assert Settings.from_env().endpoint == want


def test_e2b86_the_sdk_data_plane_keeps_its_own_transport(clean, pki, monkeypatch):
    """E2B-86: the SDK's data plane gets the https:// endpoint and the SDK's own
    transport; the class passes it no TLS variable and replaces no transport."""
    monkeypatch.setenv("SUBSTRATE_ENV_API", "https://127.0.0.1:7777")
    for var, value in zip(
        TLS_VARS, (pki["ca"], SERVER_NAME, pki["client-bundle"]), strict=True
    ):
        monkeypatch.setenv(var, str(value))
    config = _methods._config(Settings.from_env(), ENV_ID, {})
    assert config.get_sandbox_url(ENV_ID, "") == "https://127.0.0.1:7777"
    assert not {str(pki["ca"]), SERVER_NAME, str(pki["client-bundle"])} & {
        str(v) for v in vars(config).values()
    }
    for module in (e2b.api.client_async, e2b.api.client_sync):
        assert module.get_pyqwest_transport.__module__ == module.__name__
