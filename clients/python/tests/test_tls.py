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

"""TLS to ate-env-api against local servers: https://, SUBSTRATE_ENV_TLS_*, credentials and tls_context_from_env."""

import asyncio
import http.client
import http.server
import shutil
import ssl
import subprocess
import threading

import grpc
import pytest

from ate_env_rl import Client, tls_context_from_env
from ate_env_rl._gen.ateenv.v1alpha import env_pb2, env_pb2_grpc


class _InfoService(env_pb2_grpc.EnvironmentServiceServicer):
    """Answers GetServerInfo and echoes the authorization header it saw."""

    async def GetServerInfo(self, request, context):
        auth = dict(context.invocation_metadata()).get("authorization", "")
        return env_pb2.GetServerInfoResponse(version=f"auth={auth}")


@pytest.fixture(scope="module")
def cert(tmp_path_factory):
    """A throwaway self-signed certificate for localhost: (cert_pem, key_pem)."""
    if shutil.which("openssl") is None:
        pytest.skip("openssl is not installed")
    d = tmp_path_factory.mktemp("tls")
    subprocess.run(
        [
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
            "-days", "1", "-subj", "/CN=localhost",
            "-addext", "subjectAltName=DNS:localhost",
            "-keyout", str(d / "key.pem"), "-out", str(d / "cert.pem"),
        ],
        check=True,
        capture_output=True,
    )  # fmt: skip
    return (d / "cert.pem").read_bytes(), (d / "key.pem").read_bytes()


async def _serve(port_adder):
    server = grpc.aio.server()
    env_pb2_grpc.add_EnvironmentServiceServicer_to_server(_InfoService(), server)
    port = port_adder(server)
    await server.start()
    return server, f"localhost:{port}"


@pytest.fixture
async def tls_server(cert):
    cert_pem, key_pem = cert
    creds = grpc.ssl_server_credentials(((key_pem, cert_pem),))
    server, target = await _serve(lambda s: s.add_secure_port("localhost:0", creds))
    yield target
    await server.stop(0)


@pytest.fixture
async def plaintext_server():
    server, target = await _serve(lambda s: s.add_insecure_port("localhost:0"))
    yield target
    await server.stop(0)


async def _server_info(client: Client) -> str:
    stub = env_pb2_grpc.EnvironmentServiceStub(client._channel)
    resp = await stub.GetServerInfo(env_pb2.GetServerInfoRequest(), timeout=5)
    return resp.version


async def test_tls_client_reaches_tls_server_and_sends_token(tls_server, cert):
    creds = grpc.ssl_channel_credentials(root_certificates=cert[0])
    client = Client(tls_server, credentials=creds, auth_token="tok")
    try:
        assert await _server_info(client) == "auth=Bearer tok"
    finally:
        await client.close()


async def test_https_url_with_credentials_uses_tls(tls_server, cert):
    creds = grpc.ssl_channel_credentials(root_certificates=cert[0])
    client = Client(f"https://{tls_server}", credentials=creds)
    try:
        assert await _server_info(client) == "auth="
    finally:
        await client.close()


async def _fails(client: Client) -> None:
    try:
        with pytest.raises(grpc.aio.AioRpcError) as err:
            await _server_info(client)
        assert err.value.code() == grpc.StatusCode.UNAVAILABLE
    finally:
        await client.close()


async def test_ca12_https_endpoint(tls_server, plaintext_server):
    """CA-12: https:// dials TLS with the system roots; http:// and host:port dial plaintext."""
    # The system roots do not trust the self-signed certificate, thus the
    # handshake fails: the client spoke TLS.
    await _fails(Client(f"https://{tls_server}"))
    await _fails(Client(f"https://{plaintext_server}"))
    for endpoint in (f"http://{plaintext_server}", plaintext_server, f"http://{plaintext_server}/"):
        client = Client(endpoint)
        try:
            assert await _server_info(client) == "auth="
        finally:
            await client.close()
    await _fails(Client(tls_server))
    await _fails(Client(f"http://{tls_server}"))


_SERVER_NAME = "ate-env-api.ate-env.svc"


def _openssl(*args: str) -> None:
    subprocess.run(["openssl", *args], check=True, capture_output=True)


@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    """A test CA, a server certificate for _SERVER_NAME only and a client credential bundle.

    Returns the paths of ca.pem, server.pem, server.key and client-bundle.pem.
    """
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
        ("server", f"subjectAltName=DNS:{_SERVER_NAME}\nextendedKeyUsage=serverAuth\n"),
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
    (d / "client-bundle.pem").write_bytes((d / "client.key").read_bytes() + (d / "client.pem").read_bytes())
    return d / "ca.pem", d / "server.pem", d / "server.key", d / "client-bundle.pem"


@pytest.fixture
async def ca_server(pki):
    """A TLS server with a certificate for _SERVER_NAME from the test CA; it requests no client certificate."""
    ca, cert, key, _ = pki
    creds = grpc.ssl_server_credentials(((key.read_bytes(), cert.read_bytes()),))
    server, target = await _serve(lambda s: s.add_secure_port("localhost:0", creds))
    yield target
    await server.stop(0)


@pytest.fixture
async def mtls_server(pki):
    """The server of ca_server, requiring a client certificate from the test CA."""
    ca, cert, key, _ = pki
    creds = grpc.ssl_server_credentials(
        ((key.read_bytes(), cert.read_bytes()),),
        root_certificates=ca.read_bytes(),
        require_client_auth=True,
    )
    server, target = await _serve(lambda s: s.add_secure_port("localhost:0", creds))
    yield target
    await server.stop(0)


async def test_ca12_tls_env_vars(ca_server, mtls_server, pki, cert, tmp_path, monkeypatch):
    """CA-12: SUBSTRATE_ENV_TLS_* set the roots, the server name and the client certificate."""
    ca, _, _, bundle = pki
    # The certificate holds only _SERVER_NAME, the endpoint is localhost.
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", str(ca))
    await _fails(Client(f"https://{ca_server}"))
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", _SERVER_NAME)
    client = Client(f"https://{ca_server}", auth_token="tok")
    try:
        assert await _server_info(client) == "auth=Bearer tok"
    finally:
        await client.close()
    # Two PEM certificates concatenated with no trailing newline between them still load and verify.
    glued_ca = tmp_path / "glued-ca.pem"
    glued_ca.write_bytes(cert[0].rstrip(b"\r\n") + ca.read_bytes())
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", str(glued_ca))
    client = Client(f"https://{ca_server}")
    try:
        assert await _server_info(client) == "auth="
    finally:
        await client.close()
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", str(ca))
    await _fails(Client(f"https://{mtls_server}"))
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", str(bundle))
    client = Client(f"https://{mtls_server}")
    try:
        assert await _server_info(client) == "auth="
    finally:
        await client.close()
    # Two PEM certificates in the client bundle where the first END line carries trailing
    # whitespace (so _pem_blocks captures no newline) still load and authenticate when joined.
    client_cert = (bundle.parent / "client.pem").read_bytes()
    client_key = (bundle.parent / "client.key").read_bytes()
    glued_bundle = tmp_path / "glued-client.pem"
    glued_bundle.write_bytes(client_cert.rstrip(b"\r\n") + b" \n" + ca.read_bytes() + client_key)
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", str(glued_bundle))
    client = Client(f"https://{mtls_server}")
    try:
        assert await _server_info(client) == "auth="
    finally:
        await client.close()
    # Without the CA, the system roots do not trust the server.
    monkeypatch.delenv("SUBSTRATE_ENV_TLS_CA_FILE")
    await _fails(Client(f"https://{ca_server}"))


async def test_ca12_tls_env_var_files(pki, tmp_path, monkeypatch):
    """CA-12: a file that is missing or holds no PEM block of the right kind is an error at construction."""
    ca, server_cert, _, _ = pki
    not_pem = tmp_path / "not.pem"
    not_pem.write_text("-----BEGIN CERTIFICATE-----\nbm90IGEgY2VydA==\n-----END CERTIFICATE-----\n")
    empty = tmp_path / "empty.pem"
    empty.write_text("")
    text_only = tmp_path / "text.pem"
    text_only.write_text("not a certificate\n")
    # The client key with the server certificate, and the client key encrypted.
    client_key = (pki[3].parent / "client.key").read_bytes()
    key_only = tmp_path / "key-only.pem"
    key_only.write_bytes(client_key)
    mismatched = tmp_path / "mismatched.pem"
    mismatched.write_bytes(client_key + server_cert.read_bytes())
    encrypted = tmp_path / "encrypted.pem"
    _openssl(
        "pkey", "-in", str(pki[3].parent / "client.key"), "-aes256",
        "-passout", "pass:x", "-out", str(tmp_path / "enc.key"),
    )  # fmt: skip
    encrypted.write_bytes((tmp_path / "enc.key").read_bytes() + (pki[3].parent / "client.pem").read_bytes())
    for var, path, match in (
        ("SUBSTRATE_ENV_TLS_CA_FILE", tmp_path / "missing.pem", "missing.pem"),
        ("SUBSTRATE_ENV_TLS_CA_FILE", empty, "holds no PEM certificate"),
        ("SUBSTRATE_ENV_TLS_CA_FILE", text_only, "holds no PEM certificate"),
        ("SUBSTRATE_ENV_TLS_CA_FILE", key_only, "holds no PEM certificate"),
        ("SUBSTRATE_ENV_TLS_CA_FILE", not_pem, "holds no PEM certificate"),
        ("SUBSTRATE_ENV_TLS_CLIENT_CERT", server_cert, "one PEM private key"),
        ("SUBSTRATE_ENV_TLS_CLIENT_CERT", tmp_path / "missing.pem", "missing.pem"),
        ("SUBSTRATE_ENV_TLS_CLIENT_CERT", mismatched, "does not load"),
        ("SUBSTRATE_ENV_TLS_CLIENT_CERT", encrypted, "does not load"),
    ):
        monkeypatch.setenv(var, str(path))
        with pytest.raises(ValueError, match=match):
            Client("https://127.0.0.1:1")
        monkeypatch.delenv(var)

    # An OSError from load_cert_chain (e.g. a file removed between read and load) raises ValueError.
    def _raise_oserror(*_args, **_kwargs):
        raise OSError("gone")

    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", str(pki[3]))
    monkeypatch.setattr(ssl.SSLContext, "load_cert_chain", _raise_oserror)
    with pytest.raises(ValueError, match="does not load"):
        Client("https://127.0.0.1:1")


@pytest.mark.parametrize(
    "var", ["SUBSTRATE_ENV_TLS_CA_FILE", "SUBSTRATE_ENV_TLS_SERVER_NAME", "SUBSTRATE_ENV_TLS_CLIENT_CERT"]
)
@pytest.mark.parametrize("endpoint", ["127.0.0.1:1", "http://127.0.0.1:1", "localhost:7777"])
async def test_ca12_tls_with_plaintext_endpoint(var, endpoint, monkeypatch):
    """CA-12: a SUBSTRATE_ENV_TLS_* variable with a plaintext endpoint is an error that names https://."""
    monkeypatch.setenv(var, "set")
    with pytest.raises(ValueError, match=rf"an https:// endpoint is required with {var}"):
        Client(endpoint)


async def test_ca12_credentials_take_precedence(ca_server, pki, monkeypatch):
    """CA-12: explicit credentials win over the SUBSTRATE_ENV_TLS_* variables, also for a plaintext endpoint."""
    ca, _, _, _ = pki
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", "/does/not/exist")
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", "/does/not/exist")
    creds = grpc.ssl_channel_credentials(root_certificates=ca.read_bytes())
    options = [("grpc.ssl_target_name_override", _SERVER_NAME)]
    for endpoint in (f"https://{ca_server}", ca_server):
        client = Client(endpoint, credentials=creds, channel_options=options)
        try:
            assert await _server_info(client) == "auth="
        finally:
            await client.close()
    channel = grpc.aio.insecure_channel("127.0.0.1:1")
    try:
        Client(channel=channel)  # a caller-owned channel ignores them too
    finally:
        await channel.close()


async def test_tls_client_to_plaintext_server_fails(plaintext_server, cert):
    creds = grpc.ssl_channel_credentials(root_certificates=cert[0])
    client = Client(plaintext_server, credentials=creds)
    try:
        with pytest.raises(grpc.aio.AioRpcError) as err:
            await _server_info(client)
        assert err.value.code() == grpc.StatusCode.UNAVAILABLE
    finally:
        await client.close()


async def test_untrusted_server_certificate_fails(tls_server):
    # Default roots do not trust the self-signed certificate.
    client = Client(tls_server, credentials=grpc.ssl_channel_credentials())
    try:
        with pytest.raises(grpc.aio.AioRpcError) as err:
            await _server_info(client)
        assert err.value.code() == grpc.StatusCode.UNAVAILABLE
    finally:
        await client.close()


async def test_channel_and_credentials_together_raise():
    channel = grpc.aio.insecure_channel("localhost:1")
    try:
        with pytest.raises(ValueError, match="either channel or credentials"):
            Client(channel=channel, credentials=grpc.ssl_channel_credentials())
    finally:
        await channel.close()


async def test_channel_options_reach_secure_channel(tls_server, cert):
    port = tls_server.split(":")[-1]
    creds = grpc.ssl_channel_credentials(root_certificates=cert[0])
    options = [("grpc.ssl_target_name_override", "localhost")]
    client = Client(f"127.0.0.1:{port}", credentials=creds, channel_options=options)
    try:
        assert await _server_info(client) == "auth="
    finally:
        await client.close()


async def test_invalid_credentials_type_raises():
    with pytest.raises(TypeError, match="grpc.ChannelCredentials"):
        Client("localhost:1", credentials="invalid")


async def test_ca12_channel_options_precedence(ca_server, pki, monkeypatch):
    """CA-12: explicit channel_options win over SUBSTRATE_ENV_TLS_SERVER_NAME."""
    ca, _, _, _ = pki
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", str(ca))
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", "wrong.example")
    client = Client(
        f"https://{ca_server}",
        channel_options=[("grpc.ssl_target_name_override", _SERVER_NAME)],
    )
    try:
        assert await _server_info(client) == "auth="
    finally:
        await client.close()

    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", _SERVER_NAME)
    await _fails(
        Client(
            f"https://{ca_server}",
            channel_options=[("grpc.ssl_target_name_override", "wrong.example")],
        )
    )


async def test_ca12_unsupported_endpoint_scheme(plaintext_server, monkeypatch):
    """CA-12: unsupported schemes and empty targets fail at construction while C-core gRPC schemes work."""
    for bad in (
        "foo://",
        "HTTPS://localhost:1",
        "HTTP://localhost:1",
        "Https://localhost:1",
        "grpcs://localhost:1",
        "tls://localhost:1",
        " https://localhost:1",
        "unknownscheme:///localhost:1",
        "passthrough:///bufconn",
    ):
        with pytest.raises(ValueError, match="unsupported scheme") as err:
            Client(bad)
        assert "passthrough" not in str(err.value).split("(", 1)[1]

    for empty in ("https://", "http://", "https:///", "http:///", "/"):
        with pytest.raises(ValueError, match="empty target"):
            Client(empty)

    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", _SERVER_NAME)
    with pytest.raises(ValueError, match="empty target"):
        Client("https://")
    monkeypatch.delenv("SUBSTRATE_ENV_TLS_SERVER_NAME")

    # Upper-case gRPC resolver schemes still dial plaintext as gRPC accepts them.
    client = Client(f"DNS:///{plaintext_server}")
    try:
        assert await _server_info(client) == "auth="
    finally:
        await client.close()

    for ok in (
        "dns:///localhost:1",
        "DNS:///localhost:1",
        "Dns:///localhost:1",
        "unix:///tmp/ate-env-test.sock",
        "unix-abstract:///ate-env-test",
        "xds:///localhost:1",
        "ipv4:///127.0.0.1:1",
        "ipv6:///[::1]:1",
        "google-c2p:///localhost:1",
        "https://dns:///localhost:1",
    ):
        client = Client(ok)
        await client.close()


class _HTTPSServer:
    """A stdlib HTTPS server on 127.0.0.1 with the test CA's certificate for _SERVER_NAME.

    It answers GET with 200 "ok" and records the SNI name of each handshake.
    """

    def __init__(self, pki, require_client_cert: bool):
        ca, cert, key, _ = pki
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(cert, key)
        if require_client_cert:
            ctx.load_verify_locations(cafile=ca)
            ctx.verify_mode = ssl.CERT_REQUIRED
        self.sni: list[str | None] = []
        ctx.sni_callback = lambda _sock, name, _ctx: self.sni.append(name)

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

            def log_message(self, *args):
                pass

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._server.socket = ctx.wrap_socket(self._server.socket, server_side=True)
        self.port = self._server.server_address[1]
        self.url = f"https://127.0.0.1:{self.port}"
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def close(self):
        self._server.shutdown()
        self._server.server_close()


@pytest.fixture
def https_server(pki):
    server = _HTTPSServer(pki, require_client_cert=False)
    yield server
    server.close()


@pytest.fixture
def mtls_https_server(pki):
    server = _HTTPSServer(pki, require_client_cert=True)
    yield server
    server.close()


def _get_sync(server: _HTTPSServer, ctx: ssl.SSLContext) -> str:
    """GET through http.client, which calls ctx.wrap_socket as httpx's sync transport does."""
    conn = http.client.HTTPSConnection("127.0.0.1", server.port, context=ctx, timeout=5)
    try:
        conn.request("GET", "/")
        return conn.getresponse().read().decode()
    finally:
        conn.close()


async def _get_async(server: _HTTPSServer, ctx: ssl.SSLContext) -> str:
    """GET through asyncio, which calls ctx.wrap_bio as websockets, aiohttp and httpx's async transport do."""
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection("127.0.0.1", server.port, ssl=ctx), timeout=5
    )
    try:
        writer.write(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
        return (await asyncio.wait_for(reader.read(), timeout=5)).decode().rsplit("\r\n", 1)[-1]
    finally:
        writer.close()


async def test_ca42_tls_context_https(https_server, mtls_https_server, pki, tmp_path, monkeypatch):
    """CA-42: tls_context_from_env sets the roots, the server name (SNI and check) and the client certificate."""
    import ate_env_rl.client as client_mod

    assert "tls_context_from_env" in client_mod.__all__
    ca, _, _, bundle = pki
    # The system roots do not trust the test CA.
    ctx = tls_context_from_env(https_server.url)
    assert ctx.minimum_version >= ssl.TLSVersion.TLSv1_2
    with pytest.raises(ssl.SSLError):
        _get_sync(https_server, ctx)
    # The certificate holds only _SERVER_NAME, the URL's host is 127.0.0.1.
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", str(ca))
    ctx = tls_context_from_env(https_server.url)
    with pytest.raises(ssl.SSLCertVerificationError):
        _get_sync(https_server, ctx)
    with pytest.raises(ssl.SSLCertVerificationError):
        await _get_async(https_server, ctx)
    # A server name the certificate does not hold fails on both paths.
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", "other.ate-env.svc")
    ctx = tls_context_from_env(https_server.url)
    with pytest.raises(ssl.SSLCertVerificationError):
        _get_sync(https_server, ctx)
    with pytest.raises(ssl.SSLCertVerificationError):
        await _get_async(https_server, ctx)
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", _SERVER_NAME)
    ctx = tls_context_from_env(https_server.url)
    assert ctx.check_hostname and ctx.verify_mode == ssl.CERT_REQUIRED
    assert ctx.minimum_version >= ssl.TLSVersion.TLSv1_2
    assert ctx.verify_flags == ssl.create_default_context().verify_flags
    https_server.sni.clear()
    assert _get_sync(https_server, ctx) == "ok"
    assert await _get_async(https_server, ctx) == "ok"
    assert https_server.sni == [_SERVER_NAME, _SERVER_NAME]
    # A server that requires a client certificate refuses the context without one.
    with pytest.raises((ssl.SSLError, ConnectionError)):
        _get_sync(mtls_https_server, ctx)
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", str(bundle))
    ctx = tls_context_from_env(mtls_https_server.url)
    assert _get_sync(mtls_https_server, ctx) == "ok"
    assert await _get_async(mtls_https_server, ctx) == "ok"
    # Without the server name, the client certificate and the CA still apply.
    monkeypatch.delenv("SUBSTRATE_ENV_TLS_SERVER_NAME")
    ctx = tls_context_from_env(mtls_https_server.url)
    assert type(ctx) is ssl.SSLContext
    with pytest.raises(ssl.SSLCertVerificationError):
        _get_sync(mtls_https_server, ctx)
    ctx.check_hostname = False  # isolates the client certificate from the name check
    assert _get_sync(mtls_https_server, ctx) == "ok"
    # With the server name and without the CA file, the system roots are loaded:
    # rejected under real roots, accepted when SSL_CERT_FILE supplies the test CA.
    monkeypatch.delenv("SUBSTRATE_ENV_TLS_CA_FILE")
    monkeypatch.delenv("SUBSTRATE_ENV_TLS_CLIENT_CERT")
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_SERVER_NAME", _SERVER_NAME)
    ctx = tls_context_from_env(https_server.url)
    with pytest.raises(ssl.SSLCertVerificationError):
        _get_sync(https_server, ctx)
    # Nix's OpenSSL checks NIX_SSL_CERT_FILE ahead of SSL_CERT_FILE.
    monkeypatch.delenv("NIX_SSL_CERT_FILE", raising=False)
    monkeypatch.setenv("SSL_CERT_FILE", str(ca))
    ctx = tls_context_from_env(https_server.url)
    assert _get_sync(https_server, ctx) == "ok"
    assert await _get_async(https_server, ctx) == "ok"
    # SUBSTRATE_ENV_TLS_CA_FILE replaces the system roots rather than appending
    # to them, both with and without SUBSTRATE_ENV_TLS_SERVER_NAME.
    other_ca = tmp_path / "other-ca.pem"
    _openssl(
        "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=other-ca", "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign",
        "-keyout", str(tmp_path / "other-ca.key"), "-out", str(other_ca),
    )  # fmt: skip
    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CA_FILE", str(other_ca))
    ctx = tls_context_from_env(https_server.url)
    with pytest.raises(ssl.SSLCertVerificationError):
        _get_sync(https_server, ctx)
    monkeypatch.delenv("SUBSTRATE_ENV_TLS_SERVER_NAME")
    ctx = tls_context_from_env(https_server.url)
    ctx.check_hostname = False  # isolate CA verification from 127.0.0.1 vs _SERVER_NAME
    with pytest.raises(ssl.SSLCertVerificationError):
        _get_sync(https_server, ctx)
    # Control: without SUBSTRATE_ENV_TLS_CA_FILE, SSL_CERT_FILE still trusts the server.
    monkeypatch.delenv("SUBSTRATE_ENV_TLS_CA_FILE")
    ctx = tls_context_from_env(https_server.url)
    ctx.check_hostname = False
    assert _get_sync(https_server, ctx) == "ok"


@pytest.mark.parametrize(
    "var", ["SUBSTRATE_ENV_TLS_CA_FILE", "SUBSTRATE_ENV_TLS_SERVER_NAME", "SUBSTRATE_ENV_TLS_CLIENT_CERT"]
)
def test_ca42_tls_context_plaintext_endpoint(var, monkeypatch):
    """CA-42: a plaintext endpoint gets None, and an error that names https:// with a variable set."""
    for endpoint in ("127.0.0.1:1", "http://127.0.0.1:1", "localhost:7777"):
        assert tls_context_from_env(endpoint) is None
        monkeypatch.setenv(var, "set")
        with pytest.raises(ValueError, match=rf"an https:// endpoint is required with {var}"):
            tls_context_from_env(endpoint)
        monkeypatch.delenv(var)
    for bad in ("foo://x", "HTTPS://localhost:1"):
        with pytest.raises(ValueError, match="unsupported scheme"):
            tls_context_from_env(bad)
    with pytest.raises(ValueError, match="empty target"):
        tls_context_from_env("https://")


def test_ca42_tls_context_files(pki, tmp_path, monkeypatch):
    """CA-42: a missing or wrong file is an error at the call, as in Client."""
    _, server_cert, _, _ = pki
    empty = tmp_path / "empty.pem"
    empty.write_text("")
    for var, path, match in (
        ("SUBSTRATE_ENV_TLS_CA_FILE", tmp_path / "missing.pem", "missing.pem"),
        ("SUBSTRATE_ENV_TLS_CA_FILE", empty, "holds no PEM certificate"),
        ("SUBSTRATE_ENV_TLS_CLIENT_CERT", server_cert, "one PEM private key"),
    ):
        monkeypatch.setenv(var, str(path))
        with pytest.raises(ValueError, match=match):
            tls_context_from_env("https://127.0.0.1:1")
        monkeypatch.delenv(var)

    # A bundle that stops loading after the check (a rotation) raises ValueError too.
    loads = 0
    real_load = ssl.SSLContext.load_cert_chain

    def _second_load_fails(self, *args, **kwargs):
        nonlocal loads
        loads += 1
        if loads > 1:
            raise OSError("gone")
        return real_load(self, *args, **kwargs)

    monkeypatch.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", str(pki[3]))
    monkeypatch.setattr(ssl.SSLContext, "load_cert_chain", _second_load_fails)
    with pytest.raises(ValueError, match="does not load: gone"):
        tls_context_from_env("https://127.0.0.1:1")


@pytest.mark.parametrize(
    "target, want",
    [
        ("127.0.0.1:17777", ("127.0.0.1", 17777, "127.0.0.1:17777")),
        ("https://127.0.0.1:17777", ("127.0.0.1", 17777, "127.0.0.1:17777")),
        ("http://api.example.com", ("api.example.com", 80, "api.example.com")),
        ("https://api.example.com", ("api.example.com", 443, "api.example.com")),
        ("https://api.example.com/", ("api.example.com", 443, "api.example.com")),
        ("api.example.com", ("api.example.com", 80, "api.example.com")),
        ("http://[::1]", ("::1", 80, "[::1]")),
        ("https://[::1]", ("::1", 443, "[::1]")),
        ("https://[::1]:8443", ("::1", 8443, "[::1]:8443")),
        ("[::1]:17777", ("::1", 17777, "[::1]:17777")),
    ],
)
def test_e2e_ws_target_default_ports(target, want):
    from .e2e.test_full_stack import _ws_target

    assert _ws_target(target) == want
