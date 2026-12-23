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

"""Full-stack integration tests against a real ate-env-api (cluster required).

Port-forward the API service first:

    kubectl -n ate-env port-forward svc/ate-env-api 17777:7777

then run:

    ATE_ENV_API_TARGET=127.0.0.1:17777 pytest tests/e2e/test_full_stack.py

Set SUBSTRATE_ENV_AUTH_TOKEN when the API requires caller authentication. For
an ate-env-api that serves TLS, set ATE_ENV_API_TARGET=https://127.0.0.1:17777
with SUBSTRATE_ENV_TLS_CA_FILE and SUBSTRATE_ENV_TLS_SERVER_NAME, which the
client and the port-proxy requests here read.

Unlike test_guest_daemon.py, this exercises the whole path: environment
lifecycle against the Substrate control plane, and guest operations proxied
by ate-env-api through the atenet router into the environment's actor.

Set ATE_ENV_ROOTFS_IMAGE to a digest-pinned image that has python3 (for example
docker.io/library/python:3.13-slim@sha256:...) to also run the create-from-image
test, which checks derived template creation, port proxy HTTP/WebSocket routing,
token/capability authentication, transparent wake, and template reuse.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import os
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import pytest

from ate_env_rl import (
    Client,
    EnvError,
    EnvironmentStatus,
    FailedPreconditionError,
    FleetConfig,
    InvalidArgumentError,
    LookaheadWarmer,
    NotFoundError,
    PermissionDeniedError,
    PoolReadiness,
    ProcessState,
    SandboxFleet,
    Signal,
    Task,
    TracerConfig,
    tls_context_from_env,
)

TARGET = os.environ.get("ATE_ENV_API_TARGET")
READY_TIMEOUT = float(os.environ.get("ATE_ENV_READY_TIMEOUT", "180"))
# Optional ActorTemplate override; the server default is "default-template".
TEMPLATE = os.environ.get("ATE_ENV_TEMPLATE")
# Optional digest-pinned rootfs image for the create-from-image test.
ROOTFS_IMAGE = os.environ.get("ATE_ENV_ROOTFS_IMAGE")
AUTH_TOKEN = os.environ.get("SUBSTRATE_ENV_AUTH_TOKEN")
EXPECTED_MARKER = os.environ.get("ATE_ENV_EXPECTED_MARKER")
# The --route-timeout that hack/ci/e2e.py set on the router for RS-32.
ROUTE_TIMEOUT = os.environ.get("ATE_ENV_ROUTE_TIMEOUT")
# CA-76: the phase of CA-21 in hack/ci/e2e.py deploys OIDC, a policy and the
# key Secret of port capabilities, and passes a token whose OIDC principal is
# CA76_PRINCIPAL. The policy binds it to the client's atespace and not to
# CA76_DENIED_ATESPACE.
CA76_PRINCIPAL = os.environ.get("ATE_ENV_CA76_PRINCIPAL")
CA76_DENIED_ATESPACE = os.environ.get("ATE_ENV_CA76_DENIED_ATESPACE")

pytestmark = pytest.mark.skipif(
    not TARGET,
    reason="set ATE_ENV_API_TARGET=host:port of a reachable ate-env-api",
)


def _host_port(target: str) -> str:
    """The host:port of target, a host:port or an http:// or https:// URL."""
    return target.partition("://")[2].rstrip("/") if "://" in target else target


@pytest.fixture(autouse=True)
def _no_auth_token_env():
    """Keeps the SUBSTRATE_ENV_AUTH_TOKEN, SUBSTRATE_ENV_AUTH_TOKEN_FILE and
    SUBSTRATE_ENV_TLS_* variables of the run, which the tests/conftest.py
    fixture of this name clears for the unit tests: the clients here read them
    for an authenticated or https:// ATE_ENV_API_TARGET."""


@pytest.fixture
async def client():
    c = Client(TARGET, auth_token=AUTH_TOKEN)
    try:
        yield c
    finally:
        await c.close()


async def _wait_until_serving(env) -> None:
    """Retry a trivial shell until the environment's guest is reachable.

    Substrate resumes idle actors on demand, so traffic itself is the
    readiness gate; early requests can fail while the actor wakes up.
    """
    deadline = time.monotonic() + READY_TIMEOUT
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            result = await env.shell("echo ready")
            if result.exit_code == 0 and result.stdout == "ready\n":
                return
        except EnvError as e:
            last_err = e
        await asyncio.sleep(2)
    raise AssertionError(f"environment {env.id} never became reachable: {last_err}")


async def _wait_for_status(client, env, want: EnvironmentStatus, timeout: float = 120) -> None:
    deadline = time.monotonic() + timeout
    status = None
    while time.monotonic() < deadline:
        status = (await env.info()).status
        if status == want:
            return
        await asyncio.sleep(2)
    raise AssertionError(f"environment {env.id} stuck in {status!r}, wanted {want!r}")


async def _wait_suspended(env, timeout: float = 180) -> None:
    """Poll env.info() every 0.25 s until SUSPENDED. A reopen of a follow
    wakes the environment again (RS-J), so a slower poll can miss the state."""
    deadline = time.monotonic() + timeout
    seen: list[EnvironmentStatus] = []
    while time.monotonic() < deadline:
        status = (await env.info()).status
        if status == EnvironmentStatus.SUSPENDED:
            return
        if not seen or seen[-1] != status:
            seen.append(status)
        await asyncio.sleep(0.25)
    raise AssertionError(f"environment {env.id} not SUSPENDED within {timeout} s (statuses {seen})")


class _RecordingProcesses:
    """Wraps the ProcessService stub of a client and records the process ID
    of each StreamProcessOutput call, so a test can follow a shell()'s
    process from another client."""

    def __init__(self, stub):
        self._stub = stub
        self.process_ids: list[str] = []

    def __getattr__(self, name):
        return getattr(self._stub, name)

    def StreamProcessOutput(self, request, **kwargs):  # noqa: N802 (gRPC method name)
        self.process_ids.append(request.process_id)
        return self._stub.StreamProcessOutput(request, **kwargs)


def _shell_resumes(spans, env_id: str) -> list:
    """The ate_env.output_resumes of each finished shell span of env_id."""
    return [
        s.attributes.get("ate_env.output_resumes")
        for s in spans.get_finished_spans()
        if s.name == "ate_env_client.shell" and s.attributes.get("ate.actor.name") == env_id
    ]


async def _wait_until_deleted(env, timeout: float = 60) -> None:
    """Poll env.info() until NotFoundError is returned."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            await env.info()
        except NotFoundError:
            return
        await asyncio.sleep(2)
    pytest.fail(f"environment {env.id} still exists after delete")


def _mint_capability(
    token: str, atespace: str, env_id: str, port: int, expiry: int
) -> str:
    msg = f"ate-env port capability v1\n{atespace}\n{env_id}\n{port}\n{expiry}".encode()
    mac = hmac.new(token.encode(), msg, hashlib.sha256).hexdigest()
    return f"v1.{expiry}.{mac}"


def _capability_auth_header(cap: str) -> str:
    raw = f"ate-env-capability:{cap}".encode()
    return f"Basic {base64.b64encode(raw).decode()}"


def _http_get(
    target: str,
    path: str,
    auth_token: str | None = None,
    auth_header: str | None = None,
    timeout: float = 15.0,
) -> tuple[int, bytes]:
    scheme = "https" if target.startswith("https://") else "http"
    url = f"{scheme}://{_host_port(target)}{path}"
    headers = {}
    if auth_header:
        headers["Authorization"] = auth_header
    elif auth_token:
        headers["Authorization"] = f"Bearer {auth_token}"
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=tls_context_from_env(target)) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def _ws_target(target: str) -> tuple[str, int, str]:
    """Return (host, port, host_header) for target, a host:port or http(s):// URL."""
    trimmed = target.strip()
    parsed = urllib.parse.urlsplit(trimmed if "://" in trimmed else f"http://{trimmed}")
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port if parsed.port is not None else (443 if parsed.scheme == "https" else 80)
    return host, port, parsed.netloc


def _ws_connect(
    target: str, path: str, auth_header: str | None = None
) -> tuple[int, socket.socket]:
    host, port, host_port = _ws_target(target)
    s = socket.create_connection((host, port), timeout=10)
    if ctx := tls_context_from_env(target):
        try:
            s = ctx.wrap_socket(s, server_hostname=host)
        except BaseException:
            s.close()
            raise
    try:
        key = base64.b64encode(os.urandom(16)).decode()
        headers = [
            f"GET {path} HTTP/1.1",
            f"Host: {host_port}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {key}",
            "Sec-WebSocket-Version: 13",
        ]
        if auth_header:
            headers.append(f"Authorization: {auth_header}")
        headers.append("\r\n")
        s.sendall("\r\n".join(headers).encode())

        buf = bytearray()
        while b"\r\n\r\n" not in buf:
            chunk = s.recv(4096)
            if not chunk:
                break
            buf.extend(chunk)
        header_part = bytes(buf).partition(b"\r\n\r\n")[0]
        first_line = header_part.split(b"\r\n")[0].decode("latin1")
        parts = first_line.split(" ", 2)
        status_code = int(parts[1]) if len(parts) > 1 else 0
        return status_code, s
    except BaseException:
        s.close()
        raise


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    sock.settimeout(10)
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            break
        buf.extend(chunk)
    return bytes(buf)


SERVER_CODE = """
import socket, threading, base64, hashlib

def handle(conn):
    try:
        buf = bytearray()
        while b"\\r\\n\\r\\n" not in buf:
            chunk = conn.recv(1024)
            if not chunk:
                return
            buf.extend(chunk)
        headers_raw, _, leftover = bytes(buf).partition(b"\\r\\n\\r\\n")
        lines = headers_raw.decode("latin1").split("\\r\\n")
        req_line = lines[0]
        headers = {}
        for line in lines[1:]:
            if not line:
                break
            k, _, v = line.partition(":")
            headers[k.strip().lower()] = v.strip()

        if "authorization" in headers or "x-env-authorization" in headers:
            conn.sendall(b"HTTP/1.1 500 Credential Leaked\\r\\nConnection: close\\r\\n\\r\\n")
            return

        if headers.get("upgrade", "").lower() == "websocket":
            key = headers.get("sec-websocket-key", "")
            magic = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
            accept = base64.b64encode(hashlib.sha1((key + magic).encode()).digest()).decode()
            resp = (
                f"HTTP/1.1 101 Switching Protocols\\r\\n"
                f"Upgrade: websocket\\r\\n"
                f"Connection: Upgrade\\r\\n"
                f"Sec-WebSocket-Accept: {accept}\\r\\n"
                f"\\r\\n"
            ).encode("latin1")
            conn.sendall(resp)
            if leftover:
                conn.sendall(leftover)
            while True:
                data = conn.recv(1024)
                if not data:
                    break
                conn.sendall(data)
            return

        if req_line.startswith("GET /hello"):
            conn.sendall(
                b"HTTP/1.1 200 OK\\r\\n"
                b"Content-Type: text/plain\\r\\n"
                b"Content-Length: 13\\r\\n"
                b"Connection: close\\r\\n"
                b"\\r\\n"
                b"port-proxy-ok"
            )
            return

        conn.sendall(b"HTTP/1.1 404 Not Found\\r\\nConnection: close\\r\\n\\r\\n")
    finally:
        try:
            conn.close()
        except Exception:
            pass

s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("0.0.0.0", 8888))
s.listen(128)
while True:
    conn, _ = s.accept()
    threading.Thread(target=handle, args=(conn,), daemon=True).start()
"""


async def test_get_missing_environment(client):
    with pytest.raises(NotFoundError):
        await client.get(f"pye2e-missing-{uuid.uuid4().hex[:8]}")


async def test_full_lifecycle(client):
    env_id = f"pye2e-{uuid.uuid4().hex[:8]}"
    env = await client.create(env_id, template_name=TEMPLATE)
    assert env.id == env_id
    assert env.atespace == "ate-env"

    try:
        info = await env.info()
        assert info.id == env_id
        assert isinstance(info.status, EnvironmentStatus)

        await _wait_until_serving(env)

        if EXPECTED_MARKER:
            assert (
                await env.shell("echo $E2E_TEMPLATE_MARKER")
            ).stdout == f"{EXPECTED_MARKER}\n"

        # Shell: output, stderr, exit codes.
        result = await env.shell("echo out; echo err >&2; exit 7")
        assert result.stdout == "out\n"
        assert result.stderr == "err\n"
        assert result.exit_code == 7

        # Files: binary roundtrip and NotFound mapping through the proxy.
        content = os.urandom(128 * 1024 + 3)
        path = f"/tmp/pye2e-{uuid.uuid4().hex[:8]}.bin"
        assert await env.write_file(path, content) == len(content)
        assert await env.read_file_bytes(path) == content
        with pytest.raises(NotFoundError):
            await env.read_file_bytes("/tmp/pye2e-does-not-exist")

        # Processes: follow-stream with exit, stdin, signals.
        proc = await env.start_process(["sh", "-c", "echo one; echo two >&2"])
        stdout = bytearray()
        stderr = bytearray()
        exit_info = None
        async for out in proc.output(follow=True):
            if out.stdout is not None:
                stdout.extend(out.stdout)
            elif out.stderr is not None:
                stderr.extend(out.stderr)
            else:
                exit_info = out.exit
        assert stdout == b"one\n"
        assert stderr == b"two\n"
        assert exit_info is not None and exit_info.state == ProcessState.EXITED
        assert exit_info.exit_code == 0

        cat = await env.start_process(["cat"], stdin=True)
        await cat.write_input(b"through the proxy\n", close=True)
        assert (await cat.wait()).exit_code == 0
        assert b"".join([o.stdout async for o in cat.output() if o.stdout]) == b"through the proxy\n"

        sleeper = await env.start_process(["sleep", "300"])
        await sleeper.signal(Signal.TERM)
        assert (await sleeper.wait()).exit_code == 143  # 128 + SIGTERM

        # Lifecycle: suspend checkpoints the environment.
        await env.suspend()
        await _wait_for_status(client, env, EnvironmentStatus.SUSPENDED)
    finally:
        try:
            await env.delete()
        except EnvError as e:
            pytest.fail(f"cleanup delete of {env_id} failed: {e}")

    # Deletion is reflected in the control plane.
    await _wait_until_deleted(env)


async def test_shell_resumes_across_suspend(client, spans):
    """RS-31: shell() of `echo a; sleep 60; echo b`, whose environment a
    second client suspends once a arrived, returns the whole output and exit
    code 0 after the reopen woke the environment (RS-J), and its shell span
    records the resume."""
    env_id = f"pye2e-rs-{uuid.uuid4().hex[:8]}"
    env = await client.create(env_id, template_name=TEMPLATE)
    traced = Client(TARGET, auth_token=AUTH_TOKEN, tracer_config=TracerConfig(enable_tracing=True))
    task = None
    try:
        await _wait_until_serving(env)
        # The Python client takes no interceptors beside its own, so the test
        # wraps its private stub to learn the process ID of shell().
        recorder = _RecordingProcesses(traced._processes)
        traced._processes = recorder
        spans.clear()
        task = asyncio.create_task(
            traced.env(env_id, atespace=env.atespace).shell("echo a; sleep 60; echo b")
        )
        deadline = time.monotonic() + 120
        out = b""
        while b"a\n" not in out:
            assert not task.done(), f"shell() returned before the suspend: {task.result()!r}"
            assert time.monotonic() < deadline, f"no a from shell() within 120 s (output {out!r})"
            await asyncio.sleep(0.5)
            if recorder.process_ids:
                proc = env.process(recorder.process_ids[0])
                out = b"".join([o.stdout async for o in proc.output() if o.stdout])
        await env.suspend()
        await _wait_suspended(env)
        assert not task.done(), f"shell() returned before SUSPENDED was seen: {task.result()!r}"
        result = await asyncio.wait_for(task, 600)
        assert (result.stdout, result.stderr, result.exit_code) == ("a\nb\n", "", 0)
        resumes = _shell_resumes(spans, env_id)
        assert len(resumes) == 1 and (resumes[0] or 0) >= 1, f"output_resumes of the shell spans: {resumes}"
    finally:
        if task is not None and not task.done():
            task.cancel()
        await traced.close()
        try:
            await env.delete()
        except EnvError as e:
            pytest.fail(f"cleanup delete of {env_id} failed: {e}")


@pytest.mark.skipif(
    not ROUTE_TIMEOUT,
    reason="set ATE_ENV_ROUTE_TIMEOUT to the --route-timeout of the router (hack/ci/e2e.py lowers it to 30s)",
)
async def test_shell_resumes_across_route_timeout(client, spans):
    """RS-32: with the router's --route-timeout lowered to
    ATE_ENV_ROUTE_TIMEOUT, shell() of a command silent for 75 s returns its
    output and exit code 0, and its shell span counts a resume for each cut."""
    env_id = f"pye2e-rs-{uuid.uuid4().hex[:8]}"
    env = await client.create(env_id, template_name=TEMPLATE)
    traced = Client(TARGET, auth_token=AUTH_TOKEN, tracer_config=TracerConfig(enable_tracing=True))
    try:
        await _wait_until_serving(env)
        spans.clear()
        result = await asyncio.wait_for(
            traced.env(env_id, atespace=env.atespace).shell("sleep 75; echo done"), 600
        )
        assert (result.stdout, result.stderr, result.exit_code) == ("done\n", "", 0)
        resumes = _shell_resumes(spans, env_id)
        assert len(resumes) == 1 and (resumes[0] or 0) >= 2, f"output_resumes of the shell spans: {resumes}"
    finally:
        await traced.close()
        try:
            await env.delete()
        except EnvError as e:
            pytest.fail(f"cleanup delete of {env_id} failed: {e}")


async def _list_all(client, **kwargs) -> list:
    """Follow next_page_token to the end; fail on a token that repeats."""
    found = []
    token = ""
    seen_tokens = set()
    while True:
        page = await client.list_environments(page_token=token, **kwargs)
        found.extend(page.environments)
        token = page.next_page_token
        if not token:
            return found
        assert token not in seen_tokens, f"next_page_token {token!r} came twice"
        seen_tokens.add(token)


async def test_list_environments(client):
    """ListEnvironments against the real control plane (AE-6, AE-8 to AE-10).

    Substrate's page token goes to the caller and back, create_time comes
    from the actor, a status filter keeps a suspended environment, and an
    atespace that the server does not list is refused (AE-11).
    """
    run = uuid.uuid4().hex[:8]
    ids = [f"pye2e-list-{run}-{i}" for i in range(3)]
    envs = []
    try:
        for env_id in ids:
            envs.append(await client.create(env_id, template_name=TEMPLATE))

        # One environment for each read: the walk needs a token at least twice.
        listed = [e for e in await _list_all(client, page_size=1) if e.id in ids]
        assert sorted(e.id for e in listed) == ids, "each environment comes once"
        for e in listed:
            assert e.atespace == "ate-env"
            assert e.create_time is not None
            assert e.create_time == (await client.get(e.id)).create_time

        # A suspended environment passes a SUSPENDED filter and no RUNNING one.
        suspended = envs[0]
        await _wait_until_serving(suspended)
        await suspended.suspend()
        await _wait_for_status(client, suspended, EnvironmentStatus.SUSPENDED)
        by_status = await _list_all(client, page_size=1, statuses=[EnvironmentStatus.SUSPENDED])
        assert suspended.id in [e.id for e in by_status]
        assert all(e.status == EnvironmentStatus.SUSPENDED for e in by_status)
        running = await _list_all(client, statuses=[EnvironmentStatus.RUNNING])
        assert suspended.id not in [e.id for e in running]

        # The e2e target deploys ate-env-api without -list-environments-atespaces,
        # thus the server lists the default atespace alone (AE-11): a list of
        # another atespace is refused before the read, where a get is NotFound.
        # The empty page of a named atespace that does not exist (AE-6) is in
        # TestListEnvironmentsAtespaceScope.
        missing = f"pye2e-no-atespace-{run}"
        with pytest.raises(PermissionDeniedError):
            await client.list_environments(atespace=missing)
        with pytest.raises(NotFoundError):
            await client.get(ids[0], atespace=missing)
    finally:
        for env in envs:
            try:
                await env.delete()
            except EnvError as e:
                pytest.fail(f"cleanup delete of {env.id} failed: {e}")


async def test_create_from_image_rejects_unpinned_image(client):
    # Validated before anything touches the control plane.
    with pytest.raises(InvalidArgumentError):
        await client.create(f"pye2e-img-{uuid.uuid4().hex[:8]}", rootfs_image="python:3.12-slim")


async def test_create_from_image_needs_a_base_template(client):
    missing = f"pye2e-nobase-{uuid.uuid4().hex[:8]}"
    with pytest.raises(FailedPreconditionError) as excinfo:
        await client.create(
            f"pye2e-img-{uuid.uuid4().hex[:8]}",
            template_name=missing,
            rootfs_image="docker.io/library/busybox@sha256:" + "0" * 64,
        )
    assert missing in str(excinfo.value)


@pytest.mark.skipif(
    not ROOTFS_IMAGE,
    reason="set ATE_ENV_ROOTFS_IMAGE=repo@sha256:... (an image with sh and python3) for the create-from-image test",
)
async def test_create_from_image(client):
    base = TEMPLATE or "default-template"
    want_template = f"{base}-{ROOTFS_IMAGE.split('@sha256:', 1)[1][:12]}"
    envs = []
    try:
        env = await client.create(
            f"pye2e-img-{uuid.uuid4().hex[:8]}", template_name=TEMPLATE, rootfs_image=ROOTFS_IMAGE
        )
        envs.append(env)

        # The derived template is reported at once, before the actor serves.
        info = await env.info()
        assert info.template is not None
        assert info.template.name == want_template
        assert info.template.atespace == env.atespace

        await _wait_until_serving(env)

        if EXPECTED_MARKER:
            assert (
                await env.shell("echo $E2E_TEMPLATE_MARKER")
            ).stdout == f"{EXPECTED_MARKER}\n"

        # The process runs in the rootfs image's rootfs, with the guest coming
        # from the image volume rather than from the image itself.
        result = await env.shell(
            "test -x /ate/ko-app/ate-env-guest && echo guest:volume; "
            "test -e /ko-app/ate-env-guest && echo guest:baked; "
            "test -r /etc/os-release && echo rootfs:ok"
        )
        assert result.exit_code == 0, result
        lines = result.stdout.splitlines()
        assert "guest:volume" in lines, result
        assert "guest:baked" not in lines, "the rootfs image should not carry the guest"
        assert "rootfs:ok" in lines, result

        # The workspace is writable and the guest file path works unchanged.
        content = os.urandom(64 * 1024 + 1)
        path = f"/tmp/pye2e-img-{uuid.uuid4().hex[:8]}.bin"
        assert await env.write_file(path, content) == len(content)
        assert await env.read_file_bytes(path) == content

        # Port proxy: verify port 80 is rejected.
        code, _ = await asyncio.to_thread(
            _http_get,
            TARGET,
            f"/v1alpha/atespaces/{env.atespace}/envs/{env.id}/ports/80/",
            auth_token=AUTH_TOKEN,
        )
        assert code == 400

        # Start in-sandbox TCP server on port 8888.
        server_proc = await env.start_process(["python3", "-u", "-c", SERVER_CODE])

        # Poll until the port proxy forwards to the server.
        deadline = time.monotonic() + 20
        code, body = 0, b""
        while time.monotonic() < deadline:
            try:
                code, body = await asyncio.to_thread(
                    _http_get,
                    TARGET,
                    f"/v1alpha/atespaces/{env.atespace}/envs/{env.id}/ports/8888/hello",
                    auth_token=AUTH_TOKEN,
                    timeout=5.0,
                )
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                code, body = 0, b""
            if code == 200:
                break
            await asyncio.sleep(0.5)
        assert code == 200
        assert body == b"port-proxy-ok"

        # WebSocket capability authentication and echo over hijacked stream.
        if AUTH_TOKEN:
            expiry = int(time.time()) + 3600
            cap = _mint_capability(AUTH_TOKEN, env.atespace, env.id, 8888, expiry)
            plain_code, _ = await asyncio.to_thread(
                _http_get,
                TARGET,
                f"/v1alpha/atespaces/{env.atespace}/envs/{env.id}/ports/8888/hello",
                auth_header=_capability_auth_header(cap),
            )
            assert plain_code == 401

            ws_code, ws = await asyncio.to_thread(
                _ws_connect,
                TARGET,
                f"/v1alpha/atespaces/{env.atespace}/envs/{env.id}/ports/8888/",
                auth_header=_capability_auth_header(cap),
            )
            try:
                assert ws_code == 101
                await asyncio.to_thread(ws.sendall, b"ping-ws\n")
                echo = await asyncio.to_thread(_recv_exact, ws, len(b"ping-ws\n"))
                assert echo == b"ping-ws\n"
            finally:
                ws.close()

            bad_cap = cap[:-1] + ("0" if cap[-1] != "0" else "1")
            bad_code, bad_ws = await asyncio.to_thread(
                _ws_connect,
                TARGET,
                f"/v1alpha/atespaces/{env.atespace}/envs/{env.id}/ports/8888/",
                auth_header=_capability_auth_header(bad_cap),
            )
            try:
                assert bad_code == 401
            finally:
                bad_ws.close()

        # Suspend and transparent wake-on-request through the port proxy.
        await env.suspend()
        await _wait_for_status(client, env, EnvironmentStatus.SUSPENDED)

        wake_code, wake_body = await asyncio.to_thread(
            _http_get,
            TARGET,
            f"/v1alpha/atespaces/{env.atespace}/envs/{env.id}/ports/8888/hello",
            auth_token=AUTH_TOKEN,
            timeout=READY_TIMEOUT,
        )
        assert wake_code == 200
        assert wake_body == b"port-proxy-ok"
        assert (await env.info()).status == EnvironmentStatus.RUNNING

        await server_proc.signal(Signal.TERM)
        await server_proc.wait()

        # A second environment on the same image reuses the derived template
        # instead of minting another one.
        env2 = await client.create(
            f"pye2e-img-{uuid.uuid4().hex[:8]}", template_name=TEMPLATE, rootfs_image=ROOTFS_IMAGE
        )
        envs.append(env2)
        assert (await env2.info()).template.name == want_template
        await _wait_until_serving(env2)
        assert (await env2.shell("echo second")).stdout == "second\n"
    finally:
        cleanup_errors = []
        for e in envs:
            try:
                await e.delete()
            except EnvError as exc:
                cleanup_errors.append(f"{e.id}: {exc}")
        if cleanup_errors:
            pytest.fail(f"cleanup delete failed: {', '.join(cleanup_errors)}")

    for e in envs:
        await _wait_until_deleted(e)


def _capability_principal(cap: str) -> str:
    """The principal of a v2 capability "v2.<expiry>.<key id>.<principal>.<mac>",
    in unpadded base64url."""
    parts = cap.split(".")
    part_count = len(parts)
    is_v2 = parts[0] == "v2"
    assert part_count == 5 and is_v2, f"expected a 5-part v2 capability, got {part_count} parts"
    return base64.urlsafe_b64decode(parts[3] + "=" * (-len(parts[3]) % 4)).decode()


@pytest.mark.skipif(
    not (CA76_PRINCIPAL and CA76_DENIED_ATESPACE and ROOTFS_IMAGE),
    reason="the CA-21 phase of hack/ci/e2e.py sets ATE_ENV_CA76_PRINCIPAL and ATE_ENV_CA76_DENIED_ATESPACE; "
    "the echo server needs ATE_ENV_ROOTFS_IMAGE",
)
async def test_ca76_kind_oidc_minted_capability(client):
    """CA-76: the OIDC principal of a pod's ServiceAccount mints a v2
    capability for its own principal and exchanges a message over a WebSocket
    to an environment port through the port proxy, and a changed MAC gets 401.
    A mint in an atespace the policy does not bind it to gets
    PermissionDeniedError."""
    with pytest.raises(PermissionDeniedError) as denied:
        await client.mint_port_capability(
            f"pye2e-ca76-{uuid.uuid4().hex[:8]}", 8888, atespace=CA76_DENIED_ATESPACE
        )
    assert f'principal "{CA76_PRINCIPAL}" may not use atespace "{CA76_DENIED_ATESPACE}"' in str(denied.value)

    env = await client.create(
        f"pye2e-ca76-{uuid.uuid4().hex[:8]}", template_name=TEMPLATE, rootfs_image=ROOTFS_IMAGE
    )
    try:
        await _wait_until_serving(env)
        server_proc = await env.start_process(["python3", "-u", "-c", SERVER_CODE])
        hello = f"/v1alpha/atespaces/{env.atespace}/envs/{env.id}/ports/8888/hello"
        deadline = time.monotonic() + 20
        code = 0
        while time.monotonic() < deadline:
            try:
                code, _ = await asyncio.to_thread(_http_get, TARGET, hello, auth_token=AUTH_TOKEN, timeout=5.0)
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                code = 0
            if code == 200:
                break
            await asyncio.sleep(0.5)
        assert code == 200, "the port proxy did not reach the echo server"

        cap = await env.mint_port_capability(8888)
        principal = _capability_principal(cap.capability)
        assert principal == CA76_PRINCIPAL
        ws_code, ws = await asyncio.to_thread(
            _ws_connect,
            TARGET,
            f"/v1alpha/atespaces/{env.atespace}/envs/{env.id}/ports/8888/",
            auth_header=_capability_auth_header(cap.capability),
        )
        try:
            assert ws_code == 101
            await asyncio.to_thread(ws.sendall, b"ping-ca76\n")
            assert await asyncio.to_thread(_recv_exact, ws, len(b"ping-ca76\n")) == b"ping-ca76\n"
        finally:
            ws.close()

        # The proxy checks the MAC: a changed one gets 401.
        bad_cap = cap.capability[:-1] + ("0" if cap.capability[-1] != "0" else "1")
        bad_code, bad_ws = await asyncio.to_thread(
            _ws_connect,
            TARGET,
            f"/v1alpha/atespaces/{env.atespace}/envs/{env.id}/ports/8888/",
            auth_header=_capability_auth_header(bad_cap),
        )
        try:
            assert bad_code == 401
        finally:
            bad_ws.close()

        await server_proc.signal(Signal.TERM)
        await server_proc.wait()
    finally:
        await env.delete()
    await _wait_until_deleted(env)


def test_fleet_lookahead_warm_pool_lifecycle():
    atespace = os.environ.get("NAMESPACE", "ate-env")
    warm_img = "e2e-warm-base:latest"
    base_tmpl = TEMPLATE or "default-template"
    cfg = FleetConfig(
        backend="substrate",
        endpoint=TARGET,
        tenancy=atespace,
        template=base_tmpl,
        image_templates={warm_img: base_tmpl},
        max_warmpool_replicas=2,
        auth_token=AUTH_TOKEN,
    )
    with SandboxFleet(cfg) as fleet:
        warmer = LookaheadWarmer(fleet, keep_finished=1, fail_fast=True)
        try:
            rep = warmer.add(0, {warm_img: 1}, wait=True)
            assert rep.ok
            assert rep.changes == {warm_img: (0, 1)}
            assert warmer.remaining() == {0: {warm_img: 1}}
            assert fleet.pool_size(warm_img) == 1

            handle = fleet.acquire(
                Task(id=f"warm-task-{uuid.uuid4().hex[:6]}", image=warm_img)
            )
            assert handle.claim_source == "warm_pool"
            assert fleet.pool_size(warm_img) == 0
            assert fleet.acquired_count(warm_img) == 1

            res = handle.exec("echo warm-wake-ok")
            assert res.exit_code == 0
            assert res.stdout == "warm-wake-ok\n"

            fleet.release(handle)
            fin = warmer.finish(0)
            assert fin.ok
            assert warmer.requested == {}
            assert warmer.remaining() == {0: {}}
        finally:
            warmer.close()
        assert fleet.pool_size(warm_img) == 0


async def test_fleet_warm_wait_false_and_wait_pools_ready(client):
    """FL-14/FL-16 E2E: warm_images(wait=False) with warm_create_budget
    followed by wait_pools_ready() waits until every warm environment's
    background suspend finishes, so immediate acquire/exec and teardown do not
    race an in-flight SuspendActor (codes.Aborted)."""
    atespace = os.environ.get("NAMESPACE", "ate-env")
    warm_a = "e2e-warm-wait-false-a:latest"
    warm_b = "e2e-warm-wait-false-b:latest"
    base_tmpl = TEMPLATE or "default-template"
    cfg = FleetConfig(
        backend="substrate",
        endpoint=TARGET,
        tenancy=atespace,
        template=base_tmpl,
        image_templates={warm_a: base_tmpl, warm_b: base_tmpl},
        max_warmpool_replicas=4,
        warm_create_budget=4,
        auth_token=AUTH_TOKEN,
    )
    fleet = SandboxFleet(cfg)
    try:
        await asyncio.to_thread(fleet.warm_images, [warm_a, warm_b], 4, False)
        readiness = await asyncio.to_thread(
            fleet.wait_pools_ready, READY_TIMEOUT, 0.05
        )
        assert readiness == {
            warm_a: PoolReadiness(ready=4, target=4),
            warm_b: PoolReadiness(ready=4, target=4),
        }
        assert all(r.met for r in readiness.values())

        handle = await asyncio.to_thread(
            fleet.acquire,
            Task(id=f"warm-wf-{uuid.uuid4().hex[:6]}", image=warm_a),
        )
        assert handle.claim_source == "warm_pool"
        res = await asyncio.to_thread(handle.exec, "echo wait-pools-ready-ok")
        assert res.exit_code == 0
        assert res.stdout == "wait-pools-ready-ok\n"
        await asyncio.to_thread(fleet.release, handle)

        fleet2 = SandboxFleet(cfg)
        try:
            await asyncio.to_thread(fleet2.warm_images, [warm_a], 6, False)
            r2 = await asyncio.to_thread(
                fleet2.wait_pools_ready, READY_TIMEOUT, 0.05
            )
            assert r2 == {warm_a: PoolReadiness(ready=6, target=6)}
            report = await asyncio.to_thread(fleet2.teardown, True)
            assert report is not None and report.clean
        except EnvError as exc:
            await asyncio.sleep(0.5)
            rep = getattr(exc, "teardown_report", None)
            for aid in getattr(rep, "surviving_ids", ()):
                try:
                    await client.delete(aid, atespace=atespace)
                except NotFoundError:
                    pass
            raise
        finally:
            await asyncio.to_thread(fleet2.close)
    finally:
        try:
            await asyncio.to_thread(fleet.teardown, True)
        finally:
            await asyncio.to_thread(fleet.close)


@pytest.mark.skipif(
    not ROOTFS_IMAGE,
    reason="set ATE_ENV_ROOTFS_IMAGE=repo@sha256:... for the fleet pre-flight test",
)
def test_fleet_preflight_flag_warms_the_nodes_before_the_run():
    """FleetConfig(preflight=True): run() puts the tasks' rootfs image on
    every node of the base template's pools through WarmImage before the
    sliding strategy starts; the template-routed image has no rootfs to warm.
    Needs the global viewer binding (hack/ci/e2e.py applies it)."""
    atespace = os.environ.get("NAMESPACE", "ate-env")
    base_tmpl = TEMPLATE or "default-template"
    fixed_img = "e2e-preflight-fixed:latest"
    cfg = FleetConfig(
        backend="substrate",
        endpoint=TARGET,
        tenancy=atespace,
        template=base_tmpl,
        image_templates={fixed_img: base_tmpl},
        strategy="sliding",
        batch_size=2,
        max_warmpool_replicas=1,
        preflight=True,
        auth_token=AUTH_TOKEN,
    )
    tasks = [
        Task(id=f"pf-{uuid.uuid4().hex[:6]}-a", image=ROOTFS_IMAGE),
        Task(id=f"pf-{uuid.uuid4().hex[:6]}-b", image=ROOTFS_IMAGE),
        Task(id=f"pf-{uuid.uuid4().hex[:6]}-c", image=fixed_img),
    ]

    def process(task, handle):
        res = handle.exec("echo preflight-ok")
        assert res.exit_code == 0
        return res.stdout.strip()

    with SandboxFleet(cfg) as fleet:
        fleet.load_tasks(tasks)
        results = fleet.run(process, concurrency=2)
        coverage = fleet.preflight_coverage
        report = fleet.report
    assert results == ["preflight-ok"] * 3
    assert coverage is not None, "the rootfs image was not warmed"
    assert coverage.complete, coverage.shortfall()
    # One image warmed, over every pool the base template addresses; each
    # domain saw every node it has.
    assert [g.image for g in coverage.goldens] == [ROOTFS_IMAGE]
    assert coverage.domains and all(d.complete and d.nodes_seen for d in coverage.domains)
    assert all(ic.image == ROOTFS_IMAGE for d in coverage.domains for ic in d.images)
    assert coverage.undeleted_probes == []
    summary = report.environment["substrate"]["preflight"]
    assert summary["complete"] is True and summary["run_id"] == coverage.run_id
    assert report.phases["preflight_images"][0] == 1
    assert report.phases["preflight_probe"][0] >= 1
