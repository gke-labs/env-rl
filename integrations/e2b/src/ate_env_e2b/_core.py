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

"""The control plane of both classes, written once as coroutines.

Each coroutine takes a ``Settings`` and plain values, calls ate-env-api's
EnvironmentService through ``ate_env_rl.Client`` and, for envd's ``/health``,
``/init`` and the root check, the port proxy through its own ``httpx`` client.
It returns plain data and raises E2B's public exceptions. Nothing here knows
the SDK's ``Sandbox`` classes: ``AsyncSandbox`` awaits these coroutines, and
``Sandbox`` runs them on a background loop (``_runner``).

Each call has a deadline (``limit``). A gRPC channel belongs to the loop
that made it, thus the clients are kept per running loop.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import datetime
import json
import os
import ssl
import struct
import threading
import time
import uuid
import weakref
from collections.abc import AsyncIterator, Mapping

import grpc
import httpx
from ate_env_rl import (
    Client,
    EgressPolicy,
    EnvError,
    EnvironmentInfo,
    EnvironmentPage,
    EnvironmentStatus,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    RpcError,
    SuspendMode,
)
from e2b import (
    AuthenticationException,
    InvalidArgumentException,
    SandboxException,
    SandboxNotFoundException,
    TimeoutException,
)

from . import _timeout
from ._metadata import PAUSED_STATUSES
from ._network import ALLOW_ALL, Ask
from ._settings import (
    DOC,
    ENV_INTERNET_ACCESS,
    ENV_TLS_CA_FILE,
    ENV_TLS_CLIENT_CERT,
    ENV_TLS_SERVER_NAME,
    INTERNET_ACCESS_ALLOW_ALL,
    Settings,
)

# The deadline of a call without a request_timeout. create, connect and pause
# can pull an image, restore a snapshot or upload one; the others are one RPC,
# and get the SDK's own default.
LONG_TIMEOUT_S = 300.0
SHORT_TIMEOUT_S = 60.0
# How long a cleanup or deadline repair step has of its own: failed create
# cleanup, failed pause restore (E2B-55), and post-resume deadline update (E2B-56).
CLEANUP_TIMEOUT_S = 30.0
# How long one request of the wait for envd's /health has, before the wait
# tries again. /init and the root check have no limit of their own: the
# deadline of the call ends them, as a TimeoutException.
HEALTH_TIMEOUT_S = 30.0
# How long the lookup of the image's user has, when the root check fails.
USER_LOOKUP_TIMEOUT_S = 10.0

PAUSED = frozenset(PAUSED_STATUSES)

# A create that the server refused with one of these made no environment.
_REFUSED_CODES = frozenset({grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.ALREADY_EXISTS})

# The errors of a request to envd that got no answer. httpx passes an alert
# after the TLS 1.3 handshake through as ssl.SSLError: a port proxy that
# refuses the client certificate sends one.
_HTTP_ERRORS = (httpx.TransportError, ssl.SSLError)


def _tls_failure(settings: Settings, env_id: str, e: BaseException) -> SandboxException | None:
    """The error of a TLS failure that trying again does not mend: a server
    certificate that does not verify, or an alert of the server. None for
    another error, also for a connection closed during the handshake."""
    cause: BaseException | None = e
    while cause is not None and not isinstance(cause, ssl.SSLError):
        cause = cause.__cause__ or cause.__context__
    if cause is None or isinstance(cause, ssl.SSLEOFError | ssl.SSLZeroReturnError):
        return None
    return SandboxException(
        f"envd of {env_id}: TLS to {settings.sandbox_url} failed: {cause}. Check "
        f"{ENV_TLS_CA_FILE}, {ENV_TLS_SERVER_NAME} and {ENV_TLS_CLIENT_CERT}; see {DOC}"
    )

# Prints the user of the process: "<uid> <name>".
_WHOAMI = 'echo "$(id -u) $(id -un 2>/dev/null)"'
_monotonic = time.monotonic

_lock = threading.Lock()
# Cached per loop and (target, tls, token, tls_env) with no eviction or close:
# varying the token or SUBSTRATE_ENV_TLS_* in one process keeps each channel
# open for the loop's lifetime, and an in-place cert rotation keeps old creds.
_clients: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[tuple, Client]] = (
    weakref.WeakKeyDictionary()
)
# The features of each server, by endpoint: read once per process when egress,
# labels, or time_to_live depends on them. A failed read is not kept.
_features: dict[tuple[str, bool], frozenset[str]] = {}
_feature_locks: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[tuple[str, bool], asyncio.Lock]
] = weakref.WeakKeyDictionary()
# The server_info() feature that a create with egress_policy needs (#71), the
# one of a server with a default policy for a create without one (#102), and
# the one of SetEnvironmentEgressPolicy's wait that update_network needs.
EGRESS_POLICY_FEATURE = "egress_policy"
DEFAULT_EGRESS_POLICY_FEATURE = "default_egress_policy"
EGRESS_POLICY_WAIT_FEATURE = "egress_policy_wait"
LABELS_FEATURE = "labels"
TIME_TO_LIVE_FEATURE = "time_to_live"
# Whether this process made a client or a background loop, and whether it is
# a child of os.fork() of a process that had.
_used = False
_forked = False


def _after_fork_in_child() -> None:
    global _lock, _forked
    _lock, _forked = threading.Lock(), _used


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)


def use() -> None:
    """Marks the process as a user of gRPC's asyncio API; raises in a forked child.

    gRPC's asyncio channels and the background loop do not survive os.fork():
    a call in the child would wait with no end. It fails at once instead.
    """
    global _used
    if _forked:
        raise SandboxException(
            "this process is a child of os.fork(), and its parent had used ate_env_e2b before "
            "the fork: the gRPC channels do not work here. Make the first call after the fork, "
            f"or start the workers with the spawn or forkserver method; see {DOC}"
        )
    _used = True


def limit(request_timeout: float | None, default: float) -> float:
    """The deadline of one call, in seconds.

    ``None`` is the default of the call. E2B's ``0`` means no timeout; here
    each call has a deadline, thus ``0`` is the longest one, 300 s.
    """
    if request_timeout is None:
        return default
    if request_timeout < 0:
        raise InvalidArgumentException(f"request_timeout={request_timeout!r}: want 0 or more")
    return float(request_timeout) or LONG_TIMEOUT_S


def _client(settings: Settings) -> Client:
    """The client of the running loop for one endpoint and token."""
    use()
    loop = asyncio.get_running_loop()
    key = (settings.target, settings.tls, settings.token, settings.tls_env)
    with _lock:
        clients = _clients.setdefault(loop, {})
        if key not in clients:
            # The client opens the channel itself and keeps its auth and trace
            # interceptors. For https:// it reads SUBSTRATE_ENV_TLS_CA_FILE,
            # SUBSTRATE_ENV_TLS_SERVER_NAME and SUBSTRATE_ENV_TLS_CLIENT_CERT
            # here; Settings.from_env checks the variables before any call.
            try:
                clients[key] = Client(settings.endpoint, auth_token=settings.token)
            except ValueError as e:
                raise InvalidArgumentException(f"{e}; see {DOC}") from e
        return clients[key]


@contextlib.contextmanager
def _mapped():
    """Maps the client's errors to E2B's."""
    try:
        yield
    except NotFoundError as e:
        raise SandboxNotFoundException(str(e)) from e
    except InvalidArgumentError as e:
        raise InvalidArgumentException(str(e)) from e
    except PermissionDeniedError as e:
        raise AuthenticationException(str(e)) from e
    except RpcError as e:
        if e.code is grpc.StatusCode.UNAUTHENTICATED:
            raise AuthenticationException(str(e)) from e
        raise SandboxException(str(e)) from e
    except EnvError as e:
        raise SandboxException(str(e)) from e


@contextlib.asynccontextmanager
async def _deadline(seconds: float, what: str) -> AsyncIterator[list[str]]:
    """The deadline of one call. Yields a list: its last entry, when there is
    one, says in the error how far the call came."""
    progress: list[str] = []
    try:
        async with asyncio.timeout(seconds):
            with _mapped():
                yield progress
    except TimeoutError as e:
        raise TimeoutException(
            f"{what} did not end within {seconds:g}s"
            + (f": {progress[-1]}" if progress else "")
            + f" (request_timeout; see {DOC})"
        ) from e


def _http(settings: Settings, env_id: str) -> httpx.AsyncClient:
    """envd of one environment, through the port proxy.

    The TLS context comes from ``tls_context_from_env(settings.sandbox_url)``:
    for an ``https://`` ``sandbox_url`` it reads ``SUBSTRATE_ENV_TLS_*`` (or
    verifies against Python's default store when none is set), and for
    ``http://`` it is plaintext.
    """
    return httpx.AsyncClient(
        base_url=settings.sandbox_url,
        headers=settings.proxy_headers(env_id),
        timeout=HEALTH_TIMEOUT_S,
        verify=settings.ssl_context() or True,
    )


async def _get(settings: Settings, env_id: str) -> EnvironmentInfo:
    return await _client(settings).get(env_id, atespace=settings.atespace)


async def _serving(settings: Settings, env_id: str) -> EnvironmentInfo:
    """An environment that can still serve; raises for the rest."""
    info = await _get(settings, env_id)
    if info.status is EnvironmentStatus.DELETING:
        raise SandboxNotFoundException(f"environment {env_id} is being deleted")
    if info.status is EnvironmentStatus.CRASHED:
        raise SandboxException(f"environment {env_id} has crashed; kill it and create a new one")
    return info


async def _wait_ready(
    http: httpx.AsyncClient, settings: Settings, env_id: str, progress: list[str]
) -> None:
    """Waits for envd's /health through the port proxy, until the deadline of the caller.

    The request also wakes a suspended environment. The proxy answers 503
    while the environment wakes (a proxy that knows the wake-wait header holds
    the request instead), and passes the router's 5xx through when the router
    has no answer yet; those and connection errors are tried again. A 404 is
    tried again only while the control plane still has the environment. The
    caller token refused (401, 403), a crashed environment (410) and a TLS
    failure that trying again does not mend end the wait at once.
    """
    while True:
        hint = ""
        try:
            response = await http.get("/health")
            if response.is_success:
                return
            last = f"{response.status_code} {response.text.strip()}"
            if response.status_code in (401, 403):
                raise AuthenticationException(f"envd of {env_id}: {last}")
            if response.status_code == 410:
                raise SandboxException(f"envd of {env_id}: {last}")
            if response.status_code == 404:
                await _serving(settings, env_id)  # raises when the environment is gone
        except _HTTP_ERRORS as e:
            if failure := _tls_failure(settings, env_id, e):
                raise failure from e
            last = f"{type(e).__name__}: {e}"
            if settings.sandbox_url.startswith("https://"):
                hint = (
                    f"; check {ENV_TLS_CA_FILE}, {ENV_TLS_SERVER_NAME} and {ENV_TLS_CLIENT_CERT}"
                )
        progress.append(f"envd's /health answered last: {last}{hint}")
        await asyncio.sleep(0.5)


async def _init(http: httpx.AsyncClient, env_id: str, envs: Mapping[str, str]) -> None:
    """Gives envd the environment variables of the sandbox."""
    try:
        response = await http.post("/init", json={"envVars": dict(envs)}, timeout=None)
    except _HTTP_ERRORS as e:
        raise SandboxException(
            f"envd of {env_id} did not answer /init: {type(e).__name__}: {e}"
        ) from e
    if not response.is_success:
        raise SandboxException(
            f"envd of {env_id} refused /init: {response.status_code} {response.text.strip()}"
        )


async def _envd_whoami(http: httpx.AsyncClient) -> tuple[str | None, str]:
    """Starts one process through envd; returns its output, or None and the error."""
    payload = json.dumps({"process": {"cmd": "/bin/sh", "args": ["-c", _WHOAMI]}}).encode()
    try:
        response = await http.post(
            "/process.Process/Start",
            content=struct.pack(">BI", 0, len(payload)) + payload,
            headers={"Content-Type": "application/connect+json", "Connect-Protocol-Version": "1"},
            timeout=None,
        )
    except _HTTP_ERRORS as e:
        return None, f"{type(e).__name__}: {e}"
    body = response.content
    if not response.is_success:
        return None, f"{response.status_code} {response.text.strip()}"
    out, pos = b"", 0
    try:
        while pos + 5 <= len(body):
            flags, size = struct.unpack(">BI", body[pos : pos + 5])
            frame = json.loads(body[pos + 5 : pos + 5 + size] or b"{}")
            pos += 5 + size
            if flags & 0x02:  # the end of the stream
                if "error" in frame:
                    return None, str(frame["error"].get("message") or frame["error"])
                break
            data = frame.get("event", {}).get("data", {})
            out += base64.b64decode(data.get("stdout", ""))
    except (ValueError, AttributeError, struct.error) as e:
        return None, f"an answer that is not envd's: {type(e).__name__}: {e}"
    return out.decode(errors="replace").strip(), ""


def _user(whoami: str) -> tuple[str, str] | None:
    """("1000", "1000 (node)") from "1000 node"; None when it is no such line."""
    uid, _, name = whoami.partition(" ")
    if not uid.isdigit():
        return None
    return uid, f"{uid} ({name.strip()})" if name.strip() else uid


async def _require_root(
    http: httpx.AsyncClient, settings: Settings, env_id: str, image: str
) -> None:
    """Refuses an image that does not run as root: one process start through envd.

    envd sets the user of each process it starts. In an image whose user is
    not root it has no capability to do that, and in a template without
    SETUID and SETGID root has none either: the start fails, and so would each
    command and PTY of the program. Only then a second call asks the guest
    for the user of the image, to name it.
    """
    whoami, error = await _envd_whoami(http)
    user = _user(whoami) if whoami is not None else None
    if user is not None and user[0] == "0":
        return
    if user is None:
        error = error or f"the process printed {whoami!r}"
        with contextlib.suppress(Exception):
            async with asyncio.timeout(USER_LOOKUP_TIMEOUT_S):
                env = _client(settings).env(env_id, atespace=settings.atespace)
                user = _user((await env.shell(_WHOAMI)).stdout.strip())
    if user is not None and user[0] != "0":
        raise SandboxException(
            f"{image} runs as user {user[1]}, not as root: an E2B sandbox on ate-env needs an "
            f"image that runs as root, because envd cannot start a command in an image whose "
            f"USER is not root at this Substrate version"
            + (f" (envd: {error})" if error else "")
            + f"; see {DOC} (environment {env_id})"
        )
    raise SandboxException(
        f"envd of {env_id} ({image}) cannot start a process: {error}. The image must run as "
        f"root, on a template with the capabilities of the base template; see {DOC}"
    )


def _made_nothing(rpc: asyncio.Future) -> bool:
    """Whether the create ended with an answer that says no environment was made."""
    if not rpc.done() or rpc.cancelled() or rpc.exception() is None:
        return False
    e = rpc.exception()
    if isinstance(e, InvalidArgumentError | PermissionDeniedError | NotFoundError):
        return True
    return isinstance(e, RpcError) and e.code in _REFUSED_CODES


def _append_note(error: BaseException, text: str) -> None:
    """Attaches ``text`` to ``error``: in ``args[0]`` for Exceptions, else as a note."""
    if isinstance(error, Exception) and error.args and isinstance(error.args[0], str):
        error.args = (f"{error.args[0]}. {text}", *error.args[1:])
    else:
        error.add_note(text)


def _ends_sooner(expire_time: datetime.datetime, seconds: int) -> bool:
    """Whether ``expire_time`` ends before now (program clock) plus ``seconds``."""
    return expire_time < datetime.datetime.now(datetime.UTC) + datetime.timedelta(seconds=seconds)


async def discard(
    settings: Settings, env_id: str, error: BaseException, rpc: asyncio.Future | None = None
) -> bool:
    """Deletes the environment of a failed create; says so on the error when it cannot.

    A create that is still in flight (rpc) is awaited first: a delete that
    arrives before it would find nothing, and the environment would remain.
    Returns True when ``delete`` answered ``NotFound`` (the environment was
    already gone).
    """
    try:
        async with asyncio.timeout(CLEANUP_TIMEOUT_S):
            if rpc is not None and not rpc.done():
                await asyncio.wait([rpc])
            if rpc is not None and _made_nothing(rpc):
                return False
            try:
                await _client(settings).delete(env_id, atespace=settings.atespace)
            except NotFoundError:
                return True
            return False
    except BaseException as e:
        if rpc is not None:
            rpc.cancel()
        note = (
            f"The environment {env_id} in atespace {settings.atespace} may remain: "
            f"its cleanup failed: {type(e).__name__}: {e}"
        )
        _append_note(error, note)
        return False


def _feature_lock(key: tuple[str, bool]) -> asyncio.Lock:
    """Per-loop lock so concurrent cold calls share one GetServerInfo RPC."""
    loop = asyncio.get_running_loop()
    with _lock:
        locks = _feature_locks.setdefault(loop, {})
        lock = locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            locks[key] = lock
        return lock


async def _server_features(settings: Settings) -> frozenset[str]:
    """The features of the server, read once per process and endpoint.

    A server from before GetServerInfo lists none.
    """
    key = (settings.target, settings.tls)
    with _lock:
        known = _features.get(key)
    if known is not None:
        return known
    async with _feature_lock(key):
        with _lock:
            known = _features.get(key)
        if known is not None:
            return known
        try:
            features = frozenset((await _client(settings).server_info()).features)
        except RpcError as e:
            if e.code is not grpc.StatusCode.UNIMPLEMENTED:
                raise
            features = frozenset()
        with _lock:
            _features[key] = features
        return features


async def _has_time_to_live(settings: Settings) -> bool:
    """Whether GetServerInfo lists ``time_to_live``."""
    return TIME_TO_LIVE_FEATURE in await _server_features(settings)


async def _egress_policy(settings: Settings, egress: EgressPolicy | Ask) -> EgressPolicy | None:
    """The egress_policy of the create; None sends none.

    A server with a default policy applies it to a create without one. Else
    SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all sends the allow-all policy.
    Else a create with neither argument sends none (Substrate denies all
    egress), and allow_internet_access=True is refused.
    """
    if egress is Ask.DEFAULT and not settings.allow_all:
        return None
    features = await _server_features(settings)
    if isinstance(egress, Ask):
        if DEFAULT_EGRESS_POLICY_FEATURE in features:
            return None
        if not settings.allow_all:
            raise SandboxException(
                f"create(allow_internet_access=True) needs an ate-env-api that lists the feature "
                f"{DEFAULT_EGRESS_POLICY_FEATURE!r} (--default-egress-policy-file), or "
                f"{ENV_INTERNET_ACCESS}={INTERNET_ACCESS_ALLOW_ALL} for HTTP on port 80 and TLS "
                f"on port 443 to every host; {settings.target} lists "
                f"{sorted(features) or 'none'}. See {DOC}"
            )
        egress = ALLOW_ALL
    if EGRESS_POLICY_FEATURE not in features:
        raise SandboxException(
            f"this create needs an egress policy, and {settings.target} does not list the feature "
            f"{EGRESS_POLICY_FEATURE!r} (it lists {sorted(features) or 'none'}): upgrade "
            f"ate-env-api; see {DOC}"
        )
    return egress


async def _require_labels(settings: Settings, what: str) -> None:
    """Requires GetServerInfo to list the labels capability."""
    features = await _server_features(settings)
    if LABELS_FEATURE not in features:
        raise SandboxException(
            f"{what} needs an ate-env-api that lists the feature {LABELS_FEATURE!r} "
            f"(--environment-store=configmaps), and {settings.target} lists "
            f"{sorted(features) or 'none'}: upgrade or enable the environment store; see {DOC}"
        )


async def create(
    settings: Settings,
    template: str | None,
    envs: Mapping[str, str] | None,
    request_timeout: float | None,
    egress: EgressPolicy | Ask,
    labels: Mapping[str, str] | None = None,
    timeout: int | None = None,
    caller: _timeout.CallerLocation = _timeout.UNKNOWN_CALLER,
) -> str:
    """Creates an environment that envd serves as root; returns its id.

    ``egress`` is the policy of ``_network.plan``. A failure after the create
    request left, also a cancellation or the deadline, deletes the
    environment. A failure before it creates nothing.
    """
    template_name, rootfs_image = settings.resolve_template(template)
    seconds = limit(request_timeout, LONG_TIMEOUT_S)
    env_id = f"e2b-{uuid.uuid4().hex[:12]}"
    rpc: asyncio.Future | None = None
    ttl: int | None = None
    created = False
    req_started = 0.0
    try:
        async with _deadline(seconds, f"the create of environment {env_id}") as progress:
            egress_policy = await _egress_policy(settings, egress)
            if labels:
                await _require_labels(settings, "create(metadata=...)")
            if timeout is not None:
                if await _has_time_to_live(settings):
                    ttl = timeout
                else:
                    _timeout.warn_timeout(timeout, caller)
            req_started = _monotonic()
            rpc = asyncio.ensure_future(
                _client(settings).create(
                    env_id,
                    atespace=settings.atespace,
                    template_name=template_name,
                    rootfs_image=rootfs_image,
                    time_to_live=ttl,
                    egress_policy=egress_policy,
                    labels=labels,
                )
            )
            # Shielded: the deadline or a cancellation must not hide a create
            # that the server still completes.
            await asyncio.shield(rpc)
            created = True
            async with _http(settings, env_id) as http:
                await _wait_ready(http, settings, env_id, progress)
                if envs:
                    await _init(http, env_id, envs)
                image = f"image {rootfs_image}" if rootfs_image else f"template {template_name}"
                await _require_root(http, settings, env_id, image)
    except BaseException as e:
        failed_at = _monotonic()
        env_gone = isinstance(e, SandboxNotFoundException)
        if rpc is not None:
            env_gone = (await discard(settings, env_id, e, rpc)) or env_gone
        if ttl is not None and created and env_gone and (failed_at - req_started) >= ttl:
            _append_note(
                e,
                f"The timeout of {ttl} s counts from the create and can have ended "
                f"sandbox {env_id}",
            )
        raise
    return env_id


async def _apply_post_resume_deadline(
    settings: Settings, env_id: str, target_s: int, *, only_if_set: bool
) -> None:
    """Reads status/deadline after resume and extends if needed, under its own 30 s budget."""
    crashed = False
    try:
        async with asyncio.timeout(CLEANUP_TIMEOUT_S):
            with _mapped():
                second = await _get(settings, env_id)
                if second.status is EnvironmentStatus.DELETING:
                    raise SandboxNotFoundException(f"environment {env_id} is being deleted")
                if second.status is EnvironmentStatus.CRASHED:
                    crashed = True
                    raise SandboxException(
                        f"environment {env_id} has crashed; kill it and create a new one"
                    )
                if second.status in PAUSED:
                    return
                if only_if_set and second.expire_time is None:
                    return
                if second.expire_time is None or _ends_sooner(second.expire_time, target_s):
                    await _client(settings).set_time_to_live(
                        env_id, target_s, atespace=settings.atespace
                    )
    except TimeoutError as e:
        raise TimeoutException(
            f"the post-resume deadline read and write of {env_id} did not end within "
            f"{CLEANUP_TIMEOUT_S:g}s: sandbox {env_id} is resumed and can run without the new "
            f"deadline; set_timeout sets it; see {DOC}"
        ) from e
    except SandboxNotFoundException:
        raise
    except BaseException as e:
        if crashed:
            raise
        _append_note(
            e,
            f"Sandbox {env_id} is resumed and can run without the new deadline; "
            "set_timeout sets it",
        )
        raise


async def resume(
    settings: Settings,
    env_id: str,
    request_timeout: float | None,
    *,
    timeout: int | None = None,
    create_timeout: int | None = None,
    caller: _timeout.CallerLocation = _timeout.UNKNOWN_CALLER,
) -> None:
    """Wakes a suspended environment, waits for envd, and applies group T deadline rules.

    A missing or crashed environment is an error at once, not a long wait.
    """
    seconds = limit(request_timeout, LONG_TIMEOUT_S)
    post_resume_target: int | None = None
    post_resume_only_if_set = False
    had_no_deadline = False
    phase = "init"
    try:
        async with _deadline(seconds, f"the connect to environment {env_id}") as progress:
            if timeout is not None:
                has_ttl = await _has_time_to_live(settings)
                if not has_ttl:
                    _timeout.warn_timeout(timeout, caller)
                    await _serving(settings, env_id)
                    async with _http(settings, env_id) as http:
                        await _wait_ready(http, settings, env_id, progress)
                    return
                info = await _serving(settings, env_id)
            else:
                info = await _serving(settings, env_id)
                is_paused = info.status in PAUSED
                if info.expire_time is None and not (is_paused and create_timeout is not None):
                    # E2B-59: no deadline can move, so skip GetServerInfo and any post-resume call.
                    async with _http(settings, env_id) as http:
                        await _wait_ready(http, settings, env_id, progress)
                    return
                has_ttl = await _has_time_to_live(settings)
                if not has_ttl:
                    async with _http(settings, env_id) as http:
                        await _wait_ready(http, settings, env_id, progress)
                    return

            is_paused = info.status in PAUSED
            if timeout is not None:
                target_s = timeout
            elif is_paused and create_timeout is not None:
                target_s = max(create_timeout, _timeout.AUTO_RESUME_FLOOR_S)
            else:
                target_s = _timeout.AUTO_RESUME_FLOOR_S

            if not is_paused:
                # E2B-57 / E2B-59: running sandbox, extend-only before waiting for envd.
                if info.expire_time is not None and _ends_sooner(info.expire_time, target_s):
                    await _client(settings).set_time_to_live(
                        env_id, target_s, atespace=settings.atespace
                    )
                async with _http(settings, env_id) as http:
                    await _wait_ready(http, settings, env_id, progress)
                return

            # Paused sandbox (E2B-56, E2B-58, E2B-59, E2B-60).
            if info.expire_time is not None and _ends_sooner(info.expire_time, target_s):
                await _client(settings).set_time_to_live(
                    env_id, target_s, atespace=settings.atespace
                )
            had_no_deadline = info.expire_time is None
            phase = "wake"
            async with _http(settings, env_id) as http:
                await _wait_ready(http, settings, env_id, progress)
            post_resume_target = target_s
            post_resume_only_if_set = timeout is None and create_timeout is None
    except BaseException as e:
        if (
            phase == "wake"
            and had_no_deadline
            and isinstance(e, TimeoutException | asyncio.CancelledError)
        ):
            _append_note(
                e,
                f"Sandbox {env_id} can still wake and run with no deadline; set_timeout sets one",
            )
        raise

    if post_resume_target is not None:
        await _apply_post_resume_deadline(
            settings, env_id, post_resume_target, only_if_set=post_resume_only_if_set
        )


async def set_timeout(
    settings: Settings,
    env_id: str,
    timeout: int,
    request_timeout: float | None,
    *,
    caller: _timeout.CallerLocation = _timeout.UNKNOWN_CALLER,
) -> None:
    """Sets the environment's deadline to now plus ``timeout`` seconds (E2B-53, E2B-63)."""
    async with _deadline(limit(request_timeout, SHORT_TIMEOUT_S), f"the set_timeout of {env_id}"):
        if not await _has_time_to_live(settings):
            _timeout.warn_timeout(timeout, caller)
            return
        await _client(settings).set_time_to_live(env_id, timeout, atespace=settings.atespace)


async def info(settings: Settings, env_id: str, request_timeout: float | None) -> EnvironmentInfo:
    """The environment; raises for one that is gone or crashed."""
    async with _deadline(limit(request_timeout, SHORT_TIMEOUT_S), f"the read of {env_id}"):
        return await _serving(settings, env_id)


async def list_environments(
    settings: Settings,
    request_timeout: float | None,
    *,
    page_size: int,
    page_token: str,
    statuses: tuple[EnvironmentStatus, ...],
    label_selector: Mapping[str, str] | None,
) -> EnvironmentPage:
    """Reads one page of environments in settings.atespace."""
    seconds = limit(request_timeout, SHORT_TIMEOUT_S)
    async with _deadline(seconds, "the list of sandboxes") as progress:
        try:
            if label_selector:
                progress.append("reading server features")
                await _require_labels(settings, "list(query=SandboxQuery(metadata=...))")
            progress.append(f"listing sandboxes in atespace {settings.atespace!r}")
            return await _client(settings).list_environments(
                atespace=settings.atespace,
                page_size=page_size,
                page_token=page_token,
                statuses=statuses,
                label_selector=label_selector,
            )
        except RpcError as e:
            if e.code is grpc.StatusCode.DEADLINE_EXCEEDED:
                raise TimeoutException(f"the list of sandboxes timed out: {e}; see {DOC}") from e
            raise


async def is_running(settings: Settings, env_id: str, request_timeout: float | None) -> bool:
    """Whether the environment runs and envd answers.

    Reads the status first, thus it never wakes a suspended environment.
    """
    async with _deadline(limit(request_timeout, SHORT_TIMEOUT_S), f"the check of {env_id}"):
        try:
            if (await _get(settings, env_id)).status is not EnvironmentStatus.RUNNING:
                return False
        except NotFoundError:
            return False
        try:
            async with _http(settings, env_id) as http:
                response = await http.get("/health")
        except _HTTP_ERRORS as e:
            # A TLS setup that fails is a wrong setup, as a refused token is.
            if failure := _tls_failure(settings, env_id, e):
                raise failure from e
            return False
        if response.status_code in (401, 403):
            # A refused caller token is a wrong setup, not a stopped sandbox.
            raise AuthenticationException(
                f"envd of {env_id}: {response.status_code} {response.text.strip()}"
            )
        return response.is_success


async def _restore_deadline(
    settings: Settings, env_id: str, old_deadline: datetime.datetime, error: BaseException
) -> None:
    """Best-effort restore of ``old_deadline`` after a failed suspend, with 30 s of its own."""
    try:
        async with asyncio.timeout(CLEANUP_TIMEOUT_S):
            try:
                second = await _get(settings, env_id)
            except NotFoundError:
                return
            if second.status is EnvironmentStatus.DELETING:
                return
            if second.status in PAUSED:
                _append_note(
                    error,
                    f"Sandbox {env_id} is in state {second.status.name} and pause() removed its "
                    f"deadline ({old_deadline.isoformat()})",
                )
                return
            if second.expire_time is not None and second.expire_time != old_deadline:
                _append_note(
                    error,
                    f"pause() did not restore the old deadline ({old_deadline.isoformat()}) "
                    f"because the read showed another deadline ({second.expire_time.isoformat()}); "
                    "get_info shows the current state",
                )
                return
            remaining = (old_deadline - datetime.datetime.now(datetime.UTC)).total_seconds()
            clamped = remaining < 1.0
            ttl_s = 1.0 if clamped else remaining
            try:
                await _client(settings).set_time_to_live(env_id, ttl_s, atespace=settings.atespace)
            except NotFoundError:
                return
            if clamped:
                _append_note(
                    error,
                    f"The old deadline ({old_deadline.isoformat()}) passed or has less than 1 s "
                    f"left and sandbox {env_id} expires in 1 s",
                )
    except BaseException as restore_err:
        reason = (
            f"{type(restore_err).__name__}: {restore_err}"
            if str(restore_err)
            else type(restore_err).__name__
        )
        _append_note(
            error,
            f"Sandbox {env_id} can run with no deadline (failed to restore previous deadline "
            f"{old_deadline.isoformat()}: {reason}); set_timeout sets one",
        )


async def pause(settings: Settings, env_id: str, request_timeout: float | None) -> bool:
    """Suspends the environment durably; False when it is already suspended (E2B-54, E2B-55)."""
    phase = "init"
    old_deadline: datetime.datetime | None = None
    try:
        async with _deadline(limit(request_timeout, LONG_TIMEOUT_S), f"the pause of {env_id}"):
            info = await _serving(settings, env_id)
            has_ttl = await _has_time_to_live(settings)
            if not has_ttl:
                if info.status in PAUSED:
                    return False
                await _client(settings).suspend(
                    env_id, atespace=settings.atespace, mode=SuspendMode.DURABLE
                )
                return True
            old_deadline = info.expire_time
            if info.status in PAUSED:
                phase = "remove_paused"
                await _client(settings).set_time_to_live(env_id, 0, atespace=settings.atespace)
                return False
            phase = "remove_running"
            await _client(settings).set_time_to_live(env_id, 0, atespace=settings.atespace)
            phase = "suspend"
            await _client(settings).suspend(
                env_id, atespace=settings.atespace, mode=SuspendMode.DURABLE
            )
            return True
    except BaseException as e:
        if (
            phase == "remove_paused"
            and old_deadline is not None
            and not isinstance(e, SandboxNotFoundException)
        ):
            _append_note(
                e,
                f"Sandbox {env_id} is paused and its deadline ({old_deadline.isoformat()}) can "
                "still run; another pause() removes it",
            )
        elif (
            phase == "remove_running"
            and old_deadline is not None
            and not isinstance(e, SandboxNotFoundException)
        ):
            _append_note(
                e,
                f"Sandbox {env_id} can run with no deadline (previous deadline "
                f"{old_deadline.isoformat()} may have been removed while the answer was lost); "
                "set_timeout sets one",
            )
        elif (
            phase == "suspend"
            and old_deadline is not None
            and not isinstance(e, SandboxNotFoundException)
        ):
            await _restore_deadline(settings, env_id, old_deadline, e)
        raise


async def _update_policy(settings: Settings, egress: EgressPolicy | Ask) -> EgressPolicy:
    """The policy that update_network sends; raises when the server or the setting cannot take it.

    An explicit allow-all shape sends the allow-all policy only with
    SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all on a server without a default:
    no RPC restores a server default, and these shapes do not replace one.
    An explicit "*" in allow_out is a policy of plan_update, not one of these.
    """
    if egress is Ask.UPDATE_ALLOW_ALL and not settings.allow_all:
        raise SandboxException(
            f"update_network with an allow-all network needs "
            f"{ENV_INTERNET_ACCESS}={INTERNET_ACCESS_ALLOW_ALL}, on a server without the feature "
            f"{DEFAULT_EGRESS_POLICY_FEATURE!r}: no call restores the server default; see {DOC}"
        )
    features = await _server_features(settings)
    if EGRESS_POLICY_WAIT_FEATURE not in features:
        raise SandboxException(
            f"update_network needs an ate-env-api that lists the feature "
            f"{EGRESS_POLICY_WAIT_FEATURE!r}, and {settings.target} lists "
            f"{sorted(features) or 'none'}: upgrade ate-env-api, then restart this program, "
            f"which read the features once; see {DOC}"
        )
    if egress is Ask.UPDATE_ALLOW_ALL:
        if DEFAULT_EGRESS_POLICY_FEATURE in features:
            raise SandboxException(
                f"update_network with an allow-all network on {settings.target}, which lists the "
                f"feature {DEFAULT_EGRESS_POLICY_FEATURE!r}: no call restores the server default, "
                f"and {ENV_INTERNET_ACCESS}={INTERNET_ACCESS_ALLOW_ALL} does not replace it; "
                f"see {DOC}"
            )
        return ALLOW_ALL
    return egress


async def update_network(
    settings: Settings, env_id: str, request_timeout: float | None, egress: EgressPolicy | Ask
) -> None:
    """Replaces the egress policy of the environment and waits for its enforcement.

    ``egress`` is the policy of ``_network.plan_update``. The deadline of the
    call is the gRPC deadline of SetEnvironmentEgressPolicy, thus the server
    ends its wait 1 s before it, with a message that says the policy is
    written. The policy is written only when the message says so: a deadline
    of this side says nothing about the write. It does not wake a suspended
    environment.
    """
    seconds = limit(request_timeout, SHORT_TIMEOUT_S)
    loop = asyncio.get_running_loop()
    end = loop.time() + seconds
    what = f"the update_network of {env_id}"
    async with _deadline(seconds, what):
        policy = await _update_policy(settings, egress)
    with _mapped():
        try:
            await _client(settings).set_egress_policy(
                env_id,
                policy,
                atespace=settings.atespace,
                wait=True,
                timeout=max(end - loop.time(), 0.0),
            )
        except RpcError as e:
            if e.code is not grpc.StatusCode.DEADLINE_EXCEEDED:
                raise
            # The server's message says that the policy is written. A deadline
            # of this side carries no such message.
            raise TimeoutException(
                f"{what} did not end within {seconds:g}s: {e}"
                + ("" if "is written" in str(e) else "; the policy may or may not be written")
                + f" (request_timeout; see {DOC})"
            ) from e


async def kill(settings: Settings, env_id: str, request_timeout: float | None) -> bool:
    """Deletes the environment; False when it was already gone."""
    async with _deadline(limit(request_timeout, SHORT_TIMEOUT_S), f"the kill of {env_id}"):
        try:
            await _client(settings).delete(env_id, atespace=settings.atespace)
        except NotFoundError:
            return False
        return True
