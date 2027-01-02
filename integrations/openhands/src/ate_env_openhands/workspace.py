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

"""An OpenHands remote workspace on an ate-env environment.

The environment runs an unmodified task image. A base template mounts the
OpenHands agent-server into it as a runtime layer, and the guest starts the
agent-server next to itself (see this package's README and ``layer/``).
ate-env-api's port proxy forwards ``/v1alpha/atespaces/<a>/envs/<id>/ports/<p>/...``
to that port in the environment, so the proxy URL is the workspace host: the
SDK appends its ``/api/...`` paths to it, and ``RemoteConversation`` builds
its event WebSocket from it. With a bearer token (``api_token``,
``api_token_file``, or ``SUBSTRATE_ENV_AUTH_TOKEN*``), each request carries it
in ``X-Env-Authorization``, which ate-env-api checks and removes before it
forwards the request. The SDK opens the event WebSocket without extra headers
and drops the host's query string, but keeps its user info, which the
WebSocket client sends as ``Authorization: Basic``. Thus with a caller
credential the host carries a port capability in its user info. A server that
lists ``port_capability_mint`` mints it for the caller's principal, for a
bearer token or a client certificate. On an older server it is a v1
capability: an HMAC of this environment port and an expiry, keyed with the
bearer token. ate-env-api accepts it on WebSocket upgrades only and never
forwards it; the token itself is never in a URL. Only
the event WebSocket uses the user info: the REST client gets the host without
it and never sends the capability, and ``repr``, dumps, errors and the known
loggers mask it.

Mirrors ``openhands.workspace.AgentSandboxWorkspace``: same lifecycle order
(create, health wait, parent init; clean up on any failure after create),
``pause()`` / ``resume()``, ``__exit__`` then ``cleanup()``, idempotent
``cleanup()``. The agent-sandbox warm pool maps to ``template``; the task
image, which agent-sandbox fixes in its SandboxTemplate, is a field here.

An ``https://`` proxy URL means TLS with ``ate_env_rl.tls_context_from_env``,
except for the SDK's event WebSocket (see the README's Limits).
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime
import hashlib
import hmac
import json
import logging
import math
import os
import re
import secrets
import shlex
import ssl
import stat
import sys
import threading
import time
import weakref
from collections.abc import Callable, Coroutine, Iterator, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

import grpc
import httpx
from ate_env_rl import (
    AuthTokenSource,
    EnvError,
    EnvironmentStatus,
    GuestProbe,
    InfrastructureError,
    NotFoundError,
    RpcError,
    SandboxLostError,
    SandboxStartError,
    SandboxUnavailableError,
    resolve_auth_token_source,
    tls_context_from_env,
)
from ate_env_rl.errors import (
    START_FAILURE_CRASHED,
    FailedPreconditionError,
    InvalidArgumentError,
    PermissionDeniedError,
)
from openhands.sdk.logger import get_logger
from openhands.sdk.workspace import RemoteWorkspace
from pydantic import Field, PrivateAttr, field_serializer, field_validator

from . import _runtime

if TYPE_CHECKING:
    from openhands.sdk.secret import LookupSecret
    from openhands.sdk.workspace.repo import CloneResult, RepoSource

logger = get_logger(__name__)

DEFAULT_ATESPACE = "ate-env"

# The ate_env_rl variable of the client certificate (see tls_context_from_env).
_TLS_CLIENT_CERT_ENV = "SUBSTRATE_ENV_TLS_CLIENT_CERT"

# The port proxy reads the caller's ate-env-api credential from this header
# and does not forward it, so the agent-server's own credentials stay apart.
ENV_AUTHORIZATION_HEADER = "X-Env-Authorization"

# The user of the port capability in the host's user info (see
# port_capability), and the latest expiry ate-env-api accepts.
CAPABILITY_USER = "ate-env-capability"
MAX_CAPABILITY_TTL = 7 * 24 * 3600.0
# The GetServerInfo feature of an ate-env-api that mints port capabilities.
PORT_CAPABILITY_MINT = "port_capability_mint"
# ws_capability_ttl stays this far below the maximum, because the proxy checks
# the expiry against its own clock and a client clock can run ahead.
CAPABILITY_CLOCK_MARGIN = 300.0

# Deadline for get, suspend and delete, so that cleanup() cannot block forever.
CALL_TIMEOUT = 30.0

# After a create that failed on this side, how long a delete retries NotFound:
# the server can still be creating the environment.
ORPHAN_DELETE_WINDOW = 10.0

# The agent-server's rule for secret names (openhands-agent-server 1.55.0).
_SECRET_NAME = re.compile(r"[a-zA-Z][a-zA-Z0-9_]{0,63}")

# Create failures after which the environment can exist on the server.
_AMBIGUOUS_CODES = {
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.UNKNOWN,
    grpc.StatusCode.INTERNAL,
    grpc.StatusCode.CANCELLED,
    grpc.StatusCode.ABORTED,
}


# ate-env-api's port proxy names the actor state of an environment that will
# not wake in this header: 410 Gone with CRASHED for a crashed one, 404 with
# DELETING for one that is being deleted.
ENV_STATE_HEADER = "X-Env-State"

# While the health wait retries, how often it also reads the environment's
# state over gRPC, so that a crashed environment stops the wait even when the
# port proxy passes the router's 503 unchanged.
STATE_CHECK_INTERVAL = 5.0
# Deadline of that read, or the time left in the wait if less (at least 1 s).
# Also bounds the liveness probe on ambiguous HTTP responses (OH-30), above
# the server's 3 s ProbeRunningBudget.
STATE_READ_TIMEOUT = 5.0
# Deadline of the liveness probe in AteEnvWorkspace.alive (OH-28).
ALIVE_PROBE_TIMEOUT = 5.0
# Deadline of the initial identity probe after the first health wait (OH-29).
START_PROBE_TIMEOUT = 10.0
# Adaptive retry backoff schedule in seconds for _wait_for_health (OH-44).
ATTACH_POLL_BACKOFF_S: tuple[float, ...] = (0.05, 0.1, 0.25, 0.5, 1.0)
# Maximum UTF-8 byte length of the redacted err field in attach trace records (OH-43).
_ATTACH_TRACE_MAX_ERR_BYTES = 4096
# Minimum length for substring replacement of explicit secrets so short test keys
# (e.g. "e") do not mangle diagnostic text like "connection refused".
_MIN_SECRET_REDACT_LEN = 4
# Serializes append writes to openhands-attach-<pid>.jsonl across threads in one process.
_ATTACH_TRACE_LOCK = threading.Lock()
_BEARER_TOKEN_RE = re.compile(r"(?i)\bBearer\s+\S+")
_ILLEGAL_HEADER_VALUE_RE = re.compile(
    r"""Illegal header value b(?:'(?:[^'\\\n]|\\.)*'|"(?:[^"\\\n]|\\.)*")"""
)
# Upper bound for timeout fields, matching _MAX_TIMEOUT_S in ate_env_rl.client.
_MAX_TIMEOUT_S = 3_153_600_000.0
# Non-retryable gRPC status codes that fresh-sandbox retries cannot fix.
_NON_RETRYABLE_GRPC_CODES = frozenset(
    {
        grpc.StatusCode.UNIMPLEMENTED,
        grpc.StatusCode.UNAUTHENTICATED,
        grpc.StatusCode.PERMISSION_DENIED,
        grpc.StatusCode.INVALID_ARGUMENT,
        grpc.StatusCode.FAILED_PRECONDITION,
    }
)
# Consecutive 5xx responses that trigger a control-plane liveness probe even for
# non-empty/JSON 500s (preserving OH-17 single-response passthrough) (OH-48).
_PERSISTENT_5XX_PROBE_THRESHOLD = 2
_PERSISTENT_5XX_STATUSES = frozenset({500, 502, 503, 504})


def _rebuild_health_timeout_error(
    cls: type[HealthTimeoutError],
    message: str,
    sandbox_id: str | None,
    status: str | None,
    retryable: bool | None,
    reason: str | None,
    cause: BaseException | None = None,
    cause_is_timeout: bool = False,
) -> HealthTimeoutError:
    err = cls(
        message,
        sandbox_id=sandbox_id,
        status=status,
        retryable=retryable,
        reason=reason,
    )
    if cause is not None:
        # Pickle protocols 0-2 map builtin TimeoutError to OSError via
        # _compat_pickle; restore TimeoutError with its original args.
        if cause_is_timeout and type(cause) is OSError:
            cause = TimeoutError(*cause.args)
        err.__cause__ = cause
    return err


class HealthTimeoutError(SandboxStartError, RuntimeError):
    """The agent-server did not answer /health before the wait budget expired (OH-47).

    Inherits from both ``SandboxStartError`` (``InfrastructureError``) and
    ``RuntimeError`` so infrastructure-fault handlers and existing
    ``RuntimeError`` timeout callers (``README.md``,
    ``test_oh18_health_wait_raises_infrastructure_error_on_lost_sandbox``)
    both catch it cleanly. Raised chained ``from TimeoutError(...)`` with
    ``reason=None`` so ``classify_fault`` maps it to ``create_timeout`` in
    ``before_episode`` (AC-26.2) and ``wake_resume_failure`` in
    ``during_episode``.

    Note: ``__reduce__`` preserves ``__cause__`` across ``pickle`` and
    ``copy``. Caller-attached ``__cause__`` values must therefore be picklable
    and avoid embedding secret request headers (for example, prefer
    ``TimeoutError`` or ``RpcError`` over raw ``httpx`` request exceptions).
    """

    def __init__(
        self,
        message: str,
        *,
        sandbox_id: str | None = None,
        status: str | None = "health_timeout",
        retryable: bool | None = True,
        reason: str | None = None,
    ) -> None:
        super().__init__(
            message,
            sandbox_id=sandbox_id,
            status=status,
            retryable=retryable,
            reason=reason,
        )

    def __reduce__(self) -> tuple[Any, ...]:
        return (
            _rebuild_health_timeout_error,
            (
                type(self),
                str(self),
                self.sandbox_id,
                self.status,
                self.retryable,
                self.reason,
                self.__cause__,
                type(self.__cause__) is TimeoutError,
            ),
        )

# HTTP statuses that may come from either the proxy/router on a lost sandbox
# or from the agent-server itself; text/plain answers (or empty 500s) are
# disambiguated against ProbeEnvironment (falling back to GetEnvironment on
# Unimplemented).
_AMBIGUOUS_STATUSES = frozenset({404, 502, 503, 504})
# Proxy X-Env-State values for a waking environment.
_WAKING_STATES = frozenset({"SUSPENDED", "RESUMING"})
_MAX_DETAIL_READ = 1024
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_PEER_TRANSPORT_ERRORS = (httpx.NetworkError, httpx.RemoteProtocolError)
_INFRA_LOCAL = threading.local()
# Guards _uid/_guest_boot_id on workspace instances without storing a Lock in
# __pydantic_private__ (so model_copy(deep=True) works).
_IDENTITY_LOCK = threading.Lock()


def _is_timeout_error(exc: BaseException) -> bool:
    """Whether an RPC failure came from a deadline/timeout expiring."""
    return isinstance(exc, TimeoutError) or (
        isinstance(exc, RpcError) and exc.code == grpc.StatusCode.DEADLINE_EXCEEDED
    )


def _normalize_token_file_value(value: Any, field_name: str) -> str | None:
    """Validate and normalize a token-file field to plain ``str`` before Pydantic coercion."""
    if value is None:
        return None
    if not isinstance(value, (str, os.PathLike)):
        raise ValueError(
            f"{field_name} must be a str or os.PathLike[str], not {type(value).__name__}"
        )
    try:
        path = os.fspath(value)
    except TypeError as exc:
        raise ValueError(
            f"{field_name} must be a str or os.PathLike[str], not {type(value).__name__}"
        ) from exc
    if not isinstance(path, str):
        raise ValueError(
            f"{field_name} must be a str or os.PathLike[str], not {type(value).__name__}"
        )
    if type(path) is not str:
        path = str.__str__(path)
    return path


def _make_auth_request_hook(source: AuthTokenSource) -> Callable[[httpx.Request], None]:
    """Build an httpx request hook capturing only ``source`` (no workspace reference cycle)."""

    def _inject_proxy_auth(request: httpx.Request) -> None:
        request.headers[ENV_AUTHORIZATION_HEADER] = f"Bearer {source()}"

    return _inject_proxy_auth


def _infra_stacks() -> dict[int, list[_InfraFrame]]:
    stacks = getattr(_INFRA_LOCAL, "stacks", None)
    if stacks is None:
        stacks = {}
        _INFRA_LOCAL.stacks = stacks
    return stacks


def _read_timeout(deadline: float, *, strict: bool = False) -> float:
    """Deadline of a state read in the health wait: STATE_READ_TIMEOUT, or the
    time left in the wait if less (at least 1 s when ``strict=False``; no 1 s
    floor when ``strict=True``)."""
    remaining = deadline - time.monotonic()
    if strict:
        return min(STATE_READ_TIMEOUT, max(0.0, remaining))
    return max(1.0, min(STATE_READ_TIMEOUT, remaining))


def _base_url(url: str) -> str:
    url = url.rstrip("/")
    return url if "://" in url else f"http://{url}"


def port_url(api_url: str, atespace: str, env_id: str, port: int) -> str:
    """URL of ``port`` in an environment, through ate-env-api's port proxy."""
    return f"{_base_url(api_url)}/v1alpha/atespaces/{atespace}/envs/{env_id}/ports/{port}"


def port_capability(token: str, atespace: str, env_id: str, port: int, expiry: int) -> str:
    """A port capability for ``port`` in an environment, signed with ``token``.

    ``v1.<expiry>.<mac>``, with ``mac`` the hex HMAC-SHA256, keyed with
    ate-env-api's bearer token, of the atespace, the environment id, the port
    and ``expiry`` (Unix seconds). ate-env-api's port proxy accepts it on
    WebSocket upgrades to that port until ``expiry``, at most seven days
    ahead. On a server that lists ``port_capability_mint``, use
    ``ate_env_rl.Client.mint_port_capability`` instead: it works for every
    caller principal.
    """
    msg = f"ate-env port capability v1\n{atespace}\n{env_id}\n{port}\n{expiry}"
    mac = hmac.new(token.encode(), msg.encode(), hashlib.sha256).hexdigest()
    return f"v1.{expiry}.{mac}"


def _with_capability(url: str, capability: str) -> str:
    scheme, rest = url.split("://", 1)
    return f"{scheme}://{CAPABILITY_USER}:{capability}@{rest}"


def _without_userinfo(url: str) -> str:
    """The URL without user info, thus without a port capability."""
    scheme, sep, rest = url.partition("://")
    if not sep:
        return url
    netloc, slash, path = rest.partition("/")
    return f"{scheme}://{netloc.rpartition('@')[2]}{slash}{path}"


_CAPABILITY_IN_URL = re.compile(re.escape(CAPABILITY_USER) + r":[^@/\s]+(@?)")
# "Basic " and the base64 text of "ate-env-capability:..."; the user name is 18
# bytes, thus its first 24 base64 characters do not depend on the capability.
_CAPABILITY_IN_BASIC = re.compile(r"Basic\s+YXRlLWVudi1jYXBhYmlsaXR5[A-Za-z0-9+/=]*")


def _redact(text: str) -> str:
    text = _CAPABILITY_IN_URL.sub(lambda m: f"{CAPABILITY_USER}:***{m.group(1)}", text)
    return _CAPABILITY_IN_BASIC.sub("Basic ***", text)


def _needs_redact(text: str) -> bool:
    return CAPABILITY_USER in text or "YXRlLWVudi1jYXBhYmlsaXR5" in text


class _RedactCapability(logging.Filter):
    """Masks port capabilities in log records.

    httpx logs request URLs, and websockets logs each handshake header at DEBUG
    level, ``Authorization: Basic`` included, as a ``"> %s: %s"`` record.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str) and _needs_redact(record.msg):
            record.msg = _redact(record.msg)
        if isinstance(record.args, tuple) and record.args:
            args = list(record.args)
            if len(args) == 2 and str(args[0]).lower() == "authorization":
                args[1] = "***"
            record.args = tuple(_redact(str(a)) if _needs_redact(str(a)) else a for a in args)
        return True


_redact_filter = _RedactCapability()

# A logger filter applies only to records of that exact logger, not to its
# children, thus name each logger that can log the host or the handshake.
_REDACTED_LOGGERS = (
    "httpx",
    "httpcore.connection",
    "httpcore.http11",
    "httpcore.http2",
    "httpcore.proxy",
    "websockets.client",
    "openhands.sdk.workspace.remote.base",
    "openhands.sdk.conversation.impl.remote_conversation",
)


def _redact_capabilities_in_logs() -> None:
    for name in _REDACTED_LOGGERS:
        log = logging.getLogger(name)
        if _redact_filter not in log.filters:
            log.addFilter(_redact_filter)


def _strip_userinfo_from_request(request: httpx.Request) -> None:
    """httpx request hook: a REST request never carries the host's user info."""
    if request.url.userinfo:
        request.url = request.url.copy_with(userinfo=b"")


# TLS failures that waiting cannot change: https:// to a plaintext listener,
# and a server that refuses the client certificate (missing, untrusted, or expired).
_FINAL_TLS_REASONS = frozenset({
    "WRONG_VERSION_NUMBER",
    "TLSV13_ALERT_CERTIFICATE_REQUIRED",
    "TLSV1_ALERT_UNKNOWN_CA",
    "SSLV3_ALERT_BAD_CERTIFICATE",
    "SSLV3_ALERT_CERTIFICATE_UNKNOWN",
    "SSLV3_ALERT_CERTIFICATE_EXPIRED",
})


def _tls_failed(exc: BaseException) -> bool:
    """Whether an httpx error comes from a TLS handshake that a retry cannot fix.

    A certificate that does not verify counts, and so do the reasons in
    _FINAL_TLS_REASONS. A dropped connection (a port-forward that restarts)
    does not.
    """
    seen: BaseException | None = exc
    for _ in range(10):  # the chain is short; the bound guards against a cycle
        if seen is None:
            return False
        if isinstance(seen, ssl.SSLCertVerificationError):
            return True
        if isinstance(seen, ssl.SSLError) and getattr(seen, "reason", None) in _FINAL_TLS_REASONS:
            return True
        seen = seen.__cause__ or seen.__context__
    return False


def _new_env_id() -> str:
    return f"oh-{secrets.token_hex(6)}"


def _validate_attach_trace_dir() -> str:
    """Return resolved ATE_ENV_ATTACH_TRACE_DIR and reject overlap with ATE_ENV_TRACE_DIR."""
    attach_dir = os.environ.get("ATE_ENV_ATTACH_TRACE_DIR", "").strip()
    if not attach_dir:
        return ""
    attach_real = os.path.realpath(attach_dir)
    trace_dir = os.environ.get("ATE_ENV_TRACE_DIR", "").strip()
    if trace_dir:
        trace_real = os.path.realpath(trace_dir)
        try:
            common = os.path.commonpath([attach_real, trace_real])
        except ValueError:
            common = ""
        if common in (trace_real, attach_real):
            raise ValueError(
                "ATE_ENV_ATTACH_TRACE_DIR must not equal, sit inside, or contain ATE_ENV_TRACE_DIR "
                f"({attach_dir!r} overlaps {trace_dir!r}); keep attach sidecar records in a "
                "separate directory so traces/*.jsonl stays within schema.ValidTraceOps"
            )
    return attach_real


def _redact_trace_err(text: str, secrets_to_redact: tuple[str, ...] = ()) -> str:
    """Redact illegal header echoes, capabilities, explicit secrets, and bearer tokens."""
    if not text:
        return ""
    out = _ILLEGAL_HEADER_VALUE_RE.sub("Illegal header value ***", text)
    out = _redact(out)
    candidates: list[str] = []
    seen: set[str] = set()
    for raw in secrets_to_redact:
        if not raw or not raw.strip():
            continue
        for variant in (raw, raw.strip()):
            if (
                len(variant) >= _MIN_SECRET_REDACT_LEN
                and variant not in seen
            ):
                seen.add(variant)
                candidates.append(variant)
    candidates.sort(key=len, reverse=True)
    for secret in candidates:
        out = out.replace(secret, "***")
    out = _BEARER_TOKEN_RE.sub("Bearer ***", out)
    raw_bytes = out.encode("utf-8", errors="replace")
    if len(raw_bytes) > _ATTACH_TRACE_MAX_ERR_BYTES:
        suffix = "...[truncated]"
        cut = _ATTACH_TRACE_MAX_ERR_BYTES - len(suffix)
        return raw_bytes[:cut].decode("utf-8", errors="ignore") + suffix
    return raw_bytes.decode("utf-8")


def _parse_retry_after(resp: httpx.Response) -> float | None:
    """Parse a numeric Retry-After header (seconds), capped at ATTACH_POLL_BACKOFF_S[-1]."""
    raw = resp.headers.get("retry-after", "").strip()
    if not raw:
        return None
    try:
        delay = float(raw)
    except ValueError:
        return None
    if not math.isfinite(delay) or delay <= 0:
        return None
    return min(delay, ATTACH_POLL_BACKOFF_S[-1])


def _emit_attach_trace(
    *,
    env_id: str | None,
    atespace: str,
    image: str | None,
    timings: Mapping[str, float],
    ok: bool,
    err: str = "",
    attached: bool = False,
    skip_ensure_working_dir: bool = False,
    skip_version_check: bool = False,
    ts: str | None = None,
    trace_dir: str,
) -> None:
    """Append a v1 JSONL attach sidecar record into a validated trace_dir (OH-43).

    Uses a dedicated sidecar directory rather than ATE_ENV_TRACE_DIR so
    ``traces/*.jsonl`` stays strictly within ``schema.ValidTraceOps``.
    """
    if not trace_dir:
        return
    tags: dict[str, str] = {
        "atespace": atespace,
        "mode": "attach" if attached else "create",
        "skip_ensure_working_dir": str(skip_ensure_working_dir).lower(),
        "skip_version_check": str(skip_version_check).lower(),
    }
    for phase, dur_s in timings.items():
        if phase != "total_s":
            tags[f"phase_{phase}_ms"] = f"{dur_s * 1000.0:.3f}"
    record = {
        "schema_version": "v1",
        "record_type": "openhands_attach",
        "ts": ts or datetime.datetime.now(datetime.UTC).isoformat().replace("+00:00", "Z"),
        "run_id": os.environ.get("ATE_BENCH_RUN_ID", ""),
        "job": os.environ.get("ATE_BENCH_JOB_NAME", ""),
        "worker": f"pid-{os.getpid()}",
        "env": env_id or "",
        "image": image or "",
        "op": "attach",
        "dur_ms": round(timings.get("total_s", 0.0) * 1000.0, 3),
        "ok": ok,
        "err": _redact_trace_err(err) if err else "",
        "tags": tags,
    }
    line = (json.dumps(record, sort_keys=True) + "\n").encode("utf-8")
    path = os.path.join(trace_dir, f"openhands-attach-{os.getpid()}.jsonl")
    flags = (
        os.O_WRONLY
        | os.O_CREAT
        | os.O_APPEND
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_NONBLOCK", 0)
    )
    try:
        with _ATTACH_TRACE_LOCK:
            os.makedirs(trace_dir, exist_ok=True)
            fd = os.open(path, flags, 0o600)
            try:
                if not stat.S_ISREG(os.fstat(fd).st_mode):
                    raise OSError(f"attach trace target is not a regular file: {path}")
                view = memoryview(line)
                written = 0
                while written < len(view):
                    n = os.write(fd, view[written:])
                    if n <= 0:
                        raise OSError("short write: os.write returned 0 bytes")
                    written += n
            finally:
                os.close(fd)
    except OSError as exc:
        logger.warning("attach trace write skipped for %s: %s", path, exc)


def _may_exist_after(exc: BaseException) -> bool:
    """Whether a failed create can still have made the environment."""
    if isinstance(exc, RpcError):
        return exc.code in _AMBIGUOUS_CODES
    # ValueError (client construction / config refusal) and definite EnvErrors
    # (NotFound, InvalidArgument, PermissionDenied, FailedPrecondition) fail
    # before the server can create the environment.
    return not isinstance(exc, (EnvError, ValueError))


def _from_port_proxy(resp: httpx.Response) -> bool:
    """Whether a 401 or 403 came from ate-env-api's port proxy, not the agent-server.

    The proxy answers a missing or wrong bearer token with
    ``WWW-Authenticate: Bearer`` and a body that names the bearer token.
    """
    if resp.headers.get("www-authenticate", "").lower().startswith("bearer"):
        return True
    return "bearer token" in resp.text


def _media_type(resp: httpx.Response) -> str:
    return resp.headers.get("content-type", "").split(";", 1)[0].strip().lower()


def _is_json_media_type(media_type: str) -> bool:
    return media_type == "application/json" or media_type.endswith("+json")


def _response_detail(
    resp: httpx.Response, *, secrets_to_redact: tuple[str, ...] | None = None
) -> str:
    chunk = b""
    try:
        for part in resp.iter_bytes():
            if part:
                chunk = part[:_MAX_DETAIL_READ]
                break
    except Exception:
        pass
    if not chunk:
        return f"HTTP {resp.status_code}"
    decoded = chunk.decode("utf-8", errors="replace")
    raw = (
        _redact_trace_err(decoded, secrets_to_redact)
        if secrets_to_redact is not None
        else _redact(decoded)
    )
    text = _CONTROL_CHARS_RE.sub(" ", raw).strip()[:200]
    return f"HTTP {resp.status_code}: {text}" if text else f"HTTP {resp.status_code}"


class _PrefixedByteStream(httpx.SyncByteStream):
    """Restores a peeked non-empty chunk ahead of an unread response stream."""

    def __init__(
        self,
        first: bytes,
        rest_iter: Iterator[bytes],
        inner: httpx.SyncByteStream,
    ) -> None:
        self._first = first
        self._rest_iter = rest_iter
        self._inner = inner

    def __iter__(self) -> Iterator[bytes]:
        if self._first:
            yield self._first
            self._first = b""
        yield from self._rest_iter

    def close(self) -> None:
        self._inner.close()


def _is_empty_body(resp: httpx.Response) -> bool:
    raw = resp.headers.get("content-length")
    if raw is not None:
        try:
            length = int(raw.strip())
        except ValueError:
            length = -1
        if length > 0:
            return False
        if length == 0:
            return True
    if not isinstance(resp.stream, httpx.SyncByteStream):
        return len(resp.read()) == 0
    original = resp.stream
    it = iter(original)
    for chunk in it:
        if chunk:
            resp.stream = _PrefixedByteStream(chunk, it, original)
            return False
    try:
        original.close()
    finally:
        resp.stream = httpx.ByteStream(b"")
    return True


def _connection_failed(
    ws: AteEnvWorkspace | None,
    atespace: str,
    env_id: str | None,
    exc: httpx.RequestError,
) -> SandboxUnavailableError:
    err = SandboxUnavailableError(
        f"environment {atespace}/{env_id} connection failed: {_redact(str(exc))}",
        sandbox_id=env_id,
        status=type(exc).__name__,
    )
    if ws is not None:
        ws._record_infra_error(err)
    return err


class _LostSandboxStream(httpx.SyncByteStream):
    """Wraps a response byte stream to map mid-body transport drops."""

    def __init__(
        self,
        inner: httpx.SyncByteStream,
        workspace_ref: weakref.ref[AteEnvWorkspace],
        atespace: str,
        env_id: str | None,
    ) -> None:
        self._inner = inner
        self._workspace_ref = workspace_ref
        self._atespace = atespace
        self._env_id = env_id

    def __iter__(self) -> Iterator[bytes]:
        try:
            yield from self._inner
        except _PEER_TRANSPORT_ERRORS as exc:
            if _tls_failed(exc):
                raise
            ws = self._workspace_ref()
            atespace = ws.atespace if ws is not None else self._atespace
            env_id = ws.env_id if ws is not None else self._env_id
            raise _connection_failed(ws, atespace, env_id, exc) from exc

    def close(self) -> None:
        self._inner.close()


class _StateRead:
    """One in-flight control-plane ProbeEnvironment check (or GetEnvironment fallback) shared across callers."""

    __slots__ = ("done", "budget", "final", "short_timeout")

    def __init__(self, budget: float) -> None:
        self.done = threading.Event()
        self.budget = budget
        self.final: EnvironmentStatus | str | None = None
        self.short_timeout = False


class _LostSandboxTransport(httpx.BaseTransport):
    """Classifies HTTP responses and transport failures from a lost sandbox."""

    def __init__(self, inner: httpx.BaseTransport, workspace: AteEnvWorkspace) -> None:
        self._inner = inner
        self._workspace_ref = weakref.ref(workspace)
        self._atespace = workspace.atespace
        self._env_id = workspace.env_id
        self._state_lock = threading.Lock()
        self._last_non_final_check: float | None = None
        self._final_state: EnvironmentStatus | str | None = None
        self._in_flight_check: _StateRead | None = None
        self._consecutive_5xx: int = 0

    def close(self) -> None:
        self._inner.close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def _wrap_response(self, resp: httpx.Response) -> httpx.Response:
        if isinstance(resp.stream, httpx.SyncByteStream) and not isinstance(
            resp.stream, _LostSandboxStream
        ):
            resp.stream = _LostSandboxStream(
                resp.stream, self._workspace_ref, self._atespace, self._env_id
            )
        return resp

    def _read_state(
        self,
        ws: AteEnvWorkspace,
        atespace: str,
        env_id: str,
        where: str,
        state_timeout: float,
        *,
        cache_unreachable: bool = True,
    ) -> EnvironmentStatus | str | None:
        """Read environment state at most once per STATE_CHECK_INTERVAL, sharing
        one in-flight RPC across concurrent callers and caching terminal states."""
        deadline = time.monotonic() + state_timeout
        for attempt in range(2):
            remaining = state_timeout if attempt == 0 else deadline - time.monotonic()
            if remaining <= 0:
                return None
            call_timeout = min(STATE_READ_TIMEOUT, remaining)
            leader = False
            with self._state_lock:
                if self._final_state is not None and (
                    cache_unreachable or self._final_state != "unreachable"
                ):
                    return self._final_state
                now = time.monotonic()
                if (
                    self._last_non_final_check is not None
                    and (now - self._last_non_final_check) < STATE_CHECK_INTERVAL
                ):
                    return None
                read = self._in_flight_check
                if read is None:
                    read = _StateRead(call_timeout)
                    self._in_flight_check = read
                    leader = True

            if not leader:
                if not read.done.wait(timeout=remaining):
                    return None
                if (
                    read.final is None
                    and read.short_timeout
                    and call_timeout > read.budget
                    and attempt == 0
                ):
                    continue
                return read.final

            final: EnvironmentStatus | str | None = None
            completed = False
            short_timeout = False
            try:
                client = ws._ate()
                attempt_deadline = min(deadline, time.monotonic() + call_timeout)
                try:
                    probe = ws._call(
                        client.probe(env_id, atespace=atespace, timeout=call_timeout),
                        timeout=call_timeout,
                    )
                except RpcError as exc:
                    if exc.code != grpc.StatusCode.UNIMPLEMENTED:
                        raise
                    fallback_timeout = attempt_deadline - time.monotonic()
                    if fallback_timeout <= 0:
                        raise TimeoutError(
                            f"state check budget ({state_timeout}s) exhausted before GetEnvironment"
                        ) from None
                    # OH-30: older server without ProbeEnvironment falls back to
                    # GetEnvironment within the remaining OH-17 budget. Each state
                    # check sends two RPCs (probe then get) against that server.
                    info = ws._call(
                        client.get(env_id, atespace=atespace),
                        timeout=fallback_timeout,
                    )
                    completed = True
                    if info.status in (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING):
                        final = info.status
                else:
                    completed = True
                    uid_mismatch, boot_mismatch = ws._record_and_compare_identity(
                        probe.uid, probe.guest_boot_id
                    )
                    if probe.status in (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING):
                        final = probe.status
                    elif uid_mismatch:
                        final = "replaced"
                    elif boot_mismatch:
                        final = "restarted"
                    elif (
                        probe.status == EnvironmentStatus.RUNNING
                        and probe.guest == GuestProbe.UNREACHABLE
                    ):
                        final = "unreachable"
            except NotFoundError:
                completed = True
                final = "not_found"
            except Exception as exc:
                completed = True
                short_timeout = state_timeout < STATE_READ_TIMEOUT and _is_timeout_error(exc)
                logger.debug("state check of %s skipped: %s", where, exc)
            finally:
                read.final = final
                read.short_timeout = short_timeout
                with self._state_lock:
                    if final is not None and (
                        cache_unreachable or final != "unreachable"
                    ):
                        self._final_state = final
                    elif completed and not short_timeout:
                        self._last_non_final_check = time.monotonic()
                    if self._in_flight_check is read:
                        self._in_flight_check = None
                read.done.set()
            return final
        return None

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        ws = self._workspace_ref()
        atespace = ws.atespace if ws is not None else self._atespace
        env_id = ws.env_id if ws is not None else self._env_id
        where = f"environment {atespace}/{env_id}"

        try:
            resp = self._inner.handle_request(request)
        except _PEER_TRANSPORT_ERRORS as exc:
            if _tls_failed(exc):
                raise
            raise _connection_failed(ws, atespace, env_id, exc) from exc

        code = resp.status_code
        env_state = resp.headers.get(ENV_STATE_HEADER, "").strip().upper()

        # OH-16 treats port-proxy 410 and X-Env-State CRASHED/DELETING as
        # authoritative without a control-plane round trip, relying on
        # internal/portproxy/portproxy.go for those headers.
        if code == 410 or env_state == "CRASHED":
            try:
                detail = _response_detail(resp)
            finally:
                resp.close()
            err = SandboxStartError(
                f"{where} has crashed and will not recover ({detail}); "
                "delete it and create a new one",
                sandbox_id=env_id,
                status=f"HTTP {code}",
                reason=START_FAILURE_CRASHED,
            )
            if ws is not None:
                ws._record_infra_error(err)
            raise err

        if env_state == "DELETING":
            try:
                detail = _response_detail(resp)
            finally:
                resp.close()
            err = SandboxUnavailableError(
                f"{where} is being deleted ({detail})",
                sandbox_id=env_id,
                status=f"HTTP {code}",
            )
            if ws is not None:
                ws._record_infra_error(err)
            raise err

        if code == 503 and env_state in _WAKING_STATES:
            with self._state_lock:
                self._consecutive_5xx = 0
            return self._wrap_response(resp)

        consecutive_5xx = 0
        if code < 500:
            with self._state_lock:
                self._consecutive_5xx = 0
                if (
                    ws is not None
                    and ws.probe_on_persistent_5xx
                    and self._final_state == "unreachable"
                ):
                    self._final_state = None
        elif ws is not None and ws.probe_on_persistent_5xx and code in _PERSISTENT_5XX_STATUSES:
            with self._state_lock:
                self._consecutive_5xx += 1
                consecutive_5xx = self._consecutive_5xx

        media_type = _media_type(resp)
        if code in _AMBIGUOUS_STATUSES:
            ambiguous = media_type == "text/plain"
        elif code == 500 and not _is_json_media_type(media_type):
            try:
                ambiguous = _is_empty_body(resp)
            except _PEER_TRANSPORT_ERRORS as exc:
                resp.close()
                if _tls_failed(exc):
                    raise
                raise _connection_failed(ws, atespace, env_id, exc) from exc
            except BaseException:
                resp.close()
                raise
        else:
            ambiguous = False

        persistent_5xx_probe = False
        if not ambiguous and code in _PERSISTENT_5XX_STATUSES and (
            ws is not None
            and ws.probe_on_persistent_5xx
            and consecutive_5xx >= _PERSISTENT_5XX_PROBE_THRESHOLD
        ):
            ambiguous = True
            persistent_5xx_probe = True

        if not ambiguous or ws is None or env_id is None:
            return self._wrap_response(resp)

        timeout_ext = request.extensions.get("timeout")
        req_read = timeout_ext.get("read") if isinstance(timeout_ext, Mapping) else None
        state_timeout = (
            min(STATE_READ_TIMEOUT, float(req_read))
            if isinstance(req_read, (int, float)) and req_read > 0
            else STATE_READ_TIMEOUT
        )

        try:
            final = self._read_state(
                ws,
                atespace,
                env_id,
                where,
                state_timeout,
                cache_unreachable=not persistent_5xx_probe,
            )
        except BaseException:
            resp.close()
            raise

        if final == "not_found":
            try:
                detail = _response_detail(resp)
            finally:
                resp.close()
            err = SandboxUnavailableError(
                f"{where} no longer exists ({detail})",
                sandbox_id=env_id,
                status=f"HTTP {code}",
            )
            ws._record_infra_error(err)
            raise err

        if final == EnvironmentStatus.CRASHED:
            try:
                detail = _response_detail(resp)
            finally:
                resp.close()
            err = SandboxStartError(
                f"{where} has crashed and will not recover (state CRASHED; {detail}); "
                "delete it and create a new one",
                sandbox_id=env_id,
                status=f"HTTP {code}",
                reason=START_FAILURE_CRASHED,
            )
            ws._record_infra_error(err)
            raise err

        if final == EnvironmentStatus.DELETING:
            try:
                detail = _response_detail(resp)
            finally:
                resp.close()
            err = SandboxUnavailableError(
                f"{where} is being deleted (state DELETING; {detail})",
                sandbox_id=env_id,
                status=f"HTTP {code}",
            )
            ws._record_infra_error(err)
            raise err

        if final in ("replaced", "restarted", "unreachable"):
            try:
                detail = _response_detail(resp)
            finally:
                resp.close()
            reason_msg = {
                "replaced": "was replaced under the same ID",
                "restarted": "guest restarted",
                "unreachable": "guest is unreachable",
            }[final]
            err = SandboxLostError(
                f"{where} {reason_msg} ({detail})",
                sandbox_id=env_id,
                status=f"HTTP {code}",
                reason=final,
            )
            ws._record_infra_error(err)
            raise err

        return self._wrap_response(resp)


class _InfraFrame:
    """One active error-propagation scope on a thread's workspace stack."""

    __slots__ = ("error",)

    def __init__(self) -> None:
        self.error: InfrastructureError | None = None


class AteEnvWorkspace(RemoteWorkspace):
    """Remote workspace backed by an ate-env environment.

    Creates an environment from ``template`` (a base template whose runtime
    layer carries the agent-server), with ``image`` as its root filesystem,
    waits until the agent-server answers ``/health`` through ate-env-api, and
    deletes the environment on exit. With ``env_id`` it attaches to an
    existing environment instead and leaves it in place on exit.

    Only the workspace that created or attached the environment deletes it.
    A ``model_copy()`` of it shares the environment but never deletes it, and
    gets its own HTTP client.

    Use either the context manager or ``cleanup()``. ``__del__`` cleans up as
    a last resort, but not during interpreter shutdown.

    Example:
        with AteEnvWorkspace(
            template="oh-agent-server",
            image="docker.io/library/python@sha256:...",
            api_key=SESSION_KEY,
        ) as workspace:
            result = workspace.execute_command("python3 --version")
    """

    working_dir: str = Field(
        default="/workspace",
        description="Working directory in the environment. Created when missing unless "
        "skip_ensure_working_dir is True. Use /testbed for SWE-bench images.",
    )
    host: str = Field(
        default="",
        description="Agent-server URL through the port proxy. Set by the workspace "
        "from proxy_url (or api_url), atespace, env_id and server_port; do not pass it.",
    )

    # ate-env configuration
    template: str | None = Field(
        default=None,
        description="Base template with the agent-server layer and sidecar. Required "
        "unless env_id names an existing environment. Counterpart of agent-sandbox's "
        "warmpool.",
    )
    template_atespace: str | None = Field(
        default=None,
        description="Atespace of the template. Unset means the server default.",
    )
    image: str | None = Field(
        default=None,
        description="Task image (repo@sha256:...) to run unmodified. Unset means the "
        "template's own image.",
    )
    atespace: str = Field(
        default=DEFAULT_ATESPACE,
        description="Atespace of the environment. Counterpart of agent-sandbox's namespace.",
    )
    api_url: str = Field(
        default="127.0.0.1:7777",
        description="ate-env-api address, host:port or http(s) URL (gRPC and the port "
        "proxy share its listener). https:// means TLS for gRPC, with the "
        "SUBSTRATE_ENV_TLS_* variables of ate_env_rl.Client, and for the port proxy "
        "unless proxy_url is set.",
    )
    proxy_url: str | None = Field(
        default=None,
        description="Base URL of the port proxy when it differs from api_url. https:// "
        "means TLS, with the same SUBSTRATE_ENV_TLS_* variables as gRPC; one of them with "
        "a plaintext proxy URL is an error.",
    )
    api_token: str | None = Field(
        default=None,
        repr=False,
        exclude=True,
        description="Bearer token for ate-env-api (its -auth-token-file). Sent on gRPC "
        "calls, and on port-proxy requests in X-Env-Authorization, which ate-env-api "
        "checks and removes before it forwards a request. The conversation event "
        "WebSocket carries a port capability instead, minted with it or, on a server "
        "without port_capability_mint, derived from it (see ws_capability_ttl); the "
        "token is never in a URL. Pass '' to opt out of "
        "SUBSTRATE_ENV_AUTH_TOKEN and SUBSTRATE_ENV_AUTH_TOKEN_FILE.",
    )
    api_token_file: str | Path | None = Field(
        default=None,
        description="Path to a file whose trimmed content is sent as the bearer token for "
        "ate-env-api. Reloaded on atomic replace without recreating the workspace or HTTP "
        "client. Mutually exclusive with api_token; when both are None, falls back to "
        "SUBSTRATE_ENV_AUTH_TOKEN or SUBSTRATE_ENV_AUTH_TOKEN_FILE.",
    )
    ws_capability_ttl: float = Field(
        default=86400.0,
        gt=0.0,
        le=MAX_CAPABILITY_TTL - CAPABILITY_CLOCK_MARGIN,
        description="Seconds the port capability in host stays valid. A server that "
        "mints capabilities gets this TTL rounded up to whole seconds, and refuses a "
        "value of 59 or less. A conversation's event WebSocket keeps the capability it opened with "
        "and "
        "reconnects with it, thus a conversation that lives longer needs a longer value "
        "(at most seven days less five minutes), or a reattach after "
        "renew_ws_capability() or resume().",
    )
    env_id: str | None = Field(
        default=None,
        description="Attach to this existing environment instead of creating one.",
    )
    server_port: int = Field(
        default=8000,
        ge=1,
        le=65535,
        description="Port the agent-server listens on in the environment.",
    )
    create_timeout: float = Field(
        default=600.0,
        gt=0.0,
        description="Seconds to wait for CreateEnvironment (a new image pulls and "
        "snapshots first).",
    )
    health_check_timeout: float = Field(
        default=600.0,
        gt=0.0,
        description="Seconds to wait for the agent-server's /health through the proxy. "
        "The first use of a task image on a cluster bakes its golden snapshot and then "
        "pulls the image onto the node, minutes for a large image; later uses take "
        "seconds. Answers that waiting cannot change (400, 401, 403, 404 for a "
        "deleted environment, 410 or X-Env-State for a crashed or deleting one, and a "
        "TLS handshake that a retry cannot fix) stop the wait at once.",
    )
    attach_health_timeout: float | None = Field(
        default=None,
        gt=0.0,
        le=_MAX_TIMEOUT_S,
        allow_inf_nan=False,
        description="Optional override timeout in seconds when attaching to an existing "
        "env_id (OH-46). Bounds the /health wait (strict), the initial identity probe "
        "(capped at START_PROBE_TIMEOUT), and the session-key check (capped at "
        "read_timeout); _ensure_working_dir uses 30 s and _check_versions / subsequent "
        "SDK calls use read_timeout. Leaves create_timeout and health_check_timeout "
        "unchanged for cold creates.",
    )
    probe_on_persistent_5xx: bool = Field(
        default=False,
        description="Opt-in strict mode: probe ProbeEnvironment after consecutive HTTP "
        "500/502/503/504 responses (including non-empty JSON 500s) so crashed, deleting, "
        "deleted, unreachable, replaced, or restarted sandboxes surface as typed "
        "InfrastructureError (OH-48). Does not read the task rootfs; defaults False to "
        "preserve OH-17 zero-probe passthrough.",
    )
    delete_on_exit: bool | None = Field(
        default=None,
        description="Delete the environment in cleanup(). Unset means: delete it when "
        "this workspace created it, keep it when attached with env_id.",
    )
    skip_ensure_working_dir: bool = Field(
        default=False,
        description="Skip the startup `mkdir -p <working_dir>` command when the "
        "template image already provides working_dir (OH-45).",
    )
    skip_version_check: bool = Field(
        default=False,
        description="Skip the informational startup SDK/agent-server version check "
        "when versions are pinned by the template image (OH-45).",
    )

    # Ownership, set only after the create or the attach succeeds. A copy
    # carries _is_copy and never deletes. A plain flag, not a weakref: the
    # cyclic garbage collector clears weakrefs before it calls __del__.
    _is_copy: bool = PrivateAttr(default=False)
    _created: bool = PrivateAttr(default=False)
    _attached: bool = PrivateAttr(default=False)
    _deleted: bool = PrivateAttr(default=False)
    # Per-sub-phase attach timings in seconds (OH-43).
    _attach_timings: dict[str, float] = PrivateAttr(default_factory=dict)
    # First non-empty control-plane UID and guest boot ID returned by probes
    # (OH-29). Plain strings so model_copy(deep=True) preserves them.
    _uid: str = PrivateAttr(default="")
    _guest_boot_id: str = PrivateAttr(default="")
    # True only when _record_initial_identity() captured both uid and guest_boot_id
    # at startup (OH-49); late population by `alive` does not set this flag.
    _initial_identity_recorded: bool = PrivateAttr(default=False)
    # Resolved bearer token source (OH-37): PrivateAttr so dumps and repr never expose tokens.
    _auth_token_source: AuthTokenSource | None = PrivateAttr(default=None)
    _resolved_token: str | None = PrivateAttr(default=None)
    _resolved_token_file: str | None = PrivateAttr(default=None)

    @field_validator("api_token_file", mode="before")
    @classmethod
    def _validate_api_token_file(cls, value: Any) -> str | None:
        return _normalize_token_file_value(value, "api_token_file")

    @field_validator("attach_health_timeout", mode="before")
    @classmethod
    def _validate_attach_health_timeout(cls, value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError("attach_health_timeout must be a float, not bool")
        return value

    def _resolve_auth(self) -> None:
        source = resolve_auth_token_source(
            auth_token=self.api_token,
            auth_token_file=self.api_token_file,
        )
        if source is not None and os.environ.get(_TLS_CLIENT_CERT_ENV, "").strip():
            raise ValueError(
                f"{_TLS_CLIENT_CERT_ENV} and bearer token auth together: ate-env-api refuses "
                "a request with a client certificate and an API credential (caller-auth CA-14)"
            )
        self._auth_token_source = source
        if source is None:
            self._resolved_token = None
            self._resolved_token_file = None
        elif source.path is not None:
            self._resolved_token = None
            self._resolved_token_file = source.path
        else:
            self._resolved_token = source()
            self._resolved_token_file = None

    def model_post_init(self, context: Any) -> None:
        """Create or attach the environment, wait for the agent-server, initialize."""
        if self.host:
            raise ValueError("host is set by the workspace; pass proxy_url (or api_url) "
                             "and server_port instead")
        if self.env_id is None and not self.template:
            raise ValueError("template is required to create an environment; "
                             "pass env_id to attach to an existing one")
        if self.env_id is not None and self.image:
            raise ValueError("image applies only when creating; it cannot change "
                             "on an existing environment")
        if self.image and "@sha256:" not in self.image:
            raise ValueError(f"image {self.image!r} must be pinned by digest "
                             "(repo@sha256:...); resolve a tag with "
                             "`crane digest --platform linux/amd64 <ref>`")
        # Before the create: a SUBSTRATE_ENV_TLS_* variable with a plaintext
        # api_url or proxy_url, or a bad TLS file, fails here and leaves nothing behind.
        self._verify()
        if self.proxy_url:
            tls_context_from_env(_base_url(self.api_url))
        self._resolve_auth()
        attach_trace_dir = _validate_attach_trace_dir()
        is_attach = self.env_id is not None

        t_total = time.monotonic()
        timings: dict[str, float] = {}
        ok = False
        err_text = ""
        end_ts: str | None = None
        failed_phase: str | None = None

        def _timed(phase: str, fn: Callable[[], Any]) -> Any:
            nonlocal failed_phase
            t_phase = time.monotonic()
            try:
                return fn()
            except BaseException:
                if failed_phase is None:
                    failed_phase = phase
                raise
            finally:
                timings[phase] = time.monotonic() - t_phase

        # Everything from create/get onward is timed and emitted to the sidecar.
        # Anything past create must clean up on failure; total_s and ts exclude
        # post-create cleanup() (a failed _create() still includes _delete_orphan).
        created_or_attached = False
        try:
            def _do_get_or_create() -> None:
                if self.env_id is None:
                    self._create()
                else:
                    self._call(self._ate().get(self.env_id, atespace=self.atespace))
                    self._attached = True

            _timed("get_or_create", _do_get_or_create)
            created_or_attached = True
            if is_attach:
                logger.info("Attached to environment %s/%s", self.atespace, self.env_id)

            _timed("set_host", self._set_host)
            strict_attach = self._attached and self.attach_health_timeout is not None
            wait_timeout = (
                self.attach_health_timeout
                if strict_attach and self.attach_health_timeout is not None
                else self.health_check_timeout
            )
            _timed(
                "wait_for_health",
                lambda: self._wait_for_health(timeout=wait_timeout, strict=strict_attach),
            )
            probe_timeout = (
                min(START_PROBE_TIMEOUT, self.attach_health_timeout)
                if strict_attach and self.attach_health_timeout is not None
                else START_PROBE_TIMEOUT
            )
            _timed(
                "record_initial_identity",
                lambda: self._record_initial_identity(timeout=probe_timeout),
            )

            super().model_post_init(context)

            key_timeout: float | None = None
            if strict_attach and self.attach_health_timeout is not None:
                read_t = getattr(self, "read_timeout", None)
                key_timeout = (
                    min(self.attach_health_timeout, float(read_t))
                    if isinstance(read_t, (int, float)) and read_t > 0
                    else self.attach_health_timeout
                )
            _timed("check_session_key", lambda: self._check_session_key(timeout=key_timeout))

            if self.skip_ensure_working_dir:
                timings["ensure_working_dir"] = 0.0
            else:
                _timed("ensure_working_dir", self._ensure_working_dir)

            if self.skip_version_check:
                timings["check_versions"] = 0.0
            else:
                _timed("check_versions", self._check_versions)

            self._reset_persistent_5xx()

            timings["total_s"] = time.monotonic() - t_total
            end_ts = datetime.datetime.now(datetime.UTC).isoformat().replace("+00:00", "Z")
            logger.info("ate-env workspace is ready at %s", _redact(self.host))
            ok = True
        except BaseException as exc:
            timings["total_s"] = time.monotonic() - t_total
            end_ts = datetime.datetime.now(datetime.UTC).isoformat().replace("+00:00", "Z")
            # Persist only exception class and failing phase (no free-form exception
            # or response text) so secrets cannot leak to disk even after token rotation
            # or deletion of api_token_file.
            err_text = f"{type(exc).__name__} ({failed_phase})" if failed_phase else type(exc).__name__
            if created_or_attached:
                self.cleanup()
            raise
        finally:
            self._attach_timings = dict(timings)
            if attach_trace_dir:
                _emit_attach_trace(
                    env_id=self.env_id,
                    atespace=self.atespace,
                    image=self.image,
                    timings=timings,
                    ok=ok,
                    err=err_text,
                    attached=is_attach,
                    skip_ensure_working_dir=self.skip_ensure_working_dir,
                    skip_version_check=self.skip_version_check,
                    ts=end_ts,
                    trace_dir=attach_trace_dir,
                )

    def _secret_values(self, headers: Mapping[str, str]) -> tuple[str, ...]:
        """Collect secret values sent in health-wait headers for error redaction."""
        values: list[str] = []
        if self.api_key:
            values.append(self.api_key)
        auth = headers.get(ENV_AUTHORIZATION_HEADER, "")
        if auth.startswith("Bearer "):
            tok = auth[len("Bearer ") :]
            if tok:
                values.append(tok)
        return tuple(values)

    @property
    def attach_timings(self) -> dict[str, float]:
        """Per-sub-phase workspace attach timings in seconds (OH-43)."""
        return dict(self._attach_timings)

    def model_copy(self, *, update: dict[str, Any] | None = None, deep: bool = False):  # type: ignore[override]
        """Copy the configuration. The copy never deletes the environment and
        opens its own HTTP client. With api_token or api_token_file in update,
        the copy gets a new port capability, and a mint error is raised."""
        client, self._client = self._client, None
        try:
            copy = super().model_copy(update=update, deep=deep)
        finally:
            self._client = client
        copy._is_copy = True
        if update and ("api_token" in update or "api_token_file" in update):
            if copy.api_token is not None and copy.api_token_file is not None:
                raise ValueError(
                    "ate_env_openhands: pass either api_token or api_token_file, not both"
                )
            if "api_token_file" in update:
                normalized = _normalize_token_file_value(copy.api_token_file, "api_token_file")
                object.__setattr__(copy, "api_token_file", normalized)
            copy._resolve_auth()
            if copy.env_id is not None and "host" not in update:
                copy._set_host()
        return copy

    def __repr_args__(self):  # type: ignore[no-untyped-def]
        for name, value in super().__repr_args__():
            if name == "host" and isinstance(value, str):
                value = _redact(value)
            yield name, value

    @field_serializer("host")
    def _serialize_host(self, host: str) -> str:
        return _redact(host)

    def _has_credential(self) -> bool:
        """Whether a bearer token source or SUBSTRATE_ENV_TLS_CLIENT_CERT is active."""
        return (getattr(self, "_auth_token_source", None) is not None
                or bool(os.environ.get(_TLS_CLIENT_CERT_ENV, "").strip()))

    def _server_mints(self) -> bool:
        """Whether ate-env-api lists port_capability_mint. A server older than
        GetServerInfo does not."""
        try:
            info = self._call(self._ate().server_info())
        except RpcError as exc:
            if exc.code == grpc.StatusCode.UNIMPLEMENTED:
                return False
            raise
        return PORT_CAPABILITY_MINT in info.features

    def _ws_capability(self) -> str | None:
        """A port capability for the event WebSocket, or None (CA-74).

        A server that lists port_capability_mint mints it for the caller's
        principal, with ws_capability_ttl rounded up to whole seconds. A mint
        error is raised, with no v1 fallback. Another server gets a v1
        capability from the active bearer token source, and none for a client
        certificate alone.
        """
        if not self._has_credential():
            return None
        if self._server_mints():
            minted = self._call(self._ate().mint_port_capability(
                self.env_id, self.server_port, atespace=self.atespace,
                ttl=math.ceil(self.ws_capability_ttl)))
            return minted.capability
        source = getattr(self, "_auth_token_source", None)
        if source is None:
            return None
        expiry = int(time.time() + self.ws_capability_ttl)
        return port_capability(source(), self.atespace, self.env_id, self.server_port, expiry)

    def _set_host(self) -> None:
        """Set host from the proxy URL, with a new port capability when a credential is active."""
        host = self.port_url(self.server_port)
        capability = self._ws_capability()
        if capability is not None:
            host = _with_capability(host, capability)
            _redact_capabilities_in_logs()
        object.__setattr__(self, "host", host)

    def renew_ws_capability(self) -> None:
        """Put a new port capability, valid ``ws_capability_ttl`` from now, in host.

        On a server that lists ``port_capability_mint`` it mints one with the
        current bearer token or client certificate, else it makes a v1
        capability from the current bearer token. A ``RemoteConversation``
        keeps the host it opened with, thus only a
        conversation opened or reattached after this call uses the new
        capability for its event WebSocket. The HTTP client stays open: REST
        requests do not use the capability, thus a live conversation can still
        send messages. No-op when no bearer source or client certificate is active.
        """
        if self._has_credential():
            self._set_host()

    @property
    def _rest_host(self) -> str:
        """host without user info: the base of all REST requests."""
        return _without_userinfo(self.host)

    @property
    def client(self) -> httpx.Client:
        """The SDK's HTTP client, without the port capability.

        Only the event WebSocket uses host's user info. The client's base URL
        drops it; a no-op ``auth`` keeps httpx from sending it as Basic
        credentials; and a request hook removes it from the absolute URLs the
        SDK builds from host, thus it is in no request, log line or error.
        """
        if self._client is None:
            # The SDK's client (openhands-sdk 1.55.0 RemoteWorkspace.client),
            # with the port proxy's TLS: httpx fixes verify at construction.
            # Omit X-Env-Authorization here; the request hook below reads the
            # live token from _auth_token_source on every outgoing request.
            self._client = httpx.Client(
                base_url=self._rest_host,
                timeout=httpx.Timeout(connect=10.0, read=self.read_timeout, write=10.0, pool=10.0),
                headers=super()._headers,
                limits=httpx.Limits(max_connections=self.max_connections),
                verify=self._verify(),
            )
        client = super().client
        if not getattr(client, "_ate_env_rest", False):
            client.base_url = httpx.URL(self._rest_host)
            client.auth = httpx.Auth()
            hooks = client.event_hooks
            request_hooks = [*hooks.get("request", []), _strip_userinfo_from_request]
            source = getattr(self, "_auth_token_source", None)
            if source is not None:
                request_hooks.append(_make_auth_request_hook(source))
            client.event_hooks = {
                "request": request_hooks,
                "response": list(hooks.get("response", [])),
            }
            # _transport and _mounts are private httpx attributes verified on httpx 0.27-0.28.
            wrapped = False
            transport = getattr(client, "_transport", None)
            if transport is not None:
                if not isinstance(transport, _LostSandboxTransport):
                    client._transport = _LostSandboxTransport(transport, self)
                wrapped = True
            mounts = getattr(client, "_mounts", None)
            if isinstance(mounts, dict):
                for pattern, mount_transport in list(mounts.items()):
                    if mount_transport is not None:
                        if not isinstance(mount_transport, _LostSandboxTransport):
                            mounts[pattern] = _LostSandboxTransport(mount_transport, self)
                        wrapped = True
            if not wrapped:
                raise RuntimeError(
                    "AteEnvWorkspace could not install lost-sandbox transport on "
                    f"httpx.Client (httpx {httpx.__version__}); an httpx upgrade may "
                    "have renamed _transport/_mounts"
                )
            client._ate_env_rest = True  # type: ignore[attr-defined]
        return client

    def _infra_stack(self) -> list[_InfraFrame]:
        return _infra_stacks().get(id(self), [])

    def _record_infra_error(self, exc: InfrastructureError) -> None:
        stack = _infra_stacks().get(id(self))
        if stack and stack[-1].error is None:
            stack[-1].error = exc

    @contextlib.contextmanager
    def _propagate_infra_error(self) -> Iterator[None]:
        stacks = _infra_stacks()
        key = id(self)
        stack = stacks.setdefault(key, [])
        frame = _InfraFrame()
        stack.append(frame)
        raised_exc: BaseException | None = None
        try:
            yield
        except BaseException as exc:
            raised_exc = exc
            raise
        finally:
            stack.pop()
            err = raised_exc if isinstance(raised_exc, InfrastructureError) else frame.error
            if err is not None and stack and stack[-1].error is None:
                stack[-1].error = err
            if not stack:
                stacks.pop(key, None)
        if raised_exc is None and frame.error is not None:
            raise frame.error

    def _get_secret_value(self, name: str) -> str | None:
        with self._propagate_infra_error():
            return super()._get_secret_value(name)

    def clone_repos(
        self,
        repos: list[RepoSource | dict[str, Any] | str],
        target_dir: str | Path | None = None,
    ) -> CloneResult:
        """Clone repositories, propagating lost-sandbox errors from token lookup."""
        with self._propagate_infra_error():
            return super().clone_repos(repos, target_dir=target_dir)

    def _call_skills_api(
        self,
        project_dir: str,
        load_public: bool = False,
        load_user: bool = False,
        load_project: bool = False,
        load_org: bool = False,
        timeout: float = 60.0,
    ) -> list[dict[str, Any]]:
        with self._propagate_infra_error():
            return super()._call_skills_api(
                project_dir,
                load_public=load_public,
                load_user=load_user,
                load_project=load_project,
                load_org=load_org,
                timeout=timeout,
            )

    def release_runtime(self) -> None:
        """Release execution resources, suppressing lost-sandbox errors.

        Unconfirmed peer transport drops are also suppressed and logged at WARNING.
        """
        stacks = _infra_stacks()
        key = id(self)
        stack = stacks.setdefault(key, [])
        # Push an isolated frame discarded on pop so suppressed release errors
        # cannot record into an enclosing _propagate_infra_error() scope.
        stack.append(_InfraFrame())
        try:
            super().release_runtime()
        except InfrastructureError as exc:
            if isinstance(exc.__cause__, httpx.RequestError):
                logger.warning(
                    "release_runtime failed on unconfirmed network error for %s/%s: %s",
                    self.atespace,
                    self.env_id,
                    exc,
                )
            else:
                logger.debug(
                    "Ignoring release_runtime failure on lost sandbox %s/%s: %s",
                    self.atespace,
                    self.env_id,
                    exc,
                )
        finally:
            stack.pop()
            if not stack:
                stacks.pop(key, None)

    def _record_and_compare_identity(self, uid: str, guest_boot_id: str) -> tuple[bool, bool]:
        """Record the first non-empty uid and guest_boot_id and report mismatches (OH-29, AE-29)."""
        with _IDENTITY_LOCK:
            kept_uid = getattr(self, "_uid", "")
            if not kept_uid and uid:
                self._uid = uid
                kept_uid = uid
            uid_mismatch = bool(kept_uid and uid and uid != kept_uid)
            kept_boot = getattr(self, "_guest_boot_id", "")
            if not kept_boot and guest_boot_id and (not kept_uid or uid == kept_uid):
                self._guest_boot_id = guest_boot_id
                kept_boot = guest_boot_id
            boot_mismatch = bool(kept_boot and guest_boot_id and guest_boot_id != kept_boot)
            return uid_mismatch, boot_mismatch

    def _record_initial_identity(self, *, timeout: float = START_PROBE_TIMEOUT) -> None:
        """Probe once after the first health wait to record sandbox identity (OH-29).

        A probe failure does not fail workspace start; the first later probe records it.
        """
        if self.env_id is None:
            return
        try:
            result = self._call(
                self._ate().probe(
                    self.env_id,
                    atespace=self.atespace,
                    timeout=timeout,
                ),
                timeout=timeout,
            )
        except Exception as exc:
            logger.warning(
                "initial liveness probe of %s/%s skipped: %s",
                self.atespace,
                self.env_id,
                exc,
            )
            return
        self._record_and_compare_identity(result.uid, result.guest_boot_id)
        if result.uid and result.guest_boot_id:
            self._initial_identity_recorded = True

    @property
    def alive(self) -> bool:
        """Whether the sandbox is usable and the agent-server answers /health (OH-28).

        Checks the port proxy's TLS settings first, then probes ``ate-env-api``
        (5 s deadline) for state, guest reachability and identity (``uid`` and
        ``guest_boot_id``), and finally queries ``/health`` through the port
        proxy (5 s timeout, waking a suspended workspace). Raises ``ValueError``
        when ``SUBSTRATE_ENV_TLS_*`` settings are invalid for ``proxy_url`` or
        ``api_url`` or when a file-backed bearer token fails to reload, and
        raises ``RuntimeError`` when called on the shared loop
        thread. Falls back to ``/health`` alone on ``Unimplemented``.
        """
        verify = self._verify()
        if self.env_id is None:
            return False
        client = self._ate()
        try:
            result = self._call(
                client.probe(
                    self.env_id,
                    atespace=self.atespace,
                    timeout=ALIVE_PROBE_TIMEOUT,
                ),
                timeout=ALIVE_PROBE_TIMEOUT,
            )
        except NotFoundError:
            return False
        except RpcError as exc:
            if exc.code != grpc.StatusCode.UNIMPLEMENTED:
                return False
        except (EnvError, TimeoutError):
            return False
        else:
            uid_mismatch, boot_mismatch = self._record_and_compare_identity(
                result.uid, result.guest_boot_id
            )
            if (
                result.status in (EnvironmentStatus.CRASHED, EnvironmentStatus.DELETING)
                or result.guest == GuestProbe.UNREACHABLE
                or uid_mismatch
                or boot_mismatch
            ):
                return False
        try:
            resp = httpx.get(
                f"{self._rest_host}/health",
                headers=dict(self._headers),
                timeout=5.0,
                verify=verify,
            )
        except httpx.HTTPError:
            return False
        return 200 <= resp.status_code < 300

    def _reset_persistent_5xx(self) -> None:
        client = self._client
        if client is None:
            return
        transports: list[Any] = [getattr(client, "_transport", None)]
        mounts = getattr(client, "_mounts", None)
        if isinstance(mounts, dict):
            transports.extend(mounts.values())
        for transport in transports:
            if isinstance(transport, _LostSandboxTransport):
                with transport._state_lock:
                    transport._consecutive_5xx = 0
                    if transport._final_state == "unreachable":
                        transport._final_state = None

    def assert_alive(
        self,
        *,
        timeout: float = ALIVE_PROBE_TIMEOUT,
        require_identity: bool = True,
    ) -> None:
        """Raise a typed InfrastructureError if the sandbox is dead, non-RUNNING, unreachable, or replaced (OH-49).

        Fails closed on ``UNIMPLEMENTED`` (no fallback to ``/health`` alone),
        requires ``EnvironmentStatus.RUNNING`` and ``GuestProbe.REACHABLE``,
        verifies non-empty ``(uid, guest_boot_id)`` identity when
        ``require_identity=True``, and checks ``GET /health`` within one shared
        monotonic ``timeout`` budget (note: ``httpx.Timeout(remaining)`` applies
        per phase rather than as a hard wall-clock cap on slow-drip responses).
        Neither ``ProbeEnvironment`` nor ``/health`` reads the task rootfs;
        callers must still inspect patch-extraction exit status and errors for
        live-guest rootfs ``EIO``.

        Notes:
            - Callers must call ``resume()`` before ``assert_alive()`` on a
              ``SUSPENDED`` or ``PAUSED`` workspace (``CRASHED`` raises
              ``SandboxStartError`` with ``reason="crashed"``, and other
              non-``RUNNING`` states raise ``SandboxUnavailableError`` naming
              ``result.status.name``).
            - ``timeout < 3 s`` sits below the server's
              ``DefaultProbeRunningBudget`` (3 s).
            - Older guests omitting ``guest_boot_id`` (AE-25) or a failed
              startup probe (OH-29) fail ``require_identity=True`` with
              ``SandboxUnavailableError``; pass ``require_identity=False`` to
              bypass missing-identity rejection (recorded identity mismatches
              still raise ``SandboxLostError``).
            - Raises ``TypeError`` / ``ValueError`` on invalid ``timeout`` or
              bad TLS/token settings, and ``RuntimeError`` if called on the
              shared gRPC loop thread.
        """
        if timeout is None or isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
            raise TypeError(f"timeout must be a positive finite float, got {timeout!r}")
        try:
            timeout_f = float(timeout)
        except OverflowError as exc:
            raise ValueError(
                f"timeout must be finite and in (0, {_MAX_TIMEOUT_S}]"
            ) from exc
        if not math.isfinite(timeout_f) or timeout_f <= 0.0 or timeout_f > _MAX_TIMEOUT_S:
            raise ValueError(
                f"timeout must be finite and in (0, {_MAX_TIMEOUT_S}], got {timeout_f!r}"
            )
        verify = self._verify()
        where = f"environment {self.atespace}/{self.env_id}"
        if self.env_id is None:
            err = SandboxUnavailableError(
                f"{where} has no active environment id",
                sandbox_id=None,
                status="no_env_id",
                retryable=False,
            )
            self._record_infra_error(err)
            raise err
        client = self._ate()
        deadline = time.monotonic() + timeout_f
        try:
            result = self._call(
                client.probe(self.env_id, atespace=self.atespace, timeout=timeout_f),
                timeout=timeout_f,
            )
        except InfrastructureError as exc:
            self._record_infra_error(exc)
            raise
        except NotFoundError:
            err = SandboxUnavailableError(
                f"{where} no longer exists",
                sandbox_id=self.env_id,
                status="grpc NOT_FOUND",
            )
            self._record_infra_error(err)
            raise err from None
        except RpcError as exc:
            retryable = exc.code not in _NON_RETRYABLE_GRPC_CODES
            err = SandboxUnavailableError(
                f"{where} liveness probe failed ({_redact(str(exc))})",
                sandbox_id=self.env_id,
                status=f"grpc {exc.code.name}" if exc.code is not None else "grpc RpcError",
                retryable=retryable,
            )
            self._record_infra_error(err)
            raise err from exc
        except (EnvError, TimeoutError) as exc:
            retryable = not isinstance(
                exc,
                (PermissionDeniedError, InvalidArgumentError, FailedPreconditionError),
            )
            err = SandboxUnavailableError(
                f"{where} liveness probe timed out or failed ({_redact(str(exc))})",
                sandbox_id=self.env_id,
                status=type(exc).__name__,
                retryable=retryable,
            )
            self._record_infra_error(err)
            raise err from exc
        else:
            if result.status == EnvironmentStatus.CRASHED:
                err = SandboxStartError(
                    f"{where} has crashed and will not recover (state CRASHED); "
                    "delete it and create a new one",
                    sandbox_id=self.env_id,
                    status="EnvironmentStatus.CRASHED",
                    reason=START_FAILURE_CRASHED,
                )
                self._record_infra_error(err)
                raise err
            if result.status == EnvironmentStatus.DELETING:
                err = SandboxUnavailableError(
                    f"{where} is being deleted (state DELETING)",
                    sandbox_id=self.env_id,
                    status="EnvironmentStatus.DELETING",
                )
                self._record_infra_error(err)
                raise err
            if result.status != EnvironmentStatus.RUNNING:
                err = SandboxUnavailableError(
                    f"{where} is not running (state {result.status.name}); "
                    "call resume() before asserting liveness",
                    sandbox_id=self.env_id,
                    status=f"EnvironmentStatus.{result.status.name}",
                )
                self._record_infra_error(err)
                raise err
            with _IDENTITY_LOCK:
                has_baseline = bool(
                    self._initial_identity_recorded and self._uid and self._guest_boot_id
                )
            uid_mismatch, boot_mismatch = self._record_and_compare_identity(
                result.uid, result.guest_boot_id
            )
            if uid_mismatch:
                err = SandboxLostError(
                    f"{where} was replaced by a different sandbox instance",
                    sandbox_id=self.env_id,
                    status="uid_mismatch",
                    reason="replaced",
                )
                self._record_infra_error(err)
                raise err
            if boot_mismatch:
                err = SandboxLostError(
                    f"{where} guest restarted with a new boot id",
                    sandbox_id=self.env_id,
                    status="boot_id_mismatch",
                    reason="restarted",
                )
                self._record_infra_error(err)
                raise err
            if result.guest != GuestProbe.REACHABLE:
                err = SandboxLostError(
                    f"{where} guest probe is not reachable ({result.guest.name})",
                    sandbox_id=self.env_id,
                    status=f"GuestProbe.{result.guest.name}",
                    reason="unreachable",
                )
                self._record_infra_error(err)
                raise err
            if require_identity and not has_baseline:
                err = SandboxUnavailableError(
                    f"{where} has no recorded startup identity (uid/guest_boot_id); "
                    "refusing to trust unverified sandbox for grading",
                    sandbox_id=self.env_id,
                    status="missing_baseline_identity",
                )
                self._record_infra_error(err)
                raise err
            if require_identity and (not result.uid or not result.guest_boot_id):
                err = SandboxUnavailableError(
                    f"{where} probe omitted required sandbox identity (uid/guest_boot_id)",
                    sandbox_id=self.env_id,
                    status="missing_identity",
                )
                self._record_infra_error(err)
                raise err
        health_remaining = deadline - time.monotonic()
        if health_remaining <= 0:
            err = SandboxUnavailableError(
                f"{where} /health check skipped: {timeout_f}s liveness budget expired after probe",
                sandbox_id=self.env_id,
                status="TimeoutError",
            )
            self._record_infra_error(err)
            raise err
        try:
            resp = httpx.get(
                f"{self._rest_host}/health",
                headers=dict(self._headers),
                timeout=health_remaining,
                verify=verify,
            )
        except httpx.HTTPError as exc:
            err = SandboxUnavailableError(
                f"{where} /health check failed ({_redact(str(exc))})",
                sandbox_id=self.env_id,
                status=type(exc).__name__,
                retryable=not _tls_failed(exc),
            )
            self._record_infra_error(err)
            raise err from exc
        if not (200 <= resp.status_code < 300):
            detail = _response_detail(resp)
            try:
                self._raise_if_gone(resp, detail)
            except InfrastructureError as exc:
                self._record_infra_error(exc)
                raise
            err = SandboxUnavailableError(
                f"{where} /health returned unhealthy status ({detail})",
                sandbox_id=self.env_id,
                status=f"HTTP {resp.status_code}",
                retryable=resp.status_code not in (400, 401, 403),
            )
            self._record_infra_error(err)
            raise err
        if time.monotonic() > deadline:
            err = SandboxUnavailableError(
                f"{where} /health HTTP {resp.status_code} arrived after {timeout_f}s liveness budget",
                sandbox_id=self.env_id,
                status="TimeoutError",
            )
            self._record_infra_error(err)
            raise err

    def ensure_alive_for_grading(self, *, timeout: float = ALIVE_PROBE_TIMEOUT) -> None:
        """Convenience alias for ``assert_alive(timeout=timeout, require_identity=True)`` (OH-49)."""
        self.assert_alive(timeout=timeout, require_identity=True)

    def _verify(self) -> ssl.SSLContext | bool:
        """httpx's verify for the port proxy: a new TLS context, or the default.

        A new one for each httpx client, because httpx sets the ALPN protocols
        of the context it gets. It reads the TLS files again, thus a client
        made after a certificate rotation gets the new files.
        """
        return tls_context_from_env(_base_url(self.proxy_url or self.api_url)) or True

    @property
    def _headers(self) -> dict[str, str]:
        headers = super()._headers
        headers.update(self.proxy_headers())
        return headers

    def get_secrets(self, names: list[str] | None = None, *,
                    agent_profile_id: str | None = None) -> dict[str, LookupSecret]:
        """The SDK's ``get_secrets()``, with lookups that the agent-server answers itself.

        The SDK points each ``LookupSecret`` at ``host`` and copies the request headers.
        Here ``host`` is the port proxy as this process reaches it: the agent-server in
        the sandbox cannot reach that address, and the headers carry ``api_token``. Thus
        each lookup names ``http://127.0.0.1:<server_port>/api/settings/secrets/<name>``
        and sends the session key only. The caller token never enters the sandbox.

        The agent-server answers these URLs in process when it was started with
        ``python -m openhands.agent_server``, as the layer starts it: that start sets
        ``OH_INTERNAL_SERVER_URL`` (``--host 0.0.0.0`` becomes ``127.0.0.1``). Started
        another way, it falls back to an HTTP request to its own loopback address,
        authenticated by the session key, which can stall its own event loop.
        """
        from openhands.sdk.secret import LookupSecret

        found = super().get_secrets(names, agent_profile_id=agent_profile_id)
        session_headers = super()._headers  # the SDK's headers: the session key, no api_token
        return {
            name: LookupSecret(url=self.local_secret_url(name), headers=dict(session_headers),
                               description=secret.description)
            for name, secret in found.items()
        }

    def local_secret_url(self, name: str) -> str:
        """The URL of secret ``name`` on the agent-server's own loopback address.

        ``name`` must follow the agent-server's rule for secret names. It is not
        URL-encoded: the agent-server's in-process resolver does not decode the path.
        """
        if not _SECRET_NAME.fullmatch(name):
            raise ValueError(
                f"secret name {name!r} is not valid: it must match {_SECRET_NAME.pattern}"
            )
        return f"http://127.0.0.1:{self.server_port}/api/settings/secrets/{name}"

    def proxy_headers(self) -> dict[str, str]:
        """Headers that authenticate a request to the port proxy itself.

        Add them to a request that goes to ``port_url(...)`` outside the SDK.
        Empty when no bearer token source is active.
        """
        source = getattr(self, "_auth_token_source", None)
        if source is None:
            return {}
        return {ENV_AUTHORIZATION_HEADER: f"Bearer {source()}"}

    def _ate(self):
        return _runtime.client(
            self.api_url,
            getattr(self, "_resolved_token", None),
            token_file=getattr(self, "_resolved_token_file", None),
        )

    def _call[T](self, coro: Coroutine[Any, Any, T], timeout: float = CALL_TIMEOUT) -> T:
        if _runtime.on_loop_thread():
            # Pass coro directly so _runtime.run closes it before raising RuntimeError,
            # instead of closing an unstarted asyncio.wait_for wrapper and leaking coro.
            return _runtime.run(coro, timeout=timeout)
        return _runtime.run(asyncio.wait_for(coro, timeout))

    def _owns(self) -> bool:
        return (self._created or self._attached) and not self._is_copy

    def _create(self) -> None:
        env_id = _new_env_id()
        object.__setattr__(self, "env_id", env_id)
        logger.info("Creating environment %s/%s from template %r%s",
                    self.atespace, env_id, self.template,
                    f" with image {self.image}" if self.image else "")
        try:
            self._call(
                self._ate().create(
                    env_id,
                    atespace=self.atespace,
                    template_name=self.template,
                    template_atespace=self.template_atespace,
                    rootfs_image=self.image,
                ),
                timeout=self.create_timeout,
            )
        except BaseException as exc:
            self._deleted = True  # this workspace never holds the environment
            if _may_exist_after(exc):
                self._delete_orphan(env_id)
            raise
        self._created = True

    def _delete_orphan(self, env_id: str) -> None:
        """Delete an environment whose create failed or timed out on this side.

        The server can finish the create after this side gave up, thus a
        NotFound is retried for a short time.
        """
        deadline = time.monotonic() + ORPHAN_DELETE_WINDOW
        delay = 0.5
        while True:
            try:
                self._call(self._ate().delete(env_id, atespace=self.atespace))
                logger.info("Deleted environment %s/%s after the failed create",
                            self.atespace, env_id)
                return
            except NotFoundError:
                if time.monotonic() + delay > deadline:
                    logger.warning(
                        "Environment %s/%s was not found after the failed create; it can "
                        "still appear on the server: delete it with `ate-env delete %s "
                        "--atespace %s`", self.atespace, env_id, env_id, self.atespace)
                    return
                time.sleep(delay)
                delay = min(delay * 2, 2.0)
            except Exception as exc:
                logger.warning("Error deleting environment %s/%s after the failed create: %s",
                               self.atespace, env_id, exc)
                return

    def port_url(self, port: int) -> str:
        """URL of another port in this environment, through the port proxy."""
        if self.env_id is None:
            raise RuntimeError("no environment")
        return port_url(self.proxy_url or self.api_url, self.atespace, self.env_id, port)

    def _wait_for_health(self, *, timeout: float, strict: bool = False) -> None:
        """Poll the agent-server's /health through the proxy until it answers.

        The first request also wakes a suspended environment. A 503 from the
        router (not running yet), a 502 and a refused connection are retried.
        Answers that waiting cannot change stop the wait at once: 401 and 403
        (the proxy refused the caller), 400 (the proxy refused the port or the
        id), 404 when the environment no longer exists, and 410 Gone or an
        ``X-Env-State`` of CRASHED or DELETING (ate-env-api's port proxy
        answers 410 with CRASHED for a crashed environment). While it retries,
        the wait also reads the environment's state over gRPC, at most once
        each STATE_CHECK_INTERVAL, and stops on CRASHED, DELETING or a deleted
        environment: a proxy without that answer passes the router's 503 for
        a crashed environment unchanged. When ``strict=False`` (cold creates,
        unset ``attach_health_timeout``, and ``resume()``), it runs one final
        state check before timing out unless a check just completed at the
        deadline. When ``strict=True`` (attaching with ``attach_health_timeout``
        set), in-loop state reads have no 1 s floor, are skipped once the
        deadline expires, late 200 responses after the deadline are rejected, and
        the post-deadline state read is omitted (``httpx.Timeout`` bounds each
        socket phase/read). A TLS handshake that a retry cannot fix raises
        ConnectionError at once. Otherwise a ``HealthTimeoutError`` (chained
        from ``TimeoutError``) is raised with the last answer when the deadline
        passes.
        """
        deadline = time.monotonic() + timeout
        url = f"{self._rest_host}/health"
        last = "no attempt"
        next_state_check = 0.0
        checked_at_deadline = False
        attempt = 0
        with httpx.Client(verify=self._verify()) as pool:
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                checked_at_deadline = False
                retry_after: float | None = None
                # One attempt can wait for the rest of the budget: the Substrate
                # router holds a request while the environment wakes, up to about
                # 10 s, then answers 504 (or 503 with X-Env-State through a port
                # proxy with the state check), which the loop retries. A shorter
                # client timeout would only cut that hold short.
                budget = remaining if strict else max(remaining, 1.0)
                headers = dict(self._headers)
                req_timeout = httpx.Timeout(budget, connect=min(10.0, budget))
                try:
                    resp = pool.get(url, headers=headers, timeout=req_timeout)
                except httpx.HTTPError as exc:
                    last = (
                        f"{type(exc).__name__}: "
                        f"{_redact_trace_err(str(exc), self._secret_values(headers))}"
                    )
                    if _tls_failed(exc):
                        raise ConnectionError(
                            f"TLS to the port proxy failed ({last}); check the URL's scheme and "
                            "SUBSTRATE_ENV_TLS_CA_FILE, _SERVER_NAME and _CLIENT_CERT"
                        ) from exc
                else:
                    code = resp.status_code
                    if 200 <= code < 300:
                        if not strict or time.monotonic() <= deadline:
                            return
                        last = f"HTTP {code} arrived after {timeout}s deadline"
                        break
                    last = _response_detail(
                        resp, secrets_to_redact=self._secret_values(headers)
                    )
                    self._raise_if_gone(resp, last)
                    if code in (401, 403):
                        raise PermissionError(
                            f"the port proxy refused the request for {self.atespace}/{self.env_id} "
                            f"({last}); api_token / api_token_file must provide ate-env-api's bearer token"
                        )
                    if code == 400:
                        raise ValueError(f"the port proxy rejected {url} ({last})")
                    if code == 404:
                        state_timeout = _read_timeout(deadline, strict=strict)
                        if strict and state_timeout <= 0:
                            break
                        self._raise_if_state_is_final(last, state_timeout)
                        next_state_check = time.monotonic() + STATE_CHECK_INTERVAL
                        checked_at_deadline = time.monotonic() >= deadline
                    if code == 503:
                        retry_after = _parse_retry_after(resp)
                finally:
                    pool.cookies.clear()
                if time.monotonic() >= next_state_check:
                    state_timeout = _read_timeout(deadline, strict=strict)
                    if strict and state_timeout <= 0:
                        break
                    next_state_check = time.monotonic() + STATE_CHECK_INTERVAL
                    self._raise_if_state_is_final(last, state_timeout)
                    checked_at_deadline = time.monotonic() >= deadline
                backoff = ATTACH_POLL_BACKOFF_S[min(attempt, len(ATTACH_POLL_BACKOFF_S) - 1)]
                if retry_after is not None:
                    backoff = max(backoff, retry_after)
                attempt += 1
                sleep_for = min(backoff, max(deadline - time.monotonic(), 0))
                if sleep_for > 0:
                    checked_at_deadline = False
                    time.sleep(sleep_for)
        if not checked_at_deadline and not strict:
            self._raise_if_state_is_final(last, STATE_READ_TIMEOUT)
        msg = (
            f"agent-server in {self.atespace}/{self.env_id} did not answer "
            f"/health within {timeout}s; last: {last}"
        )
        raise HealthTimeoutError(msg, sandbox_id=self.env_id) from TimeoutError(msg)

    def _raise_if_gone(self, resp: httpx.Response, last: str) -> None:
        """Raise when an answer says that the environment will not wake.

        A crashed environment stays crashed: only a new one helps. Any answer
        with ``X-Env-State: CRASHED`` counts, whatever its status, and so does
        410 Gone without the header.
        """
        state = resp.headers.get(ENV_STATE_HEADER, "").strip().upper()
        where = f"environment {self.atespace}/{self.env_id}"
        status = f"HTTP {resp.status_code}"
        if state == "CRASHED" or resp.status_code == 410:
            raise SandboxStartError(
                f"{where} has crashed and will not recover ({last}); delete it and "
                "create a new one",
                sandbox_id=self.env_id,
                status=status,
                reason=START_FAILURE_CRASHED,
            )
        if state == "DELETING":
            raise SandboxUnavailableError(
                f"{where} is being deleted ({last})",
                sandbox_id=self.env_id,
                status=status,
            )

    def _raise_if_state_is_final(self, last: str, timeout: float) -> None:
        """Raise when GetEnvironment says the environment will not wake.

        An error other than NotFound says nothing about the environment; the
        wait goes on.
        """
        where = f"environment {self.atespace}/{self.env_id}"
        try:
            info = self._call(self._ate().get(self.env_id, atespace=self.atespace), timeout=timeout)
        except NotFoundError:
            raise SandboxUnavailableError(
                f"{where} no longer exists ({last})",
                sandbox_id=self.env_id,
                status="grpc NOT_FOUND",
            ) from None
        except Exception as exc:
            logger.debug("state check of %s skipped: %s", where, exc)
            return
        if info.status == EnvironmentStatus.CRASHED:
            raise SandboxStartError(
                f"{where} has crashed and will not recover (state CRASHED; last: {last}); "
                "delete it and create a new one",
                sandbox_id=self.env_id,
                status="EnvironmentStatus.CRASHED",
                reason=START_FAILURE_CRASHED,
            )
        if info.status == EnvironmentStatus.DELETING:
            raise SandboxUnavailableError(
                f"{where} is being deleted (state DELETING; last: {last})",
                sandbox_id=self.env_id,
                status="EnvironmentStatus.DELETING",
            )

    def _check_session_key(self, *, timeout: float | None = None) -> None:
        """Fail at construction when the agent-server rejects api_key.

        /health answers without a key; the command API does not. The SDK turns
        a rejected command into a failed result, not an error, thus check once
        here. ``/api/bash/bash_events/search`` is not a public API: agent-server
        1.55.0, the version pinned in pyproject.toml and layer/requirements.in,
        serves it behind the session key. Check it again when the pin moves; a
        404 skips the check with a warning instead of failing.
        """
        kwargs: dict[str, Any] = {"params": {"limit": 1}}
        if timeout is not None:
            kwargs["timeout"] = timeout
        resp = self.client.get(f"{self.api_prefix}/bash/bash_events/search", **kwargs)
        if resp.status_code in (401, 403):
            detail = f"HTTP {resp.status_code}: {resp.text.strip()[:200]}"
            if _from_port_proxy(resp):
                # The token can change after the health wait, e.g. a rotation.
                raise PermissionError(
                    f"the port proxy refused the request for {self.atespace}/{self.env_id} "
                    f"({detail}); api_token / api_token_file must provide ate-env-api's current bearer token")
            raise PermissionError(
                f"agent-server in {self.atespace}/{self.env_id} rejected the session key "
                f"({detail}); api_key must match the template's OH_SESSION_API_KEYS_0")
        if resp.status_code == 404:
            logger.warning("session key not checked: the agent-server has no "
                           "/api/bash/bash_events/search (version other than 1.55.0?)")
            return
        resp.raise_for_status()

    def _ensure_working_dir(self) -> None:
        result = self.execute_command(f"mkdir -p {shlex.quote(self.working_dir)}", timeout=30)
        if result.exit_code != 0:
            logger.warning("Could not create working_dir %s: %s", self.working_dir,
                           (result.stderr or result.stdout).strip()[:200])

    def _check_versions(self) -> None:
        """Warn when the local openhands-sdk and the agent-server's differ in version."""
        try:
            from importlib.metadata import version

            local = version("openhands-sdk")
            info = self.get_server_info()
            remote = str(info.get("sdk_version") or info.get("version") or "")
        except InfrastructureError:
            raise
        except Exception as exc:  # informational only
            logger.debug("version check skipped: %s", exc)
            return
        if remote and remote != local:
            logger.warning("openhands-sdk %s talks to an agent-server with openhands-sdk %s; "
                           "keep both at one version (see the layer's requirements.in)",
                           local, remote)

    def pause(self) -> None:
        """Suspend the environment. Its filesystem is kept in the snapshot.

        Close any ``RemoteConversation`` on this workspace first. A live one
        keeps its event WebSocket: the suspend breaks it, the SDK reconnects
        after about a second, and the proxy wakes the environment for that
        request, thus it does not stay suspended and keeps a worker. To park
        between agent turns, close the conversation, call pause(), and after
        resume() reattach it with
        ``Conversation(agent=..., workspace=self, conversation_id=...)``; the
        agent-server keeps the conversation.
        """
        if self.env_id is None or self._deleted:
            raise RuntimeError("Cannot pause: no active environment")
        logger.info("Suspending environment %s/%s", self.atespace, self.env_id)
        # The HTTP client stays open: its pooled connections go to
        # ate-env-api, not to the actor, and the port proxy re-dials the
        # actor after the wake. A live RemoteConversation holds this client,
        # thus closing it would break the conversation.
        self._call(self._ate().suspend(self.env_id, atespace=self.atespace))

    def resume(self) -> None:
        """Wake the environment and wait for the agent-server.

        Any request wakes a suspended environment; this one makes the wait
        explicit. With an active bearer token source or client certificate, host gets a new
        port capability first (``renew_ws_capability()``), thus a conversation reattached after the
        resume can open its event WebSocket however long the pause was. The
        HTTP client does not change, thus a ``RemoteConversation`` created
        before pause() keeps working.
        """
        if self.env_id is None or self._deleted:
            raise RuntimeError("Cannot resume: no active environment")
        logger.info("Resuming environment %s/%s", self.atespace, self.env_id)
        if self._has_credential():
            self._set_host()
        self._wait_for_health(timeout=self.health_check_timeout, strict=False)
        self._reset_persistent_5xx()

    def __enter__(self) -> AteEnvWorkspace:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:  # type: ignore[no-untyped-def]
        """Send completion callbacks, then clean up."""
        try:
            super().__exit__(exc_type, exc_val, exc_tb)
        finally:
            self.cleanup()

    def __del__(self) -> None:
        # During interpreter shutdown the loop thread can be gone, and a call
        # on it would hang; the atexit hook in _runtime has closed it.
        if sys.is_finalizing():
            return
        try:
            if getattr(self, "__pydantic_private__", None) is not None:
                self.cleanup()
        except Exception:
            pass  # never raise from __del__

    async def _delete_quietly(self) -> None:
        """Delete the environment on the loop; log, never raise."""
        try:
            await asyncio.wait_for(self._ate().delete(self.env_id, atespace=self.atespace), CALL_TIMEOUT)
        except NotFoundError:
            pass
        except Exception as exc:
            logger.warning("Error deleting environment %s/%s: %s", self.atespace, self.env_id, exc)

    def cleanup(self) -> None:
        """Drop HTTP state and delete the environment when owned (idempotent).

        Only the workspace that created or attached the environment deletes
        it: never a copy, and never a workspace whose constructor failed before
        the create or the attach succeeded.
        """
        try:
            self.reset_client()
        except Exception:
            pass
        if not self._owns() or self._deleted or self.env_id is None:
            return
        delete = self.delete_on_exit if self.delete_on_exit is not None else self._created
        if not delete:
            return
        self._deleted = True
        if _runtime.on_loop_thread():
            # cleanup() (through __del__, or a callback) on the loop thread:
            # waiting here would block the loop that runs the delete. Schedule
            # it and return; the loop finishes it.
            logger.warning("Deleting environment %s/%s from the loop thread: scheduled without waiting",
                           self.atespace, self.env_id)
            _runtime.submit(self._delete_quietly())
            return
        try:
            logger.info("Deleting environment %s/%s", self.atespace, self.env_id)
            self._call(self._ate().delete(self.env_id, atespace=self.atespace))
        except NotFoundError:
            pass
        except Exception as exc:
            logger.warning("Error deleting environment %s/%s: %s", self.atespace, self.env_id, exc)
