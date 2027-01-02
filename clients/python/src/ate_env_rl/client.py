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

"""Async client for the ate-env-api service."""

from __future__ import annotations

import collections
import contextlib
import dataclasses
import logging
import math
import numbers
import os
import re
import ssl
import threading
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import nullcontext
from datetime import timedelta, timezone
from typing import Any

import grpc
import grpc.aio

from ._gen.ateenv.v1alpha import env_pb2, env_pb2_grpc, guest_pb2_grpc
from .config import SecretStr, TracerConfig, _normalize_auth_token_file_path
from .env import Env
from .errors import SandboxProtocolError, map_rpc_error
from .faults import FAULT_PHASE_BEFORE_EPISODE, FAULT_PHASE_DURING_EPISODE
from .telemetry import metrics
from .telemetry.trace_recorder import (
    annotate_span,
    current_warm_claim,
    in_driver_span,
    is_measure_mode,
    register_env_meta,
)
from .telemetry.tracing import (
    CLIENT_SPAN_PREFIX,
    _trace_interceptors,
    image_ref_attr,
    rpc_attrs,
    set_fault_attributes,
    start_span,
    tracer_from_config,
)
from .types import (
    EgressHostCheck,
    EgressPolicy,
    EgressPolicyUpdate,
    EnvironmentInfo,
    EnvironmentPage,
    EnvironmentStatus,
    ForkResult,
    ImageStatus,
    PlacementDomain,
    PortCapability,
    ProbeResult,
    PullCheckResult,
    ServerInfo,
    SnapshotInfo,
    SnapshotPage,
    SuspendMode,
    WarmImageCoverage,
    WarmProbe,
    _egress_host_check_from_pb,
    _egress_policy_from_pb,
    _egress_policy_to_pb,
    _egress_policy_update_from_pb,
    _environment_info_from_pb,
    _image_status_from_pb,
    _placement_domain_from_pb,
    _port_capability_from_pb,
    _probe_result_from_pb,
    _pull_check_result_from_pb,
    _server_info_from_pb,
    _snapshot_info_from_pb,
    _warm_coverage_from_pb,
    _warm_probe_from_pb,
)

__all__ = [
    "AuthTokenSource",
    "Client",
    "DEFAULT_ATESPACE",
    "resolve_auth_token_source",
    "tls_context_from_env",
]

DEFAULT_ATESPACE = "ate-env"


_GRPC_SCHEMES = frozenset(
    {"dns", "unix", "unix-abstract", "xds", "ipv4", "ipv6", "google-c2p"}
)


def _normalize_target(endpoint: str) -> str:
    if "://" in endpoint:
        scheme = endpoint.split("://", 1)[0]
        if scheme not in ("http", "https") and scheme.lower() not in _GRPC_SCHEMES:
            raise ValueError(
                f"ate_env_rl: endpoint {endpoint!r} has unsupported scheme {scheme!r} "
                "(use http://, https://, host:port, or a gRPC scheme such as dns:/// or unix:///)"
            )
    target = endpoint
    if target.startswith("https://"):
        target = target[len("https://") :]
    elif target.startswith("http://"):
        target = target[len("http://") :]
    target = target.rstrip("/")
    if not target:
        raise ValueError(f"ate_env_rl: endpoint {endpoint!r} has an empty target")
    return target


_ENVIRONMENT_SERVICE = "ateenv.v1alpha.EnvironmentService"

# Classified Client operations -> fault classification phase (AC-25.2, AC-26.1).
# Teardown (delete_environment) and discovery/warm helpers stay outside fault classification.
_CLIENT_FAULT_PHASES: dict[str, str] = {
    "create_environment": FAULT_PHASE_BEFORE_EPISODE,
    "get_environment": FAULT_PHASE_DURING_EPISODE,
    "suspend_environment": FAULT_PHASE_DURING_EPISODE,
    "set_environment_time_to_live": FAULT_PHASE_DURING_EPISODE,
    "fork_environment": FAULT_PHASE_DURING_EPISODE,
    "set_environment_egress_policy": FAULT_PHASE_DURING_EPISODE,
    "get_environment_egress_policy": FAULT_PHASE_DURING_EPISODE,
    "check_environment_egress": FAULT_PHASE_DURING_EPISODE,
}

# The range of an int32 proto field. protobuf raises ValueError for a value
# outside it when the message is built, before any RPC.
_INT32_MIN = -(2**31)
_INT32_MAX = 2**31 - 1

# Match the server's control-plane receive limit so a full 1,000-item
# ListEnvironments page of 4,096-byte crash reasons fits.
_MAX_GRPC_RECV_BYTES = 32 * 1024 * 1024

# The largest timeout the SDK accepts: 100 years of 365 days, which is
# 3,153,600,000 seconds. The bound is fixed, so the same value passes or
# fails on every day. grpc fails a call with DEADLINE_EXCEEDED, and does not
# send it, when time.time() + timeout reaches 2**63 nanoseconds, which is
# 11 April 2262 (measured with grpcio 1.85.0 and 1.86.0). 100 years stays
# below that until 2162.
_MAX_TIMEOUT_S = 100 * 365 * 24 * 60 * 60


def _as_timedelta(value: float | timedelta) -> timedelta:
    """A duration argument, seconds or a timedelta, as a timedelta.

    A timedelta holds whole microseconds. A non-zero number of seconds below
    one microsecond, positive or negative, would round to zero, which a time
    to live reads as "no deadline": it is refused with ValueError. A number
    too large for a timedelta (including infinities) is also refused with
    ValueError.
    """
    if isinstance(value, timedelta):
        return value
    try:
        delta = timedelta(seconds=value)
    except OverflowError:
        # The value is not printed: an integer can have thousands of digits.
        raise ValueError("a duration overflows timedelta") from None
    if value != 0 and delta == timedelta(0):
        raise ValueError(f"a duration of {value!r} s is below one microsecond")
    return delta


def _snapshot_ttl_timedelta(name: str, value: float | timedelta) -> timedelta:
    """Validate a snapshot TTL argument before converting it to a timedelta.

    Rejects booleans with TypeError and non-zero numeric magnitudes below 1
    microsecond with ValueError before ``timedelta`` rounds half-to-even.
    """
    if isinstance(value, bool):
        raise TypeError(f"{name} must be seconds or a timedelta, got bool")
    if isinstance(value, (int, float)) and 0 < abs(value) < 1e-6:
        raise ValueError(f"a duration of {value!r} s is below one microsecond")
    return _as_timedelta(value)


def _grpc_timeout(timeout: float | timedelta | None) -> float | None:
    """A ``timeout`` argument, seconds or a timedelta, as gRPC deadline seconds.

    None sets no deadline. A value that is neither a number nor a timedelta
    is refused with TypeError. A negative, NaN or infinite one is refused with
    ValueError, and so is a number too large for a float. A finite one above
    100 years (``_MAX_TIMEOUT_S``, 3,153,600,000 seconds) is refused with
    ValueError too, and exactly 100 years is accepted. Each error is raised
    before any RPC. grpc does not send a call whose timeout is infinite or
    ends after 11 April 2262: it fails it with DEADLINE_EXCEEDED.
    """
    if timeout is None:
        return None
    if isinstance(timeout, timedelta):
        seconds = timeout.total_seconds()
    elif isinstance(timeout, numbers.Real) and not isinstance(timeout, bool):
        try:
            seconds = float(timeout)
        except OverflowError:
            # The value is not printed: it can have thousands of digits.
            raise ValueError(
                "ate_env_rl: timeout must be a finite number of seconds, zero or more,"
                " not a number that a float cannot hold"
            ) from None
        if seconds == 0 and timeout < 0:
            # A negative number too small for a float becomes -0.0, and
            # -0.0 < 0 is false. The value is not printed: it can have
            # thousands of digits.
            raise ValueError(
                "ate_env_rl: timeout must be a finite number of seconds, zero or more,"
                " not a negative number that a float rounds to zero"
            )
    else:
        raise TypeError(
            f"ate_env_rl: timeout takes seconds or a timedelta, not {type(timeout).__name__}"
        )
    if not math.isfinite(seconds) or seconds < 0:
        raise ValueError(
            f"ate_env_rl: timeout must be a finite number of seconds, zero or more, not {timeout!r}"
        )
    if seconds > _MAX_TIMEOUT_S:
        # The float is printed: the value itself can have thousands of digits.
        raise ValueError(
            f"ate_env_rl: timeout must be at most {_MAX_TIMEOUT_S} seconds (100 years),"
            f" not {seconds!r} seconds"
        )
    return seconds


def _env_rpc_attrs(method: str, target: str | None) -> dict[str, object]:
    return rpc_attrs(_ENVIRONMENT_SERVICE, method, target)


class _ClientCallDetails(
    collections.namedtuple(
        "_ClientCallDetails",
        ["method", "timeout", "metadata", "credentials", "wait_for_ready"],
    ),
    grpc.aio.ClientCallDetails,
):
    pass


class _BaseAuthInterceptor:
    def __init__(self, token_source: Callable[[], str]):
        self._token_source = token_source

    def _inject(self, details: grpc.aio.ClientCallDetails) -> _ClientCallDetails:
        md = list(details.metadata or [])
        if not any(k.lower() == "authorization" for k, _ in md):
            md.append(("authorization", f"Bearer {self._token_source()}"))
        return _ClientCallDetails(
            details.method,
            details.timeout,
            md,
            details.credentials,
            details.wait_for_ready,
        )


class _UnaryUnaryAuthInterceptor(_BaseAuthInterceptor, grpc.aio.UnaryUnaryClientInterceptor):
    async def intercept_unary_unary(self, continuation, client_call_details, request):
        return await continuation(self._inject(client_call_details), request)


class _UnaryStreamAuthInterceptor(_BaseAuthInterceptor, grpc.aio.UnaryStreamClientInterceptor):
    async def intercept_unary_stream(self, continuation, client_call_details, request):
        return await continuation(self._inject(client_call_details), request)


class _StreamUnaryAuthInterceptor(_BaseAuthInterceptor, grpc.aio.StreamUnaryClientInterceptor):
    async def intercept_stream_unary(self, continuation, client_call_details, request_iterator):
        return await continuation(self._inject(client_call_details), request_iterator)


class _StreamStreamAuthInterceptor(_BaseAuthInterceptor, grpc.aio.StreamStreamClientInterceptor):
    async def intercept_stream_stream(self, continuation, client_call_details, request_iterator):
        return await continuation(self._inject(client_call_details), request_iterator)


# The environment variables that hold the bearer token or its file when
# neither auth_token nor auth_token_file is given. The ate-env CLI reads
# the same ones.
_AUTH_TOKEN_ENV = "SUBSTRATE_ENV_AUTH_TOKEN"
_AUTH_TOKEN_FILE_ENV = "SUBSTRATE_ENV_AUTH_TOKEN_FILE"


class _TokenFile:
    """Reads a bearer token from a file and reloads it when its stat changes.

    Each call stats the file and reads it again only when its device/inode,
    modification time or size changed, matching the Go client and server. An
    in-place rewrite that keeps the size and the modification time is missed,
    for example a token of the same length written within one second on a
    filesystem with one-second timestamps; writers must replace the file
    atomically rather than truncating in place. If a reload fails, the cached
    token is cleared and ``ValueError`` is raised locally before any RPC.
    """

    def __init__(self, path: str, *, source: str):
        self._path = path
        self._source = source
        self._lock = threading.Lock()
        self._cached: str | None = None
        self._stat: tuple[int, int, int, int] | None = None
        self.get()

    def __repr__(self) -> str:
        return f"_TokenFile(path={self._path!r})"

    @staticmethod
    def _key(st: os.stat_result) -> tuple[int, int, int, int]:
        return (st.st_dev, st.st_ino, st.st_mtime_ns, st.st_size)

    def get(self) -> str:
        with self._lock:
            try:
                st = os.stat(self._path)
            except (OSError, ValueError) as e:
                self._cached = None
                self._stat = None
                raise ValueError(f"ate_env_rl: reading {self._source} {self._path}: {e}") from e
            key = self._key(st)
            if self._stat == key and self._cached is not None:
                return self._cached
            try:
                with open(self._path, encoding="utf-8") as f:
                    open_key = self._key(os.fstat(f.fileno()))
                    token = f.read().strip()
            except (OSError, ValueError) as e:
                self._cached = None
                self._stat = None
                raise ValueError(f"ate_env_rl: reading {self._source} {self._path}: {e}") from e
            if not token:
                self._cached = None
                self._stat = None
                raise ValueError(f"ate_env_rl: {self._source} {self._path} is empty")
            if any(ord(c) < 0x20 or ord(c) >= 0x7F for c in token):
                self._cached = None
                self._stat = None
                raise ValueError(
                    f"ate_env_rl: {self._source} {self._path} "
                    "contains a control or non-ASCII character"
                )
            self._cached = token
            self._stat = open_key
            return token


class AuthTokenSource:
    """Resolved bearer token source returned by :func:`resolve_auth_token_source`.

    Calling an instance returns the current bearer token. File-backed sources
    expose the normalized ``str`` path on :attr:`path` and reload the file
    thread-safely when ``(st_dev, st_ino, st_mtime_ns, st_size)`` changes.
    Static sources have ``path is None``.

    ``repr`` and ``str`` redact both static and cached tokens, and
    ``copy.deepcopy`` returns ``self`` so callers can copy models holding a
    file-backed source without pickling its lock.
    """

    __slots__ = ("_static", "_file")

    def __init__(
        self,
        *,
        _static: str | None = None,
        _file: _TokenFile | None = None,
    ) -> None:
        if (_static is None) == (_file is None):
            raise ValueError(
                "ate_env_rl: construct AuthTokenSource via resolve_auth_token_source()"
            )
        self._static = _static
        self._file = _file

    @classmethod
    def _from_static(cls, token: str) -> AuthTokenSource:
        return cls(_static=token)

    @classmethod
    def _from_file(cls, token_file: _TokenFile) -> AuthTokenSource:
        return cls(_file=token_file)

    @property
    def path(self) -> str | None:
        """Normalized file path for a file-backed source, or ``None`` when static."""
        return self._file._path if self._file is not None else None

    def __call__(self) -> str:
        """Return the current bearer token, reloading from disk when its stat changed."""
        if self._file is not None:
            return self._file.get()
        assert self._static is not None
        return self._static

    def __repr__(self) -> str:
        if self._file is not None:
            return f"AuthTokenSource(path={self._file._path!r})"
        return "AuthTokenSource(token='**********')"

    def __str__(self) -> str:
        return repr(self)

    def __copy__(self) -> AuthTokenSource:
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> AuthTokenSource:
        return self


def _auth_token_type_name(value: object) -> str:
    cls = type(value)
    return (
        f"{cls.__module__}.{cls.__qualname__}"
        if cls.__name__ == "SecretStr"
        else cls.__name__
    )


def _unwrap_auth_token(auth_token: str | SecretStr | None) -> str | None:
    if auth_token is None:
        return None
    if isinstance(auth_token, SecretStr):
        unwrapped = auth_token.get_secret_value()
        if not isinstance(unwrapped, str):
            raise TypeError(
                "ate_env_rl: auth_token.get_secret_value() must return a str, "
                f"not {_auth_token_type_name(unwrapped)}"
            )
        return unwrapped if type(unwrapped) is str else str.__str__(unwrapped)
    if not isinstance(auth_token, str):
        raise TypeError(
            "ate_env_rl: auth_token must be a str or ate_env_rl.config.SecretStr, "
            f"not {_auth_token_type_name(auth_token)}"
        )
    return auth_token if type(auth_token) is str else str.__str__(auth_token)


def _normalize_auth_token_file(
    auth_token_file: str | os.PathLike[str] | None,
) -> str | None:
    return _normalize_auth_token_file_path(auth_token_file, prefix="ate_env_rl: ")


def resolve_auth_token_source(
    *,
    auth_token: str | SecretStr | None = None,
    auth_token_file: str | os.PathLike[str] | None = None,
) -> AuthTokenSource | None:
    """Resolve explicit auth arguments or ``SUBSTRATE_ENV_AUTH_TOKEN*`` into a token source.

    Passing both ``auth_token`` and ``auth_token_file`` as non-``None`` raises
    ``ValueError`` before type checks. An explicit ``auth_token`` unwraps
    ``ate_env_rl.config.SecretStr`` (returning ``None`` for ``""`` or
    ``SecretStr("")`` to opt out of environment fallback) and keeps plain
    ``str`` values verbatim. An explicit ``auth_token_file`` accepts ``str`` or
    ``os.PathLike[str]``, rejects ``""``, and validates and reads the trimmed
    file immediately.

    When both arguments are ``None``, this reads stripped
    ``SUBSTRATE_ENV_AUTH_TOKEN`` and ``SUBSTRATE_ENV_AUTH_TOKEN_FILE`` (raising
    ``ValueError`` if both are non-empty) and returns ``None`` when both are
    unset or whitespace-only.
    """
    if auth_token is not None and auth_token_file is not None:
        raise ValueError("ate_env_rl: pass either auth_token or auth_token_file, not both")
    token = _unwrap_auth_token(auth_token)
    if token is not None:
        return AuthTokenSource._from_static(token) if token else None
    path = _normalize_auth_token_file(auth_token_file)
    if path is not None:
        return AuthTokenSource._from_file(_TokenFile(path, source="auth_token_file"))
    # Secrets often end in a newline, which gRPC refuses in metadata.
    env_token = os.environ.get(_AUTH_TOKEN_ENV, "").strip()
    env_token_file = os.environ.get(_AUTH_TOKEN_FILE_ENV, "").strip()
    if env_token and env_token_file:
        raise ValueError(
            f"ate_env_rl: {_AUTH_TOKEN_ENV} and {_AUTH_TOKEN_FILE_ENV} cannot both be set"
        )
    if env_token_file:
        return AuthTokenSource._from_file(
            _TokenFile(env_token_file, source=_AUTH_TOKEN_FILE_ENV)
        )
    if env_token:
        if any(ord(c) < 0x20 or ord(c) >= 0x7F for c in env_token):
            raise ValueError(
                f"ate_env_rl: {_AUTH_TOKEN_ENV} contains a control or non-ASCII character"
            )
        return AuthTokenSource._from_static(env_token)
    return None


# The environment variables that make a channel the client creates for an
# https:// endpoint trust other roots, expect another server name and present
# a client certificate. The ate-env CLI reads the same ones.
_TLS_CA_FILE_ENV = "SUBSTRATE_ENV_TLS_CA_FILE"
_TLS_SERVER_NAME_ENV = "SUBSTRATE_ENV_TLS_SERVER_NAME"
_TLS_CLIENT_CERT_ENV = "SUBSTRATE_ENV_TLS_CLIENT_CERT"

_PEM_BLOCK = re.compile(rb"-----BEGIN ([A-Z0-9 ]+)-----.*?-----END \1-----\r?\n?", re.DOTALL)


def _read_tls_file(var: str, path: str) -> bytes:
    try:
        with open(path, "rb") as f:
            return f.read()
    except OSError as e:
        raise ValueError(f"ate_env_rl: reading {var} {path}: {e}") from e


def _no_password() -> bytes:
    raise ValueError("the private key is encrypted")


def _load_client_cert(ctx: ssl.SSLContext, cert_file: str) -> None:
    try:
        ctx.load_cert_chain(cert_file, password=_no_password)
    except (ssl.SSLError, ValueError, OSError) as e:
        raise ValueError(f"ate_env_rl: {_TLS_CLIENT_CERT_ENV} {cert_file} does not load: {e}") from e


def _pem_blocks(data: bytes) -> list[tuple[bytes, bytes]]:
    return [(m.group(1), m.group(0)) for m in _PEM_BLOCK.finditer(data)]


@dataclasses.dataclass(frozen=True)
class _TLSEnv:
    """The validated SUBSTRATE_ENV_TLS_* variables of an https:// endpoint."""

    root: bytes | None  # the CERTIFICATE blocks of the CA file
    cert_file: str | None  # the client credential bundle
    key: bytes | None
    chain: bytes | None
    server_name: str | None


def _tls_env(endpoint: str) -> _TLSEnv | None:
    """The SUBSTRATE_ENV_TLS_* variables for endpoint, read and checked.

    None for an endpoint without https://. Any of the variables with such an
    endpoint is an error, so a forgotten scheme does not send the token in
    plaintext.
    """
    values = {
        var: os.environ.get(var, "").strip()
        for var in (_TLS_CA_FILE_ENV, _TLS_SERVER_NAME_ENV, _TLS_CLIENT_CERT_ENV)
    }
    if not endpoint.startswith("https://"):
        set_vars = [var for var, value in values.items() if value]
        if set_vars:
            raise ValueError(
                f"ate_env_rl: an https:// endpoint is required with {', '.join(set_vars)}, "
                f"got {endpoint!r}"
            )
        return None
    root = None
    if ca_file := values[_TLS_CA_FILE_ENV]:
        ca_data = _read_tls_file(_TLS_CA_FILE_ENV, ca_file)
        certs = [block for kind, block in _pem_blocks(ca_data) if kind == b"CERTIFICATE"]
        if not certs:
            raise ValueError(
                f"ate_env_rl: {_TLS_CA_FILE_ENV} {ca_file} holds no PEM certificate"
            )
        root = b"\n".join(certs)
        try:
            # Parses the bundle as the Go client does, so a bad file fails
            # here and not at the first call.
            ssl.create_default_context(cadata=root.decode())
        except (ssl.SSLError, ValueError) as e:
            raise ValueError(
                f"ate_env_rl: {_TLS_CA_FILE_ENV} {ca_file} holds no PEM certificate: {e}"
            ) from e
    key = chain = None
    if cert_file := values[_TLS_CLIENT_CERT_ENV]:
        # One credential bundle, as the kubelet projects it: the chain and
        # the key in one file, in either order.
        blocks = _pem_blocks(_read_tls_file(_TLS_CLIENT_CERT_ENV, cert_file))
        keys = [block for kind, block in blocks if kind.endswith(b"PRIVATE KEY")]
        certs = [block for kind, block in blocks if kind == b"CERTIFICATE"]
        if len(keys) != 1 or not certs:
            raise ValueError(
                f"ate_env_rl: {_TLS_CLIENT_CERT_ENV} {cert_file} must hold one PEM private key "
                "and its certificate chain"
            )
        # Checks that the key is not encrypted and matches the certificate,
        # as the Go client does.
        _load_client_cert(ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT), cert_file)
        key, chain = keys[0], b"\n".join(certs)
    return _TLSEnv(
        root=root,
        cert_file=cert_file or None,
        key=key,
        chain=chain,
        server_name=values[_TLS_SERVER_NAME_ENV] or None,
    )


def _tls_from_env(endpoint: str) -> tuple[grpc.ChannelCredentials | None, list[tuple[str, Any]]]:
    """The channel credentials and options of the SUBSTRATE_ENV_TLS_* variables.

    An https:// endpoint gets TLS with the system roots unless the variables
    set others.
    """
    tls = _tls_env(endpoint)
    if tls is None:
        return None, []
    credentials = grpc.ssl_channel_credentials(
        root_certificates=tls.root, private_key=tls.key, certificate_chain=tls.chain
    )
    options: list[tuple[str, Any]] = []
    if tls.server_name:
        options.append(("grpc.ssl_target_name_override", tls.server_name))
    return credentials, options


class _ServerNameContext(ssl.SSLContext):
    """An SSLContext that sends and verifies one server name for every connection.

    httpx (httpcore), websockets, aiohttp and asyncio all pass the URL's host
    as server_hostname to wrap_socket or wrap_bio. This context replaces it
    with server_name, for SNI and the certificate check, as
    grpc.ssl_target_name_override and Go's tls.Config.ServerName do.
    """

    server_name: str

    def wrap_socket(  # type: ignore[override]
        self,
        sock: Any,
        server_side: bool = False,
        do_handshake_on_connect: bool = True,
        suppress_ragged_eofs: bool = True,
        server_hostname: str | bytes | None = None,
        session: ssl.SSLSession | None = None,
    ) -> ssl.SSLSocket:
        return super().wrap_socket(
            sock,
            server_side=server_side,
            do_handshake_on_connect=do_handshake_on_connect,
            suppress_ragged_eofs=suppress_ragged_eofs,
            server_hostname=self.server_name,
            session=session,
        )

    def wrap_bio(  # type: ignore[override]
        self,
        incoming: ssl.MemoryBIO,
        outgoing: ssl.MemoryBIO,
        server_side: bool = False,
        server_hostname: str | bytes | None = None,
        session: ssl.SSLSession | None = None,
    ) -> ssl.SSLObject:
        return super().wrap_bio(
            incoming,
            outgoing,
            server_side=server_side,
            server_hostname=self.server_name,
            session=session,
        )


def tls_context_from_env(endpoint: str) -> ssl.SSLContext | None:
    """An ``ssl.SSLContext`` for HTTP clients of ate-env-api, from ``SUBSTRATE_ENV_TLS_*``.

    For HTTP and WebSocket clients that reach ate-env-api's port proxy at the
    address of a :class:`Client`. It reads the variables the
    ``Client`` reads, with the same checks and errors:

    - An endpoint without ``https://`` returns None (plaintext). Any of the
      variables with such an endpoint raises ValueError that names https://.
    - ``SUBSTRATE_ENV_TLS_CA_FILE`` replaces the system roots.
    - ``SUBSTRATE_ENV_TLS_CLIENT_CERT`` (the chain and the key in one PEM
      file) is the client certificate.
    - ``SUBSTRATE_ENV_TLS_SERVER_NAME`` is the name the server certificate
      must hold, sent as SNI, instead of the URL's host. The returned context
      applies it to each connection made with it, so a caller passes only the
      context: ``httpx.Client(verify=ctx)``, ``websockets.connect(url, ssl=ctx)``
      or ``aiohttp.TCPConnector(ssl=ctx)``. Use the context only for
      connections to ``ate-env-api``: any redirect or request to another host
      is verified against that same name and fails.

    Build one context for each client: httpx sets the ALPN protocols of the
    context it gets. The files are read once, here; a rotated certificate
    needs a new context. Without any variable, an ``https://`` endpoint gets
    the defaults of ``ssl.create_default_context()``, the system roots.
    """
    _normalize_target(endpoint)
    tls = _tls_env(endpoint)
    if tls is None:
        return None
    ctx: ssl.SSLContext
    if tls.server_name:
        # create_default_context returns a plain SSLContext. This builds the
        # subclass with its protocol, verify flags (they vary by Python
        # version) and roots.
        named = _ServerNameContext(ssl.PROTOCOL_TLS_CLIENT)
        named.server_name = tls.server_name
        named.verify_flags = ssl.create_default_context().verify_flags
        if tls.root is not None:
            named.load_verify_locations(cadata=tls.root.decode())
        else:
            named.load_default_certs(ssl.Purpose.SERVER_AUTH)
        ctx = named
    else:
        ctx = ssl.create_default_context(cadata=tls.root.decode() if tls.root else None)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    if tls.cert_file:
        # _tls_env already verified the bundle on a throwaway context; this
        # second load fails only if the file rotated or disappeared in between.
        _load_client_cert(ctx, tls.cert_file)
    return ctx


def _auth_interceptors(token: str | Callable[[], str]) -> list[grpc.aio.ClientInterceptor]:
    # grpc.aio.Channel.__init__ dispatches each interceptor with if/elif across
    # the four base classes, so a single multi-inheritance instance only
    # registers for UnaryUnary. Separate instances cover all four call shapes.
    source = AuthTokenSource._from_static(token) if isinstance(token, str) else token
    return [
        _UnaryUnaryAuthInterceptor(source),
        _UnaryStreamAuthInterceptor(source),
        _StreamUnaryAuthInterceptor(source),
        _StreamStreamAuthInterceptor(source),
    ]


class Client:
    """Manages environments against an ate-env-api endpoint over gRPC.

    A single Client multiplexes concurrent operations over one HTTP/2
    channel and is safe to share across tasks; create one, share it, and
    call close() on shutdown:

        client = Client("localhost:7777")
        try:
            env = await client.create("dev1")
            result = await env.shell("echo hello")
        finally:
            await client.close()
    """

    def __init__(
        self,
        endpoint: str = "localhost:7777",
        *,
        channel: grpc.aio.Channel | None = None,
        auth_token: str | SecretStr | None = None,
        auth_token_file: str | os.PathLike[str] | None = None,
        tracer_config: TracerConfig | None = None,
        channel_options: Sequence[tuple[str, Any]] | None = None,
        credentials: grpc.ChannelCredentials | None = None,
    ):
        """Create a client for the ate-env-api service at endpoint.

        endpoint accepts a bare host:port, a lowercase http:// or https:// URL,
        or a gRPC C-core target scheme (dns:///, unix:///, unix-abstract:///,
        xds:///, ipv4:///, ipv6:/// or google-c2p:///, matched
        case-insensitively). An endpoint with another scheme or an empty target
        raises ValueError. Pass channel to supply a caller-owned
        grpc.aio.Channel instead; the client then never closes it.

        channel_options are gRPC channel arguments for a channel the client
        creates (for example ``("grpc.use_local_subchannel_pool", 1)`` to
        give the channel its own TCP connection). By default the client sets
        ``grpc.max_receive_message_length`` to 32 MiB unless overridden here.
        For targets whose normalized form starts with the exact lowercase
        prefix ``dns:///`` (including ``http://dns:///...`` and
        ``https://dns:///...``), the client also appends
        ``("grpc.lb_policy_name", "round_robin")`` unless ``channel_options``
        already sets ``grpc.lb_policy_name`` or ``grpc.service_config``.
        Bare ``host:port``, ``http://host:port``, ``dns:host:port``, and
        uppercase ``DNS:///`` keep gRPC's default ``pick_first``. Pass
        ``("grpc.lb_policy_name", "pick_first")`` or a ``grpc.service_config``
        with ``loadBalancingConfig`` to opt out. With ``round_robin``, each
        channel opens one connection per resolved pod (``O(clients * pods)``
        across processes). Options are ignored when channel is given. Explicit
        ``channel_options`` entries come before options from
        ``SUBSTRATE_ENV_TLS_*``, so an explicit
        ``grpc.ssl_target_name_override`` wins over
        ``SUBSTRATE_ENV_TLS_SERVER_NAME``.

        Without credentials, an https:// endpoint uses TLS with the system
        roots, and an http:// endpoint or a bare host:port is plaintext, as in
        the Go client. For an https:// endpoint, ``SUBSTRATE_ENV_TLS_CA_FILE``
        (a PEM trust bundle) replaces the roots,
        ``SUBSTRATE_ENV_TLS_SERVER_NAME`` is the name the server certificate
        must hold instead of the endpoint's host, and
        ``SUBSTRATE_ENV_TLS_CLIENT_CERT`` (a PEM credential bundle: the
        certificate chain and the key in one file) is the client certificate.
        The files are read here during construction, not on later calls. One
        of these variables with a plaintext endpoint raises ValueError.

        credentials sets the TLS of the client's own channel instead, for
        example ``grpc.ssl_channel_credentials(root_certificates=...)``, also
        for an endpoint without https://. The client then ignores the
        ``SUBSTRATE_ENV_TLS_*`` variables, as it does with channel. Passing
        both channel and credentials raises ValueError: a caller-owned
        channel already has its credentials. Composite credentials that carry
        call credentials send their authorization alongside auth_token or
        auth_token_file.

        auth_token is the bearer token sent on every call, also on a
        caller-owned channel. It accepts a ``str`` or
        ``ate_env_rl.config.SecretStr`` (such as ``FleetConfig.auth_token``),
        unwrapping ``SecretStr`` with ``get_secret_value()``; any other
        non-None type raises TypeError. auth_token_file names a file whose trimmed
        content is sent as the bearer token; the client reads the file during
        construction (a missing, unreadable, empty, or control/non-ASCII file
        raises ValueError) and reads it again when its stat changes, so rotated
        tokens such as kubelet-projected ServiceAccount tokens take effect
        without recreating the client. An in-place rewrite that keeps both the
        size and the modification time is missed; writers must replace the file
        atomically rather than truncating in place. If a reload fails, the
        cached token is cleared and the call raises ValueError locally before
        any RPC. Passing both auth_token and auth_token_file raises
        ValueError. When both are None, the client reads
        ``SUBSTRATE_ENV_AUTH_TOKEN`` or ``SUBSTRATE_ENV_AUTH_TOKEN_FILE``, as
        the ate-env CLI does, and strips surrounding whitespace; having both
        variables set with neither argument raises ValueError. An explicit
        argument wins over both variables: pass ``auth_token=""`` (or
        ``SecretStr("")``) to send no token even when either variable is set.

        tracer_config enables OpenTelemetry spans (``ate_env_client.<op>``)
        and, on a channel the client owns, the W3C trace context in the
        metadata of every call. It needs the ``tracing`` extra and is a
        logged no-op without it.
        """
        self.endpoint = endpoint
        self._auth_token_source = resolve_auth_token_source(
            auth_token=auth_token, auth_token_file=auth_token_file
        )
        self.tracer_config = tracer_config or TracerConfig()
        self.tracer = tracer_from_config(self.tracer_config)
        if channel is not None and credentials is not None:
            raise ValueError("ate_env_rl: pass either channel or credentials, not both")
        if credentials is not None and not isinstance(
            credentials, grpc.ChannelCredentials
        ):
            raise TypeError(
                "ate_env_rl: credentials must be a grpc.ChannelCredentials instance"
            )
        # host:port of a channel the client creates; None for a caller-owned one.
        if channel is not None:
            self._target = None
            self._channel = channel
            self._owns_channel = False
        else:
            if not endpoint:
                raise ValueError("ate_env_rl: endpoint is required when channel is not given")
            target = _normalize_target(endpoint)
            self._target = target
            interceptors = (
                _auth_interceptors(self._auth_token_source)
                if self._auth_token_source is not None
                else []
            )
            if self.tracer:
                # After auth, so the trace context rides on the final metadata.
                interceptors += _trace_interceptors()
            tls_options: list[tuple[str, Any]] = []
            if credentials is None:
                credentials, tls_options = _tls_from_env(endpoint)
            options = list(channel_options or []) + tls_options
            if not any(k == "grpc.max_receive_message_length" for k, _ in options):
                options.insert(0, ("grpc.max_receive_message_length", _MAX_GRPC_RECV_BYTES))
            # A Kubernetes headless Service (dns:///) resolves to one address
            # per pod; gRPC's default pick_first pins a long-lived channel to
            # one pod. Use grpc.lb_policy_name (deprecated in favor of
            # grpc.service_config, still supported in gRPC 1.86) rather than
            # injecting a service_config JSON so it does not collide with
            # caller configs; skip if the caller passed either option.
            if target.startswith("dns:///") and not any(
                k in ("grpc.lb_policy_name", "grpc.service_config") for k, _ in options
            ):
                options.append(("grpc.lb_policy_name", "round_robin"))
            if credentials is not None:
                self._channel = grpc.aio.secure_channel(
                    target, credentials, options=options, interceptors=interceptors or None
                )
            else:
                self._channel = grpc.aio.insecure_channel(
                    target, options=options, interceptors=interceptors or None
                )
            self._owns_channel = True
        self._environments = env_pb2_grpc.EnvironmentServiceStub(self._channel)
        self._processes = guest_pb2_grpc.ProcessServiceStub(self._channel)
        self._filesystem = guest_pb2_grpc.FileSystemServiceStub(self._channel)

    def _auth_metadata(self) -> tuple[tuple[str, str], ...]:
        # Sent on each call as well as by the interceptors: a caller-owned
        # channel has no interceptors, and the interceptors skip a call that
        # already carries authorization, so the header is never doubled.
        if self._auth_token_source is None:
            return ()
        return (("authorization", f"Bearer {self._auth_token_source()}"),)

    @contextlib.contextmanager
    def _rpc_span(
        self, op: str, method: str, attributes: Callable[[], dict[str, Any]]
    ) -> Iterator[Any]:
        """The ``ate_env_client.<op>`` CLIENT span of one EnvironmentService call.

        attributes is called only when tracing is on, so with tracing off no
        attribute dict, image reference or rpc.* value is built.
        """
        default_phase = _CLIENT_FAULT_PHASES.get(op)
        fault_phase = (
            FAULT_PHASE_BEFORE_EPISODE
            if default_phase == FAULT_PHASE_BEFORE_EPISODE
            else (
                metrics.current_fault_phase(default_phase)
                if default_phase is not None
                else None
            )
        )
        span_cm = (
            start_span(
                self.tracer,
                f"{CLIENT_SPAN_PREFIX}.{op}",
                {**attributes(), **_env_rpc_attrs(method, self._target)},
                client_kind=True,
            )
            if self.tracer
            else nullcontext()
        )
        op_cm = metrics.track_fault_operation(op) if fault_phase is not None else nullcontext(False)
        with span_cm as span, op_cm as outer_op:
            try:
                yield span
            except BaseException as exc:
                if fault_phase is not None:
                    try:
                        if not metrics.client_fault_suppressed(exc):
                            set_fault_attributes(span, exc, fault_phase)
                            if outer_op:
                                metrics.record_client_fault(op, exc, fault_phase)
                    except Exception:
                        logging.getLogger(__name__).debug(
                            "Failed to record fault telemetry for %s", op, exc_info=True
                        )
                raise

    async def close(self, grace: float | None = None) -> None:
        """Release the client's resources (closes the channel if owned).

        With ``grace``, calls in progress get up to that many seconds to
        finish; without it they are cancelled. New calls fail at once.
        """
        if self._owns_channel:
            await self._channel.close(grace)

    async def __aenter__(self) -> Client:
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        await self.close()

    async def create(
        self,
        id: str,
        *,
        atespace: str = DEFAULT_ATESPACE,
        template_name: str | None = None,
        template_atespace: str | None = None,
        rootfs_image: str | None = None,
        worker_selector: Mapping[str, str] | None = None,
        time_to_live: float | timedelta | None = None,
        egress_policy: EgressPolicy | None = None,
        labels: Mapping[str, str] | None = None,
        source_snapshot: str | None = None,
    ) -> Env:
        """Register and start a new environment; returns a handle to it.

        The server fills defaults for the template (name "default-template" in
        atespace "ate-env") when none is given.

        With rootfs_image (a digest-pinned OCI reference, repo@sha256:...), the
        environment runs that image unmodified: the server derives an
        ActorTemplate from the template, which then acts as the base, with the
        image as the container and the ate-env-guest mounted into it as an
        image volume. The derived template is created on first use and reused
        for later environments on the same image; info() reports its name.

        worker_selector names labels the worker pool must carry (exact
        equality). Substrate ANDs it with the template's own selector, so it
        narrows the pools the environment can run on and never widens them;
        it also applies to the environment's later wakes. get() reports it,
        with the node the environment runs on.

        time_to_live (seconds or timedelta) gives the environment a deadline,
        its create time plus the value: the server deletes the environment
        after it, in any status, also while it is suspended. get() reports
        the deadline as ``expire_time``, and ``set_time_to_live`` moves or
        removes it. None or zero means no deadline, and a negative value is
        refused (``InvalidArgumentError``). A server that runs without the
        environment store refuses a time to live (``FailedPreconditionError``)
        and creates nothing: check ``server_info()`` for the feature
        ``time_to_live`` first. A server that predates the field refuses it
        with ``InvalidArgumentError``. A non-zero number of seconds below one
        microsecond, positive or negative, raises ``ValueError``.

        egress_policy (an ``EgressPolicy``) is written as the
        environment's egress policy before the call returns, while the
        environment is suspended. A policy with no rules denies all egress;
        None leaves it to the server: its default policy when it has one
        (feature ``default_egress_policy``), and else no policy, and
        Substrate then denies all egress too. A
        rule Substrate would refuse is ``InvalidArgumentError`` and creates
        nothing. A server that predates the field refuses it with
        ``InvalidArgumentError``: check ``server_info()`` for the feature
        ``egress_policy`` first.

        labels attaches caller-supplied metadata stored with the environment
        and echoed on ``get()``, ``info()``, ``list_environments()``, and
        ``set_time_to_live()``. At most 32 labels; keys must be 1 to 63 bytes
        of printable ASCII (``0x20..0x7e``); values must be at most 256 bytes
        of valid UTF-8 (``InvalidArgumentError``). Non-UTF-8 label keys or
        values (for example, lone surrogates) fail client-side with
        ``UnicodeEncodeError`` before the RPC is sent; an older server
        predating ``labels`` rejects them with ``InvalidArgumentError``. Labels
        are immutable after create and require the server's environment store
        (``FailedPreconditionError`` when off; check ``server_info()`` for
        feature ``labels`` first).

        source_snapshot seeds the new environment from an existing
        ``SnapshotStatus.READY`` snapshot in the same atespace. It is mutually
        exclusive with non-empty ``template_name``, ``template_atespace``, and
        ``rootfs_image`` (``InvalidArgumentError``; empty strings are treated
        as unset, matching ``None``). A missing snapshot, golden tag, or tag
        with a scope other than ``TAG_SCOPE_ATESPACE`` raises
        ``NotFoundError``; a pending or deleting snapshot, or one whose
        template UID matches no template in the atespace or matches a deleting
        template, raises ``FailedPreconditionError``. Egress follows
        ``egress_policy``, else the server's default policy, else deny-all.
        Check ``server_info()`` for feature ``snapshots`` first.
        """
        req = env_pb2.CreateEnvironmentRequest(
            id=id,
            atespace=atespace,
            rootfs_image=rootfs_image or "",
            source_snapshot=source_snapshot or "",
        )
        if time_to_live is not None and _as_timedelta(time_to_live) != timedelta(0):
            req.time_to_live.FromTimedelta(_as_timedelta(time_to_live))
        if egress_policy is not None:
            req.egress_policy.CopyFrom(_egress_policy_to_pb(egress_policy))
        if worker_selector:
            req.worker_selector.update(worker_selector)
        if labels:
            req.labels.update(labels)
        if template_name or template_atespace:
            req.template.name = template_name or ""
            req.template.atespace = template_atespace or ""
        with self._rpc_span(
            "create_environment",
            "CreateEnvironment",
            lambda: {
                "ate.actor.name": id,
                "ate.atespace": atespace,
                "ate.template.name": template_name,
                "ate.template.atespace": template_atespace,
                "ate_env.rootfs_image": image_ref_attr(rootfs_image),
            },
        ) as span:
            if span is not None:
                annotate_span(
                    span,
                    op="create",
                    env=id,
                    image=rootfs_image or template_name,
                )
                register_env_meta(id, image=rootfs_image or template_name)
            try:
                if is_measure_mode() and not in_driver_span.get():
                    with metrics.timed("acquire"):
                        resp = await self._environments.CreateEnvironment(
                            req, metadata=self._auth_metadata()
                        )
                else:
                    resp = await self._environments.CreateEnvironment(
                        req, metadata=self._auth_metadata()
                    )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return self._created_env(resp.environment)

    def _created_env(self, created: env_pb2.Environment) -> Env:
        """Keep the server's creation time for ambiguous fleet delete retries."""
        env = self.env(created.id, atespace=created.atespace)
        if created.HasField("create_time"):
            env._create_time = created.create_time.ToDatetime(tzinfo=timezone.utc)
        return env

    async def get(self, id: str, *, atespace: str = DEFAULT_ATESPACE) -> EnvironmentInfo:
        """Retrieve the status, crash_reason, and configuration of an environment."""
        req = env_pb2.GetEnvironmentRequest(id=id, atespace=atespace)
        with self._rpc_span(
            "get_environment",
            "GetEnvironment",
            lambda: {"ate.actor.name": id, "ate.atespace": atespace},
        ) as span:
            if span is not None:
                annotate_span(
                    span,
                    op="wake" if current_warm_claim.get() else "get",
                    env=id,
                )
            try:
                if is_measure_mode() and not in_driver_span.get():
                    with metrics.timed("warm_claim"):
                        resp = await self._environments.GetEnvironment(
                            req, metadata=self._auth_metadata()
                        )
                else:
                    resp = await self._environments.GetEnvironment(
                        req, metadata=self._auth_metadata()
                    )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return _environment_info_from_pb(resp.environment)

    async def list_environments(
        self,
        *,
        atespace: str = DEFAULT_ATESPACE,
        page_size: int = 0,
        page_token: str = "",
        statuses: Iterable[EnvironmentStatus] = (),
        label_selector: Mapping[str, str] | None = None,
        timeout: float | timedelta | None = None,
    ) -> EnvironmentPage:
        """One page of the environments of one atespace.

        ``page_size`` is how many environments the server reads for the page:
        0 means the server default (100), and the server lowers a value above
        1000 to 1000 and refuses a negative one (``InvalidArgumentError``).
        The field is an int32: the client sends a value outside that range as
        the nearest int32, thus a larger value is lowered and a negative one
        is refused all the same. ``page_token`` is the ``next_page_token`` of the
        previous page, "" for the first.

        ``label_selector`` filters environments by exact equality on every
        key and value (empty matches all, including environments with no store
        object). Non-empty requires the server's environment store
        (``FailedPreconditionError`` when off; check ``server_info()`` for
        feature ``labels``), enforces the same label key/value limits as
        ``create()`` (``InvalidArgumentError``), reads the server's informer
        copy in ascending environment ID order, skips missing or mismatched
        orphans, and sets ``next_page_token`` to the last taken ID ("" on the
        last page). Non-UTF-8 selector keys or values (for example, lone
        surrogates) fail client-side with ``UnicodeEncodeError`` before the
        RPC is sent; an older server predating ``label_selector`` rejects them
        with ``InvalidArgumentError``.

        With ``statuses``, the server keeps the environments of the page it
        read (or after matching ``label_selector``) whose status is in the set.
        A page can thus hold fewer environments than ``page_size``, or none,
        while ``next_page_token`` is set: follow the token until it is "".
        ``EnvironmentStatus.UNSPECIFIED`` is a status like the others, not
        "all": it keeps only the environments whose state the server cannot
        name. The server lists only the atespaces that its
        ``--list-environments-atespaces`` flag names (the default atespace
        alone, by default) and refuses another (``PermissionDeniedError``).

        ``timeout`` (seconds or timedelta) bounds the RPC on the wire.
        """
        rpc_timeout = _grpc_timeout(timeout)
        req = env_pb2.ListEnvironmentsRequest(
            atespace=atespace,
            page_size=max(_INT32_MIN, min(page_size, _INT32_MAX)),
            page_token=page_token,
            statuses=[int(s) for s in statuses],
        )
        if label_selector:
            req.label_selector.update(label_selector)
        with self._rpc_span(
            "list_environments",
            "ListEnvironments",
            lambda: {"ate.atespace": atespace},
        ):
            try:
                resp = await self._environments.ListEnvironments(
                    req, metadata=self._auth_metadata(), timeout=rpc_timeout
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return EnvironmentPage(
            environments=tuple(_environment_info_from_pb(e) for e in resp.environments),
            next_page_token=resp.next_page_token,
        )

    async def suspend(
        self,
        id: str,
        *,
        atespace: str = DEFAULT_ATESPACE,
        mode: SuspendMode = SuspendMode.DURABLE,
    ) -> None:
        """Checkpoint and stop the environment.

        ``mode`` says when the call returns: ``SuspendMode.DURABLE`` (the
        default) once the snapshot is in object storage, ``SuspendMode.LOCAL``
        once it is on the node, with the upload in the background (see
        ``SuspendMode``). The request carries the mode only for ``LOCAL``, so
        a durable suspend works against an ate-env-api that predates the
        field; such a server refuses ``LOCAL`` with ``InvalidArgumentError``,
        because it rejects fields it does not know. ``server_info().features``
        lists ``suspend_mode`` once the server serves it.

        The mode applies when the call checkpoints a running environment. An
        environment that is already SUSPENDED, or PAUSED with its upload still
        pending, is left as it is: a DURABLE suspend of a PAUSED environment
        returns at once and does not wait for the upload.
        """
        mode = SuspendMode(mode)
        req = env_pb2.SuspendEnvironmentRequest(id=id, atespace=atespace)
        if mode is SuspendMode.LOCAL:
            req.mode = env_pb2.SUSPEND_MODE_LOCAL
        with (
            self._rpc_span(
                "suspend_environment",
                "SuspendEnvironment",
                lambda: {"ate.actor.name": id, "ate.atespace": atespace},
            ) as span,
            metrics.timed("suspend"),
        ):
            if span is not None:
                annotate_span(span, op="suspend", env=id)
            try:
                await self._environments.SuspendEnvironment(req, metadata=self._auth_metadata())
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e

    async def delete(
        self,
        id: str,
        *,
        atespace: str = DEFAULT_ATESPACE,
        timeout: float | timedelta | None = None,
    ) -> None:
        """Remove the environment permanently.

        ``timeout`` (seconds or timedelta) bounds the RPC on the wire.
        """
        rpc_timeout = _grpc_timeout(timeout)
        req = env_pb2.DeleteEnvironmentRequest(id=id, atespace=atespace)
        with self._rpc_span(
            "delete_environment",
            "DeleteEnvironment",
            lambda: {"ate.actor.name": id, "ate.atespace": atespace},
        ) as span:
            if span is not None:
                annotate_span(span, op="delete", env=id)
            try:
                if is_measure_mode() and not in_driver_span.get():
                    with metrics.timed("release"):
                        await self._environments.DeleteEnvironment(
                            req, metadata=self._auth_metadata(), timeout=rpc_timeout
                        )
                else:
                    await self._environments.DeleteEnvironment(
                        req, metadata=self._auth_metadata(), timeout=rpc_timeout
                    )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e

    async def set_time_to_live(
        self,
        id: str,
        time_to_live: float | timedelta | None,
        *,
        atespace: str = DEFAULT_ATESPACE,
    ) -> EnvironmentInfo:
        """Give an environment a new deadline, or remove its deadline.

        The new deadline is the time the server handles the call plus
        ``time_to_live`` (seconds or timedelta); None or zero removes the
        deadline. The server deletes an environment after its deadline, in
        any status, also while it is suspended. The call returns the
        environment with the deadline it wrote in ``expire_time``.

        A negative value is refused (``InvalidArgumentError``), and an
        environment that does not exist is ``NotFoundError``. A server that
        runs without the environment store refuses the call
        (``FailedPreconditionError``) and changes nothing: check
        ``server_info()`` for the feature ``time_to_live`` first. A server
        that predates the RPC answers ``RpcError`` with the code
        ``UNIMPLEMENTED``. A non-zero number of seconds below one microsecond,
        positive or negative, raises ``ValueError``.
        """
        req = env_pb2.SetEnvironmentTimeToLiveRequest(id=id, atespace=atespace)
        req.time_to_live.FromTimedelta(_as_timedelta(time_to_live or 0))
        with self._rpc_span(
            "set_environment_time_to_live",
            "SetEnvironmentTimeToLive",
            lambda: {"ate.actor.name": id, "ate.atespace": atespace},
        ):
            try:
                resp = await self._environments.SetEnvironmentTimeToLive(
                    req, metadata=self._auth_metadata()
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return _environment_info_from_pb(resp.environment)

    async def fork(
        self,
        id: str | None = None,
        count: int = 0,
        *,
        atespace: str = DEFAULT_ATESPACE,
        ids: Sequence[str] | None = None,
        id_prefix: str | None = None,
        worker_selector: Mapping[str, str] | None = None,
        source_snapshot: str | None = None,
        snapshot_id: str | None = None,
        snapshot_time_to_live: float | timedelta | None = None,
    ) -> list[Env]:
        """Copy an environment or snapshot ``count`` times (1 to 64); returns the copies.

        With ``id``, the server suspends the source locally, tags its snapshot
        (under ``snapshot_id`` when set, else an internal ``fork-*`` name) and
        creates each copy from the tag, so every copy resumes from the source's
        state at the time of the call (memory and files); the source wakes on
        its next call. ``snapshot_time_to_live`` (seconds or timedelta) sets a
        deadline on the named snapshot created with ``id`` and ``snapshot_id``;
        passing it (even zero) with ``source_snapshot`` or without
        ``snapshot_id`` raises ``InvalidArgumentError``. With ``snapshot_id``,
        ``None`` or zero sets no deadline and omits the wire field for older
        servers. Booleans and values other than seconds or ``timedelta`` raise
        ``TypeError``. NaN,
        infinities, ``timedelta`` overflow, and non-zero magnitudes below 1
        microsecond raise ``ValueError``. A positive ``snapshot_time_to_live``
        raises ``FailedPreconditionError`` when the snapshot store is off,
        ``NotFoundError`` when the named tag is deleted before its deadline
        write, and ``RpcError`` with ``UNAVAILABLE`` (store write failure or
        timeout), ``ABORTED`` (3 store conflicts or concurrent tag
        replacement), or ``INTERNAL`` (missing tag UID, non-positive version on
        rollback, or failed or unconfirmed rollback). A tag-creating fork (with
        ``id``) raises ``RpcError`` with ``RESOURCE_EXHAUSTED`` when the
        atespace is at or above ``-max-snapshots-per-atespace``. With
        ``source_snapshot`` (mutually exclusive with ``id``
        and ``snapshot_id``), the server creates each copy directly from that
        ``SnapshotStatus.READY`` snapshot without suspending or tagging any
        actor. Copies are named ``ids`` (count of them, distinct), else
        ``"<id_prefix>-<i>"``, else ``"<base>-<6 random hex digits>-<i>"``
        where ``base`` is ``id`` or ``source_snapshot`` (cut to 50 characters).
        ``worker_selector`` replaces the source's selector on the copies;
        ``None`` keeps the source's selector with ``id`` or the template's
        selection with ``source_snapshot``. All or nothing: on an error the
        server deletes the copies it made and, only when the call created the
        tag, the tag (a delete that fails is logged by the server and leaves
        that copy; a pre-existing ``source_snapshot`` is never deleted).
        ``server_info().features`` lists ``fork_environment`` once the server
        serves the RPC, ``snapshots`` once it accepts ``source_snapshot`` and
        ``snapshot_id``, and ``snapshot_policy`` once it accepts a positive
        ``snapshot_time_to_live``. Use ``fork_with_snapshot`` to also get
        ``source_tag``.
        """
        result = await self.fork_with_snapshot(
            id,
            count,
            atespace=atespace,
            ids=ids,
            id_prefix=id_prefix,
            worker_selector=worker_selector,
            source_snapshot=source_snapshot,
            snapshot_id=snapshot_id,
            snapshot_time_to_live=snapshot_time_to_live,
        )
        return result.environments

    async def fork_with_snapshot(
        self,
        id: str | None = None,
        count: int = 0,
        *,
        atespace: str = DEFAULT_ATESPACE,
        ids: Sequence[str] | None = None,
        id_prefix: str | None = None,
        worker_selector: Mapping[str, str] | None = None,
        source_snapshot: str | None = None,
        snapshot_id: str | None = None,
        snapshot_time_to_live: float | timedelta | None = None,
    ) -> ForkResult:
        """Fork as ``fork`` does and return ``ForkResult(environments, source_tag)``.

        With ``--environment-store=configmaps`` on, the server marks an
        internal ``fork-*`` tag (from ``id`` without ``snapshot_id``) as
        ``SnapshotStatus.DELETING`` once all coalesced fork callers finish, so
        passing it as ``source_snapshot`` raises ``FailedPreconditionError``.
        Raises the same errors as ``fork``, including ``snapshot_time_to_live``
        validation, deadline-write, and ``RESOURCE_EXHAUSTED`` quota errors.
        """
        req = env_pb2.ForkEnvironmentRequest(
            id=id or "",
            atespace=atespace,
            count=max(_INT32_MIN, min(count, _INT32_MAX)),
            ids=list(ids or ()),
            id_prefix=id_prefix or "",
            source_snapshot=source_snapshot or "",
            snapshot_id=snapshot_id or "",
        )
        if worker_selector:
            req.worker_selector.update(worker_selector)
        if snapshot_time_to_live is not None:
            delta = _snapshot_ttl_timedelta("snapshot_time_to_live", snapshot_time_to_live)
            if delta != timedelta(0) or source_snapshot or not snapshot_id:
                req.snapshot_time_to_live.FromTimedelta(delta)
        with self._rpc_span(
            "fork_environment",
            "ForkEnvironment",
            lambda: {"ate.actor.name": id or None, "ate.atespace": atespace or None},
        ):
            try:
                resp = await self._environments.ForkEnvironment(req, metadata=self._auth_metadata())
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return ForkResult(
            environments=[self._created_env(e) for e in resp.environments],
            source_tag=resp.source_tag,
        )

    async def create_snapshot(
        self,
        id: str,
        source_environment_id: str,
        *,
        atespace: str = DEFAULT_ATESPACE,
        time_to_live: float | timedelta | None = None,
        labels: Mapping[str, str] | None = None,
        timeout: float | timedelta | None = None,
    ) -> SnapshotInfo:
        """Save ``source_environment_id`` as a named snapshot ``id`` in ``atespace``.

        The server validates ``id`` (DNS-1123 label, no ``fork-`` prefix, not
        an ActorTemplate UID in ``atespace``; ``InvalidArgumentError``), checks
        whether ``id`` already exists (``RpcError`` with ``ALREADY_EXISTS``),
        checks any ``-max-snapshots-per-atespace`` quota (``RpcError`` with
        ``RESOURCE_EXHAUSTED``), reads the source (``NotFoundError`` when
        missing), suspends it locally, and tags it with ``TAG_SCOPE_ATESPACE``.
        ``time_to_live`` (seconds or timedelta; ``None`` or zero sets no
        deadline and omits the wire field) and ``labels`` (up to 32 entries,
        immutable after creation) require feature ``snapshot_policy`` when
        positive or non-empty (``FailedPreconditionError`` when the store is
        off). Metadata writes raise ``NotFoundError`` if the new tag is deleted
        first, and ``RpcError`` with ``UNAVAILABLE`` (store failure or
        timeout), ``ABORTED`` (3 store conflicts or concurrent tag
        replacement), or ``INTERNAL`` (missing tag UID, non-positive version on
        rollback, or failed or unconfirmed rollback). Booleans raise
        ``TypeError``. NaN, infinities, ``timedelta`` overflow, and non-zero
        magnitudes below 1 microsecond raise ``ValueError``. Non-UTF-8 label
        keys or values (for example, lone surrogates) raise
        ``UnicodeEncodeError`` before the RPC is sent. ``timeout``
        (seconds or timedelta) bounds the RPC on the wire. Check
        ``server_info()`` for feature ``snapshots`` first.
        """
        rpc_timeout = _grpc_timeout(timeout)
        req = env_pb2.CreateSnapshotRequest(
            id=id,
            atespace=atespace,
            source_environment_id=source_environment_id,
        )
        if time_to_live is not None:
            delta = _snapshot_ttl_timedelta("time_to_live", time_to_live)
            if delta != timedelta(0):
                req.time_to_live.FromTimedelta(delta)
        if labels:
            req.labels.update(labels)
        with self._rpc_span(
            "create_snapshot",
            "CreateSnapshot",
            lambda: {
                "ate.actor.name": source_environment_id or None,
                "ate.atespace": atespace or None,
            },
        ):
            try:
                resp = await self._environments.CreateSnapshot(
                    req, metadata=self._auth_metadata(), timeout=rpc_timeout
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return _snapshot_info_from_pb(resp.snapshot)

    async def get_snapshot(
        self,
        id: str,
        *,
        atespace: str = DEFAULT_ATESPACE,
        timeout: float | timedelta | None = None,
    ) -> SnapshotInfo:
        """Retrieve one snapshot in ``atespace``.

        Raises ``NotFoundError`` when the snapshot does not exist, is a
        Substrate golden tag, or has a scope other than ``TAG_SCOPE_ATESPACE``,
        and ``InvalidArgumentError`` for an empty or non-DNS-label ``id`` or
        ``atespace``. ``timeout`` (seconds or timedelta) bounds the RPC on the
        wire.
        """
        rpc_timeout = _grpc_timeout(timeout)
        req = env_pb2.GetSnapshotRequest(id=id, atespace=atespace)
        with self._rpc_span(
            "get_snapshot",
            "GetSnapshot",
            lambda: {"ate.atespace": atespace or None},
        ):
            try:
                resp = await self._environments.GetSnapshot(
                    req, metadata=self._auth_metadata(), timeout=rpc_timeout
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return _snapshot_info_from_pb(resp.snapshot)

    async def list_snapshots(
        self,
        *,
        atespace: str = DEFAULT_ATESPACE,
        page_size: int = 0,
        page_token: str = "",
        label_selector: Mapping[str, str] | None = None,
        include_internal: bool = False,
        timeout: float | timedelta | None = None,
    ) -> SnapshotPage:
        """Return one page of snapshots in ``atespace``.

        ``page_size`` 0 means the server default (100); values above 1000 are
        lowered to 1000, and negative values raise ``InvalidArgumentError``.
        Values outside int32 are clamped to the nearest int32, matching
        ``list_environments``. A non-empty ``label_selector`` matches every key
        and value by exact equality in ascending snapshot ID order and requires
        feature ``snapshot_policy`` (``FailedPreconditionError`` when the store
        is off). Non-UTF-8 selector keys or values (for example, lone
        surrogates) raise ``UnicodeEncodeError`` before the RPC is sent. When
        the snapshot store is on and has not synced yet, the call raises
        ``RpcError`` with ``UNAVAILABLE``. A filtered ``page_token`` is a
        snapshot ID, and tokens from filtered
        and unfiltered lists are not interchangeable. The server omits
        Substrate golden tags, tags with a scope other than
        ``TAG_SCOPE_ATESPACE``, and (unless ``include_internal`` is true)
        internal ``fork-*`` tags (plus missing or UID-mismatched orphans under
        ``label_selector``), so a page can be shorter than ``page_size`` or
        empty while ``next_page_token`` is set. ``timeout`` (seconds or
        timedelta) bounds the RPC on the wire.
        """
        rpc_timeout = _grpc_timeout(timeout)
        req = env_pb2.ListSnapshotsRequest(
            atespace=atespace,
            page_size=max(_INT32_MIN, min(page_size, _INT32_MAX)),
            page_token=page_token,
            include_internal=include_internal,
        )
        if label_selector:
            req.label_selector.update(label_selector)
        with self._rpc_span(
            "list_snapshots",
            "ListSnapshots",
            lambda: {"ate.atespace": atespace or None},
        ):
            try:
                resp = await self._environments.ListSnapshots(
                    req, metadata=self._auth_metadata(), timeout=rpc_timeout
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return SnapshotPage(
            snapshots=tuple(_snapshot_info_from_pb(s) for s in resp.snapshots),
            next_page_token=resp.next_page_token,
        )

    async def delete_snapshot(
        self,
        id: str,
        *,
        atespace: str = DEFAULT_ATESPACE,
        force: bool = False,
        timeout: float | timedelta | None = None,
    ) -> None:
        """Delete one snapshot in ``atespace``.

        Without ``force``, a server without ``--environment-store=configmaps``
        scans borrowers synchronously and raises ``FailedPreconditionError``
        when any environment in ``atespace`` still borrows the snapshot's
        durable URI. With ``--environment-store=configmaps`` on, the server
        marks the snapshot ``SnapshotStatus.DELETING`` (even with zero
        borrowers) and deletes it after a 60 s grace window once no environment
        borrows it. With ``force=True``, the server skips the borrower check
        and deletes the tag directly (removing any matching snapshot store
        record), making any borrowing environment unrecoverable. Golden tags
        and tags with a scope other than ``TAG_SCOPE_ATESPACE`` always raise
        ``FailedPreconditionError``, a concurrent UID, version, or store-record
        change raises ``RpcError`` with ``ABORTED``, a snapshot store write
        failure (with ``force=False``, leaving the tag in place) raises
        ``RpcError`` with ``UNAVAILABLE``, and a missing snapshot raises
        ``NotFoundError``. ``timeout`` (seconds or timedelta) bounds the RPC on
        the wire.
        """
        rpc_timeout = _grpc_timeout(timeout)
        req = env_pb2.DeleteSnapshotRequest(id=id, atespace=atespace, force=force)
        with self._rpc_span(
            "delete_snapshot",
            "DeleteSnapshot",
            lambda: {"ate.atespace": atespace or None},
        ):
            try:
                await self._environments.DeleteSnapshot(
                    req, metadata=self._auth_metadata(), timeout=rpc_timeout
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e

    async def set_snapshot_time_to_live(
        self,
        id: str,
        time_to_live: float | timedelta | None,
        *,
        atespace: str = DEFAULT_ATESPACE,
        timeout: float | timedelta | None = None,
    ) -> SnapshotInfo:
        """Set or clear the deadline of one snapshot in ``atespace``.

        The new deadline is the server's current time plus ``time_to_live``
        (seconds or timedelta). ``None`` or zero removes the deadline. Returns
        the snapshot with the stored ``expire_time`` and ``labels``.

        Requires feature ``snapshot_policy`` (``FailedPreconditionError`` when
        the store is off, also when clearing). Raises ``InvalidArgumentError``
        for an invalid ``id``, ``atespace``, or negative or out-of-range
        duration, ``NotFoundError`` when missing, and
        ``FailedPreconditionError`` for golden, non-``TAG_SCOPE_ATESPACE``, or
        already-deleting or failed snapshots (including a failed deferred
        delete, which ``delete_snapshot`` resets). Raises ``RpcError`` with
        ``ABORTED`` on concurrent tag replacement or 3 store conflicts,
        ``UNAVAILABLE`` on a store read or write failure or timeout,
        ``INTERNAL`` when Substrate returns a tag with no UID, and
        ``UNIMPLEMENTED`` on a server that predates the RPC. Booleans raise
        ``TypeError``. NaN, infinities, ``timedelta`` overflow, and non-zero
        magnitudes below 1 microsecond raise ``ValueError``. ``timeout``
        (seconds or timedelta) bounds the RPC on the wire.
        """
        rpc_timeout = _grpc_timeout(timeout)
        delta = (
            timedelta(0)
            if time_to_live is None
            else _snapshot_ttl_timedelta("time_to_live", time_to_live)
        )
        req = env_pb2.SetSnapshotTimeToLiveRequest(id=id, atespace=atespace)
        req.time_to_live.FromTimedelta(delta)
        with self._rpc_span(
            "set_snapshot_time_to_live",
            "SetSnapshotTimeToLive",
            lambda: {"ate.atespace": atespace or None},
        ):
            try:
                resp = await self._environments.SetSnapshotTimeToLive(
                    req, metadata=self._auth_metadata(), timeout=rpc_timeout
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return _snapshot_info_from_pb(resp.snapshot)

    async def set_egress_policy(
        self,
        id: str,
        egress_policy: EgressPolicy,
        *,
        atespace: str = DEFAULT_ATESPACE,
        wait: bool = False,
        timeout: float | timedelta | None = None,
    ) -> EgressPolicyUpdate:
        """Replace an environment's egress policy, or give it one.

        Returns an ``EgressPolicyUpdate`` whose ``policy`` is the policy as
        stored, with the port defaults applied (80 for ``http``, 443 for
        ``https``). A policy with no rules denies all egress. The call does
        not wake a suspended environment. A running one applies a change
        within seconds, and connections already open stay open.

        With ``wait=True`` the call returns once the access the change
        removes is enforced for new connections and DNS, and ``enforcement``
        reports the hostnames the server probed and the time it waited. A
        change that removes access waits about 15 seconds with the gateway's
        default 10 second cache TTL. The server ends the wait after 60
        seconds, or 1 second before the deadline, with ``RpcError`` code
        ``DEADLINE_EXCEEDED``, and a guest that predates name resolution is
        ``FailedPreconditionError``. In both cases the server's message says
        that the policy is written, so a second call with the same policy
        probes nothing: confirm with ``check_egress`` instead. The policy is
        written only when the message says so. A ``DEADLINE_EXCEEDED`` from
        the client's own deadline (``timeout``), with or without ``wait``,
        gives no information about the write: read the stored policy with
        ``get_egress_policy``. A server that predates the wait refuses
        ``wait=True`` with ``InvalidArgumentError``: check ``server_info()``
        for the feature ``egress_policy_wait`` first.

        ``timeout`` (seconds or a ``timedelta``) is the gRPC deadline of the
        call. None, the default, sets none. A negative, NaN or infinite value,
        a number too large for a float, or a value above 100 years
        (3,153,600,000 seconds) is ``ValueError`` and a value of another type
        is ``TypeError``, before any RPC.

        A rule Substrate would refuse is ``InvalidArgumentError`` and changes
        nothing, and an environment that does not exist is
        ``NotFoundError``. ``RpcError`` with the code ``ABORTED`` means that
        concurrent writers kept changing the policy: try again. A server that
        predates the RPC answers ``RpcError`` with the code
        ``UNIMPLEMENTED``: check ``server_info()`` for the feature
        ``egress_policy`` first.
        """
        deadline = _grpc_timeout(timeout)
        req = env_pb2.SetEnvironmentEgressPolicyRequest(
            id=id, atespace=atespace, wait_for_enforcement=wait
        )
        if egress_policy is not None:
            # None leaves the field unset: the server answers
            # InvalidArgumentError, as for the Go client's nil.
            req.egress_policy.CopyFrom(_egress_policy_to_pb(egress_policy))
        with self._rpc_span(
            "set_environment_egress_policy",
            "SetEnvironmentEgressPolicy",
            lambda: {"ate.actor.name": id, "ate.atespace": atespace},
        ):
            try:
                resp = await self._environments.SetEnvironmentEgressPolicy(
                    req, metadata=self._auth_metadata(), timeout=deadline
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return _egress_policy_update_from_pb(resp)

    async def get_egress_policy(
        self,
        id: str,
        *,
        atespace: str = DEFAULT_ATESPACE,
    ) -> EgressPolicy:
        """Return an environment's egress policy, with the port defaults.

        ``NotFoundError`` for an environment that does not exist. An existing
        environment with no stored policy row returns an empty deny-all
        ``EgressPolicy`` (a server predating this change still answers
        ``NotFoundError`` when no policy is stored). A server that predates the
        RPC answers ``RpcError`` with the code ``UNIMPLEMENTED``.
        """
        req = env_pb2.GetEnvironmentEgressPolicyRequest(id=id, atespace=atespace)
        with self._rpc_span(
            "get_environment_egress_policy",
            "GetEnvironmentEgressPolicy",
            lambda: {"ate.actor.name": id, "ate.atespace": atespace},
        ):
            try:
                resp = await self._environments.GetEnvironmentEgressPolicy(
                    req, metadata=self._auth_metadata()
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return _egress_policy_from_pb(resp.egress_policy)

    async def check_egress(
        self,
        id: str,
        hostnames: Sequence[str],
        *,
        atespace: str = DEFAULT_ATESPACE,
        timeout: float | timedelta | None = None,
    ) -> list[EgressHostCheck]:
        """Resolve hostnames from inside an environment.

        The environment's guest asks its nameservers, without /etc/hosts or a
        cache, and the call returns one ``EgressHostCheck`` per hostname, in
        request order. ``nxdomain`` means that the egress policy blocks the
        name, or that the name does not exist. The call checks DNS only. It
        wakes a suspended environment, which can take longer than a short
        timeout.

        More than 256 hostnames, or one that is not a DNS name (a wildcard,
        an IP literal), is ``InvalidArgumentError`` without a wake. An empty
        list returns ``[]`` without a wake. An environment that does not exist
        is ``NotFoundError``. A guest that predates name resolution, or whose
        /etc/resolv.conf names no nameserver, is ``FailedPreconditionError``.
        A server that predates the RPC answers
        ``RpcError`` with the code ``UNIMPLEMENTED``. ``timeout`` (seconds or
        a ``timedelta``) is the gRPC deadline of the call, as in
        ``set_egress_policy``. None, the default, sets none.
        """
        if isinstance(hostnames, (str, bytes, bytearray)):
            raise TypeError('ate_env_rl: hostnames takes a sequence of names, such as ["pypi.org"]')
        deadline = _grpc_timeout(timeout)
        req = env_pb2.CheckEnvironmentEgressRequest(id=id, atespace=atespace, hostnames=list(hostnames))
        with self._rpc_span(
            "check_environment_egress",
            "CheckEnvironmentEgress",
            lambda: {"ate.actor.name": id, "ate.atespace": atespace},
        ):
            try:
                resp = await self._environments.CheckEnvironmentEgress(
                    req, metadata=self._auth_metadata(), timeout=deadline
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return [_egress_host_check_from_pb(r) for r in resp.results]

    async def probe(
        self,
        id: str,
        *,
        atespace: str = DEFAULT_ATESPACE,
        timeout: float | timedelta | None = None,
    ) -> ProbeResult:
        """Check whether an environment is usable and return its identity.

        Reads the actor's state first and asks the guest only when the status is
        ``RUNNING``, so a ``SUSPENDED`` or ``PAUSED`` environment is not resumed.
        ``timeout`` (seconds or a ``timedelta``) is the gRPC deadline of the
        call, checked before the call as in ``check_egress``; None sets none.
        A server that predates the RPC raises ``RpcError`` with code
        ``UNIMPLEMENTED``.
        """
        deadline = _grpc_timeout(timeout)
        req = env_pb2.ProbeEnvironmentRequest(id=id, atespace=atespace)
        with self._rpc_span(
            "probe_environment",
            "ProbeEnvironment",
            lambda: {"ate.actor.name": id, "ate.atespace": atespace},
        ):
            try:
                resp = await self._environments.ProbeEnvironment(
                    req, metadata=self._auth_metadata(), timeout=deadline
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return _probe_result_from_pb(resp)

    async def server_info(
        self,
        *,
        timeout: float | timedelta | None = None,
    ) -> ServerInfo:
        """Return the server's implementation, version and optional features.

        A server that predates GetServerInfo raises RpcError with code
        UNIMPLEMENTED. ``timeout`` (seconds or timedelta) bounds the RPC on
        the wire.
        """
        rpc_timeout = _grpc_timeout(timeout)
        with self._rpc_span("get_server_info", "GetServerInfo", dict):
            try:
                resp = await self._environments.GetServerInfo(
                    env_pb2.GetServerInfoRequest(),
                    metadata=self._auth_metadata(),
                    timeout=rpc_timeout,
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return _server_info_from_pb(resp)

    async def image_status(
        self,
        rootfs_image: str,
        *,
        atespace: str | None = None,
        template_name: str | None = None,
        template_atespace: str | None = None,
        ensure: bool = False,
    ) -> ImageStatus:
        """Report the template derived for a rootfs image and its golden snapshot.

        The template defaults as in create(); the atespace defaults to the
        template's, else to "ate-env", when left None. With ensure=True the
        derived template is created when it is missing, which starts the
        golden snapshot bake; no environment is created. Poll until
        ``status.golden`` is READY before measuring first boots: environments
        created while it is PENDING boot from the image instead; NONE with an
        existing template means the template disables golden snapshots.
        """
        template = None
        if template_name or template_atespace:
            template = env_pb2.Template(name=template_name or "", atespace=template_atespace or "")
        op, method = ("ensure_image_template", "EnsureImageTemplate") if ensure else ("get_image_status", "GetImageStatus")
        with self._rpc_span(
            op,
            method,
            lambda: {
                "ate_env.rootfs_image": image_ref_attr(rootfs_image),
                "ate.template.name": template_name,
                "ate.template.atespace": template_atespace,
                "ate.atespace": atespace,
            },
        ):
            try:
                if ensure:
                    resp = await self._environments.EnsureImageTemplate(
                        env_pb2.EnsureImageTemplateRequest(
                            rootfs_image=rootfs_image, template=template, atespace=atespace or ""
                        ),
                        metadata=self._auth_metadata(),
                    )
                else:
                    resp = await self._environments.GetImageStatus(
                        env_pb2.GetImageStatusRequest(
                            rootfs_image=rootfs_image, template=template, atespace=atespace or ""
                        ),
                        metadata=self._auth_metadata(),
                    )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return _image_status_from_pb(resp)

    async def list_placement_domains(
        self,
        *,
        template_name: str | None = None,
        template_atespace: str | None = None,
        atespace: str | None = None,
    ) -> list[PlacementDomain]:
        """The worker pools a per-environment worker selector can address.

        With ``template_name`` (or an atespace alone, which names the
        server's default template there), only the pools that template's own
        worker selector matches: the ones a ``worker_selector`` for it can
        address, as Substrate ANDs the two. NotFoundError for an unknown
        template. ate-env-api reads the pools from Substrate's workers, which
        takes the global viewer role (``ate-env manifest access-policy
        --global``); PermissionDeniedError otherwise, template or not.
        """
        template = None
        if template_name or template_atespace:
            template = env_pb2.Template(name=template_name or "", atespace=template_atespace or "")
        req = env_pb2.ListPlacementDomainsRequest(template=template, atespace=atespace or "")
        with self._rpc_span(
            "list_placement_domains",
            "ListPlacementDomains",
            lambda: {
                "ate.template.name": template_name,
                "ate.template.atespace": template_atespace,
                "ate.atespace": atespace,
            },
        ):
            try:
                resp = await self._environments.ListPlacementDomains(
                    req, metadata=self._auth_metadata()
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return [_placement_domain_from_pb(d) for d in resp.domains]

    async def warm_image(
        self,
        rootfs_image: str,
        *,
        worker_selector: Mapping[str, str] | None = None,
        nodes: int = 0,
        probes_per_node: int = 0,
        max_rounds: int = 0,
        probe_timeout: float | timedelta | None = None,
        run_id: str = "",
        atespace: str | None = None,
        template_name: str | None = None,
        template_atespace: str | None = None,
        on_probe: Callable[[WarmProbe], None] | None = None,
    ) -> WarmImageCoverage:
        """Put a rootfs image on every node of one placement domain.

        ate-env-api creates probe environments with ``worker_selector`` (the
        template's own pools when None), holds each until it runs, so the
        image layers and the golden snapshot are on its node, reads the node,
        deletes the probes, and repeats until every node ran the image or the
        rounds run out; no command runs in the guest. ``on_probe`` sees each
        probe as it settles. ``nodes`` 0 counts the nodes of the workers the
        selector matches, which takes the global viewer role; pass it
        otherwise. The server's defaults apply to the zero knobs: 2 probes
        per node, 3 rounds, a 10 minute probe timeout, a run id of ``warm``
        and a random suffix (unique per call, so two calls never name a probe
        alike). Wait for the golden (``image_status``) first when the run
        relies on it.
        The call lasts for the rounds: minutes for a cold image.
        """
        template = None
        if template_name or template_atespace:
            template = env_pb2.Template(name=template_name or "", atespace=template_atespace or "")
        req = env_pb2.WarmImageRequest(
            rootfs_image=rootfs_image,
            template=template,
            atespace=atespace or "",
            nodes=nodes,
            probes_per_node=probes_per_node,
            max_rounds=max_rounds,
            run_id=run_id,
        )
        if worker_selector:
            req.worker_selector.update(worker_selector)
        if probe_timeout is not None:
            if isinstance(probe_timeout, timedelta):
                req.probe_timeout.FromTimedelta(probe_timeout)
            else:
                req.probe_timeout.FromTimedelta(timedelta(seconds=probe_timeout))
        coverage: WarmImageCoverage | None = None
        with self._rpc_span(
            "warm_image",
            "WarmImage",
            lambda: {
                "ate_env.rootfs_image": image_ref_attr(rootfs_image),
                "ate.template.name": template_name,
                "ate.template.atespace": template_atespace,
                "ate.atespace": atespace,
            },
        ):
            call = self._environments.WarmImage(req, metadata=self._auth_metadata())
            try:
                async for ev in call:
                    if ev.HasField("probe"):
                        if on_probe is not None:
                            on_probe(_warm_probe_from_pb(ev.probe))
                    elif ev.HasField("coverage"):
                        coverage = _warm_coverage_from_pb(ev.coverage)
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
            finally:
                call.cancel()
        if coverage is None:
            raise SandboxProtocolError("WarmImage ended without a coverage")
        return coverage

    async def check_image_pull(
        self,
        rootfs_image: str,
        *,
        template_name: str | None = None,
        template_atespace: str | None = None,
        atespace: str | None = None,
        worker_selector: Mapping[str, str] | None = None,
        probe_timeout: float | timedelta | None = None,
        timeout: float | timedelta | None = None,
    ) -> PullCheckResult:
        """Verify that worker nodes can pull one digest-pinned rootfs image (AE-37).

        Runs one bounded ephemeral probe on ``ate-env-api`` under ``atelet``'s
        credential provider without starting a golden snapshot bake or creating
        a derived ``<base>-<digest12>`` template. ``timeout`` is validated with
        ``_grpc_timeout`` before any RPC. Non-finite, sub-microsecond non-zero,
        or overflowing ``probe_timeout`` numbers raise ``ValueError`` locally
        before any RPC; non-positive values (such as ``0`` or ``-1``) are sent
        to the server and rejected with ``InvalidArgument``, matching the Go
        client. Against an older server without the RPC, raises ``RpcError``
        with ``code == grpc.StatusCode.UNIMPLEMENTED``.
        """
        rpc_timeout = _grpc_timeout(timeout)
        template = None
        if template_name or template_atespace:
            template = env_pb2.Template(name=template_name or "", atespace=template_atespace or "")
        req = env_pb2.CheckImagePullRequest(
            rootfs_image=rootfs_image,
            template=template,
            atespace=atespace or "",
        )
        if worker_selector:
            req.worker_selector.update(worker_selector)
        if probe_timeout is not None:
            if isinstance(probe_timeout, timedelta):
                req.probe_timeout.FromTimedelta(probe_timeout)
            elif isinstance(probe_timeout, numbers.Real) and not isinstance(probe_timeout, bool):
                try:
                    sec = float(probe_timeout)
                except OverflowError:
                    # The value is not printed: it can have thousands of digits.
                    raise ValueError(
                        "ate_env_rl: probe_timeout must be finite, "
                        "not a number that a float cannot hold"
                    ) from None
                if not math.isfinite(sec):
                    raise ValueError(
                        f"ate_env_rl: probe_timeout must be finite, not {probe_timeout!r}"
                    )
                if sec == 0 and probe_timeout != 0:
                    # A non-zero number too small for a float becomes 0.0/-0.0.
                    raise ValueError(
                        "ate_env_rl: probe_timeout is non-zero and below one microsecond"
                    )
                try:
                    delta = _as_timedelta(sec)
                except ValueError as err:
                    raise ValueError(f"ate_env_rl: probe_timeout: {err}") from None
                req.probe_timeout.FromTimedelta(delta)
            else:
                raise TypeError(
                    "ate_env_rl: probe_timeout takes seconds or a timedelta, "
                    f"not {type(probe_timeout).__name__}"
                )
        with self._rpc_span(
            "check_image_pull",
            "CheckImagePull",
            lambda: {
                "ate_env.rootfs_image": image_ref_attr(rootfs_image),
                "ate.template.name": template_name,
                "ate.template.atespace": template_atespace,
                "ate.atespace": atespace,
            },
        ):
            try:
                resp = await self._environments.CheckImagePull(
                    req, metadata=self._auth_metadata(), timeout=rpc_timeout
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return _pull_check_result_from_pb(resp)

    async def mint_port_capability(
        self,
        id: str,
        port: int,
        *,
        atespace: str = DEFAULT_ATESPACE,
        ttl: float | timedelta | None = None,
    ) -> PortCapability:
        """Mint a port capability for ``port`` of the environment ``id``.

        The capability is bound to the caller's principal, and the port proxy
        accepts it on WebSocket upgrades to that port until ``expire_time``.
        ``ttl`` (seconds or timedelta) is sent as given; None asks for the
        server's default of one hour. The server takes whole seconds from 60
        to 604500 and answers ``InvalidArgumentError`` for any other value. A
        server without ``-port-capability-key-file`` answers
        ``FailedPreconditionError``: check ``server_info()`` for the feature
        ``port_capability_mint`` first. A server that predates the RPC
        answers ``RpcError`` with the code ``UNIMPLEMENTED``.
        """
        req = env_pb2.MintPortCapabilityRequest(id=id, atespace=atespace, port=port)
        if ttl is not None:
            req.time_to_live.FromTimedelta(_as_timedelta(ttl))
        # The span never carries the capability (CA-77).
        with self._rpc_span(
            "mint_port_capability",
            "MintPortCapability",
            lambda: {"ate.actor.name": id, "ate.atespace": atespace},
        ):
            try:
                resp = await self._environments.MintPortCapability(
                    req, metadata=self._auth_metadata()
                )
            except grpc.RpcError as e:
                raise map_rpc_error(e) from e
        return _port_capability_from_pb(resp)

    def env(self, id: str, *, atespace: str = DEFAULT_ATESPACE) -> Env:
        """Return a handle to an environment without checking that it exists."""
        return Env(self, id, atespace or DEFAULT_ATESPACE)
