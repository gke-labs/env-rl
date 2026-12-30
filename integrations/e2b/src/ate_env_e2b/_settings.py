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

"""Where the class finds ate-env-api, and which template an E2B name means.

Everything comes from the environment variables the ``ate-env`` CLI and the
other integrations read. E2B's own ``api_key``, ``api_url`` and ``domain``
are never used: a key meant for E2B's cloud must not reach ate-env-api.
"""

from __future__ import annotations

import ipaddress
import os
import re
import ssl
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from urllib.parse import urlparse

from ate_env_rl import DEFAULT_ATESPACE, tls_context_from_env
from e2b import InvalidArgumentException, SandboxException, TemplateException

# Where each refusal and limit is written down.
DOC = "integrations/e2b/README.md"

ENV_API = "SUBSTRATE_ENV_API"
ENV_AUTH_TOKEN = "SUBSTRATE_ENV_AUTH_TOKEN"
ENV_ATESPACE = "SUBSTRATE_ENV_ATESPACE"
ENV_TEMPLATES = "SUBSTRATE_ENV_E2B_TEMPLATES"
ENV_TLS_CA_FILE = "SUBSTRATE_ENV_TLS_CA_FILE"
ENV_TLS_SERVER_NAME = "SUBSTRATE_ENV_TLS_SERVER_NAME"
ENV_TLS_CLIENT_CERT = "SUBSTRATE_ENV_TLS_CLIENT_CERT"
# What ate_env_rl reads for an https:// endpoint (caller-auth CA-12).
ENV_TLS = (
    ENV_TLS_CA_FILE,
    ENV_TLS_SERVER_NAME,
    ENV_TLS_CLIENT_CERT,
)
_PEM_BLOCK = re.compile(rb"-----BEGIN ([A-Z0-9 ]+)-----.*?-----END \1-----\r?\n?", re.DOTALL)

# The template that integrations/e2b/hack/base-template.sh prints.
DEFAULT_BASE_TEMPLATE = "e2b-base"
# E2B's name for its default template. SUBSTRATE_ENV_E2B_TEMPLATES can map it
# to another base template (base=<template>).
E2B_DEFAULT_TEMPLATE = "base"

# envd's port in the environment.
ENVD_PORT = 49983

# Asks the port proxy to wake a suspended environment and to hold the request
# until the guest answers, for at most this many seconds, instead of answering
# 503 with Retry-After. This is the one place that holds the name. The value
# is whole decimal seconds with no sign, fraction, unit or leading zero: a
# server with the feature answers 400 to another form, and a server without
# it ignores the header.
WAKE_WAIT_HEADER = "X-Env-Wake-Wait"
ENV_WAKE_WAIT = "SUBSTRATE_ENV_E2B_WAKE_WAIT"
DEFAULT_WAKE_WAIT_S = 60
_WAKE_WAIT = re.compile(r"0|[1-9][0-9]{0,8}")

# What allow_internet_access=True, and a create with neither network argument,
# get on a server without a default egress policy. Unset: no policy for the
# second, and a refusal for the first. allow-all: HTTP on port 80 and TLS on
# port 443 to every host.
ENV_INTERNET_ACCESS = "SUBSTRATE_ENV_E2B_INTERNET_ACCESS"
INTERNET_ACCESS_ALLOW_ALL = "allow-all"
# Domain suffix matching ate-env-api's --port-proxy-host-suffix (PP-4..PP-13, E2B-33).
ENV_HOST_SUFFIX = "SUBSTRATE_ENV_E2B_HOST_SUFFIX"
_DNS_LABEL = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
_MAX_DNS_LABEL = 63
_MAX_DNS_NAME = 253
_GUEST_PORT = 80

_DIGEST_PINNED = re.compile(r"[^\s@]+@sha256:[0-9a-f]{64}")


@dataclass(frozen=True)
class Settings:
    """One ate-env-api and the names the class uses on it."""

    # host:port that the gRPC channel dials.
    target: str
    # Whether the endpoint is https: TLS for gRPC and for envd's HTTP.
    tls: bool
    # The URL the E2B SDK sends envd's requests to: the port proxy.
    sandbox_url: str
    # Not in the repr: a Settings in a log or a traceback must not show it.
    token: str | None = field(repr=False)
    atespace: str
    templates: Mapping[str, str]
    # Seconds that the port proxy holds a request to a waking environment; 0
    # sends no header.
    wake_wait: int = DEFAULT_WAKE_WAIT_S
    # SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all.
    allow_all: bool = False
    # The values of ENV_TLS, which key the gRPC client.
    tls_env: tuple[str, ...] = ()
    # Normalized domain suffix from SUBSTRATE_ENV_E2B_HOST_SUFFIX for get_host(port).
    host_suffix: str | None = None

    @classmethod
    def from_env(cls, sandbox_url: str | None = None) -> Settings:
        """Reads the environment. sandbox_url is E2B's per-call option of the
        same name: the URL for envd's requests when it is not the endpoint."""
        endpoint = os.environ.get(ENV_API, "").strip()
        if not endpoint:
            raise InvalidArgumentException(
                f"{ENV_API} is not set: it names the ate-env-api endpoint, as host:port or as a URL"
            )
        bad = InvalidArgumentException(
            f"{ENV_API}={endpoint!r}: want host:port, http://host:port or https://host[:port]"
        )
        url = urlparse(endpoint if "://" in endpoint else f"//{endpoint}")
        try:
            port = url.port
        except ValueError:
            raise bad from None
        tls = url.scheme == "https"
        # ate-env-api serves at the root of one address: a path, its
        # parameters (";x=1"), a query or a user would be dropped without a
        # word. Only https has a default port.
        if (
            url.scheme not in ("", "http", "https")
            or not url.hostname
            or url.path not in ("", "/")
            or url.params
            or url.query
            or url.fragment
            or url.username is not None
            or port == 0
            or (port is None and not tls)
        ):
            raise bad
        host = f"[{url.hostname}]" if ":" in url.hostname else url.hostname
        target = f"{host}:{port or 443}"
        settings = cls(
            target=target,
            tls=tls,
            sandbox_url=sandbox_url or f"{'https' if tls else 'http'}://{target}",
            token=os.environ.get(ENV_AUTH_TOKEN, "").strip() or None,
            atespace=os.environ.get(ENV_ATESPACE, "").strip() or DEFAULT_ATESPACE,
            templates=_parse_templates(os.environ.get(ENV_TEMPLATES, "")),
            wake_wait=_parse_wake_wait(os.environ.get(ENV_WAKE_WAIT, "")),
            allow_all=_parse_internet_access(os.environ.get(ENV_INTERNET_ACCESS, "")),
            tls_env=tuple(os.environ.get(name, "").strip() for name in ENV_TLS),
            host_suffix=_parse_host_suffix(os.environ.get(ENV_HOST_SUFFIX, "")),
        )
        # A TLS variable with a plaintext endpoint or sandbox_url, a client
        # certificate with a caller token (CA-14), or a file that does not load
        # raises before any call, without building a full SSLContext.
        _validate_tls(settings.endpoint, settings.sandbox_url, settings.token, settings.tls_env)
        return settings

    @property
    def endpoint(self) -> str:
        """The endpoint as ate_env_rl reads it: http:// or https://, then the target."""
        return f"{'https' if self.tls else 'http'}://{self.target}"

    def ssl_context(self) -> ssl.SSLContext | None:
        """A new context for one HTTP client, from SUBSTRATE_ENV_TLS_*; None for plaintext.

        New on each call: httpx sets its ALPN protocols on the context it gets.
        Built from sandbox_url, so an https:// sandbox_url verifies against
        the configured roots or system roots even when the API endpoint differs,
        and a plaintext sandbox_url with TLS variables raises. Raises as
        ate_env_rl.Client does for the variables.
        """
        try:
            return tls_context_from_env(self.sandbox_url)
        except ValueError as e:
            raise InvalidArgumentException(f"{e}; see {DOC}") from e

    def resolve_template(self, template: str | None) -> tuple[str, str | None]:
        """Returns the ActorTemplate and, for an image, the rootfs image.

        In order: no name is E2B's ``base``; a name in the mapping is that
        registered template; ``base`` is the base template; a digest-pinned
        image runs on the base template. Anything else is an error, because
        E2B template ids and unpinned images have no meaning here.
        """
        template = template or E2B_DEFAULT_TEMPLATE
        if template in self.templates:
            return self.templates[template], None
        if template == E2B_DEFAULT_TEMPLATE:
            return self.base_template, None
        if _DIGEST_PINNED.fullmatch(template):
            return self.base_template, template
        raise TemplateException(
            f"template {template!r} is not known: name it in {ENV_TEMPLATES} (name=template,...), "
            "or pass a digest-pinned image (repo@sha256:...)"
        )

    @property
    def base_template(self) -> str:
        """The template of E2B's ``base`` and of each image."""
        return self.templates.get(E2B_DEFAULT_TEMPLATE, DEFAULT_BASE_TEMPLATE)

    def with_sandbox_url(self, sandbox_url: str | None) -> Settings:
        if not sandbox_url:
            return self
        updated = replace(self, sandbox_url=sandbox_url)
        _validate_tls(updated.endpoint, updated.sandbox_url, updated.token, updated.tls_env)
        return updated

    def proxy_headers(self, env_id: str) -> dict[str, str]:
        """The headers that route an envd request through the port proxy."""
        headers = {
            "X-Env-Id": env_id,
            "X-Env-Atespace": self.atespace,
            "X-Env-Port": str(ENVD_PORT),
        }
        if self.wake_wait:
            headers[WAKE_WAIT_HEADER] = str(self.wake_wait)
        if self.token:
            # The proxy checks and removes it; envd never sees the API token.
            headers["X-Env-Authorization"] = f"Bearer {self.token}"
        return headers

    def host_for_port(self, env_id: str, port: int) -> str:
        """Returns the port-proxy hostname for ``port`` of ``env_id`` (PP-4, PP-6, E2B-33)."""
        if isinstance(port, bool) or not isinstance(port, int):
            raise InvalidArgumentException(
                f"get_host: port must be an integer between 1 and 65535; see {DOC}"
            )
        port_num = int.__index__(port)
        if port_num < 1 or port_num > 65535:
            raise InvalidArgumentException(
                f"get_host: port must be an integer between 1 and 65535; see {DOC}"
            )
        if port_num == _GUEST_PORT:
            raise InvalidArgumentException(
                f"get_host(port={port_num}): port {_GUEST_PORT} is reserved for the guest; see {DOC}"
            )
        if not self.host_suffix:
            raise SandboxException(
                f"Sandbox.get_host requires {ENV_HOST_SUFFIX} (matching ate-env-api's "
                f"--port-proxy-host-suffix); see {DOC}"
            )
        if not isinstance(env_id, str) or not env_id.isascii():
            raise InvalidArgumentException(
                f"get_host: sandbox_id {env_id!r} is not a valid ASCII DNS label; see {DOC}"
            )
        env_label = str.__str__(env_id)
        if not _DNS_LABEL.fullmatch(env_label):
            raise InvalidArgumentException(
                f"get_host: sandbox_id {env_id!r} is not a valid DNS label; see {DOC}"
            )
        first_label = f"{port_num}-{env_label}"
        if len(first_label) > _MAX_DNS_LABEL:
            raise InvalidArgumentException(
                f"get_host: label {first_label!r} exceeds {_MAX_DNS_LABEL} bytes (PP-6); see {DOC}"
            )
        if not isinstance(self.atespace, str) or not self.atespace.isascii():
            raise InvalidArgumentException(
                f"get_host: atespace {self.atespace!r} is not a valid ASCII DNS label; see {DOC}"
            )
        atespace = str.__str__(self.atespace)
        if not _DNS_LABEL.fullmatch(atespace):
            raise InvalidArgumentException(
                f"get_host: atespace {self.atespace!r} is not a valid DNS label; see {DOC}"
            )
        if atespace == DEFAULT_ATESPACE:
            host = f"{first_label}.{self.host_suffix}"
        else:
            host = f"{first_label}.{atespace}.{self.host_suffix}"
        if len(host) > _MAX_DNS_NAME:
            raise InvalidArgumentException(
                f"get_host: hostname {host!r} exceeds {_MAX_DNS_NAME} bytes; see {DOC}"
            )
        return host


def _read_tls_file(var: str, path: str) -> bytes:
    try:
        with open(path, "rb") as f:
            return f.read()
    except OSError as e:
        raise InvalidArgumentException(f"ate_env_rl: reading {var} {path}: {e}; see {DOC}") from e


def _validate_tls(
    endpoint: str, sandbox_url: str, token: str | None, tls_env: tuple[str, ...]
) -> None:
    """Checks SUBSTRATE_ENV_TLS_* against the endpoints, the token, and the files."""
    set_vars = [name for name, val in zip(ENV_TLS, tls_env, strict=True) if val]
    if set_vars:
        for url in (endpoint, sandbox_url):
            if not url.startswith("https://"):
                raise InvalidArgumentException(
                    f"ate_env_rl: an https:// endpoint is required with {', '.join(set_vars)}, "
                    f"got {url!r}; see {DOC}"
                )
    ca_file, _, client_cert = tls_env
    if token and client_cert:
        raise InvalidArgumentException(
            f"{ENV_TLS_CLIENT_CERT} and {ENV_AUTH_TOKEN} cannot both be set: ate-env-api "
            f"refuses a request with a client certificate and an API credential (CA-14); see {DOC}"
        )
    if ca_file:
        data = _read_tls_file(ENV_TLS_CA_FILE, ca_file)
        if not any(m.group(1) == b"CERTIFICATE" for m in _PEM_BLOCK.finditer(data)):
            raise InvalidArgumentException(
                f"ate_env_rl: {ENV_TLS_CA_FILE} {ca_file} holds no PEM certificate; see {DOC}"
            )
    if client_cert:
        data = _read_tls_file(ENV_TLS_CLIENT_CERT, client_cert)
        kinds = [m.group(1) for m in _PEM_BLOCK.finditer(data)]
        keys = [k for k in kinds if k.endswith(b"PRIVATE KEY")]
        certs = [k for k in kinds if k == b"CERTIFICATE"]
        if len(keys) != 1 or not certs:
            raise InvalidArgumentException(
                f"ate_env_rl: {ENV_TLS_CLIENT_CERT} {client_cert} must hold one PEM private key "
                f"and its certificate chain; see {DOC}"
            )


def _parse_wake_wait(raw: str) -> int:
    raw = raw.strip()
    if not raw:
        return DEFAULT_WAKE_WAIT_S
    if not _WAKE_WAIT.fullmatch(raw):
        raise InvalidArgumentException(
            f"{ENV_WAKE_WAIT}={raw!r}: want whole seconds, 0 (no hold) to 999999999"
        )
    return int(raw)


def _parse_internet_access(raw: str) -> bool:
    raw = raw.strip()
    if raw not in ("", INTERNET_ACCESS_ALLOW_ALL):
        raise InvalidArgumentException(
            f"{ENV_INTERNET_ACCESS}={raw!r}: want {INTERNET_ACCESS_ALLOW_ALL!r} or unset"
        )
    return raw == INTERNET_ACCESS_ALLOW_ALL


def _parse_host_suffix(raw: str) -> str | None:
    """Validates and normalizes SUBSTRATE_ENV_E2B_HOST_SUFFIX (matching NormalizeHostSuffix)."""
    if any(0x1C <= ord(ch) <= 0x1F for ch in raw):
        raise InvalidArgumentException(
            f"{ENV_HOST_SUFFIX}={raw!r}: host suffix contains control characters; see {DOC}"
        )
    trimmed = raw.strip()
    if not trimmed:
        return None
    if not trimmed.isascii():
        raise InvalidArgumentException(
            f"{ENV_HOST_SUFFIX}={raw!r}: host suffix must be ASCII; see {DOC}"
        )
    suffix = trimmed.lower()
    if suffix.endswith("."):
        suffix = suffix[:-1]
    if not suffix:
        raise InvalidArgumentException(f"{ENV_HOST_SUFFIX}={raw!r}: host suffix is empty; see {DOC}")
    try:
        ipaddress.ip_address(suffix)
    except ValueError:
        pass
    else:
        raise InvalidArgumentException(
            f"{ENV_HOST_SUFFIX}={raw!r}: host suffix is an IP address; give a domain name; see {DOC}"
        )
    if len(suffix) > _MAX_DNS_NAME:
        raise InvalidArgumentException(
            f"{ENV_HOST_SUFFIX}={raw!r}: host suffix exceeds {_MAX_DNS_NAME} bytes; see {DOC}"
        )
    labels = suffix.split(".")
    if len(labels) < 2:
        raise InvalidArgumentException(
            f"{ENV_HOST_SUFFIX}={raw!r}: host suffix has one label; give a domain of two labels or more; see {DOC}"
        )
    for lbl in labels:
        if not _DNS_LABEL.fullmatch(lbl):
            raise InvalidArgumentException(
                f"{ENV_HOST_SUFFIX}={raw!r}: host suffix is not a domain name "
                f"(labels of ASCII letters, digits and '-', without scheme, port, wildcard or leading dot); see {DOC}"
            )
    return suffix


def _parse_templates(raw: str) -> dict[str, str]:
    templates: dict[str, str] = {}
    for pair in filter(None, (p.strip() for p in raw.split(","))):
        name, sep, template = pair.partition("=")
        if not sep or not name.strip() or not template.strip():
            raise InvalidArgumentException(
                f"{ENV_TEMPLATES}: {pair!r} is not name=template"
            )
        templates[name.strip()] = template.strip()
    return templates
