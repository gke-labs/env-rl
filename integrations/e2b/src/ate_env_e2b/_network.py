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

"""``allow_internet_access`` and ``network`` of ``create`` as an egress policy.

E2B filters by IP address, CIDR block and hostname, and an allow entry wins
over a deny entry. ate-env's egress policy is allow-only, by hostname. Only
the shapes with the same meaning map (README section 6.2 of
docs/plans/e2b-runtime-support): deny all traffic, optionally with hostnames
allowed. Every other shape is refused before anything is created.
"""

from __future__ import annotations

import enum
import ipaddress
import re
from collections.abc import Mapping
from typing import Any

from ate_env_rl import EgressPolicy, EgressRule, HttpRule, Ports, TlsPassthroughRule
from e2b import ALL_TRAFFIC, SandboxException, SandboxNetworkSelectorContext

from ._settings import DOC


class Ask(enum.Enum):
    """A create whose policy depends on the server and the deployment."""

    # Neither argument: the server default, else the allow-all policy if
    # configured, else no policy.
    DEFAULT = "default"
    # allow_internet_access=True alone: as DEFAULT, but refused at the end.
    INTERNET = "internet"


# Substrate's limit on the hostnames of one rule. E2B's hostnames go in one
# rule per protocol, thus more are refused.
MAX_HOSTNAMES = 256
# The keys of network that map. Each other key is refused.
_KEYS = ("allow_out", "deny_out")
# One DNS-1123 label, as ate-env-api's validEgressHostname checks it.
_DNS_LABEL = re.compile(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?")


def web_policy(hostnames: tuple[str, ...]) -> EgressPolicy:
    """``http`` on port 80 and ``tls_passthrough`` on port 443, over the hostnames.

    The two ports on which E2B filters a hostname (Host header, TLS SNI).
    """
    return EgressPolicy(
        rules=(
            EgressRule(http=HttpRule(hostnames=hostnames, ports=Ports(numbers=(80,)))),
            EgressRule(
                tls_passthrough=TlsPassthroughRule(hostnames=hostnames, ports=Ports(numbers=(443,)))
            ),
        )
    )


# SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all.
ALLOW_ALL = web_policy(("*",))


def _refused(what: str) -> SandboxException:
    return SandboxException(f"create(network=...): {what}, which ate-env cannot express; see {DOC}")


def _valid_hostname(host: str) -> bool:
    """``validEgressHostname`` of ate-env-api: ``*``, or a DNS-1123 subdomain,
    optionally after ``*.``, whose last label is not all digits."""
    if host == "*":
        return True
    name = host.removeprefix("*.")
    if not name or len(name) > 253:
        return False
    labels = name.split(".")
    return all(_DNS_LABEL.fullmatch(label) for label in labels) and not labels[-1].isdigit()


def _is_address(entry: str) -> bool:
    try:
        ipaddress.ip_network(entry, strict=False)
    except ValueError:
        return False
    return True


def _entries(network: Mapping[str, Any], key: str) -> list[str]:
    """One selector as a list: strings, or a callable that returns them, as E2B reads it."""
    selector = network.get(key)
    if selector is None:
        return []
    if callable(selector):
        selector = selector(SandboxNetworkSelectorContext(all_traffic=ALL_TRAFFIC, rules={}))
    try:
        if isinstance(selector, str):
            raise TypeError
        entries = list(selector)
    except TypeError:
        raise _refused(f"{key} must be a list of strings; got a {type(selector).__name__}") from None
    for entry in entries:
        if not isinstance(entry, str):
            raise _refused(f"{key} entry {entry!r} must be a string")
    return entries


def _hostnames(allow_out: list[str]) -> tuple[str, ...]:
    """The entries lowercased, without repeats, in order; raises for one the API refuses."""
    for entry in allow_out:
        if _is_address(entry):
            raise _refused(f"allow_out entry {entry!r} is an IP address or a CIDR block")
        # ASCII first: str.lower() maps some other letters to ASCII ones.
        if not entry.isascii() or not _valid_hostname(entry.lower()):
            raise _refused(
                f"allow_out entry {entry!r} is not a hostname: a DNS name with no scheme, "
                "port or trailing dot, '*.<name>' or '*'"
            )
    hosts = tuple(dict.fromkeys(entry.lower() for entry in allow_out))
    if len(hosts) > MAX_HOSTNAMES:
        raise _refused(f"allow_out has {len(hosts)} distinct hostnames, more than {MAX_HOSTNAMES}")
    return hosts


def plan(allow_internet_access: Any, network: Any) -> EgressPolicy | Ask:
    """The policy of a create, or what it waits for; raises for a shape that does not map."""
    if allow_internet_access is not None and not isinstance(allow_internet_access, bool):
        raise SandboxException(
            f"create(allow_internet_access={allow_internet_access!r}): want True, False or None; "
            f"see {DOC}"
        )
    if network is None:
        if allow_internet_access is None:
            return Ask.DEFAULT
        if allow_internet_access is True:
            return Ask.INTERNET
        return EgressPolicy()  # False: deny all
    if allow_internet_access is True:
        raise _refused("allow_internet_access=True with a network")
    if not isinstance(network, Mapping):
        raise _refused(f"network must be a dict; got a {type(network).__name__}")
    for key in network:
        if key not in _KEYS:
            raise _refused(f"the key {key!r}")
    deny_out = _entries(network, "deny_out")
    for entry in deny_out:
        if entry != ALL_TRAFFIC:
            raise _refused(f"deny_out entry {entry!r} other than all traffic ({ALL_TRAFFIC!r})")
    allow_out = _entries(network, "allow_out")
    deny_all = allow_internet_access is False or bool(deny_out)
    if allow_out and not deny_all:
        # On E2B this allows everything: an allow entry wins over no deny.
        raise _refused(f"allow_out without deny_out=[{ALL_TRAFFIC!r}]")
    if not allow_out and not deny_out:
        # {}, {"allow_out": []}, {"deny_out": []}, also with allow_internet_access=False.
        raise _refused("a network that neither denies all traffic nor allows a hostname")
    hosts = _hostnames(allow_out)
    return web_policy(hosts) if hosts else EgressPolicy()
