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

"""E2B-33: Sandbox.get_host and AsyncSandbox.get_host against port-proxy hostnames."""

from __future__ import annotations

import dataclasses
import enum

import pytest
from e2b import InvalidArgumentException, SandboxException

from ate_env_e2b import AsyncSandbox, Sandbox
from ate_env_e2b._settings import ENV_ATESPACE, ENV_HOST_SUFFIX, Settings

REFUSED_DOC = r"integrations/e2b/README\.md"


def test_e2b33_get_host_default_and_named_atespace(ate, monkeypatch):
    """E2B-33: get_host returns <port>-<id>.<suffix> for default atespace and
    <port>-<id>.<atespace>.<suffix> for a named atespace, normalizing case and
    one trailing dot."""
    monkeypatch.setenv(ENV_HOST_SUFFIX, "Ports.Example.COM.")
    sandbox = Sandbox.create(sandbox_url=ate.url)
    assert sandbox.get_host(1) == f"1-{sandbox.sandbox_id}.ports.example.com"
    assert sandbox.get_host(8080) == f"8080-{sandbox.sandbox_id}.ports.example.com"
    assert sandbox.get_host(65535) == f"65535-{sandbox.sandbox_id}.ports.example.com"
    assert sandbox.get_host(port=3000) == f"3000-{sandbox.sandbox_id}.ports.example.com"

    class _Port(int, enum.Enum):
        HTTPS = 443

    assert sandbox.get_host(_Port.HTTPS) == f"443-{sandbox.sandbox_id}.ports.example.com"

    monkeypatch.setenv(ENV_ATESPACE, "team-a")
    sandbox_ns = Sandbox.create(sandbox_url=ate.url)
    assert sandbox_ns.get_host(8080) == f"8080-{sandbox_ns.sandbox_id}.team-a.ports.example.com"


@pytest.mark.asyncio
async def test_e2b33_async_sandbox_get_host(ate, monkeypatch):
    """E2B-33: AsyncSandbox.get_host is synchronous (matching e2b.AsyncSandbox)
    and honors default and named atespaces."""
    monkeypatch.setenv(ENV_HOST_SUFFIX, "ports.example.com")
    sandbox = await AsyncSandbox.create(sandbox_url=ate.url)
    assert sandbox.get_host(8080) == f"8080-{sandbox.sandbox_id}.ports.example.com"

    monkeypatch.setenv(ENV_ATESPACE, "team-b")
    sandbox_ns = await AsyncSandbox.create(sandbox_url=ate.url)
    assert sandbox_ns.get_host(443) == f"443-{sandbox_ns.sandbox_id}.team-b.ports.example.com"


def test_e2b33_get_host_unconfigured_suffix_raises(ate, monkeypatch):
    """E2B-33: get_host raises SandboxException naming SUBSTRATE_ENV_E2B_HOST_SUFFIX
    when no host suffix is configured."""
    monkeypatch.delenv(ENV_HOST_SUFFIX, raising=False)
    sandbox = Sandbox.create(sandbox_url=ate.url)
    with pytest.raises(SandboxException, match=rf"{ENV_HOST_SUFFIX}.*{REFUSED_DOC}"):
        sandbox.get_host(8080)


@pytest.mark.parametrize(
    "bad_suffix",
    [
        ".",
        "localhost",
        "com",
        "127.0.0.1",
        "::1",
        ".ports.example.com",
        "ports.example.com..",
        "https://ports.example.com",
        "ports.example.com:8443",
        "*.ports.example.com",
        "ports.-bad.example",
        "ports.bad-.example",
        "ports.e\u0131ample.com",
        "\u212a.example.com",  # Kelvin sign lowercases to ASCII 'k'
        "a" * 64 + ".example.com",
        ".".join(["a" * 60] * 5),
    ],
)
def test_e2b33_invalid_host_suffix_rejected_in_settings(ate, monkeypatch, bad_suffix):
    """E2B-33 / PP-6 / PP-12: invalid SUBSTRATE_ENV_E2B_HOST_SUFFIX fails eagerly
    in Settings.from_env with InvalidArgumentException."""
    monkeypatch.setenv(ENV_HOST_SUFFIX, bad_suffix)
    with pytest.raises(InvalidArgumentException, match=ENV_HOST_SUFFIX):
        Settings.from_env()


@pytest.mark.parametrize(
    "bad_port",
    [
        True,
        False,
        0,
        -1,
        65536,
        80,
        pytest.param(10**4500, id="huge-int"),
        "8080",
        8080.0,
        None,
    ],
)
def test_e2b33_get_host_invalid_port_rejected(ate, monkeypatch, bad_port):
    """E2B-33 / PP-6: non-int, bool, out-of-range, and guest port 80 are refused."""
    monkeypatch.setenv(ENV_HOST_SUFFIX, "ports.example.com")
    sandbox = Sandbox.create(sandbox_url=ate.url)
    with pytest.raises(InvalidArgumentException, match=REFUSED_DOC):
        sandbox.get_host(bad_port)  # type: ignore[arg-type]


def test_e2b33_get_host_dns_label_and_name_limits(ate, monkeypatch):
    """E2B-33 / PP-6: enforce the 63-byte first-label limit and 253-byte total name limit."""
    monkeypatch.setenv(ENV_HOST_SUFFIX, "ports.example.com")
    settings = Settings.from_env()
    # 5-digit port + "-" + 57-char id = 63 bytes (allowed).
    id_57 = "a" * 57
    assert settings.host_for_port(id_57, 12345) == f"12345-{id_57}.ports.example.com"
    # 5-digit port + "-" + 58-char id = 64 bytes (refused).
    with pytest.raises(InvalidArgumentException, match="63"):
        settings.host_for_port("a" * 58, 12345)
    # Non-ASCII or invalid sandbox_id refused.
    with pytest.raises(InvalidArgumentException, match="DNS label"):
        settings.host_for_port("bad_id", 8080)
    with pytest.raises(InvalidArgumentException, match="ASCII"):
        settings.host_for_port("e\u0131b-1", 8080)

    # Total hostname > 253 bytes refused.
    long_suffix = ".".join(["b" * 60, "c" * 60, "d" * 60, "e" * 50])
    assert len(long_suffix) <= 253
    monkeypatch.setenv(ENV_HOST_SUFFIX, long_suffix)
    long_settings = Settings.from_env()
    with pytest.raises(InvalidArgumentException, match="253"):
        long_settings.host_for_port("e2b-0123456789abcdef", 8080)

    # Invalid named atespace refused.
    bad_ns = dataclasses.replace(settings, atespace="Bad_Atespace")
    with pytest.raises(InvalidArgumentException, match="atespace"):
        bad_ns.host_for_port("e2b-1", 8080)


def test_e2b33_get_host_unknown_argument_refused(ate, monkeypatch):
    """E2B-22 / E2B-33: unknown keyword arguments to get_host raise TypeError."""
    monkeypatch.setenv(ENV_HOST_SUFFIX, "ports.example.com")
    sandbox = Sandbox.create(sandbox_url=ate.url)
    with pytest.raises(TypeError, match="extra"):
        sandbox.get_host(8080, extra=True)  # type: ignore[call-arg]


@pytest.mark.asyncio
async def test_e2b33_download_url_and_upload_url_remain_refused(ate, monkeypatch):
    """E2B-33: download_url and upload_url remain refused until signed URLs land."""
    monkeypatch.setenv(ENV_HOST_SUFFIX, "ports.example.com")
    sync_sb = Sandbox.create(sandbox_url=ate.url)
    async_sb = await AsyncSandbox.create(sandbox_url=ate.url)
    for call in (
        lambda: sync_sb.download_url("/tmp/a"),
        lambda: sync_sb.upload_url("/tmp/a"),
        lambda: async_sb.download_url("/tmp/a"),
        lambda: async_sb.upload_url("/tmp/a"),
    ):
        with pytest.raises(SandboxException, match=REFUSED_DOC):
            call()


@pytest.mark.asyncio
async def test_e2b33_get_host_class_form_and_non_sandbox_raise_type_error(ate, monkeypatch):
    """E2B-33: calling get_host on the class or a non-sandbox receiver raises TypeError,
    never StopIteration (including inside an async coroutine)."""
    monkeypatch.setenv(ENV_HOST_SUFFIX, "ports.example.com")
    for call in (
        lambda: Sandbox.get_host(),  # type: ignore[call-arg]
        lambda: Sandbox.get_host(8080),  # type: ignore[arg-type]
        lambda: Sandbox.get_host("e2b-1", 8080),  # type: ignore[arg-type]
        lambda: AsyncSandbox.get_host("e2b-1", 8080),  # type: ignore[arg-type]
    ):
        with pytest.raises(TypeError, match="sandbox object"):
            call()


def test_e2b33_get_host_exact_bounds_whitespace_and_case_rejection(ate, monkeypatch):
    """E2B-33 / PP-6 / PP-12: exact 253/254-byte suffix and host bounds, whitespace trimming,
    control-char rejection (U+001C..U+001F), uppercase env_id/atespace rejection, and
    case-folding non-ASCII atespace rejection."""
    # Whitespace-padded suffix trims cleanly (kills M23).
    monkeypatch.setenv(ENV_HOST_SUFFIX, "  Ports.Example.COM.  ")
    assert Settings.from_env().host_suffix == "ports.example.com"

    # Control chars U+001C..U+001F rejected before stripping (parity with Go NormalizeHostSuffix).
    for ch in ("\x1c", "\x1d", "\x1e", "\x1f"):
        monkeypatch.setenv(ENV_HOST_SUFFIX, f"{ch}ports.example")
        with pytest.raises(InvalidArgumentException, match=ENV_HOST_SUFFIX):
            Settings.from_env()

    # Exact 253-byte suffix accepted; 254-byte suffix rejected (kills M17a).
    suffix_253 = ".".join(["a" * 63, "b" * 63, "c" * 63, "d" * 61])
    assert len(suffix_253) == 253
    monkeypatch.setenv(ENV_HOST_SUFFIX, suffix_253)
    assert Settings.from_env().host_suffix == suffix_253

    suffix_254 = ".".join(["a" * 63, "b" * 63, "c" * 63, "d" * 62])
    assert len(suffix_254) == 254
    monkeypatch.setenv(ENV_HOST_SUFFIX, suffix_254)
    with pytest.raises(InvalidArgumentException, match="253"):
        Settings.from_env()

    # Exact 253-byte hostname accepted; 254-byte hostname rejected (kills M13a, M13b).
    suffix_240 = ".".join(["b" * 60, "c" * 60, "d" * 60, "e" * 57])
    assert len(suffix_240) == 240
    monkeypatch.setenv(ENV_HOST_SUFFIX, suffix_240)
    s240 = Settings.from_env()
    # "8080-" (5) + 7 chars + "." (1) + 240 = 253
    assert len(s240.host_for_port("a" * 7, 8080)) == 253
    with pytest.raises(InvalidArgumentException, match="253"):
        s240.host_for_port("a" * 8, 8080)

    # Named atespace exact 253/254 bounds.
    s240_ns = dataclasses.replace(s240, atespace="ns")
    # "8080-" (5) + 4 chars + "." (1) + "ns" (2) + "." (1) + 240 = 253
    assert len(s240_ns.host_for_port("a" * 4, 8080)) == 253
    with pytest.raises(InvalidArgumentException, match="253"):
        s240_ns.host_for_port("a" * 5, 8080)

    # Uppercase env_id and atespace rejected (matching portproxy.makeTarget), and
    # case-folding non-ASCII atespace "\u212a" rejected (kills M11).
    monkeypatch.setenv(ENV_HOST_SUFFIX, "ports.example.com")
    base = Settings.from_env()
    with pytest.raises(InvalidArgumentException, match="DNS label"):
        base.host_for_port("E2B-1", 8080)
    for bad_atespace in ("ATE-ENV", "Team-A"):
        with pytest.raises(InvalidArgumentException, match="DNS label"):
            dataclasses.replace(base, atespace=bad_atespace).host_for_port("e2b-1", 8080)
    with pytest.raises(InvalidArgumentException, match="ASCII"):
        dataclasses.replace(base, atespace="\u212a").host_for_port("e2b-1", 8080)


def test_e2b33_get_host_snapshot_connect_fallback_and_newer_sdk_arg(ate, monkeypatch):
    """E2B-33 / E2B-22: create/connect snapshot settings across env changes, raw sandbox
    without _ate falls back to Settings.from_env(), and newer-SDK optional kwargs raise
    SandboxException via bind()."""
    import inspect

    from ate_env_e2b import _surface

    monkeypatch.setenv(ENV_HOST_SUFFIX, "first.example.com")
    sb = Sandbox.create(sandbox_url=ate.url)
    assert sb.get_host(8080) == f"8080-{sb.sandbox_id}.first.example.com"
    assert Sandbox.get_host(sb, 8080) == f"8080-{sb.sandbox_id}.first.example.com"

    # Changing env after create does not alter existing sandbox's snapshotted suffix (kills M21).
    monkeypatch.setenv(ENV_HOST_SUFFIX, "second.example.com")
    assert sb.get_host(8080) == f"8080-{sb.sandbox_id}.first.example.com"
    connected = Sandbox.connect(sb.sandbox_id, sandbox_url=ate.url)
    assert connected.get_host(8080) == f"8080-{sb.sandbox_id}.second.example.com"

    # A Sandbox instance without _ate falls back to Settings.from_env() (kills M22).
    delattr(connected, "_ate")
    monkeypatch.setenv(ENV_HOST_SUFFIX, "third.example.com")
    assert connected.get_host(8080) == f"8080-{sb.sandbox_id}.third.example.com"

    # A newer SDK parameter added to get_host is refused through bind() (kills M20).
    orig_sig = inspect.signature(_surface.sdk_base(Sandbox).get_host)
    newer_sig = orig_sig.replace(
        parameters=[
            *orig_sig.parameters.values(),
            inspect.Parameter("region", inspect.Parameter.KEYWORD_ONLY, default=None),
        ]
    )
    monkeypatch.setattr(_surface.inspect, "signature", lambda _m: newer_sig)
    assert sb.get_host(8080, region=None) == f"8080-{sb.sandbox_id}.first.example.com"
    with pytest.raises(SandboxException, match=REFUSED_DOC):
        sb.get_host(8080, region="eu")
