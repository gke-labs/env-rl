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

"""Metadata and Sandbox.list criteria (E2B-66 to E2B-79).

Group M of docs/plans/e2b-runtime-support/acceptance-criteria.md.
"""

from __future__ import annotations

import asyncio
import datetime
import time
from types import MappingProxyType

import grpc
import pytest
from ate_env_rl import DEFAULT_ATESPACE, EnvironmentStatus
from e2b import (
    AuthenticationException,
    InvalidArgumentException,
    SandboxException,
    SandboxPaginator,
    SandboxQuery,
    SandboxState,
    TimeoutException,
)

from ate_env_e2b import Sandbox, _core, _metadata

from .conftest import TOKEN, Ate

DOC = r"integrations/e2b/README\.md"


def _create(ate: Ate, **kwargs) -> Sandbox:
    return Sandbox.create(sandbox_url=ate.url, **kwargs)


def test_e2b66_create_without_metadata_sends_no_labels(ate: Ate):
    # Even when GetServerInfo lists no labels (or is UNIMPLEMENTED), metadata=None
    # and metadata={} make no GetServerInfo call and write no store labels.
    ate.state.features = ["rootfs_image", "egress_policy", "egress_policy_wait"]
    s1 = _create(ate)
    s2 = _create(ate, metadata=None)
    s3 = _create(ate, metadata={})
    assert ate.state.server_info_calls == 0
    for s in (s1, s2, s3):
        assert ate.state.envs[s.sandbox_id]["labels"] == {}
        assert s.get_info().metadata == {}


def test_e2b67_create_metadata_round_trips_through_get_info(ate: Ate):
    meta = {"run": "r1", "empty": "", "utf8": "é" * 10}
    sbx = _create(ate, metadata=MappingProxyType(meta))
    assert ate.state.envs[sbx.sandbox_id]["labels"] == meta

    # Reserved ate-env.dev/e2b-* internal labels (e.g. ate-env.dev/e2b-timeout)
    # are excluded from SandboxInfo.metadata; if only reserved labels remain, {}.
    ate.state.envs[sbx.sandbox_id]["labels"]["ate-env.dev/e2b-timeout"] = "600"
    assert sbx.get_info().metadata == meta
    assert Sandbox.get_info(sbx.sandbox_id, sandbox_url=ate.url).metadata == meta

    only_internal = _create(ate)
    ate.state.envs[only_internal.sandbox_id]["labels"]["ate-env.dev/e2b-timeout"] = "300"
    assert only_internal.get_info().metadata == {}


def test_e2b68_invalid_or_reserved_metadata_is_refused(ate: Ate):
    too_many = {f"k{i:02d}": "v" for i in range(32)}  # 31 max; 32nd slot reserved
    max_allowed = {**{f"k{i:02d}": "v" for i in range(29)}, "a b": "v", "utf8-max": "é" * 128}
    assert len(max_allowed) == 31 and len(max_allowed["utf8-max"].encode("utf-8")) == 256
    bad_cases = [
        (["not", "a", "mapping"], "metadata"),
        ({123: "v"}, "123"),
        ({("x" * 5000,): "v"}, "str"),
        ({"k": 456}, "str"),
        (too_many, "31"),
        ({"": "v"}, "empty"),
        ({"bad\nkey": "v"}, "printable ASCII"),
        ({"bad\x7fkey": "v"}, "printable ASCII"),
        ({"café": "v"}, "printable ASCII"),
        ({"a" * 64: "v"}, "63 bytes"),
        ({"k": "\ud800"}, "valid UTF-8"),
        ({"k": "é" * 128 + "a"}, "257 UTF-8 bytes"),
        ({"ate-env.dev/e2b-timeout": "300"}, "ate-env.dev/e2b-"),
        ({"ate-env.dev/e2b-custom": "1"}, "ate-env.dev/e2b-"),
    ]

    # Validation runs client-side on every server (even without labels feature),
    # creates nothing, and makes zero RPCs.
    for features in (["labels"], []):
        ate.state.features = features
        _core._features.clear()
        for bad, want_sub in bad_cases:
            with pytest.raises(InvalidArgumentException) as c_exc:
                _create(ate, metadata=bad)
            c_msg = str(c_exc.value)
            assert want_sub in c_msg and "integrations/e2b/README.md" in c_msg and len(c_msg) < 512

            with pytest.raises(InvalidArgumentException) as l_exc:
                Sandbox.list(query=SandboxQuery(metadata=bad))
            l_msg = str(l_exc.value)
            assert want_sub in l_msg and "integrations/e2b/README.md" in l_msg and len(l_msg) < 512

    assert ate.state.creates == [] and ate.state.list_requests == [] and ate.state.server_info_calls == 0

    # 31 caller entries succeed when labels feature is on.
    ate.state.features = ["labels"]
    _core._features.clear()
    sbx = _create(ate, metadata=max_allowed)
    assert sbx.get_info().metadata == max_allowed


def test_e2b69_create_metadata_needs_the_labels_feature(ate: Ate):
    for features in (["rootfs_image"], None):
        ate.state.features = features
        _core._features.clear()
        with pytest.raises(SandboxException, match=rf"labels.*{DOC}"):
            _create(ate, metadata={"run": "r1"})
    assert ate.state.creates == []


def test_e2b70_list_returns_paginator_with_no_rpc(ate: Ate):
    p1 = Sandbox.list()
    p2 = Sandbox.list(next_token="")
    p3 = Sandbox.list(next_token="sub-cursor:1")
    for p in (p1, p2, p3):
        assert isinstance(p, SandboxPaginator)
        assert p.has_next is True
    assert p1.next_token is None
    assert p2.next_token == ""
    assert p3.next_token == "sub-cursor:1"
    assert ate.state.list_requests == [] and ate.state.server_info_calls == 0


def test_e2b71_list_reads_configured_atespace_without_requiring_labels(ate: Ate, monkeypatch):
    # Server without labels (or pre-GetServerInfo): unfiltered listing still works
    # and skips GetServerInfo when query is None or query.metadata is None / {}.
    ate.state.features = None
    _core._features.clear()
    ate.state.list_atespaces = ["team-a"]
    monkeypatch.setenv("SUBSTRATE_ENV_ATESPACE", "team-a")

    ate.state.envs["raw-actor-1"] = {
        "atespace": "team-a",
        "template": "custom-tmpl",
        "status": int(EnvironmentStatus.RUNNING),
        "labels": {"owner": "non-e2b"},
    }
    ate.state.envs["other-space-1"] = {
        "atespace": "team-b",
        "template": "e2b-base",
        "status": int(EnvironmentStatus.RUNNING),
        "labels": {},
    }

    for q in (None, SandboxQuery(), SandboxQuery(metadata=None), SandboxQuery(metadata={})):
        items = Sandbox.list(query=q).next_items()
        assert [i.sandbox_id for i in items] == ["raw-actor-1"]
        assert items[0].template_id == "custom-tmpl"
    assert ate.state.server_info_calls == 0
    assert [req[0] for req in ate.state.list_requests] == ["team-a"] * 4


def test_e2b72_list_updates_page_state_and_maps_sandbox_info(ate: Ate):
    s1 = _create(ate, metadata={"run": "r1"})
    s2 = _create(ate, metadata={"run": "r2"})
    ate.state.envs[s1.sandbox_id]["labels"]["ate-env.dev/e2b-timeout"] = "120"

    pag = Sandbox.list(limit=1)
    page1 = pag.next_items()
    assert len(page1) == 1
    assert pag.has_next is True and isinstance(pag.next_token, str) and pag.next_token != ""
    page2 = pag.next_items()
    assert len(page2) == 1
    assert pag.has_next is False and pag.next_token is None

    by_id = {item.sandbox_id: item for item in page1 + page2}
    assert by_id[s1.sandbox_id] == s1.get_info()
    assert by_id[s2.sandbox_id] == s2.get_info()
    assert by_id[s1.sandbox_id].metadata == {"run": "r1"}


def test_e2b73_list_raises_after_last_page(ate: Ate):
    _create(ate)
    pag = Sandbox.list()
    assert len(pag.next_items()) == 1
    assert pag.has_next is False
    calls = len(ate.state.list_requests)
    with pytest.raises(Exception, match="No more items to fetch") as raised:
        pag.next_items()
    assert type(raised.value) is Exception
    assert len(ate.state.list_requests) == calls


def test_e2b74_list_filters_by_state_and_excludes_crashed_and_deleting(ate: Ate):
    for eid, st in [
        ("env-1", EnvironmentStatus.RUNNING),
        ("env-2", EnvironmentStatus.RESUMING),
        ("env-3", EnvironmentStatus.UNSPECIFIED),
        ("env-4", EnvironmentStatus.SUSPENDING),
        ("env-5", EnvironmentStatus.SUSPENDED),
        ("env-6", EnvironmentStatus.PAUSING),
        ("env-7", EnvironmentStatus.PAUSED),
        ("env-8", EnvironmentStatus.CRASHED),
        ("env-9", EnvironmentStatus.DELETING),
    ]:
        ate.state.envs[eid] = {"atespace": "ate-env", "template": "e2b-base", "status": int(st)}

    running_items = Sandbox.list(query=SandboxQuery(state=[SandboxState.RUNNING])).next_items()
    assert [i.sandbox_id for i in running_items] == ["env-1", "env-2", "env-3"]
    assert all(i.state is SandboxState.RUNNING for i in running_items)
    assert ate.state.list_requests[-1][3] == [
        int(EnvironmentStatus.RUNNING),
        int(EnvironmentStatus.RESUMING),
        int(EnvironmentStatus.UNSPECIFIED),
    ]

    # String values matching SandboxState member values are accepted too.
    paused_items = Sandbox.list(query=SandboxQuery(state=["paused"])).next_items()
    assert [i.sandbox_id for i in paused_items] == ["env-4", "env-5", "env-6", "env-7"]
    assert all(i.state is SandboxState.PAUSED for i in paused_items)
    assert ate.state.list_requests[-1][3] == [
        int(EnvironmentStatus.SUSPENDING),
        int(EnvironmentStatus.SUSPENDED),
        int(EnvironmentStatus.PAUSING),
        int(EnvironmentStatus.PAUSED),
    ]

    # Query None or state None / [] excludes CRASHED and DELETING.
    for q in (None, SandboxQuery(state=None), SandboxQuery(state=[])):
        active_items = Sandbox.list(query=q).next_items()
        assert [i.sandbox_id for i in active_items] == [
            "env-1",
            "env-2",
            "env-3",
            "env-4",
            "env-5",
            "env-6",
            "env-7",
        ]
        assert [i.state for i in active_items] == [SandboxState.RUNNING] * 3 + [SandboxState.PAUSED] * 4
        assert ate.state.list_requests[-1][3] == [
            int(EnvironmentStatus.RUNNING),
            int(EnvironmentStatus.RESUMING),
            int(EnvironmentStatus.UNSPECIFIED),
            int(EnvironmentStatus.SUSPENDING),
            int(EnvironmentStatus.SUSPENDED),
            int(EnvironmentStatus.PAUSING),
            int(EnvironmentStatus.PAUSED),
        ]

    # Short / empty page with non-empty next_page_token keeps has_next=True so callers keep paging.
    ate.state.envs.clear()
    for eid, st in [
        ("env-a", EnvironmentStatus.RUNNING),
        ("env-b", EnvironmentStatus.RUNNING),
        ("env-c", EnvironmentStatus.PAUSED),
    ]:
        ate.state.envs[eid] = {"atespace": "ate-env", "template": "e2b-base", "status": int(st)}
    pag = Sandbox.list(query=SandboxQuery(state=[SandboxState.PAUSED]), limit=2)
    pages = []
    for _ in range(10):
        if not pag.has_next:
            break
        pages.append(pag.next_items())
    else:
        pytest.fail("paginator exceeded max pages")
    assert [len(p) for p in pages] == [0, 1]
    assert [item.sandbox_id for page in pages for item in page] == ["env-c"]


def test_e2b75_list_filters_by_metadata_and_requires_labels_feature(ate: Ate):
    s1 = _create(ate, metadata={"run": "r1", "flag": ""})
    _create(ate, metadata={"run": "r1"})  # lacks "flag"
    s3 = _create(ate, metadata={"run": "r1", "flag": ""})
    s3.pause()

    # Exact-match AND including "" matching only stored "", not missing key.
    items = Sandbox.list(query=SandboxQuery(metadata={"run": "r1", "flag": ""})).next_items()
    assert {i.sandbox_id for i in items} == {s1.sandbox_id, s3.sandbox_id}
    assert ate.state.list_requests[-1][4] == {"run": "r1", "flag": ""}

    # Combined with state filter + sorted-ID paging preserving server next_page_token.
    ate.state.envs.clear()
    for eid in ("e-1", "e-2", "e-3"):
        ate.state.envs[eid] = {
            "atespace": "ate-env",
            "template": "e2b-base",
            "status": int(EnvironmentStatus.PAUSED if eid == "e-3" else EnvironmentStatus.RUNNING),
            "labels": {"run": "r1"},
        }
    pag = Sandbox.list(query=SandboxQuery(metadata={"run": "r1"}, state=["paused"]), limit=1)
    p1 = pag.next_items()
    assert p1 == [] and pag.has_next is True and pag.next_token == "e-1"
    p2 = pag.next_items()
    assert p2 == [] and pag.has_next is True and pag.next_token == "e-2"
    p3 = pag.next_items()
    assert [i.sandbox_id for i in p3] == ["e-3"] and pag.has_next is False and pag.next_token is None

    # Server without labels rejects metadata filter with zero ListEnvironments RPCs.
    ate.state.features = ["rootfs_image"]
    _core._features.clear()
    before = len(ate.state.list_requests)
    with pytest.raises(SandboxException, match=rf"labels.*{DOC}"):
        Sandbox.list(query=SandboxQuery(metadata={"run": "r1"})).next_items()
    assert len(ate.state.list_requests) == before


def test_e2b76_list_limit_and_next_token(ate: Ate):
    for i in range(3):
        ate.state.envs[f"e-{i}"] = {"atespace": "ate-env", "template": "e2b-base", "status": int(EnvironmentStatus.RUNNING)}

    Sandbox.list(limit=None).next_items()
    assert ate.state.list_requests[-1][1] == 0 and ate.state.list_requests[-1][2] == ""
    Sandbox.list(limit=0).next_items()
    assert ate.state.list_requests[-1][1] == 0
    Sandbox.list(limit=2, next_token="sub-cursor:1").next_items()
    assert ate.state.list_requests[-1][1] == 2 and ate.state.list_requests[-1][2] == "sub-cursor:1"

    # Value above int32 max is clamped by ate_env_rl.Client and lowered to 1000 by server.
    items = Sandbox.list(limit=2**31 + 100).next_items()
    assert ate.state.list_requests[-1][1] == 2**31 - 1 and len(items) == 3


def test_e2b77_list_per_call_opts_and_deadline(ate: Ate, monkeypatch):
    _create(ate, metadata={"run": "r1"})
    # Negative request_timeout raises InvalidArgumentException in the call that receives it.
    with pytest.raises(InvalidArgumentException, match="request_timeout"):
        Sandbox.list(request_timeout=-1)
    pag = Sandbox.list(request_timeout=5, sandbox_url=ate.url, api_key="e2b_x", validate_api_key=False, debug=False)
    with pytest.raises(InvalidArgumentException, match="request_timeout"):
        pag.next_items(request_timeout=-1)
    assert len(pag.next_items(request_timeout=0)) == 1  # 0 -> 300s

    # Non-None per-call opts override creation opts; None falls back to creation opts.
    p_override = Sandbox.list(http_version="1.1")
    with pytest.raises(InvalidArgumentException, match="http_version"):
        p_override.next_items(http_version="3")
    assert len(p_override.next_items(http_version=None)) == 1

    # Omitting request_timeout uses the default 60s (SHORT_TIMEOUT_S) deadline.
    seen_timeouts: list[float] = []
    real_timeout = asyncio.timeout

    def _recording_timeout(delay: float | None):
        if delay is not None and delay >= 10:
            seen_timeouts.append(delay)
            return real_timeout(0.05)
        return real_timeout(delay)

    with monkeypatch.context() as mp:
        mp.setattr(_core.asyncio, "timeout", _recording_timeout)
        ate.state.delays["ListEnvironments"] = 0.5
        with pytest.raises(
            TimeoutException, match=r"the list of sandboxes did not end within 60s: listing sandboxes"
        ):
            Sandbox.list().next_items()
        assert seen_timeouts == [60.0]
    ate.state.delays.clear()

    # next_items(request_timeout=None) falls back to the creation request_timeout.
    ate.state.delays["ListEnvironments"] = 0.6
    p_fallback = Sandbox.list(request_timeout=0.25)
    with pytest.raises(TimeoutException, match=r"the list of sandboxes.*within 0\.25s"):
        p_fallback.next_items(request_timeout=None)
    ate.state.delays.clear()

    # One deadline covers GetServerInfo + ListEnvironments together.
    _core._features.clear()
    ate.state.delays["GetServerInfo"] = 0.25
    ate.state.delays["ListEnvironments"] = 0.25
    start = time.monotonic()
    with pytest.raises(TimeoutException, match=r"the list of sandboxes.*within 0\.35s"):
        Sandbox.list(query=SandboxQuery(metadata={"run": "r1"})).next_items(request_timeout=0.35)
    assert time.monotonic() - start < 1.5

    # Positive per-call request_timeout overrides creation request_timeout.
    ate.state.delays.clear()
    ate.state.delays["ListEnvironments"] = 0.6
    p_timeout = Sandbox.list(request_timeout=5.0)
    with pytest.raises(TimeoutException, match=r"the list of sandboxes.*within 0\.25s"):
        p_timeout.next_items(request_timeout=0.25)
    ate.state.delays.clear()


def test_e2b78_list_failed_call_keeps_state_and_maps_errors(ate: Ate):
    for eid in ("e-1", "e-2"):
        ate.state.envs[eid] = {
            "atespace": "ate-env",
            "template": "e2b-base",
            "status": int(EnvironmentStatus.RUNNING),
            "labels": {"run": "r1"},
        }
    pag = Sandbox.list(query=SandboxQuery(metadata={"run": "r1"}), limit=1)
    assert [i.sandbox_id for i in pag.next_items()] == ["e-1"]
    assert pag.has_next is True and pag.next_token == "e-1"

    # Failure preserves has_next and next_token so retry succeeds.
    ate.state.fail_next_list = (grpc.StatusCode.UNAVAILABLE, "transient")
    with pytest.raises(SandboxException, match="transient"):
        pag.next_items()
    assert pag.has_next is True and pag.next_token == "e-1"
    assert [i.sandbox_id for i in pag.next_items()] == ["e-2"]
    assert pag.has_next is False and pag.next_token is None

    # Error mappings:
    # UNAUTHENTICATED -> AuthenticationException
    ate.state.require_token = "other-" + TOKEN
    with pytest.raises(AuthenticationException):
        Sandbox.list().next_items()
    ate.state.require_token = TOKEN

    # PERMISSION_DENIED (outside -list-environments-atespaces) -> AuthenticationException
    ate.state.list_atespaces = ["only-allowed"]
    with pytest.raises(AuthenticationException, match="-list-environments-atespaces"):
        Sandbox.list().next_items()
    ate.state.list_atespaces = [DEFAULT_ATESPACE]

    # Non-DNS-label token on metadata-filtered list -> InvalidArgumentException
    with pytest.raises(InvalidArgumentException):
        Sandbox.list(query=SandboxQuery(metadata={"run": "r1"}), next_token="sub-cursor:1").next_items()

    # Environment ID token on unfiltered list -> InvalidArgumentException (AE-8)
    with pytest.raises(InvalidArgumentException):
        Sandbox.list(next_token="e-1").next_items()

    # UNIMPLEMENTED -> SandboxException
    ate.state.fail_next_list = (grpc.StatusCode.UNIMPLEMENTED, "unknown method ListEnvironments")
    with pytest.raises(SandboxException, match="ListEnvironments"):
        Sandbox.list().next_items()

    # Missing labels feature -> SandboxException, keeping paginator state.
    ate.state.features = []
    _core._features.clear()
    p_missing = Sandbox.list(query=SandboxQuery(metadata={"run": "r1"}), next_token="e-1")
    with pytest.raises(SandboxException, match="labels"):
        p_missing.next_items()
    assert p_missing.has_next is True and p_missing.next_token == "e-1"

    # Client-side TimeoutException -> keeps paginator state.
    ate.state.features = ["labels"]
    _core._features.clear()
    p_slow = Sandbox.list(limit=1)
    assert [i.sandbox_id for i in p_slow.next_items()] == ["e-1"]
    assert p_slow.has_next is True and p_slow.next_token == "sub-cursor:1"
    ate.state.delays["ListEnvironments"] = 0.6
    with pytest.raises(TimeoutException):
        p_slow.next_items(request_timeout=0.25)
    assert p_slow.has_next is True and p_slow.next_token == "sub-cursor:1"
    ate.state.delays.clear()


def test_e2b79_list_validates_arguments_and_mutable_paginator_fields(ate: Ate, monkeypatch):
    # Eager invalid values at list() with zero RPCs.
    for kwargs in (
        {"limit": -1},
        {"limit": True},
        {"limit": 1.5},
        {"next_token": 123},
        {"query": {"run": "r1"}},
        {"query": SandboxQuery(state="running")},
        {"query": SandboxQuery(state=["crashed"])},
        {"query": SandboxQuery(state=[123])},
    ):
        with pytest.raises(InvalidArgumentException, match=DOC):
            Sandbox.list(**kwargs)

    # Eager unsupported values at list() with zero RPCs.
    for kwargs in (
        {"order": "asc"},
        {"query": SandboxQuery(started_after=datetime.datetime.now(datetime.UTC))},
        {"query": SandboxQuery(template="base")},
        {"debug": True},
        {"domain": "e2b.example"},
    ):
        with pytest.raises(SandboxException, match=DOC):
            Sandbox.list(**kwargs)

    assert ate.state.list_requests == [] and ate.state.server_info_calls == 0

    # Mutable attributes assigned after list() are re-checked on each next_items() call.
    def _mutated_call(attr: str, value: object, exc_type: type[Exception]) -> None:
        pag = Sandbox.list()
        if attr.startswith("query."):
            setattr(pag.query, attr.split(".", 1)[1], value)
        else:
            setattr(pag, attr, value)
        with pytest.raises(exc_type, match=DOC):
            pag.next_items()

    for attr, val, exc in (
        ("limit", -1, InvalidArgumentException),
        ("limit", False, InvalidArgumentException),
        ("query", "bad", InvalidArgumentException),
        ("order", "desc", SandboxException),
    ):
        _mutated_call(attr, val, exc)

    for q_attr, val, exc in (
        ("metadata", {"ate-env.dev/e2b-timeout": "1"}, InvalidArgumentException),
        ("state", "running", InvalidArgumentException),
        ("state", ["crashed"], InvalidArgumentException),
        ("started_after", datetime.datetime.now(datetime.UTC), SandboxException),
        ("template", "base", SandboxException),
    ):
        pag = Sandbox.list(query=SandboxQuery())
        setattr(pag.query, q_attr, val)
        with pytest.raises(exc, match=DOC):
            pag.next_items()

    assert ate.state.list_requests == []

    monkeypatch.setattr(_metadata, "KNOWN_STATES", frozenset({SandboxState.RUNNING}))
    with pytest.raises(
        SandboxException, match=rf"SandboxState\.PAUSED is not supported on ate-env; see {DOC}"
    ):
        Sandbox.list(query=SandboxQuery(state=[SandboxState.PAUSED]))
