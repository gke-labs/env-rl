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

"""Property-based tests for ``reap_by_label_async`` (FL-66 to FL-69)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import grpc
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from ate_env_rl import (
    Client,
    EnvironmentInfo,
    EnvironmentPage,
    EnvironmentStatus,
    NotFoundError,
    PreflightError,
    ReapReport,
    RpcError,
    ServerInfo,
    reap_by_label_async,
)
from ate_env_rl.client import _grpc_timeout
from ate_env_rl.errors import FailedPreconditionError, PermissionDeniedError

# Literal wire keys and defaults keep the test oracle independent of production constants.
_RUN_ID_KEY = "ate-env.dev/run-id"
_OWNER_KEY = "ate-env.dev/owner"
_EXPECTED_PAGE_SIZE = 100
_DEFAULT_ATESPACE = "ate-env"
_DEFAULT_CONCURRENCY = 16
_DEFAULT_DELETE_TIMEOUT_S = 30.0

_RUN_IDS = ("run-1", "Run-10", "r", "run-caf\u00e9", "r" * 256)
_OWNERS: tuple[str | None, ...] = (None, "own-1", "Own-10", "o", "own-\u03b1", "o" * 256)

_ALWAYS_MATCH_SHAPES = (
    "target_run_and_owner",
    "target_run_and_owner_extra",
)
_RUN_ONLY_MATCH_SHAPES = (
    "target_run_sibling_owner",
    "target_run_no_owner",
    "target_run_empty_owner",
    "prefix_owner_nearmiss",
    "case_owner_nearmiss",
    "ws_owner_nearmiss",
)
_NON_MATCH_SHAPES = (
    "target_owner_no_run",
    "empty_run_target_owner",
    "empty_both",
    "prefix_run_nearmiss",
    "proper_prefix_run_nearmiss",
    "proper_suffix_run_nearmiss",
    "leading_char_run_nearmiss",
    "case_run_nearmiss",
    "ws_run_nearmiss",
    "wrong_case_key_nearmiss",
    "sibling_run",
    "non_fleet",
    "unlabeled",
)
_ALWAYS_MATCH_SET = frozenset(_ALWAYS_MATCH_SHAPES)
_RUN_ONLY_MATCH_SET = frozenset(_RUN_ONLY_MATCH_SHAPES)
_LABEL_SHAPES = _ALWAYS_MATCH_SHAPES + _RUN_ONLY_MATCH_SHAPES + _NON_MATCH_SHAPES

_DELETE_OUTCOMES = (
    "ok",
    "ok",
    "ok",
    "not_found",
    "failed_precondition",
    "deadline_exceeded",
    "resource_exhausted",
    "unavailable",
    "runtime_error",
)

_DEADLINE_DELETE_OUTCOMES = (
    "ok",
    "ok",
    "not_found",
    "failed_precondition",
    "deadline_exceeded",
    "resource_exhausted",
    "unavailable",
    "runtime_error",
)

_PASSTHROUGH_ERROR_KINDS = (
    "unavailable",
    "unavailable",
    "internal",
    "internal",
    "permission_denied",
    "failed_precondition",
)

_MISSING_LABEL_FEATURES: tuple[tuple[str, ...], ...] = (
    (),
    ("pty",),
    ("label", "labels-v2"),
)

# Exact binary64 sub-tick (1/1024 s) catches premature-expiry margins below 0.25 s.
_SUB_TICK = 2.0**-10

_ALL_STATUSES = tuple(EnvironmentStatus)


@dataclass(frozen=True)
class _EnvSpec:
    eid: str
    shape: str
    status: EnvironmentStatus
    outcome: str
    yields: int


@dataclass(frozen=True)
class _ReapSpec:
    atespace: str
    run_id: str
    owner: str | None
    delete_timeout_s: float
    dry_run: bool
    concurrency: int
    omit_defaults: bool
    preflight_mode: str
    features: tuple[str, ...]
    top_level_error_kind: str
    list_error_page: int | None
    list_error_kind: str | None
    envs: tuple[_EnvSpec, ...]
    pages: tuple[tuple[str, ...], ...]
    keep_stale_on_rerun: bool


@dataclass(frozen=True)
class _DeadlineSpec:
    start_t: float
    deadline_s: float
    delete_timeout_s: float
    atespace: str
    run_id: str
    owner: str | None
    dry_run: bool
    concurrency: int
    omit_defaults: bool
    features: tuple[str, ...]
    envs: tuple[_EnvSpec, ...]
    pages: tuple[tuple[str, ...], ...]
    initial_drift: float
    server_info_cost: float
    server_info_error_kind: str | None
    list_costs: tuple[float, ...]
    list_fail_page: int | None
    list_fail_kind: str | None
    delete_costs: tuple[tuple[str, float], ...]


@dataclass(frozen=True)
class _ListCall:
    atespace: str
    page_size: int
    page_token: str
    statuses: tuple[Any, ...]
    label_selector: dict[str, str] | None
    timeout: float | None


@dataclass(frozen=True)
class _DeleteCall:
    env_id: str
    atespace: str
    timeout: float | None
    clock_at_start: float | None
    clock_read_idx: int | None


class _FakeClock:
    """Deterministic fake clock using exact binary64 ticks and recording every read."""

    def __init__(self, start: float, post_read_deltas: tuple[float, ...] = ()) -> None:
        self.now = start
        self._post_read_deltas = post_read_deltas
        self.reads: list[float] = []

    def __call__(self) -> float:
        idx = len(self.reads)
        value = self.now
        self.reads.append(value)
        if idx < len(self._post_read_deltas) and self._post_read_deltas[idx]:
            self.now += self._post_read_deltas[idx]
        return value

    def advance(self, delta: float) -> None:
        self.now += delta


class _WaveBarrier:
    """Holds entering deletes until each wave reaches ``min(concurrency, remaining)``.

    Uses bounded event-loop ticks instead of wall-clock timers so concurrency
    regressions fail fast and deterministically under load.
    """

    def __init__(
        self,
        concurrency: int,
        total: int,
        *,
        first_wave_only: bool = False,
        max_idle_ticks: int = 64,
    ) -> None:
        self._concurrency = concurrency
        self._remaining = total
        self._first_wave_only = first_wave_only
        self._max_idle_ticks = max_idle_ticks
        self._waves_done = 0
        self._waiting = 0
        self._event = asyncio.Event()
        self.stall_reason: str | None = None

    async def arrive(self) -> None:
        if self.stall_reason is not None:
            return
        if self._first_wave_only and self._waves_done >= 1:
            return
        target = min(self._concurrency, max(self._remaining, 0))
        if target <= 1:
            if target == 1:
                self._remaining -= 1
                self._waves_done += 1
            await asyncio.sleep(0)
            return
        self._waiting += 1
        if self._waiting >= target:
            self._remaining -= self._waiting
            self._waiting = 0
            self._waves_done += 1
            ev = self._event
            self._event = asyncio.Event()
            ev.set()
            # Yield while still counted in-flight so unthrottled callers overlap.
            await asyncio.sleep(0)
            return
        ev = self._event
        for _ in range(self._max_idle_ticks):
            await asyncio.sleep(0)
            if ev.is_set():
                return
        if not ev.is_set():
            self.stall_reason = (
                f"delete wave stalled waiting for {target} concurrent calls "
                f"(concurrency={self._concurrency}, waiting={self._waiting})"
            )
            ev.set()


class _RecordingReapClient(Client):
    """In-memory ``Client`` double recording exact wire arguments and concurrency."""

    def __init__(
        self,
        *,
        envs: Mapping[str, EnvironmentInfo],
        pages: list[list[EnvironmentInfo]],
        features: tuple[str, ...] = ("labels",),
        server_info_error: Exception | None = None,
        list_fail_page: int | None = None,
        list_fail_error: Exception | None = None,
        delete_errors: Mapping[str, Exception] | None = None,
        delete_yields: Mapping[str, int] | None = None,
        barrier: _WaveBarrier | None = None,
        clock: _FakeClock | None = None,
        server_info_cost: float = 0.0,
        list_costs: list[float] | None = None,
        delete_costs: Mapping[str, float] | None = None,
        yield_on_delete: bool = False,
    ) -> None:
        self.envs: dict[str, EnvironmentInfo] = dict(envs)
        self.pages = pages
        self.features = features
        self.server_info_error = server_info_error
        self.list_fail_page = list_fail_page
        self.list_fail_error = list_fail_error
        self.delete_errors: dict[str, Exception] = dict(delete_errors or {})
        self.delete_yields: dict[str, int] = dict(delete_yields or {})
        self.barrier = barrier
        self.clock = clock
        self.server_info_cost = server_info_cost
        self.list_costs = list_costs or [0.0] * len(pages)
        self.delete_costs = dict(delete_costs or {})
        self.yield_on_delete = yield_on_delete

        self.closed = False
        self.call_order: list[str] = []
        self.server_info_calls: list[float | None] = []
        self.list_calls: list[_ListCall] = []
        self.delete_calls: list[_DeleteCall] = []
        self.post_list_clock_reads: int | None = None
        self._inflight = 0
        self.max_inflight = 0

    def reset_for_rerun(
        self,
        *,
        barrier: _WaveBarrier | None = None,
        keep_stale_ids: frozenset[str] = frozenset(),
    ) -> None:
        self.pages = [
            [env for env in page if env.id in self.envs or env.id in keep_stale_ids]
            for page in self.pages
        ]
        self.list_costs = [0.0] * len(self.pages)
        self.barrier = barrier
        self.call_order.clear()
        self.server_info_calls.clear()
        self.list_calls.clear()
        self.delete_calls.clear()
        self.post_list_clock_reads = None
        self._inflight = 0
        self.max_inflight = 0

    async def close(self, grace: float | None = None) -> None:
        del grace
        self.closed = True

    async def server_info(
        self, *, timeout: float | timedelta | None = None
    ) -> ServerInfo:
        rpc_timeout = _grpc_timeout(timeout)
        self.call_order.append("server_info")
        self.server_info_calls.append(rpc_timeout)
        if self.clock is not None and self.server_info_cost:
            self.clock.advance(self.server_info_cost)
        if self.server_info_error is not None:
            raise self.server_info_error
        return ServerInfo("stub", "0", "0", self.features)

    async def list_environments(
        self,
        *,
        atespace: str = _DEFAULT_ATESPACE,
        page_size: int = 0,
        page_token: str = "",
        statuses: Iterable[EnvironmentStatus] = (),
        label_selector: Mapping[str, str] | None = None,
        timeout: float | timedelta | None = None,
    ) -> EnvironmentPage:
        rpc_timeout = _grpc_timeout(timeout)
        self.call_order.append("list")
        idx = len(self.list_calls)
        self.list_calls.append(
            _ListCall(
                atespace=atespace,
                page_size=page_size,
                page_token=page_token,
                statuses=tuple(statuses),
                label_selector=dict(label_selector) if label_selector is not None else None,
                timeout=rpc_timeout,
            )
        )
        assert idx < len(self.pages), f"unexpected list page {idx}"
        if self.clock is not None and self.list_costs[idx]:
            self.clock.advance(self.list_costs[idx])
        if self.list_fail_page == idx:
            raise self.list_fail_error or RpcError(
                f"list page {idx} deadline", grpc.StatusCode.DEADLINE_EXCEEDED
            )
        next_token = f"tok-{idx + 1}" if idx + 1 < len(self.pages) else ""
        if not next_token and self.clock is not None:
            self.post_list_clock_reads = len(self.clock.reads)
        return EnvironmentPage(environments=tuple(self.pages[idx]), next_page_token=next_token)

    async def delete(
        self,
        id: str,
        *,
        atespace: str = _DEFAULT_ATESPACE,
        timeout: float | timedelta | None = None,
    ) -> None:
        rpc_timeout = _grpc_timeout(timeout)
        self.call_order.append("delete")
        clock_at_start = self.clock.now if self.clock is not None else None
        clock_read_idx = (
            len(self.clock.reads) - 1
            if (self.clock is not None and self.clock.reads)
            else None
        )
        self.delete_calls.append(
            _DeleteCall(
                env_id=id,
                atespace=atespace,
                timeout=rpc_timeout,
                clock_at_start=clock_at_start,
                clock_read_idx=clock_read_idx,
            )
        )
        self._inflight += 1
        if self._inflight > self.max_inflight:
            self.max_inflight = self._inflight
        try:
            if self.barrier is not None:
                await self.barrier.arrive()
            yields = self.delete_yields.get(id, 0)
            if self.yield_on_delete and yields < 1:
                yields = 1
            for _ in range(yields):
                await asyncio.sleep(0)
            if self.clock is not None and id in self.delete_costs:
                self.clock.advance(self.delete_costs[id])
            if id in self.delete_errors:
                err = self.delete_errors[id]
                if isinstance(err, NotFoundError):
                    self.envs.pop(id, None)
                raise err
            if id not in self.envs:
                raise NotFoundError(f"{id} missing")
            del self.envs[id]
        finally:
            self._inflight -= 1


def _build_labels(shape: str, run_id: str, owner: str | None) -> dict[str, str]:
    eff_owner = owner if owner is not None else "own-1"
    sibling_owner = "own-sib" if eff_owner != "own-sib" else "own-alt"
    return {
        "target_run_and_owner": {_RUN_ID_KEY: run_id, _OWNER_KEY: eff_owner},
        "target_run_and_owner_extra": {
            _RUN_ID_KEY: run_id,
            _OWNER_KEY: eff_owner,
            "team": "rl",
            "empty-extra": "",
        },
        "target_run_sibling_owner": {_RUN_ID_KEY: run_id, _OWNER_KEY: sibling_owner},
        "target_run_no_owner": {_RUN_ID_KEY: run_id},
        "target_run_empty_owner": {_RUN_ID_KEY: run_id, _OWNER_KEY: ""},
        "prefix_owner_nearmiss": {_RUN_ID_KEY: run_id, _OWNER_KEY: f"{eff_owner}0"},
        "case_owner_nearmiss": {_RUN_ID_KEY: run_id, _OWNER_KEY: eff_owner.swapcase()},
        "ws_owner_nearmiss": {_RUN_ID_KEY: run_id, _OWNER_KEY: f" {eff_owner} "},
        "target_owner_no_run": {_OWNER_KEY: eff_owner},
        "empty_run_target_owner": {_RUN_ID_KEY: "", _OWNER_KEY: eff_owner},
        "empty_both": {_RUN_ID_KEY: "", _OWNER_KEY: ""},
        "prefix_run_nearmiss": {_RUN_ID_KEY: f"{run_id}0", _OWNER_KEY: eff_owner},
        "proper_prefix_run_nearmiss": {_RUN_ID_KEY: run_id[:-1] or "r-pre", _OWNER_KEY: eff_owner},
        "proper_suffix_run_nearmiss": {_RUN_ID_KEY: run_id[1:] or "r-suf", _OWNER_KEY: eff_owner},
        "leading_char_run_nearmiss": {_RUN_ID_KEY: f"x{run_id}", _OWNER_KEY: eff_owner},
        "case_run_nearmiss": {_RUN_ID_KEY: run_id.swapcase(), _OWNER_KEY: eff_owner},
        "ws_run_nearmiss": {_RUN_ID_KEY: f" {run_id} ", _OWNER_KEY: eff_owner},
        "wrong_case_key_nearmiss": {_RUN_ID_KEY.upper(): run_id, _OWNER_KEY: eff_owner},
        "sibling_run": {_RUN_ID_KEY: "run-other", _OWNER_KEY: eff_owner},
        "non_fleet": {"team": "rl", "stage": "eval"},
        "unlabeled": {},
    }[shape]


def _shape_matches(shape: str, owner: str | None) -> bool:
    """Independent shape-based oracle that does not mirror production label filtering."""
    if shape in _ALWAYS_MATCH_SET:
        return True
    return owner is None and shape in _RUN_ONLY_MATCH_SET


def _expected_matched_order(
    pages: tuple[tuple[str, ...], ...],
    shape_by_id: Mapping[str, str],
    owner: str | None,
) -> list[str]:
    order: list[str] = []
    seen: set[str] = set()
    for page in pages:
        for eid in page:
            if _shape_matches(shape_by_id[eid], owner) and eid not in seen:
                seen.add(eid)
                order.append(eid)
    return order


def _make_delete_error(eid: str, outcome: str) -> Exception | None:
    if outcome == "ok":
        return None
    if outcome == "not_found":
        return NotFoundError(f"{eid} gone")
    if outcome == "failed_precondition":
        return FailedPreconditionError(f"{eid} crashed")
    if outcome == "deadline_exceeded":
        return RpcError(f"{eid} deadline", grpc.StatusCode.DEADLINE_EXCEEDED)
    if outcome == "resource_exhausted":
        return RpcError(f"{eid} quota", grpc.StatusCode.RESOURCE_EXHAUSTED)
    if outcome == "unavailable":
        return RpcError(f"{eid} unavailable", grpc.StatusCode.UNAVAILABLE)
    return RuntimeError(f"{eid} boom")


def _make_top_level_error(context: str, kind: str) -> Exception:
    if kind == "unimplemented":
        return RpcError(f"{context} unimplemented", grpc.StatusCode.UNIMPLEMENTED)
    if kind == "deadline_exceeded":
        return RpcError(f"{context} deadline", grpc.StatusCode.DEADLINE_EXCEEDED)
    if kind == "permission_denied":
        return PermissionDeniedError(f"{context} permission denied")
    if kind == "failed_precondition":
        return FailedPreconditionError(f"{context} store disabled")
    if kind == "unavailable":
        return RpcError(f"{context} unavailable", grpc.StatusCode.UNAVAILABLE)
    return RpcError(f"{context} internal", grpc.StatusCode.INTERNAL)


def _selector_for(run_id: str, owner: str | None) -> dict[str, str]:
    selector = {_RUN_ID_KEY: run_id}
    if owner is not None:
        selector[_OWNER_KEY] = owner
    return selector


def _reap_kwargs(
    *,
    atespace: str,
    owner: str | None,
    dry_run: bool,
    concurrency: int,
    delete_timeout_s: float,
    omit_defaults: bool,
    deadline_s: float | None = None,
    clock: _FakeClock | None = None,
) -> dict[str, Any]:
    kwargs: dict[str, Any] = {}
    if not (omit_defaults and atespace == _DEFAULT_ATESPACE):
        kwargs["atespace"] = atespace
    if not (omit_defaults and owner is None):
        kwargs["owner"] = owner
    if not (omit_defaults and dry_run is False):
        kwargs["dry_run"] = dry_run
    if not (omit_defaults and concurrency == _DEFAULT_CONCURRENCY):
        kwargs["concurrency"] = concurrency
    if not (omit_defaults and delete_timeout_s == _DEFAULT_DELETE_TIMEOUT_S):
        kwargs["delete_timeout_s"] = delete_timeout_s
    if not (omit_defaults and deadline_s is None):
        kwargs["deadline_s"] = deadline_s
    if clock is not None:
        kwargs["_clock"] = clock
    return kwargs


def _build_env_state(
    envs: tuple[_EnvSpec, ...],
    pages: tuple[tuple[str, ...], ...],
    *,
    atespace: str,
    run_id: str,
    owner: str | None,
) -> tuple[
    dict[str, EnvironmentInfo],
    list[list[EnvironmentInfo]],
    dict[str, str],
    dict[str, str],
    dict[str, Exception],
    dict[str, int],
]:
    initial_envs: dict[str, EnvironmentInfo] = {}
    shape_by_id: dict[str, str] = {}
    outcomes: dict[str, str] = {}
    delete_errors: dict[str, Exception] = {}
    delete_yields: dict[str, int] = {}
    for spec in envs:
        env = EnvironmentInfo(
            spec.eid,
            atespace,
            None,
            spec.status,
            labels=_build_labels(spec.shape, run_id, owner),
        )
        initial_envs[spec.eid] = env
        shape_by_id[spec.eid] = spec.shape
        outcomes[spec.eid] = spec.outcome
        delete_yields[spec.eid] = spec.yields
        err = _make_delete_error(spec.eid, spec.outcome)
        if err is not None:
            delete_errors[spec.eid] = err
    env_pages = [[initial_envs[eid] for eid in page] for page in pages]
    return initial_envs, env_pages, shape_by_id, outcomes, delete_errors, delete_yields


def _assert_list_wire_args(
    list_calls: list[_ListCall],
    *,
    atespace: str,
    selector: dict[str, str],
    expected_timeouts: list[float | None],
) -> None:
    assert len(list_calls) == len(expected_timeouts)
    for idx, (call, exp_timeout) in enumerate(zip(list_calls, expected_timeouts, strict=True)):
        assert call.atespace == atespace
        assert call.page_size == _EXPECTED_PAGE_SIZE
        assert call.page_token == ("" if idx == 0 else f"tok-{idx}")
        assert call.statuses == ()
        assert call.label_selector == selector
        assert call.timeout == exp_timeout


def _assert_preflight_and_list_order(
    client: _RecordingReapClient,
    *,
    atespace: str,
    selector: dict[str, str],
    num_pages: int,
    expected_si_timeouts: list[float | None],
    expected_list_timeouts: list[float | None],
) -> None:
    assert client.call_order[0] == "server_info"
    assert client.call_order.count("server_info") == 1
    assert client.server_info_calls == expected_si_timeouts
    assert not client.closed
    _assert_list_wire_args(
        client.list_calls,
        atespace=atespace,
        selector=selector,
        expected_timeouts=expected_list_timeouts,
    )
    list_end = 1 + num_pages
    assert client.call_order[1:list_end] == ["list"] * num_pages
    assert all(op == "delete" for op in client.call_order[list_end:])


def _assert_failed_messages(
    failed: Mapping[str, str],
    outcomes: Mapping[str, str],
    delete_errors: Mapping[str, Exception],
    *,
    skipped: frozenset[str] = frozenset(),
) -> None:
    for eid, msg in failed.items():
        assert msg
        if eid in skipped:
            assert msg.startswith("TimeoutError:"), f"{eid}: expected TimeoutError:, got {msg!r}"
            assert "deadline" in msg.lower(), f"{eid}: expected skip reason, got {msg!r}"
            if eid in delete_errors:
                assert str(delete_errors[eid]) not in msg
        elif outcomes[eid] == "deadline_exceeded":
            err = delete_errors[eid]
            assert msg.startswith("TimeoutError:"), f"{eid}: expected TimeoutError:, got {msg!r}"
            assert str(err) in msg, f"{eid}: expected {str(err)!r} in {msg!r}"
        else:
            err = delete_errors[eid]
            expected_prefix = f"{type(err).__name__}:"
            assert msg.startswith(expected_prefix), (
                f"{eid}: expected {expected_prefix!r}, got {msg!r}"
            )
            assert str(err) in msg, f"{eid}: expected {str(err)!r} in {msg!r}"
            assert not msg.startswith("TimeoutError:"), f"{eid}: unexpected TimeoutError: {msg!r}"


@st.composite
def _reap_scenario(draw: st.DrawFn) -> _ReapSpec:
    atespace = draw(st.sampled_from([_DEFAULT_ATESPACE, "team-alpha", "ns-1", "prod-us-west"]))
    run_id = draw(st.sampled_from(_RUN_IDS))
    owner = draw(st.sampled_from(_OWNERS))
    delete_timeout_s = draw(st.sampled_from([0.5, 1.25, 10.0, _DEFAULT_DELETE_TIMEOUT_S, 120.0]))
    dry_run = draw(st.sampled_from([False, False, False, True]))
    omit_defaults = draw(st.booleans())
    preflight_mode = draw(
        st.sampled_from(
            [
                "ok",
                "ok",
                "ok",
                "ok",
                "ok",
                "ok",
                "ok",
                "ok",
                "ok",
                "ok",
                "ok",
                "ok",
                "missing_labels",
                "unimplemented",
                "deadline_exceeded",
                "passthrough_error",
                "list_deadline_exceeded",
                "list_passthrough_error",
            ]
        )
    )
    list_error_kind: str | None = None
    if preflight_mode == "list_deadline_exceeded":
        preflight_mode = "ok"
        list_error_kind = "deadline_exceeded"
    elif preflight_mode == "list_passthrough_error":
        preflight_mode = "ok"
        list_error_kind = draw(st.sampled_from(_PASSTHROUGH_ERROR_KINDS))
    if preflight_mode == "ok":
        features = draw(st.sampled_from([("labels",), ("pty", "labels"), ("labels", "exec")]))
    else:
        features = draw(st.sampled_from(_MISSING_LABEL_FEATURES))
    top_level_error_kind = draw(st.sampled_from(_PASSTHROUGH_ERROR_KINDS))

    default_burst = (
        omit_defaults
        and not dry_run
        and preflight_mode == "ok"
        and list_error_kind is None
        and draw(st.sampled_from([False] * 19 + [True]))
    )
    if default_burst:
        n_guaranteed_match = _DEFAULT_CONCURRENCY + 1
        n_mixed = 0
    else:
        n_guaranteed_match = draw(st.integers(min_value=0, max_value=5))
        n_mixed = draw(st.integers(min_value=0, max_value=6))
    match_shapes = list(_ALWAYS_MATCH_SHAPES)
    if owner is None:
        match_shapes.extend(_RUN_ONLY_MATCH_SHAPES)

    shapes: list[str] = []
    for _ in range(n_guaranteed_match):
        shapes.append(draw(st.sampled_from(match_shapes)))
    for _ in range(n_mixed):
        shapes.append(draw(st.sampled_from(_LABEL_SHAPES)))
    if shapes:
        shapes = draw(st.permutations(shapes))

    outcome_mode = draw(st.sampled_from(["mixed"] * 11 + ["all_not_found"]))
    yield_mode = draw(st.sampled_from(["reverse", "random"]))
    n_envs = len(shapes)
    env_specs: list[_EnvSpec] = []
    for idx, shape in enumerate(shapes):
        eid = f"env-{idx:02d}"
        status = draw(st.sampled_from(_ALL_STATUSES))
        outcome = (
            "not_found"
            if outcome_mode == "all_not_found"
            else draw(st.sampled_from(_DELETE_OUTCOMES))
        )
        if yield_mode == "reverse":
            yields = (n_envs - 1 - idx) % 4
        else:
            yields = draw(st.integers(min_value=0, max_value=3))
        env_specs.append(_EnvSpec(eid=eid, shape=shape, status=status, outcome=outcome, yields=yields))

    num_pages = draw(st.integers(min_value=1, max_value=4))
    pages: list[list[str]] = [[] for _ in range(num_pages)]
    home_page: dict[str, int] = {}
    for spec in env_specs:
        p_idx = draw(st.integers(min_value=0, max_value=num_pages - 1))
        pages[p_idx].append(spec.eid)
        home_page[spec.eid] = p_idx

    # Inject same-label intra-page and cross-page duplicates.
    if env_specs:
        n_dups = draw(st.integers(min_value=0, max_value=4))
        for _ in range(n_dups):
            orig = draw(st.sampled_from(env_specs))
            dup_kind = draw(st.sampled_from(["intra", "cross"]))
            if dup_kind == "cross" and num_pages >= 2:
                other_pages = [p for p in range(num_pages) if p != home_page[orig.eid]]
                target_page = draw(st.sampled_from(other_pages))
            else:
                target_page = home_page[orig.eid]
            pos = draw(st.integers(min_value=0, max_value=len(pages[target_page])))
            pages[target_page].insert(pos, orig.eid)

    # Explicitly exercise leading, intermediate, and trailing empty pages.
    empty_mode = draw(st.sampled_from(["none", "leading", "middle", "trailing"]))
    if empty_mode == "leading":
        pages.insert(0, [])
    elif empty_mode == "middle":
        non_empty = [i for i, p in enumerate(pages) if p]
        insert_at = non_empty[0] + 1 if len(non_empty) >= 2 else len(pages) // 2
        pages.insert(insert_at, [])
    elif empty_mode == "trailing":
        pages.append([])

    list_error_page: int | None = (
        draw(st.integers(min_value=0, max_value=len(pages) - 1))
        if list_error_kind is not None
        else None
    )

    page_tuples = tuple(tuple(page) for page in pages)
    shape_by_id = {spec.eid: spec.shape for spec in env_specs}
    m = len(_expected_matched_order(page_tuples, shape_by_id, owner))
    if default_burst:
        concurrency = _DEFAULT_CONCURRENCY
    elif m <= 1:
        concurrency = draw(st.sampled_from([1, 2, 4, _DEFAULT_CONCURRENCY]))
    else:
        regime = draw(st.sampled_from(["one", "lt", "eq", "gt", "default"]))
        if regime == "one":
            concurrency = 1
        elif regime == "lt":
            concurrency = draw(st.integers(min_value=2, max_value=m - 1)) if m >= 3 else 1
        elif regime == "eq":
            concurrency = m
        elif regime == "default":
            concurrency = _DEFAULT_CONCURRENCY
        else:
            concurrency = m + draw(st.integers(min_value=1, max_value=4))

    keep_stale_on_rerun = draw(st.booleans())
    return _ReapSpec(
        atespace=atespace,
        run_id=run_id,
        owner=owner,
        delete_timeout_s=delete_timeout_s,
        dry_run=dry_run,
        concurrency=concurrency,
        omit_defaults=omit_defaults,
        preflight_mode=preflight_mode,
        features=features,
        top_level_error_kind=top_level_error_kind,
        list_error_page=list_error_page,
        list_error_kind=list_error_kind,
        envs=tuple(env_specs),
        pages=page_tuples,
        keep_stale_on_rerun=keep_stale_on_rerun,
    )


def _reap_example(
    *,
    atespace: str = _DEFAULT_ATESPACE,
    run_id: str = "run-1",
    owner: str | None = None,
    delete_timeout_s: float = _DEFAULT_DELETE_TIMEOUT_S,
    dry_run: bool = False,
    concurrency: int = 2,
    omit_defaults: bool = False,
    preflight_mode: str = "ok",
    features: tuple[str, ...] = ("labels",),
    top_level_error_kind: str = "unavailable",
    list_error_page: int | None = None,
    list_error_kind: str | None = None,
    envs: tuple[_EnvSpec, ...] = (),
    pages: tuple[tuple[str, ...], ...] = ((),),
    keep_stale_on_rerun: bool = False,
) -> _ReapSpec:
    return _ReapSpec(
        atespace=atespace,
        run_id=run_id,
        owner=owner,
        delete_timeout_s=delete_timeout_s,
        dry_run=dry_run,
        concurrency=concurrency,
        omit_defaults=omit_defaults,
        preflight_mode=preflight_mode,
        features=features,
        top_level_error_kind=top_level_error_kind,
        list_error_page=list_error_page,
        list_error_kind=list_error_kind,
        envs=envs,
        pages=pages,
        keep_stale_on_rerun=keep_stale_on_rerun,
    )


_OOO_ALL_BUCKETS_ENVS: tuple[_EnvSpec, ...] = (
    _EnvSpec("env-00", "target_run_and_owner", EnvironmentStatus.RUNNING, "ok", 2),
    _EnvSpec("env-01", "target_run_and_owner", EnvironmentStatus.RUNNING, "ok", 0),
    _EnvSpec("env-02", "target_run_and_owner", EnvironmentStatus.SUSPENDED, "not_found", 2),
    _EnvSpec("env-03", "target_run_and_owner", EnvironmentStatus.DELETING, "not_found", 0),
    _EnvSpec("env-04", "target_run_and_owner", EnvironmentStatus.CRASHED, "unavailable", 2),
    _EnvSpec("env-05", "target_run_and_owner", EnvironmentStatus.PAUSED, "runtime_error", 0),
)
_OOO_ALL_BUCKETS_PAGE: tuple[tuple[str, ...], ...] = (
    tuple(spec.eid for spec in _OOO_ALL_BUCKETS_ENVS),
)


@settings(max_examples=300, deadline=None)
@given(spec=_reap_scenario())
@example(
    spec=_reap_example(
        run_id="Run-10",
        owner="Own-10",
        concurrency=2,
        omit_defaults=True,
        top_level_error_kind="permission_denied",
        envs=(
            _EnvSpec("env-00", "target_run_and_owner", EnvironmentStatus.RUNNING, "ok", 2),
            _EnvSpec("env-01", "case_run_nearmiss", EnvironmentStatus.SUSPENDED, "ok", 0),
            _EnvSpec("env-02", "ws_run_nearmiss", EnvironmentStatus.PAUSED, "ok", 0),
            _EnvSpec(
                "env-03",
                "target_run_and_owner_extra",
                EnvironmentStatus.CRASHED,
                "runtime_error",
                0,
            ),
            _EnvSpec(
                "env-04",
                "target_run_and_owner",
                EnvironmentStatus.DELETING,
                "not_found",
                1,
            ),
            _EnvSpec("env-05", "target_run_and_owner", EnvironmentStatus.RUNNING, "ok", 0),
            _EnvSpec("env-06", "proper_prefix_run_nearmiss", EnvironmentStatus.RUNNING, "ok", 0),
            _EnvSpec("env-07", "proper_suffix_run_nearmiss", EnvironmentStatus.RUNNING, "ok", 0),
        ),
        pages=(
            ("env-00", "env-01", "env-06"),
            (),
            ("env-00", "env-02", "env-03", "env-04", "env-05", "env-07"),
        ),
        keep_stale_on_rerun=True,
    )
)
@example(
    spec=_reap_example(
        concurrency=_DEFAULT_CONCURRENCY,
        omit_defaults=True,
        envs=tuple(
            _EnvSpec(
                f"env-{i:02d}",
                "target_run_and_owner",
                EnvironmentStatus.RUNNING,
                "ok",
                (1 if i == 0 else 0),
            )
            for i in range(_DEFAULT_CONCURRENCY + 1)
        ),
        pages=(tuple(f"env-{i:02d}" for i in range(_DEFAULT_CONCURRENCY + 1)),),
    )
)
@example(
    spec=_reap_example(
        concurrency=len(_OOO_ALL_BUCKETS_ENVS),
        envs=_OOO_ALL_BUCKETS_ENVS,
        pages=_OOO_ALL_BUCKETS_PAGE,
    )
)
@example(spec=_reap_example(dry_run=True))
@example(spec=_reap_example(preflight_mode="missing_labels", features=("label", "labels-v2")))
@example(spec=_reap_example(preflight_mode="passthrough_error", top_level_error_kind="unavailable"))
@example(spec=_reap_example(preflight_mode="deadline_exceeded"))
@example(spec=_reap_example(list_error_page=0, list_error_kind="unavailable"))
@example(spec=_reap_example(list_error_page=0, list_error_kind="deadline_exceeded"))
def test_fl66_to_fl69_prop_reap_by_label_invariants(spec: _ReapSpec) -> None:
    """FL-66 to FL-69: preflight, wire args, label matching, buckets, concurrency, dry_run, reruns."""
    selector = _selector_for(spec.run_id, spec.owner)
    initial_envs, pages, shape_by_id, outcomes, delete_errors, delete_yields = _build_env_state(
        spec.envs,
        spec.pages,
        atespace=spec.atespace,
        run_id=spec.run_id,
        owner=spec.owner,
    )
    expected_order = _expected_matched_order(spec.pages, shape_by_id, spec.owner)

    server_info_error: Exception | None = None
    if spec.preflight_mode == "unimplemented":
        server_info_error = _make_top_level_error("preflight", "unimplemented")
    elif spec.preflight_mode == "deadline_exceeded":
        server_info_error = _make_top_level_error("preflight", "deadline_exceeded")
    elif spec.preflight_mode == "passthrough_error":
        server_info_error = _make_top_level_error("preflight", spec.top_level_error_kind)

    list_fail_error: Exception | None = None
    if spec.list_error_page is not None:
        list_fail_error = _make_top_level_error(
            f"list page {spec.list_error_page}",
            spec.list_error_kind or spec.top_level_error_kind,
        )

    barrier = (
        _WaveBarrier(spec.concurrency, len(expected_order))
        if (spec.preflight_mode == "ok" and spec.list_error_page is None and not spec.dry_run)
        else None
    )
    client = _RecordingReapClient(
        envs=initial_envs,
        pages=pages,
        features=spec.features,
        server_info_error=server_info_error,
        list_fail_page=spec.list_error_page,
        list_fail_error=list_fail_error,
        delete_errors=delete_errors,
        delete_yields=delete_yields,
        barrier=barrier,
    )
    call_kwargs = _reap_kwargs(
        atespace=spec.atespace,
        owner=spec.owner,
        dry_run=spec.dry_run,
        concurrency=spec.concurrency,
        delete_timeout_s=spec.delete_timeout_s,
        omit_defaults=spec.omit_defaults,
    )

    async def _run() -> None:
        if spec.preflight_mode in ("missing_labels", "unimplemented"):
            with pytest.raises(PreflightError) as exc_info:
                await reap_by_label_async(client, spec.run_id, **call_kwargs)
            assert "--environment-store=configmaps" in str(exc_info.value)
            assert client.call_order == ["server_info"]
            assert client.server_info_calls == [None]
            assert client.list_calls == []
            assert client.delete_calls == []
            assert set(client.envs) == set(initial_envs)
            assert not client.closed
            return

        if spec.preflight_mode == "deadline_exceeded":
            with pytest.raises(TimeoutError):
                await reap_by_label_async(client, spec.run_id, **call_kwargs)
            assert client.call_order == ["server_info"]
            assert client.server_info_calls == [None]
            assert client.list_calls == []
            assert client.delete_calls == []
            assert set(client.envs) == set(initial_envs)
            assert not client.closed
            return

        if spec.preflight_mode == "passthrough_error":
            assert server_info_error is not None
            with pytest.raises(type(server_info_error)) as exc_info:
                await reap_by_label_async(client, spec.run_id, **call_kwargs)
            assert exc_info.value is server_info_error
            assert client.call_order == ["server_info"]
            assert client.server_info_calls == [None]
            assert client.list_calls == []
            assert client.delete_calls == []
            assert set(client.envs) == set(initial_envs)
            assert not client.closed
            return

        if spec.list_error_page is not None:
            assert list_fail_error is not None
            if spec.list_error_kind == "deadline_exceeded":
                with pytest.raises(TimeoutError):
                    await reap_by_label_async(client, spec.run_id, **call_kwargs)
            else:
                with pytest.raises(type(list_fail_error)) as exc_info:
                    await reap_by_label_async(client, spec.run_id, **call_kwargs)
                assert exc_info.value is list_fail_error
            expected_pages = spec.list_error_page + 1
            _assert_preflight_and_list_order(
                client,
                atespace=spec.atespace,
                selector=selector,
                num_pages=expected_pages,
                expected_si_timeouts=[None],
                expected_list_timeouts=[None] * expected_pages,
            )
            assert client.delete_calls == []
            assert set(client.envs) == set(initial_envs)
            return

        rep = await reap_by_label_async(client, spec.run_id, **call_kwargs)

        _assert_preflight_and_list_order(
            client,
            atespace=spec.atespace,
            selector=selector,
            num_pages=len(pages),
            expected_si_timeouts=[None],
            expected_list_timeouts=[None] * len(pages),
        )
        assert rep.dry_run is spec.dry_run
        assert len(rep.matched) == len(set(rep.matched))
        assert rep.matched == tuple(expected_order)
        if barrier is not None:
            assert barrier.stall_reason is None, barrier.stall_reason

        if spec.dry_run:
            assert rep.deleted == ()
            assert rep.already_gone == ()
            assert dict(rep.failed) == {}
            assert rep.ok is True
            assert client.delete_calls == []
            assert set(client.envs) == set(initial_envs)
            return

        expected_deleted = [eid for eid in expected_order if outcomes[eid] == "ok"]
        expected_not_found = [eid for eid in expected_order if outcomes[eid] == "not_found"]
        expected_failed = [
            eid for eid in expected_order if outcomes[eid] not in ("ok", "not_found")
        ]

        assert rep.deleted == tuple(expected_deleted)
        assert rep.already_gone == tuple(expected_not_found)
        assert list(rep.failed) == expected_failed
        _assert_failed_messages(rep.failed, outcomes, delete_errors)
        assert rep.ok is (not expected_failed)

        attempted = [call.env_id for call in client.delete_calls]
        assert len(attempted) == len(expected_order)
        assert set(attempted) == set(expected_order)
        for call in client.delete_calls:
            assert call.atespace == spec.atespace
            assert call.timeout == spec.delete_timeout_s

        assert client.max_inflight <= spec.concurrency
        assert client.max_inflight == min(spec.concurrency, len(expected_order))
        remaining_after_pass1 = set(initial_envs) - set(expected_deleted) - set(expected_not_found)
        assert set(client.envs) == remaining_after_pass1

        # Rerun 1 with the same failures retries surviving failed IDs and handles stale deleted IDs.
        stale_ids = (
            frozenset({expected_deleted[0]})
            if (spec.keep_stale_on_rerun and expected_deleted)
            else frozenset()
        )
        expected_retry_matched = [
            eid for eid in expected_order if eid in expected_failed or eid in stale_ids
        ]
        expected_retry_gone = [eid for eid in expected_order if eid in stale_ids]
        retry_barrier = _WaveBarrier(spec.concurrency, len(expected_retry_matched))
        client.reset_for_rerun(barrier=retry_barrier, keep_stale_ids=stale_ids)
        rep_retry = await reap_by_label_async(client, spec.run_id, **call_kwargs)
        _assert_preflight_and_list_order(
            client,
            atespace=spec.atespace,
            selector=selector,
            num_pages=len(pages),
            expected_si_timeouts=[None],
            expected_list_timeouts=[None] * len(pages),
        )
        assert rep_retry.dry_run is False
        assert rep_retry.matched == tuple(expected_retry_matched)
        assert retry_barrier.stall_reason is None, retry_barrier.stall_reason
        assert rep_retry.deleted == ()
        assert rep_retry.already_gone == tuple(expected_retry_gone)
        assert list(rep_retry.failed) == expected_failed
        _assert_failed_messages(rep_retry.failed, outcomes, delete_errors)
        assert rep_retry.ok is (not expected_failed)
        assert len(client.delete_calls) == len(expected_retry_matched)
        assert {call.env_id for call in client.delete_calls} == set(expected_retry_matched)
        for call in client.delete_calls:
            assert call.atespace == spec.atespace
            assert call.timeout == spec.delete_timeout_s
        assert client.max_inflight == min(spec.concurrency, len(expected_retry_matched))
        assert set(client.envs) == remaining_after_pass1

        # Rerun 2 after clearing failures deletes the remaining matched IDs.
        client.delete_errors.clear()
        clear_barrier = _WaveBarrier(spec.concurrency, len(expected_failed))
        client.reset_for_rerun(barrier=clear_barrier)
        rep_clear = await reap_by_label_async(client, spec.run_id, **call_kwargs)
        _assert_preflight_and_list_order(
            client,
            atespace=spec.atespace,
            selector=selector,
            num_pages=len(pages),
            expected_si_timeouts=[None],
            expected_list_timeouts=[None] * len(pages),
        )
        assert rep_clear.dry_run is False
        assert rep_clear.matched == tuple(expected_failed)
        assert clear_barrier.stall_reason is None, clear_barrier.stall_reason
        assert rep_clear.deleted == tuple(expected_failed)
        assert rep_clear.already_gone == ()
        assert dict(rep_clear.failed) == {}
        assert rep_clear.ok is True
        assert len(client.delete_calls) == len(expected_failed)
        assert {call.env_id for call in client.delete_calls} == set(expected_failed)
        for call in client.delete_calls:
            assert call.atespace == spec.atespace
            assert call.timeout == spec.delete_timeout_s
        assert client.max_inflight == min(spec.concurrency, len(expected_failed))
        remaining_final = set(initial_envs) - set(expected_order)
        assert set(client.envs) == remaining_final

        # Rerun 3 is an empty idempotent no-op with zero delete calls.
        client.reset_for_rerun(barrier=_WaveBarrier(spec.concurrency, 0))
        rep_final = await reap_by_label_async(client, spec.run_id, **call_kwargs)
        _assert_preflight_and_list_order(
            client,
            atespace=spec.atespace,
            selector=selector,
            num_pages=len(pages),
            expected_si_timeouts=[None],
            expected_list_timeouts=[None] * len(pages),
        )
        assert rep_final == ReapReport()
        assert rep_final.ok is True
        assert client.delete_calls == []
        assert client.max_inflight == 0
        assert set(client.envs) == remaining_final

    asyncio.run(_run())


@st.composite
def _deadline_scenario(draw: st.DrawFn) -> _DeadlineSpec:
    start_t = draw(st.sampled_from([0.0, 10.0, 100.5]))
    atespace = draw(st.sampled_from([_DEFAULT_ATESPACE, "ns-dl"]))
    run_id = draw(st.sampled_from(["run-dl", "Run-1"]))
    owner = draw(st.one_of(st.none(), st.sampled_from(["own-dl", "Own-1"])))
    omit_defaults = draw(st.booleans())
    phase = draw(
        st.sampled_from(
            [
                "before_preflight",
                "preflight_missing_labels",
                "preflight_unimplemented",
                "preflight_rpc_timeout",
                "preflight_rpc_error",
                "after_preflight",
                "during_list",
                "list_rpc_timeout",
                "list_rpc_error",
                "before_deletes",
                "before_deletes_dry_run",
                "before_deletes_empty",
                "during_deletes",
                "during_deletes",
                "during_deletes",
                "none",
                "none",
                "random",
            ]
        )
    )
    if phase == "during_deletes":
        deadline_s = draw(st.sampled_from([1.0, 2.0, 4.0, 8.0, 16.0, 64.0]))
    else:
        deadline_s = draw(st.sampled_from([0.5, 1.0, 2.0, 4.0, 8.0, 16.0, 64.0]))

    if phase == "before_deletes_dry_run":
        dry_run = True
    elif phase in ("before_deletes", "before_deletes_empty", "during_deletes"):
        dry_run = False
    else:
        dry_run = draw(st.sampled_from([False] * 5 + [True]))

    num_pages = (
        draw(st.integers(min_value=2, max_value=4))
        if phase == "during_list"
        else draw(st.integers(min_value=1, max_value=4))
    )

    mode = draw(st.sampled_from(["seq", "concurrent"]))
    concurrency = 1 if mode == "seq" else draw(st.integers(min_value=2, max_value=3))

    if phase == "before_deletes_empty":
        num_matched = 0
    elif phase == "during_deletes":
        if concurrency == 1:
            num_matched = draw(st.integers(min_value=2, max_value=6))
        else:
            num_matched = draw(st.integers(min_value=concurrency + 2, max_value=concurrency + 4))
    elif phase == "before_deletes":
        num_matched = draw(st.integers(min_value=1, max_value=6))
    elif phase == "none" and concurrency > 1 and not dry_run:
        num_matched = draw(st.integers(min_value=concurrency + 1, max_value=concurrency + 3))
    else:
        num_matched = draw(st.integers(min_value=0, max_value=5))
    num_unmatched = draw(st.integers(min_value=0, max_value=2))

    yield_mode = draw(st.sampled_from(["reverse", "random"]))
    env_specs: list[_EnvSpec] = []
    pages: list[list[str]] = [[] for _ in range(num_pages)]

    for i in range(num_matched):
        eid = f"m-{i:02d}"
        status = draw(st.sampled_from(_ALL_STATUSES))
        outcome = draw(st.sampled_from(_DEADLINE_DELETE_OUTCOMES))
        yields = (num_matched - 1 - i) % 4 if yield_mode == "reverse" else draw(
            st.integers(min_value=0, max_value=3)
        )
        env_specs.append(
            _EnvSpec(
                eid=eid,
                shape="target_run_and_owner",
                status=status,
                outcome=outcome,
                yields=yields,
            )
        )
        pages[draw(st.integers(min_value=0, max_value=num_pages - 1))].append(eid)

    for i in range(num_unmatched):
        eid = f"u-{i:02d}"
        status = draw(st.sampled_from(_ALL_STATUSES))
        env_specs.append(
            _EnvSpec(eid=eid, shape="sibling_run", status=status, outcome="ok", yields=0)
        )
        pages[draw(st.integers(min_value=0, max_value=num_pages - 1))].append(eid)

    page_tuples = tuple(tuple(page) for page in pages)
    shape_by_id = {spec.eid: spec.shape for spec in env_specs}
    expected_order = _expected_matched_order(page_tuples, shape_by_id, owner)

    features: tuple[str, ...] = ("labels",)
    initial_drift = 0.0
    server_info_cost = 0.0
    server_info_error_kind: str | None = None
    list_costs = [0.0] * num_pages
    list_fail_page: int | None = None
    list_fail_kind: str | None = None
    delete_costs = {eid: 0.0 for eid in expected_order}

    overshoot = draw(st.sampled_from([0.0, 0.25]))
    if phase == "before_preflight":
        initial_drift = deadline_s + overshoot
    elif phase == "preflight_missing_labels":
        features = draw(st.sampled_from(_MISSING_LABEL_FEATURES))
        initial_drift = 0.25 if (deadline_s >= 1.0 and draw(st.booleans())) else 0.0
    elif phase == "preflight_unimplemented":
        server_info_error_kind = "unimplemented"
        initial_drift = 0.25 if (deadline_s >= 1.0 and draw(st.booleans())) else 0.0
    elif phase == "preflight_rpc_timeout":
        server_info_error_kind = "deadline_exceeded"
        initial_drift = 0.25 if (deadline_s >= 1.0 and draw(st.booleans())) else 0.0
        server_info_cost = draw(st.sampled_from([0.0, 0.25]))
    elif phase == "preflight_rpc_error":
        server_info_error_kind = draw(st.sampled_from(_PASSTHROUGH_ERROR_KINDS))
        initial_drift = 0.25 if (deadline_s >= 1.0 and draw(st.booleans())) else 0.0
        server_info_cost = draw(st.sampled_from([0.0, 0.25]))
    elif phase == "after_preflight":
        server_info_cost = deadline_s + overshoot
    elif phase == "during_list":
        expire_page = draw(st.integers(min_value=0, max_value=num_pages - 2))
        list_costs[expire_page] = deadline_s + overshoot
    elif phase == "list_rpc_timeout":
        list_fail_page = draw(st.integers(min_value=0, max_value=num_pages - 1))
        list_fail_kind = "deadline_exceeded"
    elif phase == "list_rpc_error":
        list_fail_page = draw(st.integers(min_value=0, max_value=num_pages - 1))
        list_fail_kind = draw(st.sampled_from(_PASSTHROUGH_ERROR_KINDS))
    elif phase in ("before_deletes", "before_deletes_dry_run", "before_deletes_empty"):
        list_costs[-1] = deadline_s + overshoot
    elif phase == "during_deletes":
        used = 0.0
        if deadline_s >= 2.0:
            drift = draw(st.sampled_from([0.0, 0.25]))
            initial_drift = drift
            used += drift
            step = draw(st.sampled_from([0.0, 0.25]))
            server_info_cost = step
            used += step
        post_list_rem = deadline_s - used
        if concurrency == 1:
            expire_after = draw(st.integers(min_value=0, max_value=len(expected_order) - 2))
            for idx, eid in enumerate(expected_order):
                if idx < expire_after:
                    step = 0.25 if (deadline_s - used > 0.25 and draw(st.booleans())) else 0.0
                    delete_costs[eid] = step
                    used += step
                elif idx == expire_after:
                    delete_costs[eid] = (deadline_s - used) + overshoot
                    used = deadline_s + overshoot
        else:
            wave_regime = draw(
                st.sampled_from(
                    ["wave2_quarter_then_expire", "wave2_quarter_then_expire", "expire_wave1"]
                )
            )
            if wave_regime == "expire_wave1":
                delete_costs[expected_order[0]] = post_list_rem + overshoot
            else:
                # Wave 1 leaves 0.25 s so wave 2 starts at exact remaining == 0.25 s, then expires.
                wave1_first = expected_order[0]
                wave2_first = expected_order[concurrency]
                delete_costs[wave1_first] = post_list_rem - 0.25
                delete_costs[wave2_first] = 0.25 + overshoot
                # Ensure wave1_first finishes before a sibling in wave 1 so wave 2 sees 0.25 s.
                env_specs = [
                    _EnvSpec(
                        eid=s.eid,
                        shape=s.shape,
                        status=s.status,
                        outcome=s.outcome,
                        yields=(0 if s.eid in (wave1_first, wave2_first) else max(2, s.yields)),
                    )
                    for s in env_specs
                ]
    elif phase == "none":
        used = 0.0
        if deadline_s >= 2.0 and draw(st.booleans()):
            initial_drift = 0.25
            used += 0.25
        if deadline_s - used >= 1.0:
            step = draw(st.sampled_from([0.0, 0.25, 0.5]))
            if step < deadline_s - used:
                server_info_cost = step
                used += step
        for p in range(num_pages):
            if deadline_s - used > 0.25 and draw(st.booleans()):
                list_costs[p] = 0.25
                used += 0.25
        for eid in expected_order:
            if deadline_s - used > 0.25 and draw(st.booleans()):
                delete_costs[eid] = 0.25
                used += 0.25
    else:
        ticks = [0.0, 0.25, 0.5, 1.0, 2.0]
        initial_drift = draw(st.sampled_from([0.0, 0.0, 0.0, 0.25, 0.5, 1.0]))
        server_info_cost = draw(st.sampled_from(ticks))
        list_costs = [draw(st.sampled_from(ticks)) for _ in range(num_pages)]
        delete_costs = {eid: draw(st.sampled_from([*ticks, 4.0])) for eid in expected_order}

    # Pick delete_timeout_s from an explicit {lt, eq, gt} regime around post-list remaining.
    post_list_remaining = deadline_s - initial_drift - server_info_cost - sum(list_costs)
    if (
        features == ("labels",)
        and server_info_error_kind is None
        and list_fail_page is None
        and post_list_remaining > 0
    ):
        clamp_regime = draw(st.sampled_from(["lt", "eq", "gt"]))
        if clamp_regime == "lt":
            lt_choices = [post_list_remaining / 2]
            if post_list_remaining > 0.25:
                lt_choices.append(0.25)
                lt_choices.append(post_list_remaining - 0.25)
            if _DEFAULT_DELETE_TIMEOUT_S < post_list_remaining:
                lt_choices.append(_DEFAULT_DELETE_TIMEOUT_S)
            delete_timeout_s = draw(st.sampled_from(lt_choices))
        elif clamp_regime == "eq":
            delete_timeout_s = post_list_remaining
        else:
            gt_choices = [post_list_remaining + 0.25, post_list_remaining + 1.0]
            if _DEFAULT_DELETE_TIMEOUT_S > post_list_remaining:
                gt_choices.append(_DEFAULT_DELETE_TIMEOUT_S)
            delete_timeout_s = draw(st.sampled_from(gt_choices))
    else:
        delete_timeout_s = draw(st.sampled_from([0.25, 1.0, _DEFAULT_DELETE_TIMEOUT_S]))

    return _DeadlineSpec(
        start_t=start_t,
        deadline_s=deadline_s,
        delete_timeout_s=delete_timeout_s,
        atespace=atespace,
        run_id=run_id,
        owner=owner,
        dry_run=dry_run,
        concurrency=concurrency,
        omit_defaults=omit_defaults,
        features=features,
        envs=tuple(env_specs),
        pages=page_tuples,
        initial_drift=initial_drift,
        server_info_cost=server_info_cost,
        server_info_error_kind=server_info_error_kind,
        list_costs=tuple(list_costs),
        list_fail_page=list_fail_page,
        list_fail_kind=list_fail_kind,
        delete_costs=tuple((eid, delete_costs[eid]) for eid in expected_order),
    )


def _deadline_example(
    *,
    start_t: float = 10.0,
    deadline_s: float = 1.0,
    delete_timeout_s: float = 1.0,
    atespace: str = _DEFAULT_ATESPACE,
    run_id: str = "run-dl",
    owner: str | None = None,
    dry_run: bool = False,
    concurrency: int = 1,
    omit_defaults: bool = False,
    features: tuple[str, ...] = ("labels",),
    envs: tuple[_EnvSpec, ...] = (),
    pages: tuple[tuple[str, ...], ...] = ((),),
    initial_drift: float = 0.0,
    server_info_cost: float = 0.0,
    server_info_error_kind: str | None = None,
    list_costs: tuple[float, ...] | None = None,
    list_fail_page: int | None = None,
    list_fail_kind: str | None = None,
    delete_costs: tuple[tuple[str, float], ...] | None = None,
) -> _DeadlineSpec:
    resolved_list_costs = list_costs if list_costs is not None else (0.0,) * len(pages)
    resolved_delete_costs = (
        delete_costs if delete_costs is not None else tuple((spec.eid, 0.0) for spec in envs)
    )
    return _DeadlineSpec(
        start_t=start_t,
        deadline_s=deadline_s,
        delete_timeout_s=delete_timeout_s,
        atespace=atespace,
        run_id=run_id,
        owner=owner,
        dry_run=dry_run,
        concurrency=concurrency,
        omit_defaults=omit_defaults,
        features=features,
        envs=envs,
        pages=pages,
        initial_drift=initial_drift,
        server_info_cost=server_info_cost,
        server_info_error_kind=server_info_error_kind,
        list_costs=resolved_list_costs,
        list_fail_page=list_fail_page,
        list_fail_kind=list_fail_kind,
        delete_costs=resolved_delete_costs,
    )


@settings(max_examples=300, deadline=None)
@given(spec=_deadline_scenario())
@example(
    spec=_deadline_example(
        dry_run=True,
        envs=(_EnvSpec("m-00", "target_run_and_owner", EnvironmentStatus.RUNNING, "ok", 0),),
        pages=(("m-00",),),
        list_costs=(1.0,),
    )
)
@example(spec=_deadline_example(dry_run=True, list_costs=(1.0,)))
@example(spec=_deadline_example(concurrency=2, list_costs=(1.25,)))
@example(
    spec=_deadline_example(
        start_t=0.0,
        owner="own-dl",
        concurrency=2,
        envs=(
            _EnvSpec("m-00", "target_run_and_owner", EnvironmentStatus.RUNNING, "ok", 0),
            _EnvSpec("m-01", "target_run_and_owner", EnvironmentStatus.CRASHED, "unavailable", 2),
            _EnvSpec("m-02", "target_run_and_owner", EnvironmentStatus.SUSPENDED, "ok", 0),
            _EnvSpec("m-03", "target_run_and_owner", EnvironmentStatus.RUNNING, "ok", 0),
        ),
        pages=(("m-00", "m-01", "m-02", "m-03"),),
        delete_costs=(("m-00", 0.75), ("m-01", 0.0), ("m-02", 0.25), ("m-03", 0.0)),
    )
)
@example(
    spec=_deadline_example(
        start_t=5.0,
        deadline_s=64.0,
        delete_timeout_s=_DEFAULT_DELETE_TIMEOUT_S,
        omit_defaults=True,
        envs=(_EnvSpec("m-00", "target_run_and_owner", EnvironmentStatus.RUNNING, "ok", 0),),
        pages=(("m-00",),),
        initial_drift=0.25,
        server_info_cost=0.25,
        list_costs=(0.25,),
    )
)
@example(
    spec=_deadline_example(
        deadline_s=4.0,
        delete_timeout_s=2.0,
        concurrency=len(_OOO_ALL_BUCKETS_ENVS),
        envs=_OOO_ALL_BUCKETS_ENVS,
        pages=_OOO_ALL_BUCKETS_PAGE,
    )
)
@example(spec=_deadline_example(features=("label", "labels-v2")))
@example(spec=_deadline_example(server_info_error_kind="unavailable"))
@example(spec=_deadline_example(server_info_error_kind="deadline_exceeded"))
@example(spec=_deadline_example(list_fail_page=0, list_fail_kind="unavailable"))
@example(spec=_deadline_example(list_fail_page=0, list_fail_kind="deadline_exceeded"))
@example(
    spec=_deadline_example(
        deadline_s=1.0,
        envs=(
            _EnvSpec("m-00", "target_run_and_owner", EnvironmentStatus.RUNNING, "ok", 0),
            _EnvSpec("m-01", "target_run_and_owner", EnvironmentStatus.RUNNING, "ok", 0),
        ),
        pages=(("m-00",), ("m-01",)),
        list_costs=(1.0, 0.0),
    )
)
@example(
    spec=_deadline_example(
        start_t=0.0,
        deadline_s=1.0,
        delete_timeout_s=1.0,
        concurrency=1,
        envs=(
            _EnvSpec("m-00", "target_run_and_owner", EnvironmentStatus.RUNNING, "ok", 0),
            _EnvSpec("m-01", "target_run_and_owner", EnvironmentStatus.RUNNING, "ok", 0),
        ),
        pages=(("m-00",), ("m-01",)),
        initial_drift=1.0 - 4 * _SUB_TICK,
        server_info_cost=_SUB_TICK,
        list_costs=(_SUB_TICK, _SUB_TICK),
        delete_costs=(("m-00", _SUB_TICK), ("m-01", 0.0)),
    )
)
def test_fl68_fl69_prop_reap_by_label_deadline(spec: _DeadlineSpec) -> None:
    """FL-68, FL-69: deadline_s across GetServerInfo, ListEnvironments, and DeleteEnvironment."""
    selector = _selector_for(spec.run_id, spec.owner)
    initial_envs, pages, shape_by_id, outcomes, delete_errors, delete_yields = _build_env_state(
        spec.envs,
        spec.pages,
        atespace=spec.atespace,
        run_id=spec.run_id,
        owner=spec.owner,
    )
    expected_order = _expected_matched_order(spec.pages, shape_by_id, spec.owner)
    delete_costs = dict(spec.delete_costs)

    post_read_deltas = (spec.initial_drift,) if spec.initial_drift else ()
    clock = _FakeClock(spec.start_t, post_read_deltas=post_read_deltas)

    server_info_error: Exception | None = None
    if spec.server_info_error_kind is not None:
        server_info_error = _make_top_level_error("preflight", spec.server_info_error_kind)

    list_fail_error: Exception | None = None
    if spec.list_fail_page is not None:
        list_fail_error = _make_top_level_error(
            f"list page {spec.list_fail_page}",
            spec.list_fail_kind or "deadline_exceeded",
        )

    deadline = spec.start_t + spec.deadline_s
    t = spec.start_t + spec.initial_drift
    expected_si_timeouts: list[float | None] = []
    expected_list_timeouts: list[float | None] = []
    expected_exc_type: type[Exception] | None = None
    expected_passthrough_exc: Exception | None = None

    if deadline - t <= 0:
        expected_exc_type = TimeoutError
    else:
        expected_si_timeouts.append(deadline - t)
        t += spec.server_info_cost
        if spec.server_info_error_kind is not None:
            if spec.server_info_error_kind == "unimplemented":
                expected_exc_type = PreflightError
            elif spec.server_info_error_kind == "deadline_exceeded":
                expected_exc_type = TimeoutError
            else:
                assert server_info_error is not None
                expected_exc_type = type(server_info_error)
                expected_passthrough_exc = server_info_error
        elif "labels" not in spec.features:
            expected_exc_type = PreflightError
        else:
            for p_idx in range(len(pages)):
                if deadline - t <= 0:
                    expected_exc_type = TimeoutError
                    break
                expected_list_timeouts.append(deadline - t)
                t += spec.list_costs[p_idx]
                if spec.list_fail_page == p_idx:
                    if spec.list_fail_kind in (None, "deadline_exceeded"):
                        expected_exc_type = TimeoutError
                    else:
                        assert list_fail_error is not None
                        expected_exc_type = type(list_fail_error)
                        expected_passthrough_exc = list_fail_error
                    break

    use_first_wave_barrier = (
        expected_exc_type is None
        and not spec.dry_run
        and spec.concurrency > 1
        and len(expected_order) >= 2
        and (deadline - t) > 0
    )
    barrier = (
        _WaveBarrier(spec.concurrency, len(expected_order), first_wave_only=True)
        if use_first_wave_barrier
        else None
    )

    client = _RecordingReapClient(
        envs=initial_envs,
        pages=pages,
        features=spec.features,
        server_info_error=server_info_error,
        list_fail_page=spec.list_fail_page,
        list_fail_error=list_fail_error,
        delete_errors=delete_errors,
        delete_yields=delete_yields,
        barrier=barrier,
        clock=clock,
        server_info_cost=spec.server_info_cost,
        list_costs=list(spec.list_costs),
        delete_costs=delete_costs,
        # Always yield inside delete so tasks queued on the semaphore see clock updates.
        yield_on_delete=True,
    )
    call_kwargs = _reap_kwargs(
        atespace=spec.atespace,
        owner=spec.owner,
        dry_run=spec.dry_run,
        concurrency=spec.concurrency,
        delete_timeout_s=spec.delete_timeout_s,
        omit_defaults=spec.omit_defaults,
        deadline_s=spec.deadline_s,
        clock=clock,
    )

    async def _run() -> None:
        if expected_exc_type is not None:
            with pytest.raises(expected_exc_type) as exc_info:
                await reap_by_label_async(client, spec.run_id, **call_kwargs)
            if expected_exc_type is PreflightError:
                assert "--environment-store=configmaps" in str(exc_info.value)
            if expected_passthrough_exc is not None:
                assert exc_info.value is expected_passthrough_exc
            assert client.server_info_calls == expected_si_timeouts
            _assert_list_wire_args(
                client.list_calls,
                atespace=spec.atespace,
                selector=selector,
                expected_timeouts=expected_list_timeouts,
            )
            assert client.delete_calls == []
            assert set(client.envs) == set(initial_envs)
            assert not client.closed
            return

        rep = await reap_by_label_async(client, spec.run_id, **call_kwargs)
        _assert_preflight_and_list_order(
            client,
            atespace=spec.atespace,
            selector=selector,
            num_pages=len(pages),
            expected_si_timeouts=expected_si_timeouts,
            expected_list_timeouts=expected_list_timeouts,
        )
        assert rep.matched == tuple(expected_order)
        assert rep.dry_run is spec.dry_run
        if barrier is not None:
            assert barrier.stall_reason is None, barrier.stall_reason

        if spec.dry_run:
            assert rep == ReapReport(matched=tuple(expected_order), dry_run=True)
            assert client.delete_calls == []
            assert set(client.envs) == set(initial_envs)
            return

        if spec.concurrency == 1:
            sim_t = t
            exp_calls: list[tuple[str, float]] = []
            exp_deleted: list[str] = []
            exp_not_found: list[str] = []
            exp_failed: list[str] = []
            exp_skipped: set[str] = set()
            for eid in expected_order:
                rem = deadline - sim_t
                if rem <= 0:
                    exp_failed.append(eid)
                    exp_skipped.add(eid)
                    continue
                exp_calls.append((eid, min(spec.delete_timeout_s, rem)))
                sim_t += delete_costs[eid]
                if outcomes[eid] == "ok":
                    exp_deleted.append(eid)
                elif outcomes[eid] == "not_found":
                    exp_not_found.append(eid)
                else:
                    exp_failed.append(eid)

            assert [(c.env_id, c.timeout) for c in client.delete_calls] == exp_calls
            assert all(c.atespace == spec.atespace for c in client.delete_calls)
            assert client.max_inflight == (1 if exp_calls else 0)
            assert rep.deleted == tuple(exp_deleted)
            assert rep.already_gone == tuple(exp_not_found)
            assert list(rep.failed) == exp_failed
            _assert_failed_messages(
                rep.failed, outcomes, delete_errors, skipped=frozenset(exp_skipped)
            )
            assert rep.ok is (not exp_failed)
            assert set(client.envs) == set(initial_envs) - set(exp_deleted) - set(exp_not_found)
            return

        # Concurrent path: assert exact saturation on wave 1, per-start clamping, and per-skip reads.
        assert client.max_inflight <= spec.concurrency
        if use_first_wave_barrier:
            assert client.max_inflight == min(spec.concurrency, len(expected_order))
        elif (deadline - t) <= 0 or not expected_order:
            assert client.max_inflight == 0
        else:
            assert client.max_inflight == 1

        attempted_ids = [c.env_id for c in client.delete_calls]
        assert len(attempted_ids) == len(set(attempted_ids))
        attempted_set = set(attempted_ids)
        assert attempted_set.issubset(expected_order)

        assert client.post_list_clock_reads is not None
        started_read_indices: set[int] = set()
        for call in client.delete_calls:
            assert call.atespace == spec.atespace
            assert call.clock_at_start is not None
            assert call.clock_read_idx is not None
            assert call.clock_read_idx >= client.post_list_clock_reads
            assert call.clock_read_idx not in started_read_indices
            started_read_indices.add(call.clock_read_idx)
            assert clock.reads[call.clock_read_idx] == call.clock_at_start
            rem = deadline - call.clock_at_start
            assert rem > 0
            assert call.timeout == min(spec.delete_timeout_s, rem)

        # Assumes _delete_matched reads clock() once per matched env inside the semaphore.
        skipped_set = frozenset(set(expected_order) - attempted_set)
        delete_phase_indices = range(client.post_list_clock_reads, len(clock.reads))
        skipped_read_indices = [i for i in delete_phase_indices if i not in started_read_indices]
        assert len(skipped_read_indices) == len(skipped_set)
        for idx in skipped_read_indices:
            assert clock.reads[idx] >= deadline

        exp_deleted_set = {eid for eid in attempted_set if outcomes[eid] == "ok"}
        exp_not_found_set = {eid for eid in attempted_set if outcomes[eid] == "not_found"}
        exp_failed_set = set(skipped_set) | {
            eid for eid in attempted_set if outcomes[eid] not in ("ok", "not_found")
        }
        assert rep.deleted == tuple(eid for eid in expected_order if eid in exp_deleted_set)
        assert rep.already_gone == tuple(
            eid for eid in expected_order if eid in exp_not_found_set
        )
        assert list(rep.failed) == [eid for eid in expected_order if eid in exp_failed_set]
        _assert_failed_messages(rep.failed, outcomes, delete_errors, skipped=skipped_set)
        assert rep.ok is (not exp_failed_set)
        assert set(client.envs) == set(initial_envs) - exp_deleted_set - exp_not_found_set

    asyncio.run(_run())
