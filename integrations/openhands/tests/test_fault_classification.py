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

"""Unit tests for bounded attach health timeout, persistent 5xx probing, and pre-grading liveness (OH-46..OH-49)."""

from __future__ import annotations

import copy
import pickle
import ssl
import time as _stdlib_time
from types import SimpleNamespace

import grpc
import httpx
import pytest
from ate_env_rl import (
    EnvironmentStatus,
    GuestProbe,
    InfrastructureError,
    RpcError,
    SandboxLostError,
    SandboxStartError,
    SandboxUnavailableError,
)
from ate_env_rl.errors import START_FAILURE_CRASHED
from ate_env_rl.faults import classify_fault, format_fault_detail
from pydantic import ValidationError

import ate_env_openhands.workspace as ws_mod
from ate_env_openhands import AteEnvWorkspace, HealthTimeoutError

from .conftest import SESSION_KEY
from .fakes import FakeAteEnv, serve
from .test_workspace import make


def test_oh46_attach_health_timeout_bounds_existing_env_only(
    stack, tmp_path, monkeypatch
):
    """OH-46: attach_health_timeout bounds _wait_for_health only when attaching to env_id."""
    api_url, state = stack
    seen_calls: list[tuple[float, bool]] = []
    real_wait = AteEnvWorkspace._wait_for_health

    def _recording_wait(self, *, timeout: float, strict: bool = False) -> None:
        seen_calls.append((timeout, strict))
        real_wait(self, timeout=timeout, strict=strict)

    monkeypatch.setattr(AteEnvWorkspace, "_wait_for_health", _recording_wait)

    # Create path ignores attach_health_timeout and uses health_check_timeout with strict=False.
    with make(
        api_url,
        state,
        tmp_path,
        health_check_timeout=120.0,
        attach_health_timeout=12.0,
    ) as created:
        assert seen_calls == [(120.0, False)]
        # Attach with attach_health_timeout=None preserves health_check_timeout and strict=False.
        attached_unset = AteEnvWorkspace(
            api_url=api_url,
            proxy_url=state.proxy_url,
            env_id=created.env_id,
            working_dir=str(tmp_path),
            api_key=SESSION_KEY,
            health_check_timeout=120.0,
            delete_on_exit=False,
        )
        try:
            assert seen_calls == [(120.0, False), (120.0, False)]
        finally:
            attached_unset.cleanup()

        # Attach with attach_health_timeout set uses it with strict=True.
        attached = AteEnvWorkspace(
            api_url=api_url,
            proxy_url=state.proxy_url,
            env_id=created.env_id,
            working_dir=str(tmp_path),
            api_key=SESSION_KEY,
            health_check_timeout=120.0,
            attach_health_timeout=12.0,
            delete_on_exit=False,
        )
        try:
            assert seen_calls == [(120.0, False), (120.0, False), (12.0, True)]
        finally:
            attached.cleanup()


def test_oh46_strict_attach_no_floor_and_no_post_deadline_state_read(
    stack, tmp_path, monkeypatch
):
    """OH-46: strict attach drops 1 s floor on HTTP/state reads, skips post-deadline reads, and rejects late 200."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as created:
        env_id = created.env_id

        # Sub-second budget on 503, 404, and hanging /health: no 1 s floor and zero post-deadline gets.
        for mode in ("503", "404", "hang"):
            recorded_httpx_timeouts: list[float] = []
            recorded_state_timeouts: list[float] = []
            clock = [100.0]

            def _monotonic() -> float:
                return clock[0]

            def _sleep(sec: float) -> None:
                clock[0] += sec

            def _fake_httpx_get(self_client, url, *, headers=None, timeout=None, _mode=mode, **kwargs):
                recorded_httpx_timeouts.append(timeout.read)
                if _mode == "hang":
                    clock[0] += 0.15
                    raise httpx.ReadTimeout("timed out")
                clock[0] += 0.15
                code = 503 if _mode == "503" else 404
                return httpx.Response(code, text="busy")

            def _fake_state_check(self, last: str, timeout: float) -> None:
                recorded_state_timeouts.append(timeout)

            monkeypatch.setattr(
                ws_mod, "time", SimpleNamespace(monotonic=_monotonic, sleep=_sleep)
            )
            monkeypatch.setattr(ws_mod.httpx.Client, "get", _fake_httpx_get)
            monkeypatch.setattr(
                AteEnvWorkspace, "_raise_if_state_is_final", _fake_state_check
            )

            with pytest.raises(HealthTimeoutError):
                AteEnvWorkspace(
                    api_url=api_url,
                    proxy_url=state.proxy_url,
                    env_id=env_id,
                    working_dir=str(tmp_path),
                    api_key=SESSION_KEY,
                    attach_health_timeout=0.1,
                    delete_on_exit=False,
                )
            assert recorded_httpx_timeouts == [pytest.approx(0.1)]
            assert recorded_state_timeouts == []

        # Pre-deadline 404 and 503 state reads receive remaining < 1.0 s (no 1.0 s floor).
        for pre_code in (404, 503):
            pre_state_timeouts: list[float] = []
            clock_pre = [150.0]

            def _pre_get(self_client, url, *, headers=None, timeout=None, _c=pre_code, **kwargs):
                clock_pre[0] += 0.03
                return httpx.Response(_c, text="busy")

            def _pre_state_check(self, last: str, timeout: float) -> None:
                pre_state_timeouts.append(timeout)
                clock_pre[0] += 0.2

            monkeypatch.setattr(
                ws_mod,
                "time",
                SimpleNamespace(monotonic=lambda: clock_pre[0], sleep=lambda s: None),
            )
            monkeypatch.setattr(ws_mod.httpx.Client, "get", _pre_get)
            monkeypatch.setattr(
                AteEnvWorkspace, "_raise_if_state_is_final", _pre_state_check
            )
            with pytest.raises(HealthTimeoutError):
                AteEnvWorkspace(
                    api_url=api_url,
                    proxy_url=state.proxy_url,
                    env_id=env_id,
                    working_dir=str(tmp_path),
                    api_key=SESSION_KEY,
                    attach_health_timeout=0.1,
                    delete_on_exit=False,
                )
            assert pre_state_timeouts == [pytest.approx(0.07)]

        # Strict attach rejects HTTP 200 arriving after deadline.
        clock2 = [200.0]

        def _late_200(self_client, url, *, headers=None, timeout=None, **kwargs):
            clock2[0] += 0.25
            return httpx.Response(200, json={"status": "ok"})

        monkeypatch.setattr(
            ws_mod,
            "time",
            SimpleNamespace(monotonic=lambda: clock2[0], sleep=lambda s: None),
        )
        monkeypatch.setattr(ws_mod.httpx.Client, "get", _late_200)
        monkeypatch.setattr(
            AteEnvWorkspace, "_raise_if_state_is_final", lambda self, last, t: None
        )
        with pytest.raises(HealthTimeoutError, match="arrived after 0.1s deadline"):
            AteEnvWorkspace(
                api_url=api_url,
                proxy_url=state.proxy_url,
                env_id=env_id,
                working_dir=str(tmp_path),
                api_key=SESSION_KEY,
                attach_health_timeout=0.1,
                delete_on_exit=False,
            )


def test_oh46_cold_create_and_resume_preserve_non_strict_wait(
    stack, tmp_path, monkeypatch
):
    """OH-46: cold create, unset attach_health_timeout, and resume() keep 1 s floor, late-200 acceptance, and OH-18 final state check."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        # 1. Cold create / non-strict wait keeps 1 s floor and accepts a late 200 arriving past deadline.
        clock = [300.0]
        seen_budgets: list[float] = []

        def _late_200(self_client, url, *, headers=None, timeout=None, **kwargs):
            seen_budgets.append(timeout.read)
            clock[0] += 0.25
            return httpx.Response(200, json={"status": "ok"})

        with monkeypatch.context() as mp:
            mp.setattr(
                ws_mod,
                "time",
                SimpleNamespace(monotonic=lambda: clock[0], sleep=lambda s: None),
            )
            mp.setattr(ws_mod.httpx.Client, "get", _late_200)
            ws._wait_for_health(timeout=0.15, strict=False)
        assert seen_budgets == [1.0]

        # 2. resume() on an attached workspace passes strict=False with health_check_timeout (not attach_health_timeout)
        #    and runs OH-18 final state check on CRASHED/DELETING/deleted.
        with AteEnvWorkspace(
            api_url=api_url,
            proxy_url=state.proxy_url,
            env_id=ws.env_id,
            working_dir=str(tmp_path),
            api_key=SESSION_KEY,
            attach_health_timeout=0.5,
            health_check_timeout=1.5,
        ) as attached_ws:
            for final_case, exc_type in (
                ("crashed", SandboxStartError),
                ("deleting", SandboxUnavailableError),
                ("deleted", SandboxUnavailableError),
            ):
                orig_env = dict(state.envs[attached_ws.env_id])
                try:
                    clock_r = [400.0]
                    poll_idx = [0]
                    resume_read_timeouts: list[float] = []

                    def _503_then_expire(
                        self_client, url, *, headers=None, timeout=None, _case=final_case, **kwargs
                    ):
                        poll_idx[0] += 1
                        resume_read_timeouts.append(timeout.read)
                        if poll_idx[0] == 1:
                            return httpx.Response(503, text="starting")
                        # Transition inside STATE_CHECK_INTERVAL before deadline expires.
                        if _case == "crashed":
                            state.envs[attached_ws.env_id]["status"] = int(
                                EnvironmentStatus.CRASHED
                            )
                        elif _case == "deleting":
                            state.envs[attached_ws.env_id]["status"] = int(
                                EnvironmentStatus.DELETING
                            )
                        else:
                            del state.envs[attached_ws.env_id]
                        clock_r[0] += 2.0
                        return httpx.Response(503, text="starting")

                    with monkeypatch.context() as mp:
                        mp.setattr(
                            ws_mod,
                            "time",
                            SimpleNamespace(
                                monotonic=lambda: clock_r[0],
                                sleep=lambda s: clock_r.__setitem__(
                                    0, clock_r[0] + 0.1
                                ),
                            ),
                        )
                        mp.setattr(ws_mod.httpx.Client, "get", _503_then_expire)
                        with pytest.raises(exc_type) as caught_resume:
                            attached_ws.resume()
                    assert resume_read_timeouts[0] == pytest.approx(1.5)
                    if final_case == "crashed":
                        assert caught_resume.value.reason == START_FAILURE_CRASHED
                finally:
                    state.envs[attached_ws.env_id] = dict(orig_env)

            # 3. Strict-attach wait on the same mid-interval CRASHED transition omits the post-deadline
            #    GetEnvironment RPC and raises HealthTimeoutError (OH-46 trade-off against OH-18).
            orig_env = dict(state.envs[attached_ws.env_id])
            try:
                clock_s = [500.0]
                poll_s = [0]

                def _strict_503_then_crash(self_client, url, *, headers=None, timeout=None, **kwargs):
                    poll_s[0] += 1
                    if poll_s[0] == 1:
                        return httpx.Response(503, text="starting")
                    state.envs[attached_ws.env_id]["status"] = int(
                        EnvironmentStatus.CRASHED
                    )
                    clock_s[0] += 1.0
                    return httpx.Response(503, text="starting")

                with monkeypatch.context() as mp:
                    mp.setattr(
                        ws_mod,
                        "time",
                        SimpleNamespace(
                            monotonic=lambda: clock_s[0],
                            sleep=lambda s: clock_s.__setitem__(0, clock_s[0] + 0.1),
                        ),
                    )
                    mp.setattr(ws_mod.httpx.Client, "get", _strict_503_then_crash)
                    with pytest.raises(HealthTimeoutError):
                        attached_ws._wait_for_health(timeout=0.5, strict=True)
            finally:
                state.envs[attached_ws.env_id] = dict(orig_env)


def test_oh46_attach_health_timeout_validation(stack, tmp_path):
    """OH-46: invalid attach_health_timeout values fail validation before GetEnvironment and delete nothing."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as created:
        env_id = created.env_id
        deletes_before = list(state.deletes)
        gets_before = state.gets
        for bad in (0.0, -1.0, float("nan"), float("inf"), float("-inf"), 1e300, True):
            with pytest.raises(ValidationError):
                AteEnvWorkspace(
                    api_url=api_url,
                    proxy_url=state.proxy_url,
                    env_id=env_id,
                    working_dir=str(tmp_path),
                    api_key=SESSION_KEY,
                    attach_health_timeout=bad,  # type: ignore[arg-type]
                    delete_on_exit=True,
                )
        assert state.deletes == deletes_before
        assert state.gets == gets_before


def test_oh47_health_timeout_raises_typed_sandbox_start_and_runtime_error(
    no_finalizer, tmp_path
):
    """OH-47: /health timeout raises HealthTimeoutError (SandboxStartError + RuntimeError) and cleans up created env."""
    with serve(FakeAteEnv()) as (api_url, state):
        with pytest.raises(
            HealthTimeoutError, match="did not answer /health"
        ) as caught:
            make(api_url, state, tmp_path, health_check_timeout=0.3)
        err = caught.value
        assert isinstance(err, SandboxStartError)
        assert isinstance(err, InfrastructureError)
        assert isinstance(err, RuntimeError)
        assert err.reason is None
        assert isinstance(err.__cause__, TimeoutError)
        assert err.sandbox_id == state.creates[0]["id"]
        assert state.deletes == [state.creates[0]["id"]]


def test_oh47_health_timeout_pickle_copy_and_classification():
    """OH-47: HealthTimeoutError preserves class across pickle/copy and classifies per AC-26.2."""
    cause = TimeoutError("timed out waiting for /health")
    err = HealthTimeoutError("did not answer /health", sandbox_id="env-1")
    err.__cause__ = cause

    for proto in range(pickle.HIGHEST_PROTOCOL + 1):
        rt = pickle.loads(pickle.dumps(err, protocol=proto))
        assert type(rt) is HealthTimeoutError
        assert isinstance(rt, RuntimeError)
        assert isinstance(rt, SandboxStartError)
        assert rt.sandbox_id == "env-1"
        assert rt.status == "health_timeout"
        assert rt.reason is None
        assert rt.retryable is True
        assert isinstance(rt.__cause__, TimeoutError)
        assert str(rt.__cause__) == str(cause)
        assert classify_fault(rt, phase="before_episode") == (
            "tier1_before_episode",
            "create_timeout",
        )
        assert (
            format_fault_detail(rt, "tier1_before_episode")
            == "HealthTimeoutError(cause=TimeoutError)"
        )

    for copied in (copy.copy(err), copy.deepcopy(err)):
        assert type(copied) is HealthTimeoutError
        assert isinstance(copied, RuntimeError)
        assert copied.sandbox_id == "env-1"
        assert isinstance(copied.__cause__, TimeoutError)
        assert str(copied.__cause__) == str(cause)
        assert classify_fault(copied, phase="before_episode") == (
            "tier1_before_episode",
            "create_timeout",
        )
        assert (
            format_fault_detail(copied, "tier1_before_episode")
            == "HealthTimeoutError(cause=TimeoutError)"
        )

    rpc_cause = RpcError("probe deadline", code=grpc.StatusCode.DEADLINE_EXCEEDED)
    rpc_err = HealthTimeoutError("agent-server timed out", sandbox_id="env-1")
    rpc_err.__cause__ = rpc_cause
    for rt_rpc in (
        pickle.loads(pickle.dumps(rpc_err)),
        copy.copy(rpc_err),
        copy.deepcopy(rpc_err),
    ):
        assert type(rt_rpc) is HealthTimeoutError
        assert isinstance(rt_rpc.__cause__, RpcError)
        assert rt_rpc.__cause__.code == grpc.StatusCode.DEADLINE_EXCEEDED
        assert str(rt_rpc.__cause__) == str(rpc_cause)

    assert classify_fault(err, phase="before_episode") == (
        "tier1_before_episode",
        "create_timeout",
    )
    assert classify_fault(err, phase="during_episode") == (
        "tier3_during_episode",
        "wake_resume_failure",
    )
    assert (
        format_fault_detail(err, "tier1_before_episode")
        == "HealthTimeoutError(cause=TimeoutError)"
    )


def test_oh48_persistent_5xx_probes_and_classifies_lost_sandbox(stack, tmp_path):
    """OH-48: default probe_on_persistent_5xx=False keeps OH-17; True probes on 2nd consecutive 5xx."""
    assert AteEnvWorkspace.model_fields["probe_on_persistent_5xx"].default is False

    api_url, state = stack
    with make(api_url, state, tmp_path) as ws_default:
        orig_env = dict(state.envs[ws_default.env_id])
        try:
            state.envs[ws_default.env_id]["status"] = int(EnvironmentStatus.CRASHED)
            state.refuse = (
                500,
                '{"detail":"io error"}',
                {"Content-Type": "application/json"},
            )
            probes_before = state.probes
            assert (
                ws_default.client.get("/api/bash/bash_events/search").status_code == 500
            )
            assert (
                ws_default.client.get("/api/bash/bash_events/search").status_code == 500
            )
            assert state.probes == probes_before
            # Counter is not incremented while probe_on_persistent_5xx is False.
            assert ws_default.client._transport._consecutive_5xx == 0
        finally:
            state.refuse = None
            state.envs[ws_default.env_id] = dict(orig_env)

    # Opt-in True: 1st JSON 5xx passes through; 2nd consecutive 500/502/503/504 probes and raises.
    for code in (500, 502, 503, 504):
        with make(api_url, state, tmp_path, probe_on_persistent_5xx=True) as ws_strict:
            orig_env = dict(state.envs[ws_strict.env_id])
            try:
                state.envs[ws_strict.env_id]["status"] = int(EnvironmentStatus.CRASHED)
                state.refuse = (
                    code,
                    '{"detail":"io error"}',
                    {"Content-Type": "application/json"},
                )

                probes_before = state.probes
                resp1 = ws_strict.client.get("/api/bash/bash_events/search")
                assert resp1.status_code == code
                assert state.probes == probes_before

                with pytest.raises(SandboxStartError) as caught:
                    ws_strict.client.get("/api/bash/bash_events/search")
                assert state.probes == probes_before + 1
                assert caught.value.sandbox_id == ws_strict.env_id
            finally:
                state.refuse = None
                state.envs[ws_strict.env_id] = dict(orig_env)


def test_oh48_persistent_5xx_resets_throttle_and_outcomes(stack, tmp_path, monkeypatch):
    """OH-48: <500 and waking 503 reset counter, 501/507 do not, RUNNING+REACHABLE passes through, and all lost states classify."""
    api_url, state = stack
    with make(api_url, state, tmp_path, probe_on_persistent_5xx=True) as ws:
        orig_env = dict(state.envs[ws.env_id])
        try:
            # 1. RUNNING + REACHABLE passes through consecutive JSON 500s; 3rd 500 within
            # STATE_CHECK_INTERVAL is throttled (0 additional probes even if sandbox crashes).
            state.refuse = (
                500,
                '{"detail":"io error"}',
                {"Content-Type": "application/json"},
            )
            probes_before = state.probes
            assert ws.client.get("/api/bash/bash_events/search").status_code == 500
            assert ws.client.get("/api/bash/bash_events/search").status_code == 500
            assert state.probes == probes_before + 1
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.CRASHED)
            assert ws.client.get("/api/bash/bash_events/search").status_code == 500
            assert state.probes == probes_before + 1
            state.envs[ws.env_id] = dict(orig_env)

            # 2. < 500 (200, 404) resets _consecutive_5xx so a following 500 does not probe.
            state.refuse = None
            assert ws.client.get("/health").status_code == 200
            assert ws.client._transport._consecutive_5xx == 0
            state.refuse = (
                500,
                '{"detail":"err"}',
                {"Content-Type": "application/json"},
            )
            assert ws.client.get("/api/bash/bash_events/search").status_code == 500
            assert ws.client._transport._consecutive_5xx == 1
            state.refuse = (
                404,
                '{"detail":"missing"}',
                {"Content-Type": "application/json"},
            )
            assert ws.client.get("/api/bash/bash_events/search").status_code == 404
            assert ws.client._transport._consecutive_5xx == 0

            # 3. Waking 503 resets _consecutive_5xx.
            state.refuse = (
                500,
                '{"detail":"err"}',
                {"Content-Type": "application/json"},
            )
            assert ws.client.get("/api/bash/bash_events/search").status_code == 500
            assert ws.client._transport._consecutive_5xx == 1
            state.refuse = (503, "waking", {"X-Env-State": "SUSPENDED"})
            assert ws.client.get("/api/bash/bash_events/search").status_code == 503
            assert ws.client._transport._consecutive_5xx == 0
        finally:
            state.refuse = None
            state.envs[ws.env_id] = dict(orig_env)

    # 4. 501 / 507 do NOT reset _consecutive_5xx, so 500 -> 501/507 -> 500 triggers probe.
    for mid_code in (501, 507):
        with make(api_url, state, tmp_path, probe_on_persistent_5xx=True) as ws_mid:
            orig_env = dict(state.envs[ws_mid.env_id])
            try:
                state.envs[ws_mid.env_id]["status"] = int(EnvironmentStatus.CRASHED)
                state.refuse = (
                    500,
                    '{"detail":"err"}',
                    {"Content-Type": "application/json"},
                )
                assert (
                    ws_mid.client.get("/api/bash/bash_events/search").status_code == 500
                )
                state.refuse = (
                    mid_code,
                    '{"detail":"mid"}',
                    {"Content-Type": "application/json"},
                )
                assert (
                    ws_mid.client.get("/api/bash/bash_events/search").status_code
                    == mid_code
                )
                assert ws_mid.client._transport._consecutive_5xx == 1
                state.refuse = (
                    500,
                    '{"detail":"err"}',
                    {"Content-Type": "application/json"},
                )
                with pytest.raises(SandboxStartError):
                    ws_mid.client.get("/api/bash/bash_events/search")
            finally:
                state.refuse = None
                state.envs[ws_mid.env_id] = dict(orig_env)

    # 5. UNREACHABLE, replaced, restarted, DELETING, and NOT_FOUND all raise typed errors on 2nd 500.
    for mutation, expected_exc, expected_reason in (
        (
            lambda env_id: state.envs[env_id].__setitem__(
                "guest_probe", int(GuestProbe.UNREACHABLE)
            ),
            SandboxLostError,
            "unreachable",
        ),
        (
            lambda env_id: state.envs[env_id].__setitem__("uid", "other-uid"),
            SandboxLostError,
            "replaced",
        ),
        (
            lambda env_id: state.envs[env_id].__setitem__(
                "guest_boot_id", "other-boot"
            ),
            SandboxLostError,
            "restarted",
        ),
        (
            lambda env_id: state.envs[env_id].__setitem__(
                "status", int(EnvironmentStatus.DELETING)
            ),
            SandboxUnavailableError,
            None,
        ),
        (
            lambda env_id: state.envs.pop(env_id),
            SandboxUnavailableError,
            None,
        ),
    ):
        with make(api_url, state, tmp_path, probe_on_persistent_5xx=True) as ws_m:
            orig_env = dict(state.envs[ws_m.env_id])
            try:
                mutation(ws_m.env_id)
                state.refuse = (
                    500,
                    '{"detail":"err"}',
                    {"Content-Type": "application/json"},
                )
                assert (
                    ws_m.client.get("/api/bash/bash_events/search").status_code == 500
                )
                with pytest.raises(expected_exc) as caught_m:
                    ws_m.client.get("/api/bash/bash_events/search")
                if expected_reason is not None:
                    assert caught_m.value.reason == expected_reason
            finally:
                state.refuse = None
                state.envs[ws_m.env_id] = dict(orig_env)

    # 6. Mounted transport reset (startup _check_versions + resume), failed resume preserves count,
    #    concurrent 500 during resume is reset after _wait_for_health, and toggle True->False(200)->True resets.
    with make(api_url, state, tmp_path, probe_on_persistent_5xx=True) as ws_rst:
        # Attach a mounted _LostSandboxTransport to verify _reset_persistent_5xx walks client._mounts.
        mounted_t = ws_mod._LostSandboxTransport(
            ws_rst.client._transport._inner, ws_rst
        )
        ws_rst.client._mounts[httpx._utils.URLPattern("http://proxy.test")] = mounted_t
        mounted_t._consecutive_5xx = 1
        ws_rst.client._transport._consecutive_5xx = 1
        # Startup _check_versions() 500 followed by _reset_persistent_5xx() clears both default and mounted.
        ws_rst._reset_persistent_5xx()
        assert ws_rst.client._transport._consecutive_5xx == 0
        assert mounted_t._consecutive_5xx == 0

        # Failed resume() does NOT clear _consecutive_5xx.
        ws_rst.client._transport._consecutive_5xx = 1
        mounted_t._consecutive_5xx = 1
        with pytest.raises(HealthTimeoutError):
            with monkeypatch.context() as mp:
                mp.setattr(
                    ws_rst,
                    "_wait_for_health",
                    lambda **kw: (_ for _ in ()).throw(HealthTimeoutError("timeout")),
                )
                ws_rst.resume()
        assert ws_rst.client._transport._consecutive_5xx == 1
        assert mounted_t._consecutive_5xx == 1

        # Successful resume() resets both default and mounted even if a concurrent 500 occurred during wait.
        def _wait_with_concurrent_500(*, timeout, strict=False):
            ws_rst.client._transport._consecutive_5xx = 1
            mounted_t._consecutive_5xx = 1

        with monkeypatch.context() as mp:
            mp.setattr(ws_rst, "_wait_for_health", _wait_with_concurrent_500)
            ws_rst.resume()
        assert ws_rst.client._transport._consecutive_5xx == 0
        assert mounted_t._consecutive_5xx == 0

        # Toggle True (500) -> False (200) -> True (500) resets on the 200 even while flag is False.
        orig_env = dict(state.envs[ws_rst.env_id])
        try:
            state.envs[ws_rst.env_id]["status"] = int(EnvironmentStatus.CRASHED)
            state.refuse = (
                500,
                '{"detail":"err"}',
                {"Content-Type": "application/json"},
            )
            assert ws_rst.client.get("/api/bash/bash_events/search").status_code == 500
            assert ws_rst.client._transport._consecutive_5xx == 1
            ws_rst.probe_on_persistent_5xx = False
            state.refuse = None
            assert ws_rst.client.get("/health").status_code == 200
            assert ws_rst.client._transport._consecutive_5xx == 0
            ws_rst.probe_on_persistent_5xx = True
            state.refuse = (
                500,
                '{"detail":"err"}',
                {"Content-Type": "application/json"},
            )
            probes_before = state.probes
            assert ws_rst.client.get("/api/bash/bash_events/search").status_code == 500
            assert state.probes == probes_before
        finally:
            state.refuse = None
            state.envs[ws_rst.env_id] = dict(orig_env)

    # 7. Startup _check_versions() getting HTTP 500 is reset before constructor returns.
    real_check_versions = AteEnvWorkspace._check_versions

    def _check_versions_with_500(self):
        state.refuse = (500, '{"detail":"err"}', {"Content-Type": "application/json"})
        try:
            real_check_versions(self)
        finally:
            state.refuse = None

    with monkeypatch.context() as mp:
        mp.setattr(AteEnvWorkspace, "_check_versions", _check_versions_with_500)
        with make(api_url, state, tmp_path, probe_on_persistent_5xx=True) as ws_v500:
            assert ws_v500.client._transport._consecutive_5xx == 0


def test_oh49_assert_alive_and_ensure_alive_for_grading_raise_typed_errors(
    stack, tmp_path
):
    """OH-49: assert_alive / ensure_alive_for_grading fail closed on UNIMPLEMENTED, guest, identity, and /health."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        ws.assert_alive()
        ws.ensure_alive_for_grading()

        orig_env = dict(state.envs[ws.env_id])
        try:
            # UNIMPLEMENTED fails closed with zero /health requests and retryable=False.
            state.probe_code = grpc.StatusCode.UNIMPLEMENTED
            received_before = len(state.received)
            with pytest.raises(
                SandboxUnavailableError, match="liveness probe failed"
            ) as caught_unimpl:
                ws.ensure_alive_for_grading()
            assert caught_unimpl.value.retryable is False
            assert len(state.received) == received_before
            state.probe_code = None

            # RUNNING + UNREACHABLE guest probe raises SandboxLostError(reason="unreachable").
            state.envs[ws.env_id]["guest_probe"] = int(GuestProbe.UNREACHABLE)
            with pytest.raises(SandboxLostError, match="UNREACHABLE") as caught_unreach:
                ws.ensure_alive_for_grading()
            assert caught_unreach.value.reason == "unreachable"

            # Restoring healthy env passes ws.alive.
            state.envs[ws.env_id] = dict(orig_env)
            assert ws.alive is True

            # Missing current probe identity raises SandboxUnavailableError (not SandboxLostError).
            state.envs[ws.env_id]["uid"] = ""
            with pytest.raises(
                SandboxUnavailableError, match="identity"
            ) as caught_missing:
                ws.ensure_alive_for_grading()
            assert not isinstance(caught_missing.value, SandboxLostError)

            # Older guest returning guest_boot_id="" fails require_identity=True, passes require_identity=False.
            state.envs[ws.env_id] = dict(orig_env)
            state.envs[ws.env_id]["guest_boot_id"] = ""
            with pytest.raises(SandboxUnavailableError, match="identity"):
                ws.ensure_alive_for_grading()
            ws.assert_alive(require_identity=False)

            # Replaced sandbox (UID mismatch) raises SandboxLostError(reason="replaced").
            state.envs[ws.env_id] = dict(orig_env)
            state.envs[ws.env_id]["uid"] = "replaced-uid-999"
            with pytest.raises(SandboxLostError, match="replaced") as caught_rep:
                ws.ensure_alive_for_grading()
            assert caught_rep.value.reason == "replaced"

            # Restarted guest (boot ID mismatch) raises SandboxLostError(reason="restarted").
            state.envs[ws.env_id] = dict(orig_env)
            state.envs[ws.env_id]["guest_boot_id"] = "new-boot-id-999"
            with pytest.raises(SandboxLostError, match="restarted") as caught_rst:
                ws.assert_alive()
            assert caught_rst.value.reason == "restarted"

            # Unhealthy /health (500 and 410) raises typed errors and records infra error.
            state.envs[ws.env_id] = dict(orig_env)
            state.refuse = (500, "internal error", {})
            with pytest.raises(SandboxUnavailableError, match="unhealthy status"):
                ws.assert_alive()
            state.refuse = (410, "gone", {})
            with pytest.raises(SandboxStartError, match="crashed"):
                with ws._propagate_infra_error():
                    try:
                        ws.assert_alive()
                    except SandboxStartError:
                        pass
            state.refuse = None

            # Deleted sandbox raises SandboxUnavailableError.
            del state.envs[ws.env_id]
            with pytest.raises(SandboxUnavailableError, match="no longer exists"):
                ws.ensure_alive_for_grading()
        finally:
            state.refuse = None
            state.probe_code = None
            state.envs[ws.env_id] = dict(orig_env)


def test_oh49_assert_alive_ordering_non_running_and_identity_flags(stack, tmp_path):
    """OH-49: CRASHED/DELETING beat missing startup identity; non-RUNNING raises SandboxUnavailableError."""
    api_url, state = stack
    # Failed startup probe followed by CRASHED / DELETING raises CRASHED / DELETING (not missing_identity).
    state.probe_code = grpc.StatusCode.UNAVAILABLE
    with make(api_url, state, tmp_path) as ws_no_init:
        state.probe_code = None
        orig_env = dict(state.envs[ws_no_init.env_id])
        try:
            state.envs[ws_no_init.env_id]["status"] = int(EnvironmentStatus.CRASHED)
            with pytest.raises(
                SandboxStartError, match="delete it and create a new one"
            ):
                ws_no_init.ensure_alive_for_grading()

            state.envs[ws_no_init.env_id] = dict(orig_env)
            state.envs[ws_no_init.env_id]["status"] = int(EnvironmentStatus.DELETING)
            with pytest.raises(SandboxUnavailableError, match="DELETING"):
                ws_no_init.ensure_alive_for_grading()

            # Healthy RUNNING env with missing startup baseline fails closed with SandboxUnavailableError,
            # while still recording OH-29 identity on the workspace.
            state.envs[ws_no_init.env_id] = dict(orig_env)
            assert ws_no_init.alive is True
            ws_no_init._uid = ""
            ws_no_init._guest_boot_id = ""
            with pytest.raises(
                SandboxUnavailableError, match="startup identity"
            ) as caught_base:
                ws_no_init.ensure_alive_for_grading()
            assert not isinstance(caught_base.value, SandboxLostError)
            assert caught_base.value.status == "missing_baseline_identity"
            assert ws_no_init._uid == orig_env["uid"]
            assert ws_no_init._guest_boot_id == orig_env["guest_boot_id"]
            assert (
                format_fault_detail(caught_base.value, "tier3_during_episode")
                == "SandboxUnavailableError"
            )
            # Older guest with recorded uid and empty guest_boot_id still detects uid replacement
            # even when require_identity=True (raises SandboxLostError(reason="replaced") instead of missing_baseline_identity).
            ws_no_init._uid = orig_env["uid"]
            ws_no_init._guest_boot_id = ""
            state.envs[ws_no_init.env_id]["uid"] = "u-replaced"
            with pytest.raises(SandboxLostError) as caught_older_repl:
                ws_no_init.ensure_alive_for_grading()
            assert caught_older_repl.value.reason == "replaced"
            # Kept-identity mismatch also raises SandboxLostError when require_identity=False.
            with pytest.raises(SandboxLostError) as caught_no_req_repl:
                ws_no_init.assert_alive(require_identity=False)
            assert caught_no_req_repl.value.reason == "replaced"
            # uid_mismatch takes precedence over UNREACHABLE (raises reason="replaced", not "unreachable").
            state.envs[ws_no_init.env_id]["guest_probe"] = int(GuestProbe.UNREACHABLE)
            with pytest.raises(SandboxLostError) as caught_unreach_repl:
                ws_no_init.ensure_alive_for_grading()
            assert caught_unreach_repl.value.reason == "replaced"
            state.envs[ws_no_init.env_id] = dict(orig_env)

            # Missing current guest_boot_id (with recorded startup baseline) fails closed with status="missing_identity".
            state.envs[ws_no_init.env_id]["guest_boot_id"] = ""
            ws_no_init._uid = orig_env["uid"]
            ws_no_init._guest_boot_id = orig_env["guest_boot_id"]
            ws_no_init._initial_identity_recorded = True
            with pytest.raises(
                SandboxUnavailableError, match="guest_boot_id"
            ) as caught_curr:
                ws_no_init.ensure_alive_for_grading()
            assert not isinstance(caught_curr.value, SandboxLostError)
            assert caught_curr.value.status == "missing_identity"
            assert (
                format_fault_detail(caught_curr.value, "tier3_during_episode")
                == "SandboxUnavailableError"
            )
            # require_identity=False skips missing-identity rejection when /health is 200 (kept-identity mismatches still raise).
            ws_no_init.assert_alive(require_identity=False)
        finally:
            state.envs[ws_no_init.env_id] = dict(orig_env)

    # Non-RUNNING states (SUSPENDED via pause(), PAUSED, RESUMING, SUSPENDING) raise SandboxUnavailableError.
    with make(api_url, state, tmp_path) as ws:
        orig_env = dict(state.envs[ws.env_id])
        try:
            ws.pause()
            with pytest.raises(
                SandboxUnavailableError, match="SUSPENDED"
            ) as caught_susp:
                ws.ensure_alive_for_grading()
            assert not isinstance(caught_susp.value, SandboxLostError)

            for st in (
                EnvironmentStatus.PAUSED,
                EnvironmentStatus.RESUMING,
                EnvironmentStatus.SUSPENDING,
            ):
                state.envs[ws.env_id]["status"] = int(st)
                state.envs[ws.env_id]["guest_probe"] = int(GuestProbe.NOT_PROBED)
                with pytest.raises(SandboxUnavailableError, match=st.name) as caught_st:
                    ws.assert_alive()
                assert not isinstance(caught_st.value, SandboxLostError)
        finally:
            state.envs[ws.env_id] = dict(orig_env)


def test_oh49_assert_alive_timeout_budget_and_non_retryable_errors(
    stack, tmp_path, monkeypatch
):
    """OH-49: validates timeout, shares deadline across probe and /health, sets retryable=False on permanent/auth/TLS errors, and redacts secrets."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        # Invalid timeout rejected before RPC (including huge int 10**400 -> ValueError).
        probes_before = state.probes
        for bad_type in (None, True, "5"):
            with pytest.raises(TypeError, match="timeout"):
                ws.assert_alive(timeout=bad_type)  # type: ignore[arg-type]
        for bad_val in (
            -1.0,
            0.0,
            float("nan"),
            float("inf"),
            1e300,
            10**400,
            10**5000,
        ):
            with pytest.raises(ValueError, match="timeout"):
                ws.assert_alive(timeout=bad_val)
        assert state.probes == probes_before

        # model_copy preserves identity; env_id=None raises non-retryable SandboxUnavailableError and records it.
        copied_ws = ws.model_copy(deep=True)
        try:
            copied_ws.assert_alive()
            copied_ws.env_id = None
            with pytest.raises(SandboxUnavailableError) as caught_prop:
                with copied_ws._propagate_infra_error():
                    with pytest.raises(
                        SandboxUnavailableError, match="no active environment id"
                    ) as caught_no_id:
                        copied_ws.assert_alive()
            assert caught_no_id.value.retryable is False
            assert caught_prop.value is caught_no_id.value
        finally:
            copied_ws.cleanup()

        # _call TimeoutError maps to SandboxUnavailableError(status="TimeoutError").
        def _raise_timeout(coro, timeout=None):
            coro.close()
            raise TimeoutError("probe timed out")

        monkeypatch.setattr(ws, "_call", _raise_timeout)
        with pytest.raises(SandboxUnavailableError) as caught_to:
            ws.assert_alive()
        assert caught_to.value.status == "TimeoutError"
        monkeypatch.undo()

        # Non-retryable gRPC codes set retryable=False; RpcError(code=None) uses "grpc RpcError" and redacts secrets.
        for code in (
            grpc.StatusCode.UNAUTHENTICATED,
            grpc.StatusCode.PERMISSION_DENIED,
            grpc.StatusCode.INVALID_ARGUMENT,
            grpc.StatusCode.FAILED_PRECONDITION,
        ):
            state.probe_code = code
            with pytest.raises(SandboxUnavailableError) as caught:
                ws.assert_alive()
            assert caught.value.retryable is False
        state.probe_code = None

        def _raise_rpc(coro, timeout=None):
            coro.close()
            raise RpcError("failed with ate-env-capability:SECRET_TOKEN", code=None)

        monkeypatch.setattr(ws, "_call", _raise_rpc)
        with pytest.raises(SandboxUnavailableError) as caught_none:
            ws.assert_alive()
        assert caught_none.value.status == "grpc RpcError"
        assert "SECRET_TOKEN" not in str(caught_none.value)

        # SandboxStartError from _call is re-raised directly without wrapping.
        def _raise_start(coro, timeout=None):
            coro.close()
            raise SandboxStartError("crashed", sandbox_id=ws.env_id, reason="crashed")

        monkeypatch.setattr(ws, "_call", _raise_start)
        with pytest.raises(SandboxStartError, match="crashed"):
            ws.assert_alive()
        monkeypatch.undo()

    # /health 400/401/403 and fatal TLS set retryable=False; shared deadline skips /health if probe exhausted budget.
    with make(api_url, state, tmp_path) as ws2:
        for code in (400, 401, 403):
            state.refuse = (code, "refused", {})
            with pytest.raises(SandboxUnavailableError) as caught_http:
                ws2.assert_alive()
            assert caught_http.value.retryable is False
        state.refuse = None

        tls_exc = httpx.ConnectError("tls failed")
        tls_exc.__cause__ = ssl.SSLCertVerificationError("bad cert")
        monkeypatch.setattr(
            ws_mod.httpx, "get", lambda *a, **kw: (_ for _ in ()).throw(tls_exc)
        )
        with pytest.raises(SandboxUnavailableError) as caught_tls:
            ws2.assert_alive()
        assert caught_tls.value.retryable is False

        # Shared deadline: remaining budget is passed to /health, and a late 200 past
        # deadline is rejected with SandboxUnavailableError(status="TimeoutError").
        orig_call = ws2._call
        clock_late = [600.0]
        seen_health_timeouts: list[float] = []

        def _025s_probe_call(coro, timeout=None):
            res = orig_call(coro, timeout=timeout)
            clock_late[0] += 0.25
            return res

        def _025s_health_get(url, *, headers, timeout, verify):
            seen_health_timeouts.append(timeout)
            clock_late[0] += 0.25
            return httpx.Response(200, json={"status": "ok"})

        monkeypatch.setattr(ws2, "_call", _025s_probe_call)
        monkeypatch.setattr(ws_mod.httpx, "get", _025s_health_get)
        monkeypatch.setattr(
            ws_mod,
            "time",
            SimpleNamespace(monotonic=lambda: clock_late[0], sleep=_stdlib_time.sleep),
        )
        with pytest.raises(
            SandboxUnavailableError, match="liveness budget"
        ) as caught_late:
            ws2.assert_alive(timeout=0.3)
        assert seen_health_timeouts == [pytest.approx(0.05)]
        assert caught_late.value.status == "TimeoutError"

        # Shared deadline: probe consuming entire timeout skips /health and raises SandboxUnavailableError(TimeoutError).
        clock = [500.0]

        def _slow_probe_call(coro, timeout=None):
            res = orig_call(coro, timeout=timeout)
            clock[0] += 1.0
            return res

        monkeypatch.setattr(ws2, "_call", _slow_probe_call)
        monkeypatch.setattr(
            ws_mod,
            "time",
            SimpleNamespace(monotonic=lambda: clock[0], sleep=_stdlib_time.sleep),
        )
        with pytest.raises(
            SandboxUnavailableError, match="budget expired"
        ) as caught_budget:
            ws2.assert_alive(timeout=0.5)
        assert caught_budget.value.status == "TimeoutError"


def test_oh46_strict_attach_bounds_session_key_check(stack, tmp_path, monkeypatch):
    """OH-46: strict attach bounds _check_session_key() with attach_health_timeout instead of 600s read_timeout."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as created:
        seen_timeouts: list[object] = []
        real_client_get = httpx.Client.get

        def _stall_session_check(self_client, url, *args, **kwargs):
            if "bash_events/search" in str(url):
                seen_timeouts.append(kwargs.get("timeout"))
                raise httpx.ReadTimeout("stalled session key check")
            return real_client_get(self_client, url, *args, **kwargs)

        monkeypatch.setattr(httpx.Client, "get", _stall_session_check)
        with pytest.raises(httpx.ReadTimeout, match="stalled session key check"):
            AteEnvWorkspace(
                env_id=created.env_id,
                api_url=api_url,
                proxy_url=state.proxy_url,
                api_key=created.api_key,
                working_dir=str(tmp_path / "work"),
                attach_health_timeout=0.35,
                read_timeout=4.0,
            )
        assert seen_timeouts == [pytest.approx(0.35)]


def test_oh48_persistent_5xx_unreachable_recovery_and_resume(
    stack, tmp_path, monkeypatch, caplog
):
    """OH-48: transient UNREACHABLE is not permanently cached on persistent-5xx path and startup probe failure logs WARNING."""
    import logging

    api_url, state = stack
    # Failed startup identity probe logs at WARNING level.
    orig_probe_code = state.probe_code
    state.probe_code = grpc.StatusCode.UNAVAILABLE
    try:
        with caplog.at_level(logging.WARNING, logger=ws_mod.__name__):
            with make(api_url, state, tmp_path) as _ws_warn:
                pass
        assert any(
            "initial liveness probe" in r.message and r.levelno == logging.WARNING
            for r in caplog.records
        )
    finally:
        state.probe_code = orig_probe_code

    # Transient UNREACHABLE -> REACHABLE on probe_on_persistent_5xx=True does not poison later 500s.
    with make(api_url, state, tmp_path, probe_on_persistent_5xx=True) as ws:
        transport = ws.client._transport
        assert isinstance(transport, ws_mod._LostSandboxTransport)

        def _json_500(_req: httpx.Request) -> httpx.Response:
            return httpx.Response(500, json={"detail": "app error"})

        orig_inner = transport._inner
        transport._inner = httpx.MockTransport(_json_500)
        try:
            # 1. Two consecutive JSON 500s while guest is UNREACHABLE -> SandboxLostError(reason="unreachable"),
            #    without permanently caching "unreachable" in _final_state.
            state.envs[ws.env_id]["guest_probe"] = int(GuestProbe.UNREACHABLE)
            resp1 = ws.client.get("/api/test")
            assert resp1.status_code == 500
            with pytest.raises(SandboxLostError) as caught:
                ws.client.get("/api/test")
            assert caught.value.reason == "unreachable"
            assert transport._final_state is None

            # 2. Guest recovers to REACHABLE; after throttle window expires, later JSON 500s pass through.
            state.envs[ws.env_id]["guest_probe"] = int(GuestProbe.REACHABLE)
            transport._last_non_final_check = 0.0
            resp2 = ws.client.get("/api/test")
            assert resp2.status_code == 500
            resp3 = ws.client.get("/api/test")
            assert resp3.status_code == 500

            # 3. Even if _final_state was set to "unreachable" (e.g. via an earlier ambiguous text/plain 502),
            #    a < 500 response or resume() clears it when probe_on_persistent_5xx=True.
            transport._final_state = "unreachable"
            transport._inner = httpx.MockTransport(
                lambda _req: httpx.Response(200, json={"ok": True})
            )
            assert ws.client.get("/api/test").status_code == 200
            assert transport._final_state is None

            transport._final_state = "unreachable"
            ws._reset_persistent_5xx()
            assert transport._final_state is None
        finally:
            transport._inner = orig_inner
