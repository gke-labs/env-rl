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

"""Unit tests for bounded attach health timeout, persistent 5xx probing, and grading liveness (OH-46..OH-49)."""

from __future__ import annotations

import grpc
import pytest
from ate_env_rl import (
    EnvironmentStatus,
    GuestProbe,
    InfrastructureError,
    SandboxLostError,
    SandboxStartError,
    SandboxUnavailableError,
)

from ate_env_openhands import (
    START_FAILURE_HEALTH_TIMEOUT,
    AteEnvWorkspace,
    HealthTimeoutError,
)

from .conftest import SESSION_KEY
from .fakes import FakeAteEnv, serve
from .test_workspace import make


def test_oh46_attach_health_timeout_bounds_existing_env_only(stack, tmp_path, monkeypatch):
    """OH-46: attach_health_timeout bounds _wait_for_health only when attaching to env_id."""
    api_url, state = stack
    seen_timeouts: list[float] = []
    real_wait = AteEnvWorkspace._wait_for_health

    def _recording_wait(self, *, timeout: float) -> None:
        seen_timeouts.append(timeout)
        real_wait(self, timeout=timeout)

    monkeypatch.setattr(AteEnvWorkspace, "_wait_for_health", _recording_wait)

    # Create path ignores attach_health_timeout and uses health_check_timeout.
    with make(
        api_url,
        state,
        tmp_path,
        health_check_timeout=120.0,
        attach_health_timeout=12.0,
    ) as created:
        assert seen_timeouts == [120.0]
        # Attach path uses attach_health_timeout when provided.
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
            assert seen_timeouts == [120.0, 12.0]
        finally:
            attached.cleanup()


def test_oh47_health_timeout_raises_typed_sandbox_start_and_runtime_error(no_finalizer, tmp_path):
    """OH-47: /health timeout raises HealthTimeoutError (SandboxStartError + RuntimeError)."""
    with serve(FakeAteEnv()) as (api_url, state):
        with pytest.raises(HealthTimeoutError, match="did not answer /health") as caught:
            make(api_url, state, tmp_path, health_check_timeout=0.3)
        err = caught.value
        assert isinstance(err, SandboxStartError)
        assert isinstance(err, InfrastructureError)
        assert isinstance(err, RuntimeError)
        assert err.reason == START_FAILURE_HEALTH_TIMEOUT
        assert err.sandbox_id == state.creates[0]["id"]


def test_oh48_persistent_5xx_probes_and_classifies_lost_sandbox(stack, tmp_path):
    """OH-48: default probe_on_persistent_5xx=False keeps OH-17; True probes on 2nd consecutive 5xx."""
    assert AteEnvWorkspace.model_fields["probe_on_persistent_5xx"].default is False

    api_url, state = stack
    # Default False: consecutive JSON 500s do zero probes (OH-17 preserved).
    with make(api_url, state, tmp_path) as ws_default:
        orig_env = dict(state.envs[ws_default.env_id])
        try:
            state.envs[ws_default.env_id]["status"] = int(EnvironmentStatus.CRASHED)
            state.refuse = (500, '{"detail":"io error"}', {"Content-Type": "application/json"})
            probes_before = state.probes
            assert ws_default.client.get("/api/bash/bash_events/search").status_code == 500
            assert ws_default.client.get("/api/bash/bash_events/search").status_code == 500
            assert state.probes == probes_before
        finally:
            state.refuse = None
            state.envs[ws_default.env_id] = dict(orig_env)

    # Opt-in True: 1st JSON 500 passes through; 2nd consecutive 500 probes and raises.
    with make(api_url, state, tmp_path, probe_on_persistent_5xx=True) as ws_strict:
        orig_env = dict(state.envs[ws_strict.env_id])
        try:
            state.envs[ws_strict.env_id]["status"] = int(EnvironmentStatus.CRASHED)
            state.refuse = (500, '{"detail":"io error"}', {"Content-Type": "application/json"})

            probes_before = state.probes
            resp1 = ws_strict.client.get("/api/bash/bash_events/search")
            assert resp1.status_code == 500
            assert state.probes == probes_before

            with pytest.raises(SandboxStartError) as caught:
                ws_strict.client.get("/api/bash/bash_events/search")
            assert state.probes == probes_before + 1
            assert caught.value.sandbox_id == ws_strict.env_id
        finally:
            state.refuse = None
            state.envs[ws_strict.env_id] = dict(orig_env)


def test_oh49_assert_alive_and_ensure_alive_for_grading_raise_typed_errors(stack, tmp_path):
    """OH-49: assert_alive / ensure_alive_for_grading fail closed on UNIMPLEMENTED, guest, and identity."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        # Healthy sandbox passes.
        ws.assert_alive()
        ws.ensure_alive_for_grading()

        orig_env = dict(state.envs[ws.env_id])
        try:
            # UNIMPLEMENTED fails closed (no /health-only fallback).
            state.probe_code = grpc.StatusCode.UNIMPLEMENTED
            with pytest.raises(SandboxUnavailableError, match="liveness probe failed"):
                ws.ensure_alive_for_grading()
            state.probe_code = None

            # Non-REACHABLE guest probe (NOT_PROBED) raises SandboxLostError.
            state.envs[ws.env_id]["guest_probe"] = int(GuestProbe.NOT_PROBED)
            with pytest.raises(SandboxLostError, match="NOT_PROBED"):
                ws.ensure_alive_for_grading()

            # Healthy ws.alive works and does not raise NameError.
            assert ws.alive is True

            # Failed startup probe followed by successful ws.alive still fails closed on grading.
            state.probe_code = grpc.StatusCode.UNAVAILABLE
            with make(api_url, state, tmp_path) as ws_no_init:
                state.probe_code = None
                assert ws_no_init.alive is True  # late probe populates _uid/_guest_boot_id
                assert ws_no_init._uid and ws_no_init._guest_boot_id
                with pytest.raises(SandboxLostError, match="startup identity"):
                    ws_no_init.ensure_alive_for_grading()

            # Missing current probe identity raises SandboxLostError.
            state.envs[ws.env_id] = dict(orig_env)
            state.envs[ws.env_id]["uid"] = ""
            with pytest.raises(SandboxLostError, match="identity"):
                ws.ensure_alive_for_grading()

            # Replaced sandbox (UID mismatch) raises SandboxLostError.
            state.envs[ws.env_id] = dict(orig_env)
            state.envs[ws.env_id]["uid"] = "replaced-uid-999"
            with pytest.raises(SandboxLostError, match="replaced"):
                ws.ensure_alive_for_grading()

            # Restarted guest (boot ID mismatch) raises SandboxLostError.
            state.envs[ws.env_id] = dict(orig_env)
            state.envs[ws.env_id]["guest_boot_id"] = "new-boot-id-999"
            with pytest.raises(SandboxLostError, match="restarted"):
                ws.assert_alive()

            # Crashed sandbox raises SandboxStartError.
            state.envs[ws.env_id] = dict(orig_env)
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.CRASHED)
            with pytest.raises(SandboxStartError, match="crashed"):
                ws.ensure_alive_for_grading()

            # Deleted sandbox raises SandboxUnavailableError.
            del state.envs[ws.env_id]
            with pytest.raises(SandboxUnavailableError, match="no longer exists"):
                ws.ensure_alive_for_grading()
        finally:
            state.probe_code = None
            state.envs[ws.env_id] = dict(orig_env)
