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

"""Unit tests for OpenHands attach sub-phase profiling and fast-attach controls (OH-43..OH-45)."""

from __future__ import annotations

import json

import httpx
import pytest

from ate_env_openhands import AteEnvWorkspace

from .fakes import FakeAteEnv, serve
from .test_workspace import make


def test_oh43_attach_timings_and_trace_record(stack, tmp_path, monkeypatch):
    """OH-43: attach_timings records all sub-phases and writes a v1 JSONL attach record."""
    api_url, state = stack
    trace_dir = tmp_path / "attach_traces"
    sdk_trace_dir = tmp_path / "sdk_traces"
    monkeypatch.setenv("ATE_ENV_ATTACH_TRACE_DIR", str(trace_dir))
    monkeypatch.setenv("ATE_ENV_TRACE_DIR", str(sdk_trace_dir))
    monkeypatch.setenv("ATE_BENCH_RUN_ID", "run-pr1")
    monkeypatch.setenv("ATE_BENCH_JOB_NAME", "trellis-stage1")

    expected_keys = {
        "get_or_create",
        "set_host",
        "wait_for_health",
        "record_initial_identity",
        "check_session_key",
        "ensure_working_dir",
        "check_versions",
        "total_s",
    }

    with make(api_url, state, tmp_path) as ws:
        timings = ws.attach_timings
        assert expected_keys.issubset(timings.keys())
        assert all(v >= 0.0 for v in timings.values())
        assert timings["total_s"] >= timings["wait_for_health"]
        # Returned dict is a copy, not internal state.
        timings["total_s"] = -1.0
        assert ws.attach_timings["total_s"] >= 0.0

    files = list(trace_dir.glob("openhands-attach-*.jsonl"))
    assert len(files) == 1
    assert not sdk_trace_dir.exists(), "attach sidecar must not write into ATE_ENV_TRACE_DIR"
    lines = [json.loads(line) for line in files[0].read_text().splitlines() if line.strip()]
    assert len(lines) == 1
    rec = lines[0]
    assert rec["schema_version"] == "v1"
    assert rec["record_type"] == "openhands_attach"
    assert rec["op"] == "attach"
    assert rec["ok"] is True
    assert rec["run_id"] == "run-pr1"
    assert rec["job"] == "trellis-stage1"
    assert rec["dur_ms"] >= 0.0
    assert rec["tags"]["mode"] == "create"
    assert "phase_wait_for_health_ms" in rec["tags"]
    assert "phase_check_session_key_ms" in rec["tags"]


def test_oh43_attach_trace_records_failure(no_finalizer, tmp_path, monkeypatch):
    """OH-43: failed workspace start still emits an ok=False attach trace record."""
    trace_dir = tmp_path / "attach_traces"
    monkeypatch.setenv("ATE_ENV_ATTACH_TRACE_DIR", str(trace_dir))

    with serve(FakeAteEnv()) as (api_url, state):
        with pytest.raises(RuntimeError, match="did not answer /health"):
            make(api_url, state, tmp_path, health_check_timeout=0.3)

    files = list(trace_dir.glob("openhands-attach-*.jsonl"))
    assert len(files) == 1
    rec = json.loads(files[0].read_text().splitlines()[-1])
    assert rec["op"] == "attach"
    assert rec["ok"] is False
    assert rec["err"]
    assert "phase_get_or_create_ms" in rec["tags"]
    assert "phase_wait_for_health_ms" in rec["tags"]


def test_oh44_wait_for_health_uses_adaptive_backoff_and_pooled_client(stack, tmp_path, monkeypatch):
    """OH-44: _wait_for_health uses adaptive backoff and closes its pooled httpx.Client."""
    import ate_env_openhands.workspace as wsmod

    api_url, state = stack
    state.unhealthy_polls = 5

    sleeps: list[float] = []
    monkeypatch.setattr(wsmod.time, "sleep", lambda s: sleeps.append(s))

    created_clients: list[dict[str, object]] = []
    real_client = httpx.Client

    class _TrackingClient(real_client):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self._rec = {"health_gets": 0, "client": self}
            created_clients.append(self._rec)

        def get(self, url, *args, **kwargs):
            if str(url).endswith("/health"):
                self._rec["health_gets"] = int(self._rec["health_gets"]) + 1
            return super().get(url, *args, **kwargs)

    monkeypatch.setattr(wsmod.httpx, "Client", _TrackingClient)

    with make(api_url, state, tmp_path, health_check_timeout=30):
        pass

    assert sleeps == list(wsmod.ATTACH_POLL_BACKOFF_S)
    health_clients = [c for c in created_clients if int(c["health_gets"]) > 0]
    assert len(health_clients) == 1
    assert health_clients[0]["health_gets"] == 6  # 5 unhealthy + 1 healthy
    assert health_clients[0]["client"].is_closed is True


def test_oh45_fast_attach_toggles_default_false_and_skip_steps(stack, tmp_path, monkeypatch):
    """OH-45: skip_ensure_working_dir and skip_version_check default False and skip when True."""
    assert AteEnvWorkspace.model_fields["skip_ensure_working_dir"].default is False
    assert AteEnvWorkspace.model_fields["skip_version_check"].default is False

    api_url, state = stack
    called: list[str] = []

    def _fail_ensure(self):
        called.append("ensure")

    def _fail_versions(self):
        called.append("versions")

    monkeypatch.setattr(AteEnvWorkspace, "_ensure_working_dir", _fail_ensure)
    monkeypatch.setattr(AteEnvWorkspace, "_check_versions", _fail_versions)

    with make(
        api_url,
        state,
        tmp_path,
        skip_ensure_working_dir=True,
        skip_version_check=True,
    ) as ws:
        assert called == []
        assert ws.attach_timings["ensure_working_dir"] == 0.0
        assert ws.attach_timings["check_versions"] == 0.0

    with make(api_url, state, tmp_path):
        assert called == ["ensure", "versions"]
