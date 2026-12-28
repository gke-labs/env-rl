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

"""The lazy ``ate_env_client_*`` histograms in ate_env_rl.telemetry.metrics."""

from __future__ import annotations

import logging
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from ate_env_rl.telemetry import metrics

FAMILIES = {
    "acquire": "ate_env_client_acquire_seconds",
    "exec": "ate_env_client_exec_seconds",
    "suspend": "ate_env_client_suspend_seconds",
    "warm_claim": "ate_env_client_warm_claim_seconds",
    "release": "ate_env_client_release_seconds",
}
BUCKETS = (0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600)


def test_client_families_match_the_contract():
    assert {op: name for op, (name, _doc) in metrics.CLIENT_FAMILIES.items()} == FAMILIES
    assert metrics.SEC_BUCKETS == BUCKETS


def test_disabled_client_metrics_are_a_noop(monkeypatch):
    monkeypatch.setattr(metrics, "_ENABLED", False)
    monkeypatch.setattr(metrics, "_HISTOGRAMS", {})
    metrics.observe("exec", 1.0)
    with metrics.timed("acquire"):
        pass
    assert metrics._HISTOGRAMS == {}


def test_missing_extra_logs_one_warning(monkeypatch, caplog):
    monkeypatch.setattr(metrics, "_PROM", False)
    monkeypatch.setattr(metrics, "_MISSING_LOGGED", False)
    monkeypatch.setattr(metrics, "_ENABLED", False)
    caplog.set_level(logging.WARNING, logger="ate_env_rl.telemetry.metrics")
    assert metrics.enable_client_metrics() is False
    assert metrics.enable_client_metrics() is False
    assert len(caplog.records) == 1
    assert "ate-env-rl[metrics]" in caplog.records[0].getMessage()
    metrics.observe("exec", 1.0)  # still a no-op


def test_histogram_first_call_imports_prometheus_without_deadlock():
    # In a fresh process nothing has imported prometheus_client yet, so the
    # first _histogram or _subphase_histogram call runs _load_prom, which
    # takes _LOCK. It must not do so while holding _LOCK (a plain Lock).
    pytest.importorskip("prometheus_client")
    code = textwrap.dedent(
        """
        from ate_env_rl.telemetry import metrics

        assert metrics._PROM is None
        metrics._histogram("exec")
        metrics._subphase_histogram("ready_to_first_command")
        print("ok")
        """
    )
    out = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=60
    )
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "ok"


def test_histograms_register_on_first_use_only():
    pytest.importorskip("prometheus_client")
    code = textwrap.dedent(
        """
        import prometheus_client
        from ate_env_rl.telemetry import metrics

        def names():
            return {n for n in prometheus_client.REGISTRY._names_to_collectors
                    if n.startswith("ate_env_client_")}

        assert metrics.enable_client_metrics()
        assert names() == set(), names()
        metrics.observe("exec", 0.2)
        assert {n.removesuffix("_bucket").removesuffix("_count").removesuffix("_sum")
                .removesuffix("_created") for n in names()} == {
            "ate_env_client_exec_seconds",
            "ate_env_client_exec_max_seconds",
            "ate_env_client_exec_min_seconds",
        }
        with metrics.timed("acquire"):
            pass
        try:
            with metrics.timed("acquire"):
                raise ValueError("boom")
        except ValueError:
            pass
        get = prometheus_client.REGISTRY.get_sample_value
        assert get("ate_env_client_acquire_seconds_count", {"status": "ok"}) == 1
        assert get("ate_env_client_acquire_seconds_count", {"status": "error"}) == 1
        assert get("ate_env_client_exec_seconds_bucket", {"status": "ok", "le": "0.25"}) == 1
        hist = prometheus_client.REGISTRY._names_to_collectors["ate_env_client_exec_seconds"]
        assert tuple(hist._labelnames) == ("status",)
        assert tuple(hist._upper_bounds[:-1]) == metrics.SEC_BUCKETS
        # Exact extremes ride alongside the histogram as two gauges per family.
        metrics.observe("exec", 0.05)
        assert get("ate_env_client_exec_max_seconds", {"status": "ok"}) == 0.2
        assert get("ate_env_client_exec_min_seconds", {"status": "ok"}) == 0.05
        metrics.observe_subphase("ttfi", 1.5, source="warm_pool")
        assert get("ate_env_client_ttfi_max_seconds", {"status": "ok", "source": "warm_pool"}) == 1.5
        print("ok")
        """
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "ok"


def test_metric_helper_is_idempotent():
    prom = pytest.importorskip("prometheus_client")
    a = metrics._metric(prom.Histogram, "ate_env_test_idempotent_seconds", "test", ["status"])
    b = metrics._metric(prom.Histogram, "ate_env_test_idempotent_seconds", "test", ["status"])
    assert a is b
    c = metrics._metric(prom.Counter, "ate_env_test_idempotent_total", "test", ["status"])
    d = metrics._metric(prom.Counter, "ate_env_test_idempotent_total", "test", ["status"])
    assert c is d


async def test_substrate_driver_records_client_timings(fake_stack):
    prom = pytest.importorskip("prometheus_client")
    from ate_env_rl.backend.substrate import SubstrateBackendDriver
    from ate_env_rl.config import ObservabilityConfig
    from ate_env_rl.observability import Observer

    client, _fakes = fake_stack
    Observer(ObservabilityConfig(enable_metrics=True))  # enables client metrics
    get = prom.REGISTRY.get_sample_value

    def count(op, status="ok"):
        return get(f"ate_env_client_{op}_seconds_count", {"status": status}) or 0.0

    before = {op: count(op) for op in FAMILIES}
    driver = SubstrateBackendDriver(client=client)
    await driver.warm_pool_async("tmpl", replicas=1)  # create + suspend
    inst = await driver.acquire_async("tmpl", run_id="r")  # claims the warm actor
    await driver.release_async(inst.instance_id)
    assert count("suspend") == before["suspend"] + 1
    assert count("acquire") == before["acquire"] + 1
    assert count("warm_claim") == before["warm_claim"] + 1
    assert count("release") == before["release"] + 1


def test_metric_cache_does_not_outlive_a_custom_registry():
    """A new registry gets its own collector, even when it reuses a dead one's id."""
    import gc

    prom = pytest.importorskip("prometheus_client")
    seen_ids = set()
    for _ in range(50):
        reg = prom.CollectorRegistry()
        seen_ids.add(id(reg))
        metrics._metric(prom.Counter, "ate_env_test_registry_reuse", "test",
                        ["status"], registry=reg).labels(status="ok").inc()
        assert reg.get_sample_value("ate_env_test_registry_reuse_total",
                                    {"status": "ok"}) == 1
        del reg
        gc.collect()
    # CPython reuses the freed id almost every time, so the loop hit the reuse case.
    assert len(seen_ids) < 50


def test_subphase_families_and_handle_recording(monkeypatch):
    from ate_env_rl import FleetConfig, SandboxFleet, Task

    for phase in (
        "slot_wait",
        "wire_claim",
        "ready_to_first_command",
        "ttfi",
        "grade",
        "read_file",
        "write_file",
    ):
        assert phase in metrics.SUBPHASE_FAMILIES

    metrics.reset_recorded_metrics()
    monkeypatch.setattr(metrics, "is_measure_mode", lambda: True)

    handle = SandboxFleet(FleetConfig(backend="mock")).acquire(Task(id="t1", image="img"))
    handle.exec("echo hi", check=False)
    handle.exec("bash /testbed/run_tests.sh", check=False)  # no phase -> not grade (AC-21)
    handle.exec("pytest -q", check=False, phase="grade")  # explicit signal -> grade
    handle.exec("bash /testbed/run_tests.sh", check=False, phase="")  # opt out
    handle.write_file("/tmp/a.txt", "hello")
    assert handle.read_file_bytes("/tmp/a.txt") == b"hello"
    handle.release()

    sub = metrics.get_recorded_summary()["subphases"]
    assert sub["ttfi:mock"]["count"] == 1
    assert sub["ready_to_first_command:mock"]["count"] == 1
    assert sub["grade:mock"]["count"] == 1
    assert sub["write_file:mock"]["count"] == 1
    assert sub["read_file:mock"]["count"] == 1


def test_grade_needs_explicit_phase_unless_markers_are_set(monkeypatch):
    """AC-21: without ``phase``, commands naming run_tests.sh or /eval.sh do
    not record grade; markers a caller sets on the class still do."""
    from ate_env_rl import FleetConfig, SandboxFleet, Task
    from ate_env_rl.handle import SandboxHandle

    assert SandboxHandle.DEFAULT_GRADE_COMMAND_MARKERS == ()
    metrics.reset_recorded_metrics()
    monkeypatch.setattr(metrics, "is_measure_mode", lambda: True)
    handle = SandboxFleet(FleetConfig(backend="mock")).acquire(Task(id="t-grade", image="img"))
    handle.exec("bash /testbed/run_tests.sh", check=False)
    handle.exec(["/bin/bash", "/eval.sh"], check=False)
    assert "grade:mock" not in metrics.get_recorded_summary()["subphases"]

    monkeypatch.setattr(SandboxHandle, "DEFAULT_GRADE_COMMAND_MARKERS", ("run_tests.sh",))
    handle.exec("bash /testbed/run_tests.sh", check=False)
    handle.release()
    assert metrics.get_recorded_summary()["subphases"]["grade:mock"]["count"] == 1


def test_handle_without_acquire_start_records_no_ttfi(monkeypatch):
    """A handle built outside a fleet knows no ask time: no ttfi sample, rather
    than one that repeats ready_to_first_command under the ttfi family."""
    from ate_env_rl import FleetConfig, SandboxFleet, Task
    from ate_env_rl.handle import SandboxHandle

    metrics.reset_recorded_metrics()
    monkeypatch.setattr(metrics, "is_measure_mode", lambda: True)
    fleet = SandboxFleet(FleetConfig(backend="mock"))
    inner = fleet.acquire(Task(id="t2", image="img"))
    outside = SandboxHandle(
        sandbox_id=inner.sandbox_id, endpoint=inner.endpoint, task=inner.task, run_id=inner.run_id,
        backend=inner.backend, runtime=inner.runtime, claim_source="mock",
    )
    outside.exec("true", check=False)
    sub = metrics.get_recorded_summary()["subphases"]
    assert "ttfi:mock" not in sub
    assert sub["ready_to_first_command:mock"]["count"] == 1
    inner.release()


def test_timed_out_exec_records_error_status_regardless_of_check(monkeypatch):
    from ate_env_rl import FleetConfig, SandboxFleet, Task
    from ate_env_rl.types import ExecResult

    metrics.reset_recorded_metrics()
    monkeypatch.setattr(metrics, "is_measure_mode", lambda: True)
    handle = SandboxFleet(FleetConfig(backend="mock")).acquire(Task(id="t3", image="img"))
    monkeypatch.setattr(
        handle.runtime, "exec",
        lambda *a, **k: ExecResult(exit_code=None, stdout="", stderr="", timed_out=True),
    )
    handle.exec("sleep 999", check=False, phase="grade")
    sub = metrics.get_recorded_summary()["subphases"]
    assert sub["grade:mock"]["error"] == 1 and sub["grade:mock"]["ok"] == 0
    # The in-memory Prometheus rendering keeps the error count too.
    monkeypatch.setattr(metrics, "_ENABLED", False)
    text = metrics.render_prometheus()
    assert 'ate_env_client_grade_seconds_count{source="mock",status="error"} 1' in text
    assert 'ate_env_client_grade_seconds_count{source="mock",status="ok"} 0' in text


def test_recorded_summary_and_render_keep_exact_extremes(monkeypatch):
    """Both the in-memory summary and its Prometheus rendering carry the exact
    min and max alongside the histogram counters."""
    metrics.reset_recorded_metrics()
    monkeypatch.setattr(metrics, "is_measure_mode", lambda: True)
    metrics.observe("release", 0.3)
    metrics.observe("release", 0.02)
    metrics.observe_subphase("ttfi", 2.0, source="warm_pool")
    metrics.observe_subphase("ttfi", 0.5, source="warm_pool")

    snap = metrics.get_recorded_summary()
    assert snap["ops"]["release"]["max_s"] == 0.3
    assert snap["ops"]["release"]["min_s"] == 0.02
    assert snap["subphases"]["ttfi:warm_pool"]["min_s"] == 0.5

    # Force the in-memory rendering even when prometheus_client is installed.
    monkeypatch.setattr(metrics, "_ENABLED", False)
    text = metrics.render_prometheus()
    assert "ate_env_client_release_max_seconds 0.300000" in text
    assert "ate_env_client_release_min_seconds 0.020000" in text
    assert 'ate_env_client_ttfi_max_seconds{source="warm_pool"} 2.000000' in text
    assert 'ate_env_client_ttfi_min_seconds{source="warm_pool"} 0.500000' in text
    assert text.count("# TYPE ate_env_client_ttfi_seconds histogram") == 1


def test_inmem_rendering_subphase_fallback(monkeypatch):
    # The in-memory rendering (no prometheus_client registry in use) skips an
    # op named like a sub-phase family only when that family has samples.
    from ate_env_rl.telemetry import metrics

    monkeypatch.setattr(metrics, "_ENABLED", False)
    metrics.reset_recorded_metrics()
    metrics._record_inmem_op("ready_to_first_command", 1.5, "ok")
    text = metrics.render_prometheus()
    assert "ate_env_client_ready_to_first_command_seconds_count" in text

    metrics.reset_recorded_metrics()
    metrics._record_inmem_op("ready_to_first_command", 1.5, "ok")
    metrics._record_inmem_subphase("ready_to_first_command", 2.0, "ok", "direct")
    text2 = metrics.render_prometheus()
    family = "ate_env_client_ready_to_first_command_seconds"
    assert text2.count(f"# TYPE {family} histogram") == 1
    counts = [line for line in text2.splitlines() if line.startswith(f"{family}_count")]
    assert counts and all('source="direct"' in line for line in counts)
    metrics.reset_recorded_metrics()


def test_extreme_gauges_track_each_label_set_independently():
    pytest.importorskip("prometheus_client")
    code = textwrap.dedent(
        """
        import prometheus_client
        from ate_env_rl.telemetry import metrics

        assert metrics.enable_client_metrics()
        get = prometheus_client.REGISTRY.get_sample_value
        warm = {"status": "ok", "source": "warm_pool"}
        cold = {"status": "ok", "source": "cold_create"}

        # First observation sets both max and min gauges.
        metrics.observe_subphase("ttfi", 1.0, source="warm_pool")
        assert get("ate_env_client_ttfi_max_seconds", warm) == 1.0
        assert get("ate_env_client_ttfi_min_seconds", warm) == 1.0

        # A larger observation raises max and leaves min at 1.0.
        metrics.observe_subphase("ttfi", 2.5, source="warm_pool")
        assert get("ate_env_client_ttfi_max_seconds", warm) == 2.5
        assert get("ate_env_client_ttfi_min_seconds", warm) == 1.0

        # A second label set starts its own extremes even inside warm_pool's [1.0, 2.5].
        metrics.observe_subphase("ttfi", 1.5, source="cold_create")
        assert get("ate_env_client_ttfi_max_seconds", cold) == 1.5
        assert get("ate_env_client_ttfi_min_seconds", cold) == 1.5
        assert get("ate_env_client_ttfi_max_seconds", warm) == 2.5
        assert get("ate_env_client_ttfi_min_seconds", warm) == 1.0

        metrics.observe_subphase("ttfi", 0.4, source="cold_create")
        assert get("ate_env_client_ttfi_max_seconds", cold) == 1.5
        assert get("ate_env_client_ttfi_min_seconds", cold) == 0.4
        assert get("ate_env_client_ttfi_min_seconds", warm) == 1.0
        print("ok")
        """
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "ok"


def test_fault_metrics_missing_extra_is_noop_ac25(monkeypatch, caplog):
    """AC-25.3: without prometheus_client, client and fleet fault recording stays a logged no-op."""
    from ate_env_rl import observability
    from ate_env_rl.config import ObservabilityConfig
    from ate_env_rl.errors import SandboxUnavailableError

    monkeypatch.setattr(metrics, "_PROM", False)
    monkeypatch.setattr(metrics, "_MISSING_LOGGED", False)
    monkeypatch.setattr(metrics, "_ENABLED", False)
    monkeypatch.setattr(metrics, "_CLIENT_FAULTS", None)
    monkeypatch.setattr(observability, "_METRICS_READY", False)

    caplog.set_level(logging.WARNING)
    obs = observability.Observer(ObservabilityConfig(enable_metrics=True))
    assert obs.metrics is False
    with obs.run("naive") as rep:
        obs.task_done(
            "mock",
            "fam",
            "error",
            0.1,
            exc=SandboxUnavailableError("down", status="grpc UNAVAILABLE"),
            phase="before_episode",
        )
    assert rep.to_dict()["fault_classification"]["tier1_dropped"] == 1
    assert metrics.record_client_fault(
        "exec", SandboxUnavailableError("down"), "during_episode"
    ) == ("tier3_during_episode", "other")
    assert metrics._CLIENT_FAULTS is None
    warnings = [r for r in caplog.records if "ate-env-rl[metrics]" in r.getMessage()]
    assert len(warnings) == 1


async def test_fleet_and_client_fault_metrics_closed_labels_ac25(monkeypatch):
    """AC-25.1, AC-25.2, AC-25.3: lazy fault counters, closed labels, and task-count invariants."""
    prom = pytest.importorskip("prometheus_client")

    import asyncio

    import grpc

    from ate_env_rl import AsyncSandboxFleet, FleetConfig, SandboxFleet, Task
    from ate_env_rl.config import ObservabilityConfig
    from ate_env_rl.errors import (
        START_FAILURE_CRASHED,
        START_FAILURE_NO_CAPACITY,
        CommandExecutionError,
        CommandTimeoutError,
        RpcError,
        SandboxStartError,
        SandboxUnavailableError,
    )
    from ate_env_rl.faults import PERMITTED_FAULT_PAIRS
    from ate_env_rl.observability import Observer
    from ate_env_rl.types import ExecResult

    expected_ops = frozenset(
        {
            "acquire",
            "create_environment",
            "get_environment",
            "suspend_environment",
            "set_environment_time_to_live",
            "fork_environment",
            "set_environment_egress_policy",
            "get_environment_egress_policy",
            "check_environment_egress",
            "exec",
            "read_file",
            "write_file",
            "shell",
            "start_process",
        }
    )
    assert metrics.CLIENT_FAULT_OPERATIONS == expected_ops
    with pytest.raises(ValueError, match="operation"):
        metrics.record_client_fault("not_an_op", RuntimeError("x"), "during_episode")

    # Lazy registration in a fresh interpreter: nothing registered at import or on enable_client_metrics();
    # ate_env_client_faults_total registers only on first fault observation without deadlock.
    code = textwrap.dedent(
        """
        import prometheus_client
        from ate_env_rl.telemetry import metrics
        from ate_env_rl.errors import SandboxUnavailableError

        def fault_names():
            return {
                n for n in prometheus_client.REGISTRY._names_to_collectors
                if "faults" in n
            }

        assert fault_names() == set(), fault_names()
        assert metrics._PROM is None
        # Client metrics off: record_client_fault stays a no-op and registers nothing.
        assert metrics.record_client_fault(
            "exec", SandboxUnavailableError("secret_text"), "during_episode"
        ) == ("tier3_during_episode", "other")
        assert fault_names() == set(), fault_names()
        assert metrics._CLIENT_FAULTS is None
        assert metrics.enable_client_metrics() is True
        assert fault_names() == set(), fault_names()
        metrics.record_client_fault("exec", SandboxUnavailableError("secret_text"), "during_episode")
        c = prometheus_client.REGISTRY._names_to_collectors["ate_env_client_faults_total"]
        assert tuple(c._labelnames) == ("operation", "tier", "category")
        assert prometheus_client.REGISTRY.get_sample_value(
            "ate_env_client_faults_total",
            {"operation": "exec", "tier": "tier3_during_episode", "category": "other"},
        ) == 1.0
        print("ok")
        """
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "ok"

    # Fleet counter on an isolated registry: sum(faults) == tasks(error) + tasks(cancelled)
    # when all failed tasks pass exc, and <= when legacy callers omit exc.
    reg = prom.CollectorRegistry()
    obs = Observer(ObservabilityConfig(enable_metrics=True), registry=reg)
    secret = "SECRET_LABEL_LEAK_999"

    with obs.run("naive", backend="mock"):
        obs.task_done("mock", "fam", "ok", 0.1)
        obs.task_done(
            "mock",
            "fam",
            "error",
            0.2,
            exc=SandboxStartError(secret, reason=START_FAILURE_NO_CAPACITY),
            phase="before_episode",
        )
        obs.task_done(
            "mock",
            "fam",
            "error",
            0.3,
            exc=CommandTimeoutError(
                secret,
                result=ExecResult(exit_code=None, stdout=secret, stderr=secret, timed_out=True),
            ),
            phase="during_episode",
        )
        obs.task_done(
            "mock",
            "fam",
            "error",
            0.3,
            exc=CommandExecutionError(
                secret,
                result=ExecResult(exit_code=137, stdout=secret, stderr=secret, timed_out=False),
            ),
            phase="during_episode",
        )
        obs.task_done(
            "mock",
            "fam",
            "cancelled",
            0.4,
            exc=asyncio.CancelledError(secret),
            phase="during_episode",
        )
        obs.task_done(
            "mock",
            "fam",
            "error",
            0.5,
            exc=SandboxStartError(secret, reason=START_FAILURE_CRASHED),
            phase="during_episode",
        )

    def _fleet_fault_samples(registry, strategy=None):
        rows = []
        for family in registry.collect():
            if family.name == "ate_env_fleet_faults":
                for s in family.samples:
                    if s.name == "ate_env_fleet_faults_total":
                        if strategy is None or s.labels["strategy"] == strategy:
                            rows.append((s.labels, s.value))
        return rows

    naive_samples = _fleet_fault_samples(reg, "naive")
    total_faults = sum(v for _, v in naive_samples)
    err_tasks = reg.get_sample_value("ate_env_fleet_tasks_total", {"strategy": "naive", "status": "error"}) or 0.0
    cancel_tasks = reg.get_sample_value("ate_env_fleet_tasks_total", {"strategy": "naive", "status": "cancelled"}) or 0.0
    assert (err_tasks, cancel_tasks) == (4.0, 1.0)
    assert total_faults == err_tasks + cancel_tasks == 5.0

    # Every label set stays strictly closed and free of raw error strings.
    for labels, _ in naive_samples:
        assert set(labels) == {"strategy", "backend", "tier", "category"}
        assert (labels["tier"], labels["category"]) in PERMITTED_FAULT_PAIRS
        assert secret not in str(labels)

    # Legacy caller omitting exc=None keeps sum(faults) < error + cancelled.
    with obs.run("legacy", backend="mock"):
        obs.task_done("mock", "fam", "error", 0.1)  # exc=None
        obs.task_done(
            "mock",
            "fam",
            "error",
            0.2,
            exc=RpcError(secret, grpc.StatusCode.UNAVAILABLE),
            phase="before_episode",
        )
    legacy_faults = sum(v for _, v in _fleet_fault_samples(reg, "legacy"))
    legacy_err = reg.get_sample_value("ate_env_fleet_tasks_total", {"strategy": "legacy", "status": "error"}) or 0.0
    assert legacy_err == 2.0
    assert legacy_faults == 1.0
    assert legacy_faults <= legacy_err

    # Sync and async fleet.run() populate ate_env_fleet_faults_total matching tasks(error)+tasks(cancelled).
    fleet_reg = prom.CollectorRegistry()
    sync_fleet = SandboxFleet(FleetConfig(backend="mock", strategy="none"))
    sync_fleet._obs = Observer(ObservabilityConfig(enable_metrics=True), registry=fleet_reg)
    sync_fleet.backend.observer = sync_fleet._obs
    sync_fleet.load_tasks([Task(id="ok", image="img"), Task(id="boom", image="img")])
    sync_fleet.run(
        lambda task, handle: (
            "ok"
            if task.id == "ok"
            else (_ for _ in ()).throw(SandboxUnavailableError(secret, status="grpc UNAVAILABLE"))
        ),
        concurrency=1,
    )
    sync_faults = sum(v for _, v in _fleet_fault_samples(fleet_reg, "none"))
    sync_err = fleet_reg.get_sample_value("ate_env_fleet_tasks_total", {"strategy": "none", "status": "error"}) or 0.0
    assert sync_faults == sync_err == 1.0

    async_reg = prom.CollectorRegistry()
    async_fleet = AsyncSandboxFleet(FleetConfig(backend="mock", strategy="sliding"))
    async_fleet._fleet._obs = Observer(ObservabilityConfig(enable_metrics=True), registry=async_reg)
    async_fleet.backend.observer = async_fleet._fleet._obs
    async_fleet.load_tasks([Task(id="t0", image="img")])
    started = asyncio.Event()

    async def cancel_me(task, handle):
        started.set()
        await asyncio.sleep(10)

    run_task = asyncio.ensure_future(async_fleet.run(cancel_me))
    await asyncio.wait_for(started.wait(), timeout=5)
    run_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run_task
    async_faults = sum(v for _, v in _fleet_fault_samples(async_reg, "sliding"))
    async_cancel = async_reg.get_sample_value(
        "ate_env_fleet_tasks_total", {"strategy": "sliding", "status": "cancelled"}
    ) or 0.0
    assert async_faults == async_cancel == 1.0

    # Client fault counter records every one of the 14 operations strictly within Go's 13 pairs.
    client_reg = prom.CollectorRegistry()
    isolated_counter = prom.Counter(
        "ate_env_client_faults_total",
        "Client faults (isolated test registry)",
        ["operation", "tier", "category"],
        registry=client_reg,
    )
    monkeypatch.setattr(metrics, "_CLIENT_FAULTS", isolated_counter)
    monkeypatch.setattr(metrics, "_ENABLED", True)

    for op in sorted(expected_ops):
        phase = "before_episode" if op in ("acquire", "create_environment") else "during_episode"
        metrics.record_client_fault(op, SandboxUnavailableError(secret), phase)

    seen_ops = set()
    for family in client_reg.collect():
        if family.name == "ate_env_client_faults":
            for s in family.samples:
                if s.name == "ate_env_client_faults_total":
                    assert set(s.labels) == {"operation", "tier", "category"}
                    assert s.labels["operation"] in expected_ops
                    assert (s.labels["tier"], s.labels["category"]) in PERMITTED_FAULT_PAIRS
                    assert secret not in str(s.labels)
                    seen_ops.add(s.labels["operation"])
    assert seen_ops == expected_ops

    # If RunReport.add_task raises on a classified failure, strategies.py fallback does not
    # double-count ate_env_fleet_tasks_total or emit stale ate_env_fleet_faults_total.
    fb_reg = prom.CollectorRegistry()
    fb_fleet = SandboxFleet(
        FleetConfig(
            backend="mock",
            strategy="naive",
            observability=ObservabilityConfig(enable_metrics=False),
        )
    )
    fb_fleet._obs = Observer(ObservabilityConfig(enable_metrics=True), registry=fb_reg)
    fb_fleet.backend.observer = fb_fleet._obs
    fb_fleet.load_tasks([Task(id="t-fb", image="img")])

    from ate_env_rl.observability import RunReport

    real_add_task = RunReport.add_task

    def flaky_add_task(self, status, *, exc=None, phase=None):
        if exc is not None:
            raise RuntimeError("report boom")
        return real_add_task(self, status, exc=exc, phase=phase)

    monkeypatch.setattr(RunReport, "add_task", flaky_add_task)
    fb_res = fb_fleet.run(lambda task, handle: (_ for _ in ()).throw(ValueError("task boom")), concurrency=1)
    assert isinstance(fb_res[0], ValueError)
    assert (
        fb_reg.get_sample_value("ate_env_fleet_tasks_total", {"strategy": "naive", "status": "error"})
        == 1.0
    )
    assert _fleet_fault_samples(fb_reg, "naive") == []


@pytest.mark.parametrize("mode", ["measure", "trace"])
def test_issue18_bench_mode_sync_exec_probes_readiness_before_ttfi(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Issue #18: in measure/trace bench modes, the first sync exec issues a 'true'
    readiness probe so simulated boot/wake wait lands in ttfi rather than exec."""
    import time

    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.types import ExecResult

    monkeypatch.setenv("ENV_BENCH_MODE", mode)
    metrics.reset_recorded_metrics()

    observed_ttfi: list[float] = []
    observed_exec: list[float] = []
    orig_sub = metrics.observe_subphase
    orig_obs = metrics.observe

    def spy_sub(phase, seconds, status="ok", *, source="direct"):
        if phase == "ttfi":
            observed_ttfi.append(seconds)
        return orig_sub(phase, seconds, status, source=source)

    def spy_obs(op, seconds, status="ok"):
        if op == "exec":
            observed_exec.append(seconds)
        return orig_obs(op, seconds, status)

    monkeypatch.setattr(metrics, "observe_subphase", spy_sub)
    monkeypatch.setattr(metrics, "observe", spy_obs)

    calls: list[str | list[str]] = []

    class _SlowWakeRuntime:
        def exec(self, command, cwd="", env=None, timeout_s=None):
            calls.append(command)
            if command == "true":
                time.sleep(0.06)
            return ExecResult(exit_code=0, stdout="", stderr="", duration_s=0.001)

    handle = SandboxHandle(
        sandbox_id="sb-18-sync",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_SlowWakeRuntime(),  # type: ignore[arg-type]
        claim_source="cold_create",
        _acquire_started_at=time.monotonic(),
    )
    handle.exec("echo first")
    handle.exec("echo second")

    assert calls == ["true", "echo first", "echo second"]
    assert len(observed_ttfi) == 1 and observed_ttfi[0] >= 0.055
    if mode == "measure":
        assert len(observed_exec) == 2 and max(observed_exec) < 0.05
        snap = metrics.get_recorded_summary()
        assert snap["subphases"]["ttfi:cold_create"]["min_s"] >= 0.055


@pytest.mark.parametrize("mode", ["measure", "trace"])
async def test_issue18_bench_mode_async_exec_probes_readiness_before_ttfi(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Issue #18: in measure/trace bench modes, the first async exec_async issues a 'true'
    readiness probe so simulated boot/wake wait lands in ttfi rather than exec."""
    import asyncio
    import time

    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.types import ExecResult

    monkeypatch.setenv("ENV_BENCH_MODE", mode)
    metrics.reset_recorded_metrics()

    observed_ttfi: list[float] = []
    observed_exec: list[float] = []
    orig_sub = metrics.observe_subphase
    orig_obs = metrics.observe

    def spy_sub(phase, seconds, status="ok", *, source="direct"):
        if phase == "ttfi":
            observed_ttfi.append(seconds)
        return orig_sub(phase, seconds, status, source=source)

    def spy_obs(op, seconds, status="ok"):
        if op == "exec":
            observed_exec.append(seconds)
        return orig_obs(op, seconds, status)

    monkeypatch.setattr(metrics, "observe_subphase", spy_sub)
    monkeypatch.setattr(metrics, "observe", spy_obs)

    calls: list[str | list[str]] = []

    class _SlowWakeAsyncRuntime:
        async def exec_async(self, command, cwd="", env=None, timeout_s=None):
            calls.append(command)
            if command == "true":
                await asyncio.sleep(0.06)
            return ExecResult(exit_code=0, stdout="", stderr="", duration_s=0.001)

    handle = SandboxHandle(
        sandbox_id="sb-18-async",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_SlowWakeAsyncRuntime(),  # type: ignore[arg-type]
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )
    await handle.exec_async("echo first")
    await handle.exec_async("echo second")

    assert calls == ["true", "echo first", "echo second"]
    assert len(observed_ttfi) == 1 and observed_ttfi[0] >= 0.055
    if mode == "measure":
        assert len(observed_exec) == 2 and max(observed_exec) < 0.05
        snap = metrics.get_recorded_summary()
        assert snap["subphases"]["ttfi:warm_pool"]["min_s"] >= 0.055


def test_issue18_no_readiness_probe_when_off_or_direct_and_marks_lost_on_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #18: no readiness probe runs when ENV_BENCH_MODE=off or on direct handles
    without _acquire_started_at; a sandbox-loss error during the probe marks _sandbox_lost
    and records no ttfi."""
    import time

    from ate_env_rl.errors import SandboxStartError
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.types import ExecResult

    calls: list[str | list[str]] = []

    class _RecordingRuntime:
        def exec(self, command, cwd="", env=None, timeout_s=None):
            calls.append(command)
            return ExecResult(exit_code=0, stdout="", stderr="", duration_s=0.001)

    # 1. ENV_BENCH_MODE=off: no readiness probe even with _acquire_started_at set.
    monkeypatch.setenv("ENV_BENCH_MODE", "off")
    h_off = SandboxHandle(
        sandbox_id="sb-off",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_RecordingRuntime(),  # type: ignore[arg-type]
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )
    h_off.exec("echo hi")
    assert calls == ["echo hi"]

    # 2. Direct handle (_acquire_started_at=None): no probe even in measure mode.
    calls.clear()
    monkeypatch.setenv("ENV_BENCH_MODE", "measure")
    h_direct = SandboxHandle(
        sandbox_id="sb-direct",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_RecordingRuntime(),  # type: ignore[arg-type]
    )
    h_direct.exec("echo hi")
    assert calls == ["echo hi"]

    # 3. Probe failure marks _sandbox_lost and leaves ttfi unrecorded.
    metrics.reset_recorded_metrics()

    class _FailingProbeRuntime:
        def exec(self, command, cwd="", env=None, timeout_s=None):
            raise SandboxStartError("sandbox crashed during wake")

    h_fail = SandboxHandle(
        sandbox_id="sb-fail",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_FailingProbeRuntime(),  # type: ignore[arg-type]
        claim_source="cold_create",
        _acquire_started_at=time.monotonic(),
    )
    with pytest.raises(SandboxStartError, match="sandbox crashed"):
        h_fail.exec("echo hi")
    assert h_fail._sandbox_lost is True
    assert not h_fail._first_command_started
    assert "ttfi:cold_create" not in metrics.get_recorded_summary()["subphases"]


class _RecordingSpan:
    def __init__(self, name: str) -> None:
        self.name = name
        self.attrs: dict[str, object] = {}
        self.errors: list[str] = []
        self.exception: BaseException | None = None

    def set_attribute(self, key: str, value: object) -> None:
        self.attrs[key] = value

    def record_error(self, description: str) -> None:
        self.errors.append(description)


class _RecordingTracer:
    def __init__(self) -> None:
        self.spans: list[_RecordingSpan] = []

    def start_as_current_span(self, name: str, **_kwargs: object):
        import contextlib

        @contextlib.contextmanager
        def _cm():
            span = _RecordingSpan(name)
            self.spans.append(span)
            try:
                yield span
            except BaseException as exc:
                span.exception = exc
                raise

        return _cm()


@pytest.mark.parametrize("mode", ["measure", "trace"])
@pytest.mark.asyncio
async def test_issue18_probe_failure_records_exec_error_telemetry_parity(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Issue #18 / AC-25.2: probe failures in measure/trace record the same exec client fault,
    exec error sample, and error span (with first_command=True) as off mode, for sync and async."""
    import time

    from ate_env_rl.errors import SandboxUnavailableError
    from ate_env_rl.handle import SandboxHandle

    monkeypatch.setenv("ENV_BENCH_MODE", mode)
    metrics.reset_recorded_metrics()

    faults: list[tuple[str, type[BaseException]]] = []
    exec_samples: list[tuple[str, str]] = []
    orig_fault = metrics.record_client_fault
    orig_obs = metrics.observe

    def spy_fault(op, exc, phase):
        faults.append((op, type(exc)))
        return orig_fault(op, exc, phase)

    def spy_obs(op, seconds, status="ok"):
        if op == "exec":
            exec_samples.append((op, status))
        return orig_obs(op, seconds, status)

    monkeypatch.setattr(metrics, "record_client_fault", spy_fault)
    monkeypatch.setattr(metrics, "observe", spy_obs)

    class _UnavailableRuntime:
        def exec(self, command, cwd="", env=None, timeout_s=None):
            raise SandboxUnavailableError("wake failed")

        async def exec_async(self, command, cwd="", env=None, timeout_s=None):
            raise SandboxUnavailableError("wake failed")

    # Sync path
    sync_tracer = _RecordingTracer()
    h_sync = SandboxHandle(
        sandbox_id="sb-sync-err",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_UnavailableRuntime(),  # type: ignore[arg-type]
        tracer=sync_tracer,
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )
    with pytest.raises(SandboxUnavailableError, match="wake failed"):
        h_sync.exec("echo hi")

    assert faults == [("exec", SandboxUnavailableError)]
    assert exec_samples == [("exec", "error")]
    assert len(sync_tracer.spans) == 1
    assert sync_tracer.spans[0].name == "ate_env_client.exec"
    assert sync_tracer.spans[0].attrs.get("ate_env.first_command") is True
    assert isinstance(sync_tracer.spans[0].exception, SandboxUnavailableError)
    assert h_sync._sandbox_lost is True
    assert not h_sync._first_command_started

    # Async path
    faults.clear()
    exec_samples.clear()
    async_tracer = _RecordingTracer()
    h_async = SandboxHandle(
        sandbox_id="sb-async-err",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_UnavailableRuntime(),  # type: ignore[arg-type]
        tracer=async_tracer,
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )
    with pytest.raises(SandboxUnavailableError, match="wake failed"):
        await h_async.exec_async("echo hi")

    assert faults == [("exec", SandboxUnavailableError)]
    assert exec_samples == [("exec", "error")]
    assert len(async_tracer.spans) == 1
    assert async_tracer.spans[0].name == "ate_env_client.exec"
    assert async_tracer.spans[0].attrs.get("ate_env.first_command") is True
    assert isinstance(async_tracer.spans[0].exception, SandboxUnavailableError)
    assert h_async._sandbox_lost is True
    assert not h_async._first_command_started


@pytest.mark.asyncio
async def test_issue18_probe_timeout_raises_and_subtracts_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #18: a timed-out probe raises CommandTimeoutError through the exec error path
    without recording ttfi or running the real command; a slow succeeding probe passes only
    the remaining timeout budget to the real command."""
    import asyncio
    import time

    from ate_env_rl.errors import CommandTimeoutError
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.types import ExecResult

    monkeypatch.setenv("ENV_BENCH_MODE", "measure")
    metrics.reset_recorded_metrics()

    faults: list[str] = []
    orig_fault = metrics.record_client_fault

    def spy_fault(op, exc, phase):
        faults.append(op)
        return orig_fault(op, exc, phase)

    monkeypatch.setattr(metrics, "record_client_fault", spy_fault)

    # 1. Timed-out probe (sync and async) raises CommandTimeoutError, skips real cmd, no ttfi.
    seen_cmds: list[str | list[str]] = []

    class _TimedOutProbeRuntime:
        def exec(self, command, cwd="", env=None, timeout_s=None):
            seen_cmds.append(command)
            return ExecResult(exit_code=None, stdout="", stderr="", duration_s=0.05, timed_out=True)

        async def exec_async(self, command, cwd="", env=None, timeout_s=None):
            seen_cmds.append(command)
            return ExecResult(exit_code=None, stdout="", stderr="", duration_s=0.05, timed_out=True)

    tracer_sync = _RecordingTracer()
    h_sync = SandboxHandle(
        sandbox_id="sb-to-sync",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_TimedOutProbeRuntime(),  # type: ignore[arg-type]
        tracer=tracer_sync,
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )
    with pytest.raises(CommandTimeoutError):
        h_sync.exec("echo hi", timeout_s=0.5)
    assert seen_cmds == ["true"]
    assert not h_sync._first_command_started
    assert "ttfi:warm_pool" not in metrics.get_recorded_summary()["subphases"]
    assert faults == ["exec"]
    assert len(tracer_sync.spans) == 1 and tracer_sync.spans[0].attrs.get("ate_env.timed_out") is True

    seen_cmds.clear()
    faults.clear()
    tracer_async = _RecordingTracer()
    h_async = SandboxHandle(
        sandbox_id="sb-to-async",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_TimedOutProbeRuntime(),  # type: ignore[arg-type]
        tracer=tracer_async,
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )
    with pytest.raises(CommandTimeoutError):
        await h_async.exec_async("echo hi", timeout_s=0.5)
    assert seen_cmds == ["true"]
    assert not h_async._first_command_started
    assert "ttfi:warm_pool" not in metrics.get_recorded_summary()["subphases"]
    assert faults == ["exec"]
    assert len(tracer_async.spans) == 1 and tracer_async.spans[0].attrs.get("ate_env.timed_out") is True

    # 2. Slow succeeding probe subtracts its elapsed duration from the real command's budget.
    seen_timeouts: list[tuple[str | list[str], float | None]] = []

    class _SlowProbeBudgetRuntime:
        async def exec_async(self, command, cwd="", env=None, timeout_s=None):
            seen_timeouts.append((command, timeout_s))
            if command == "true":
                await asyncio.sleep(0.06)
            return ExecResult(exit_code=0, stdout="", stderr="", duration_s=0.001)

    h_budget = SandboxHandle(
        sandbox_id="sb-budget",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_SlowProbeBudgetRuntime(),  # type: ignore[arg-type]
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )
    await h_budget.exec_async("echo hi", timeout_s=1.0)
    assert len(seen_timeouts) == 2
    assert seen_timeouts[0] == ("true", h_budget.default_timeout_s)
    assert seen_timeouts[1][0] == "echo hi"
    assert seen_timeouts[1][1] is not None and seen_timeouts[1][1] <= 0.96


@pytest.mark.asyncio
async def test_issue18_concurrent_first_exec_async_shares_single_probe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #18 / AC-3.4: concurrent first exec_async calls on one handle share a single
    in-flight readiness probe, emit one ttfi sample, and tolerate sibling cancellation."""
    import asyncio
    import time

    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.types import ExecResult

    monkeypatch.setenv("ENV_BENCH_MODE", "measure")
    metrics.reset_recorded_metrics()

    probe_started = asyncio.Event()
    probe_release = asyncio.Event()
    probe_count = 0
    real_cmds: list[str | list[str]] = []

    class _SharedProbeRuntime:
        async def exec_async(self, command, cwd="", env=None, timeout_s=None):
            nonlocal probe_count
            if command == "true":
                probe_count += 1
                probe_started.set()
                await probe_release.wait()
                return ExecResult(exit_code=0, stdout="", stderr="", duration_s=0.01)
            real_cmds.append(command)
            return ExecResult(exit_code=0, stdout="", stderr="", duration_s=0.001)

    tracer = _RecordingTracer()
    handle = SandboxHandle(
        sandbox_id="sb-concurrent",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_SharedProbeRuntime(),  # type: ignore[arg-type]
        tracer=tracer,
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )

    t1 = asyncio.create_task(handle.exec_async("echo one"))
    await asyncio.wait_for(probe_started.wait(), timeout=2.0)
    t2 = asyncio.create_task(handle.exec_async("echo two"))
    t3 = asyncio.create_task(handle.exec_async("echo three"))
    await asyncio.sleep(0)

    # Cancelling one waiter while siblings still await must not cancel the shared probe.
    t3.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t3

    probe_release.set()
    await asyncio.gather(t1, t2)

    assert probe_count == 1
    assert sorted(real_cmds) == ["echo one", "echo two"]
    snap = metrics.get_recorded_summary()
    assert snap["subphases"]["ttfi:warm_pool"]["count"] == 1
    first_spans = [
        s for s in tracer.spans if s.name == "ate_env_client.exec" and s.attrs.get("ate_env.first_command")
    ]
    # AC-3 single-span rule: at most one ate_env.first_command=true span per handle.
    assert len(first_spans) == 1


@pytest.mark.parametrize("mode", ["measure", "trace"])
@pytest.mark.asyncio
async def test_issue18_probe_timeout_check_false_returns_result_without_fault(
    monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Issue #18 / AC-25.2: when check=False and the readiness probe times out (or exhausts
    the timeout budget), exec and exec_async return a timed-out ExecResult with UNSET span
    status and zero client fault, without recording ttfi."""
    import asyncio
    import time

    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.types import ExecResult

    monkeypatch.setenv("ENV_BENCH_MODE", mode)
    metrics.reset_recorded_metrics()

    faults: list[str] = []
    orig_fault = metrics.record_client_fault

    def spy_fault(op, exc, phase):
        faults.append(op)
        return orig_fault(op, exc, phase)

    monkeypatch.setattr(metrics, "record_client_fault", spy_fault)

    class _TimedOutRuntime:
        def exec(self, command, cwd="", env=None, timeout_s=None):
            return ExecResult(exit_code=None, stdout="", stderr="", duration_s=0.02, timed_out=True)

        async def exec_async(self, command, cwd="", env=None, timeout_s=None):
            await asyncio.sleep(0.05)
            return ExecResult(exit_code=0, stdout="", stderr="", duration_s=0.05, timed_out=False)

    # Sync check=False with probe_res.timed_out=True
    sync_tracer = _RecordingTracer()
    h_sync = SandboxHandle(
        sandbox_id="sb-cf-sync",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_TimedOutRuntime(),  # type: ignore[arg-type]
        tracer=sync_tracer,
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )
    res_sync = h_sync.exec("echo hi", timeout_s=0.5, check=False)
    assert res_sync.timed_out is True
    assert res_sync.exit_code is None
    assert faults == []
    assert "ttfi:warm_pool" not in metrics.get_recorded_summary()["subphases"]
    assert len(sync_tracer.spans) == 1
    assert sync_tracer.spans[0].attrs.get("ate_env.timed_out") is True
    assert sync_tracer.spans[0].errors == []
    assert sync_tracer.spans[0].exception is None

    # Async check=False when asyncio.wait_for times out before the probe returns
    async_tracer = _RecordingTracer()
    h_async = SandboxHandle(
        sandbox_id="sb-cf-async",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_TimedOutRuntime(),  # type: ignore[arg-type]
        tracer=async_tracer,
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )
    res_async = await h_async.exec_async("echo hi", timeout_s=0.02, check=False)
    assert res_async.timed_out is True
    assert res_async.exit_code is None
    assert faults == []
    assert "ttfi:warm_pool" not in metrics.get_recorded_summary()["subphases"]
    assert len(async_tracer.spans) == 1
    assert async_tracer.spans[0].attrs.get("ate_env.timed_out") is True
    assert async_tracer.spans[0].errors == []
    assert async_tracer.spans[0].exception is None


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("check", [True, False])
@pytest.mark.asyncio
async def test_issue18_probe_budget_exhausted_exit0_builds_synthetic_timeout(
    monkeypatch: pytest.MonkeyPatch, use_async: bool, check: bool
) -> None:
    """Issue #18: a successful probe that consumes the budget yields a synthetic timeout."""
    import time

    from ate_env_rl.errors import CommandTimeoutError
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.types import ExecResult

    monkeypatch.setenv("ENV_BENCH_MODE", "measure")
    metrics.reset_recorded_metrics()

    # Advance only the handle's clock. asyncio.wait_for must return the successful
    # probe before the handle checks the remaining budget after the await.
    class _Clock:
        now = 0.0
        time_ns = staticmethod(time.time_ns)

        def monotonic(self):
            return self.now

    clock = _Clock()
    monkeypatch.setattr("ate_env_rl.handle.time", clock)

    class _Exit0Runtime:
        def exec(self, command, **kwargs):
            assert command == "true"
            clock.now += 30.0
            return ExecResult(exit_code=0, stdout="probe-out", stderr="", duration_s=30.0)

        async def exec_async(self, command, **kwargs):
            return self.exec(command, **kwargs)

    tracer = _RecordingTracer()
    handle = SandboxHandle(
        sandbox_id="sb-ex0",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_Exit0Runtime(),  # type: ignore[arg-type]
        tracer=tracer,
        claim_source="warm_pool",
        _acquire_started_at=clock.monotonic(),
    )

    async def run():
        if use_async:
            return await handle.exec_async("echo hi", timeout_s=30.0, check=check)
        return handle.exec("echo hi", timeout_s=30.0, check=check)

    if check:
        with pytest.raises(CommandTimeoutError) as exc:
            await run()
        result = exc.value.result
    else:
        result = await run()
    assert result is not None
    assert result.timed_out is True
    assert result.duration_s == 30.0
    assert result.exit_code is None
    assert result.stdout == ""
    assert "ttfi:warm_pool" not in metrics.get_recorded_summary()["subphases"]
    (span,) = tracer.spans
    assert span.attrs.get("ate_env.timed_out") is True
    assert "ate_env.exit_code" not in span.attrs
    assert span.errors == (["command timed out"] if check else [])
    assert span.exception is None


@pytest.mark.asyncio
async def test_issue18_concurrent_short_and_long_timeout_exec_async(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #18: a short-timeout first exec_async caller does not starve a concurrent
    long-timeout caller sharing the readiness probe, both when the shared probe runs with
    default_timeout_s and when a shorter shared probe returns timed_out=True."""
    import asyncio
    import time

    from ate_env_rl.errors import CommandTimeoutError
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.types import ExecResult

    monkeypatch.setenv("ENV_BENCH_MODE", "measure")
    metrics.reset_recorded_metrics()

    # Case 1: default_timeout_s=120s, wake takes 0.15s; short caller (0.05s) fails,
    # long caller (10.0s) shares the single probe and succeeds.
    probe_started = asyncio.Event()
    probe_calls = 0

    class _Wake150msRuntime:
        async def exec_async(self, command, cwd="", env=None, timeout_s=None):
            nonlocal probe_calls
            if command == "true":
                probe_calls += 1
                probe_started.set()
                await asyncio.sleep(0.15)
                return ExecResult(exit_code=0, stdout="", stderr="", duration_s=0.15)
            return ExecResult(exit_code=0, stdout=f"ran:{command}", stderr="", duration_s=0.001)

    h1 = SandboxHandle(
        sandbox_id="sb-short-long-1",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_Wake150msRuntime(),  # type: ignore[arg-type]
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )

    short_task = asyncio.create_task(h1.exec_async("cmd1", timeout_s=0.05))
    await asyncio.wait_for(probe_started.wait(), timeout=2.0)
    long_task = asyncio.create_task(h1.exec_async("cmd2", timeout_s=10.0))

    with pytest.raises(CommandTimeoutError):
        await short_task
    long_res = await long_task
    assert long_res.stdout == "ran:cmd2"
    assert probe_calls == 1

    # Case 2: shared probe itself returns timed_out=True (e.g. default_timeout_s=0.04s)
    # while long caller still has remaining > 0; long caller retries and succeeds.
    probe_started_2 = asyncio.Event()
    probe_calls_2 = 0

    class _ShortSharedThenOkRuntime:
        async def exec_async(self, command, cwd="", env=None, timeout_s=None):
            nonlocal probe_calls_2
            if command == "true":
                probe_calls_2 += 1
                probe_started_2.set()
                if probe_calls_2 == 1:
                    await asyncio.sleep(0.04)
                    return ExecResult(
                        exit_code=None, stdout="", stderr="", duration_s=0.04, timed_out=True
                    )
                await asyncio.sleep(0.02)
                return ExecResult(exit_code=0, stdout="", stderr="", duration_s=0.02)
            return ExecResult(exit_code=0, stdout=f"ran:{command}", stderr="", duration_s=0.001)

    h2 = SandboxHandle(
        sandbox_id="sb-short-long-2",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_ShortSharedThenOkRuntime(),  # type: ignore[arg-type]
        default_timeout_s=0.04,
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )

    short_task_2 = asyncio.create_task(h2.exec_async("cmd1", timeout_s=0.04))
    await asyncio.wait_for(probe_started_2.wait(), timeout=2.0)
    long_task_2 = asyncio.create_task(h2.exec_async("cmd2", timeout_s=10.0))

    with pytest.raises(CommandTimeoutError):
        await short_task_2
    long_res_2 = await long_task_2
    assert long_res_2.stdout == "ran:cmd2"
    assert probe_calls_2 == 2


@pytest.mark.asyncio
async def test_issue18_async_probe_catches_distinct_asyncio_timeout_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #18 (Python 3.10 compat): _ensure_ready_for_ttfi_async catches asyncio.TimeoutError
    even when it is a distinct Exception subclass (not a subclass of built-in TimeoutError),
    raising CommandTimeoutError classified as (tier2_policy, command_timeout)."""
    import asyncio
    import time

    from ate_env_rl.errors import CommandTimeoutError
    from ate_env_rl.faults import classify_fault
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.types import ExecResult

    monkeypatch.setenv("ENV_BENCH_MODE", "measure")
    metrics.reset_recorded_metrics()

    class _Py310AsyncioTimeoutError(Exception):
        pass

    assert not issubclass(_Py310AsyncioTimeoutError, TimeoutError)

    async def _raising_wait_for(awaitable, timeout):
        # Close coroutine/future cleanly if needed before raising.
        if hasattr(awaitable, "cancel"):
            awaitable.cancel()
        raise _Py310AsyncioTimeoutError()

    monkeypatch.setattr(asyncio, "TimeoutError", _Py310AsyncioTimeoutError)
    monkeypatch.setattr(asyncio, "wait_for", _raising_wait_for)

    fault_records: list[tuple[str, str, str]] = []
    orig_fault = metrics.record_client_fault

    def spy_fault(op, exc, phase):
        tier, category = classify_fault(exc, phase)
        fault_records.append((op, tier, category))
        return orig_fault(op, exc, phase)

    monkeypatch.setattr(metrics, "record_client_fault", spy_fault)

    class _HangingRuntime:
        async def exec_async(self, command, cwd="", env=None, timeout_s=None):
            await asyncio.sleep(10.0)
            return ExecResult(exit_code=0, stdout="", stderr="", duration_s=10.0)

    tracer = _RecordingTracer()
    h = SandboxHandle(
        sandbox_id="sb-py310-to",
        endpoint="http://fake",
        task=None,
        run_id="run-18",
        backend=None,  # type: ignore[arg-type]
        runtime=_HangingRuntime(),  # type: ignore[arg-type]
        tracer=tracer,
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )

    with pytest.raises(CommandTimeoutError) as exc_info:
        await h.exec_async("echo hi", timeout_s=5.0)
    assert exc_info.value.result is not None
    assert exc_info.value.result.timed_out is True
    assert tracer.spans[0].attrs.get("ate_env.timed_out") is True
    assert fault_records == [("exec", "tier2_policy", "command_timeout")]


def test_ddsketch_quantiles_and_merge_ac28() -> None:
    """AC-28.1, AC-28.4: DDSketch achieves <=1% relative error, merges across workers, and is exported."""
    from ate_env_rl import telemetry

    assert telemetry.DDSketch is metrics.DDSketch
    assert telemetry.write_metrics_summary is metrics.write_metrics_summary
    assert telemetry.merge_metrics_summaries is metrics.merge_metrics_summaries

    w1 = metrics.DDSketch()
    w2 = metrics.DDSketch()
    # All observations sit inside the (0.5, 1.0] Prometheus bucket; true p50 is 0.52s, p95 is 0.96s.
    for _ in range(60):
        w1.add(0.52)
    for _ in range(40):
        w2.add(0.96)
    w1.add(0.0)  # zero bin handling

    merged = w1.copy()
    merged.merge(w2)
    assert merged.count == 101
    p50 = merged.quantile(0.50, min_val=0.0, max_val=0.96)
    p95 = merged.quantile(0.95, min_val=0.0, max_val=0.96)
    assert p50 is not None and abs(p50 - 0.52) / 0.52 <= 0.01
    assert p95 is not None and abs(p95 - 0.96) / 0.96 <= 0.01

    # Round-trip serialization preserves counts and quantiles.
    restored = metrics.DDSketch.from_dict(merged.to_dict())
    assert restored.count == merged.count
    assert restored.quantile(0.50) == merged.quantile(0.50)


def test_ddsketch_edge_cases_and_validation_ac28() -> None:
    """AC-28.1, AC-28.4: extreme parameters, overflow, NaN q, duplicate keys, mismatched merges, Go fixture."""
    import math

    # Invalid alpha / min_value rejected in __init__.
    for bad_kwargs in (
        {"alpha": 0.0},
        {"alpha": 1.0},
        {"alpha": 1e-17},
        {"alpha": float("nan")},
        {"alpha": float("inf")},
        {"min_value": 0.0},
        {"min_value": -1.0},
        {"min_value": float("nan")},
        {"min_value": float("inf")},
    ):
        with pytest.raises(ValueError):
            metrics.DDSketch(**bad_kwargs)

    # Extreme finite values and huge bin indices stay finite without OverflowError.
    sk = metrics.DDSketch()
    sk.add(1e308)
    q_big = sk.quantile(0.5)
    assert q_big is not None and math.isfinite(q_big)

    sk_max = metrics.DDSketch()
    sk_max.add(sys.float_info.max)
    q_max = sk_max.quantile(0.5)
    assert q_max is not None and math.isfinite(q_max)

    sk_huge_bin = metrics.DDSketch.from_dict(
        {"alpha": 0.01, "min_value": 1e-9, "zero_count": 0, "bins": {"100000": 1}}
    )
    q_huge = sk_huge_bin.quantile(0.5)
    assert q_huge is not None and math.isfinite(q_huge)

    # Large weight=10**18 at q=1.0 returns last bin value (not 0.0).
    sk_heavy = metrics.DDSketch()
    sk_heavy.add(0.5, weight=10**18)
    q_one = sk_heavy.quantile(1.0)
    assert q_one is not None and abs(q_one - 0.5) / 0.5 <= 0.01

    # NaN quantile returns None.
    assert sk_heavy.quantile(float("nan")) is None

    # from_dict sums duplicate integer keys ("1" and "01") and rejects negative/non-int keys.
    dup = metrics.DDSketch.from_dict(
        {"alpha": 0.01, "min_value": 1e-9, "zero_count": 0, "bins": {"1": 3, "01": 4}}
    )
    assert dup.count == 7 and dup.bins[1] == 7
    with pytest.raises(ValueError):
        metrics.DDSketch.from_dict({"alpha": 0.01, "min_value": 1e-9, "zero_count": -1, "bins": {}})
    with pytest.raises(ValueError):
        metrics.DDSketch.from_dict({"alpha": 0.01, "min_value": 1e-9, "bins": {"abc": 1}})
    with pytest.raises(ValueError):
        metrics.DDSketch.from_dict({"alpha": 0.01, "min_value": 1e-9, "bins": {"1": -2}})
    with pytest.raises(ValueError):
        metrics.DDSketch.from_dict({"alpha": None, "min_value": 1e-9})
    with pytest.raises(ValueError):
        metrics.DDSketch.from_dict({"alpha": 0.01, "min_value": True})
    with pytest.raises(ValueError):
        metrics.DDSketch.from_dict({"alpha": 0.01, "min_value": 1e-9, "zero_count": 1.0})
    with pytest.raises(ValueError):
        metrics.DDSketch.from_dict({"alpha": 0.01, "min_value": 1e-9, "bins": {"1": "5"}})
    with pytest.raises(ValueError):
        metrics.DDSketch.from_dict({"alpha": 0.01, "min_value": 1e-9, "bins": {"\u0662": 1}})
    huge_bin = metrics.DDSketch.from_dict({"alpha": 0.01, "min_value": 1e-9, "bins": {"9" * 401: 1}})
    assert huge_bin.quantile(0.50) == sys.float_info.max

    # Mismatched (alpha, min_value) merges fail loudly (including 1e-13 vs 2e-13).
    a = metrics.DDSketch(alpha=0.01, min_value=1e-9)
    b = metrics.DDSketch(alpha=0.05, min_value=1e-9)
    a.add(0.5)
    b.add(0.5)
    with pytest.raises(ValueError, match="different parameters"):
        a.merge(b)

    c = metrics.DDSketch(alpha=0.01, min_value=1e-13)
    d = metrics.DDSketch(alpha=0.01, min_value=2e-13)
    with pytest.raises(ValueError, match="different parameters"):
        c.merge(d)

    # Go-to-Python fixture: Go DDSketch after Add() serializes alpha=0.01, min_value=1e-9.
    go_marshaled = {
        "alpha": 0.01,
        "min_value": 1e-09,
        "zero_count": 0,
        "bins": {"-2": 40, "-32": 60},
    }
    from_go = metrics.DDSketch.from_dict(go_marshaled)
    assert from_go.count == 100
    assert abs((from_go.quantile(0.50) or 0.0) - 0.52) / 0.52 <= 0.01
    assert abs((from_go.quantile(0.95) or 0.0) - 0.96) / 0.96 <= 0.01


def test_observe_ignores_non_finite_and_writes_strict_json_ac28(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AC-28.1: non-finite observations are ignored and metrics-summary.json uses strict JSON."""
    import json

    monkeypatch.setenv("ENV_BENCH_MODE", "measure")
    monkeypatch.setattr(metrics, "_ENABLED", False)
    metrics.reset_recorded_metrics()

    metrics.observe("exec", float("inf"))
    metrics.observe("exec", float("-inf"))
    metrics.observe("exec", float("nan"))
    metrics.observe_subphase("ttfi", float("inf"), source="cold_create")
    metrics.observe_subphase("ttfi", float("nan"), source="cold_create")
    assert metrics.get_recorded_summary() == {"ops": {}, "subphases": {}}

    metrics.observe("exec", 0.42)
    metrics.observe("exec", float("inf"))
    out = metrics.write_metrics_summary(tmp_path / "metrics-summary.json", run_id="run-finite")
    assert out is not None
    raw = out.read_text(encoding="utf-8")
    assert "Infinity" not in raw and "NaN" not in raw
    parsed = json.loads(raw)
    assert parsed["ops"]["exec"]["count"] == 1
    assert parsed["ops"]["exec"]["max_s"] == pytest.approx(0.42)
    metrics.reset_recorded_metrics()


def test_write_metrics_summary_worker_id_traversal_and_mode_ac28(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AC-28.1: reject path traversal/slashes in worker_id (SL-22) and set 0o644 & ~umask mode."""
    monkeypatch.setenv("ENV_BENCH_MODE", "measure")
    monkeypatch.setattr(metrics, "_ENABLED", False)
    metrics.reset_recorded_metrics()
    metrics.observe("exec", 0.25)

    sub = tmp_path / "sub"
    sub.mkdir()
    for bad_wid in ("x/../../escaped", "pod/0", "pod\\0", "..", ".", "a/../b", "   ", "\t"):
        with pytest.raises(ValueError, match="worker_id"):
            metrics.write_metrics_summary(sub, worker_id=bad_wid)
    assert list(sub.iterdir()) == []
    assert not (tmp_path / "escaped.json").exists()

    import os

    for mask in (0o022, 0o027, 0o077):
        old_mask = os.umask(mask)
        try:
            p = metrics.write_metrics_summary(sub, worker_id=f"worker-{mask:o}", run_id="run-mode")
        finally:
            os.umask(old_mask)
        assert p == sub / f"metrics-summary-worker-{mask:o}.json"
        mode = p.stat().st_mode & 0o777
        assert mode == (0o644 & ~mask)
    metrics.reset_recorded_metrics()


def test_write_and_merge_metrics_summary_no_extra_prom_series_ac28(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AC-28.1, AC-28.4: write_metrics_summary writes mergeable DDSketches without adding Prometheus series."""
    import json

    monkeypatch.setenv("ENV_BENCH_MODE", "measure")
    monkeypatch.setattr(metrics, "_ENABLED", False)

    # Worker 0
    metrics.reset_recorded_metrics()
    for _ in range(60):
        metrics.observe("exec", 0.52)
    for _ in range(10):
        metrics.observe_subphase("ttfi", 0.65, source="cold_create")
    p0 = metrics.write_metrics_summary(tmp_path, worker_id="w0", run_id="run-22")
    assert p0 == tmp_path / "metrics-summary-w0.json"
    assert p0.exists()

    # Worker 1 via ENV_BENCH_METRICS_SUMMARY_PATH
    metrics.reset_recorded_metrics()
    for _ in range(40):
        metrics.observe("exec", 0.96)
    for _ in range(10):
        metrics.observe_subphase("ttfi", 0.12, source="warm_pool")
    monkeypatch.setenv("ENV_BENCH_METRICS_SUMMARY_PATH", str(tmp_path / "metrics-summary-w1.json"))
    p1 = metrics.write_metrics_summary(worker_id="w1", run_id="run-22")
    assert p1 == tmp_path / "metrics-summary-w1.json"
    assert p1.exists()

    # Prometheus text output must not emit any sketch/quantile series.
    prom_text = metrics.render_prometheus()
    assert "sketch" not in prom_text
    assert "quantile" not in prom_text

    # Merging the two worker summaries yields combined quantiles.
    s0 = json.loads(p0.read_text(encoding="utf-8"))
    s1 = json.loads(p1.read_text(encoding="utf-8"))
    merged = metrics.merge_metrics_summaries([s0, s1])
    assert merged["run_id"] == "run-22"
    exec_entry = merged["ops"]["exec"]
    assert exec_entry["count"] == 100
    assert exec_entry["min_s"] == pytest.approx(0.52)
    assert exec_entry["max_s"] == pytest.approx(0.96)
    assert abs(exec_entry["p50_s"] - 0.52) / 0.52 <= 0.01
    assert abs(exec_entry["p95_s"] - 0.96) / 0.96 <= 0.01

    # Partial-sketch merge drops sketch/quantiles rather than skewing p95.
    w_no_sketch = {
        "schema_version": "v1",
        "run_id": "run-22",
        "worker_id": "w2",
        "ops": {"exec": {"count": 1000, "ok": 1000, "error": 0, "sum_s": 5000.0, "min_s": 5.0, "max_s": 5.0}},
    }
    partial = metrics.merge_metrics_summaries([s0, w_no_sketch])
    assert partial["ops"]["exec"]["count"] == 1060
    assert "sketch" not in partial["ops"]["exec"]
    assert "p95_s" not in partial["ops"]["exec"]

    # Metadata validation rejects duplicate worker_id, mismatched run_id, unknown schema_version.
    with pytest.raises(ValueError, match="duplicate worker_id"):
        metrics.merge_metrics_summaries([s0, s0])
    s_other_run = dict(s1, run_id="run-other")
    with pytest.raises(ValueError, match="mismatched run_id"):
        metrics.merge_metrics_summaries([s0, s_other_run])
    s_bad_ver = dict(s1, schema_version="v99")
    with pytest.raises(ValueError, match="schema_version"):
        metrics.merge_metrics_summaries([s0, s_bad_ver])
    for bad_sv in (None, ""):
        with pytest.raises(ValueError, match="schema_version"):
            metrics.merge_metrics_summaries([dict(s1, schema_version=bad_sv)])
    s_no_sv = {k: v for k, v in s1.items() if k != "schema_version"}
    with pytest.raises(ValueError, match="schema_version"):
        metrics.merge_metrics_summaries([s_no_sv])

    # Reject error > count, min_s > max_s, sum_s overflow, and skip count=0 bounds & clear partial min_s.
    with pytest.raises(ValueError, match="exceeds count"):
        metrics.merge_metrics_summaries([{"schema_version": "v1", "ops": {"exec": {"count": 1, "error": 2, "sum_s": 1.0, "max_s": 1.0}}}])
    with pytest.raises(ValueError, match="min_s"):
        metrics.merge_metrics_summaries([{"schema_version": "v1", "ops": {"exec": {"count": 1, "sum_s": 1.0, "min_s": 5.0, "max_s": 1.0}}}])
    with pytest.raises(ValueError, match="overflow"):
        metrics.merge_metrics_summaries([{"schema_version": "v1", "ops": {"exec": {"count": 1, "sum_s": 10**400, "max_s": 1.0}}}])
    with pytest.raises(ValueError, match="overflow"):
        metrics.merge_metrics_summaries([
            {"schema_version": "v1", "ops": {"exec": {"count": 1, "sum_s": 1e308, "max_s": 1.0}}},
            {"schema_version": "v1", "ops": {"exec": {"count": 1, "sum_s": 1e308, "max_s": 1.0}}},
        ])
    m_zero = metrics.merge_metrics_summaries([
        {"schema_version": "v1", "ops": {"exec": {"count": 0, "sum_s": 0.0, "min_s": 0.0, "max_s": 999.0}}},
        s0,
    ])
    assert m_zero["ops"]["exec"]["max_s"] == pytest.approx(0.52)
    assert m_zero["ops"]["exec"]["min_s"] == pytest.approx(0.52)
    s0_no_min = json.loads(p0.read_text(encoding="utf-8"))
    del s0_no_min["ops"]["exec"]["min_s"]
    s0_no_min["worker_id"] = "w-nomin"
    m_part_min = metrics.merge_metrics_summaries([s0, s0_no_min])
    assert m_part_min["ops"]["exec"]["min_s"] is None

    # Order-independent validation: incomplete entry BEFORE mismatched alpha or malformed sketch must still fail!
    sk_a = metrics.DDSketch(alpha=0.01, min_value=1e-9)
    sk_a.add(0.4)
    sk_b = metrics.DDSketch(alpha=0.02, min_value=1e-9)
    sk_b.add(0.4)
    with pytest.raises(ValueError, match="different parameters"):
        metrics.merge_metrics_summaries([
            {"schema_version": "v1", "worker_id": "n0", "ops": {"exec": {"count": 1, "sum_s": 0.4, "max_s": 0.4}}},
            {"schema_version": "v1", "worker_id": "n1", "ops": {"exec": {"count": 1, "sum_s": 0.4, "max_s": 0.4, "sketch": sk_a.to_dict()}}},
            {"schema_version": "v1", "worker_id": "n2", "ops": {"exec": {"count": 1, "sum_s": 0.4, "max_s": 0.4, "sketch": sk_b.to_dict()}}},
        ])
    with pytest.raises(ValueError, match="zero_count"):
        metrics.merge_metrics_summaries([
            {"schema_version": "v1", "worker_id": "n0", "ops": {"exec": {"count": 1, "sum_s": 0.4, "max_s": 0.4}}},
            {"schema_version": "v1", "worker_id": "n1", "ops": {"exec": {"count": 1, "sum_s": 0.4, "max_s": 0.4, "sketch": {"alpha": 0.01, "min_value": 1e-9, "zero_count": -1, "bins": {}}}}},
        ])
    metrics.reset_recorded_metrics()


def test_observer_run_writes_metrics_summary_ac28(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AC-28.2: Observer.run writes metrics-summary*.json in measure mode when configured."""
    import json

    from ate_env_rl import FleetConfig, SandboxFleet, Task
    from ate_env_rl.telemetry import clear_bench_context, set_bench_context

    monkeypatch.setenv("ENV_BENCH_MODE", "measure")
    monkeypatch.setenv("ENV_BENCH_METRICS_SUMMARY_PATH", str(tmp_path))
    monkeypatch.setattr(metrics, "_ENABLED", False)
    metrics.reset_recorded_metrics()
    set_bench_context(run_id="run-obs-28", worker="obs-w0")
    try:
        fleet = SandboxFleet(FleetConfig(backend="mock", strategy="none"))
        fleet.load_tasks([Task(id="t1", image="img")])
        fleet.run(lambda _task, handle: handle.exec("echo ok", check=False), concurrency=1)
    finally:
        clear_bench_context()

    summary_path = tmp_path / "metrics-summary-obs-w0.json"
    assert summary_path.exists()
    data = json.loads(summary_path.read_text(encoding="utf-8"))
    assert data["schema_version"] == "v1"
    assert data["run_id"] == "run-obs-28"
    assert data["worker_id"] == "obs-w0"
    assert data["ops"]["exec"]["count"] >= 1
    assert "sketch" in data["ops"]["exec"]
    metrics.reset_recorded_metrics()


def test_ac28_merge_missing_max_s_and_fractional_counts(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    sk_fast = metrics.DDSketch()
    sk_slow = metrics.DDSketch()
    for _ in range(100):
        sk_fast.add(0.25)
        sk_slow.add(2.0)

    # Mixed workers where worker 2 omits max_s MUST fail closed instead of clamping P99 to 0.25s!
    with pytest.raises(ValueError, match="missing max_s"):
        metrics.merge_metrics_summaries(
            [
                {
                    "schema_version": "v1",
                    "run_id": "r1",
                    "worker_id": "w0",
                    "ops": {"exec": {"count": 100, "ok": 100, "sum_s": 25.0, "max_s": 0.25, "sketch": sk_fast.to_dict()}},
                },
                {
                    "schema_version": "v1",
                    "run_id": "r1",
                    "worker_id": "w1",
                    "ops": {"exec": {"count": 100, "ok": 100, "sum_s": 200.0, "sketch": sk_slow.to_dict()}},
                },
            ]
        )

    # Subphase missing max_s with count > 0 also rejected.
    with pytest.raises(ValueError, match="missing max_s"):
        metrics.merge_metrics_summaries(
            [
                {
                    "schema_version": "v1",
                    "subphases": {"slot_wait:direct": {"count": 1, "ok": 1, "sum_s": 2.0, "sketch": sk_slow.to_dict()}},
                }
            ]
        )

    with pytest.raises(ValueError, match="integer"):
        metrics.DDSketch.from_dict({"alpha": 0.01, "min_value": 1e-9, "zero_count": 0, "bins": {"1": 1.5}})
    with pytest.raises(ValueError, match="integer"):
        metrics.merge_metrics_summaries(
            [{"schema_version": "v1", "ops": {"exec": {"count": 1.5, "ok": 1, "sum_s": 1.0, "max_s": 1.0}}}]
        )

    # Optional-Prometheus-absent path: ENV_BENCH_METRICS_SUMMARY_PATH alone without ENV_BENCH_MODE still records!
    monkeypatch.delenv("ENV_BENCH_MODE", raising=False)
    monkeypatch.setenv("ENV_BENCH_METRICS_SUMMARY_PATH", str(tmp_path / "prom_absent.json"))
    monkeypatch.setattr(metrics, "_ENABLED", False)
    monkeypatch.setattr(metrics, "_load_prom", lambda: None)
    metrics.reset_recorded_metrics()
    metrics.observe("exec", 1.5, "ok")
    snap = metrics.get_recorded_summary()
    assert snap["ops"]["exec"]["count"] == 1
    assert snap["ops"]["exec"]["p99_s"] > 1.4
    metrics.reset_recorded_metrics()
