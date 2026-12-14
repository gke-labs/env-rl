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
