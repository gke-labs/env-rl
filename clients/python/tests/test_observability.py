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

"""RunReport, Observer, Prometheus registration and label cardinality.

Prometheus tests skip cleanly in a venv without the metrics extra.
"""

from __future__ import annotations

import concurrent.futures
import importlib
import json
import logging
import math
import re
import subprocess
import sys
import textwrap
import urllib.request

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from ate_env_rl import AsyncSandboxFleet, FleetConfig, SandboxFleet, Task, observability
from ate_env_rl.config import ObservabilityConfig, ValidationError
from ate_env_rl.observability import Observer, RunReport, repo_family, serve_metrics
from ate_env_rl.telemetry import metrics as client_metrics

REPORT_KEYS = {
    "strategy", "total_s", "phases", "claims", "tasks_ok", "tasks_err", "release_errors",
    "warm_replicas_total", "warm_replicas_peak", "environment", "fault_classification", "ttl",
}
MOCK_RUN_PHASES = {
    "preflight", "plan", "ensure_template", "warm_pool", "acquire", "process", "release",
    "teardown",
}


def _mock_fleet(strategy="sliding", n_tasks=8, images=2, **kw):
    fleet = SandboxFleet(FleetConfig(backend="mock", strategy=strategy, batch_size=2,
                                     max_warmpool_replicas=2, **kw))
    fleet.load_tasks([
        Task(id=f"t{i}", image=f"sweb.eval.x86_64.repo{i % images}__repo{i % images}-1:latest")
        for i in range(n_tasks)
    ])
    return fleet


# --- config ---------------------------------------------------------------- #


def test_observability_config_defaults_and_validation():
    cfg = ObservabilityConfig()
    assert (cfg.enable_metrics, cfg.enable_tracing, cfg.trace_service_name, cfg.target_rate) == (
        None, False, "ate-env-fleet", 0.02)
    with pytest.raises(ValidationError, match="metrics_port"):
        ObservabilityConfig(metrics_port=1)
    with pytest.raises(ValidationError):
        ObservabilityConfig(enable_metrics="yes")
    fc = FleetConfig.from_dict({"observability": {"enable_metrics": False}})
    assert fc.observability == ObservabilityConfig(enable_metrics=False)
    assert fc.to_dict()["observability"] == {
        "enable_metrics": False,
        "enable_tracing": False,
        "trace_service_name": "ate-env-fleet",
        "target_rate": 0.02,
    }
    json.dumps(fc.to_dict())
    assert FleetConfig.from_dict(fc.to_dict()) == fc


# --- RunReport (AC-7) ------------------------------------------------------ #


def test_report_shape_and_summary_order():
    rep = RunReport("naive")
    for name in ("teardown", "custom", "process", "preflight", "release", "acquire",
                 "warm_pool", "plan", "ensure_template", "recycle"):
        rep.add_phase(name, 0.5)
    rep.add_phase("process", 1.5)
    rep.add_task("ok")
    rep.add_task("error")
    rep.add_claim()
    rep.total_s = 3.21
    d = rep.to_dict()
    assert set(d) == REPORT_KEYS
    assert d["phases"]["process"] == {"count": 2, "total_s": 2.0, "max_s": 1.5}
    assert (d["claims"], d["tasks_ok"], d["tasks_err"]) == (1, 1, 1)
    rows = [line.split()[0] for line in rep.summary().splitlines()[1:]
            if line.strip() and not line.strip().startswith(("-", "claims=", "faults:"))]
    assert rows == ["preflight", "plan", "ensure_template", "warm_pool", "acquire", "process",
                    "recycle", "release", "teardown", "custom", "TOTAL"]


@pytest.mark.parametrize("strategy", ["naive", "sliding", "pipelined"])
def test_report_after_mock_run(strategy):
    fleet = _mock_fleet(strategy, observability=ObservabilityConfig(enable_metrics=False))
    results = fleet.run(lambda task, handle: handle.exec("echo hi").exit_code, concurrency=4)
    assert results == [0] * 8
    rep = fleet.report
    assert rep is not None
    print("\n" + rep.summary())
    d = rep.to_dict()
    assert set(d) == REPORT_KEYS
    assert set(d["phases"]) == MOCK_RUN_PHASES
    for stats in d["phases"].values():
        assert set(stats) == {"count", "total_s", "max_s"}
    assert d["phases"]["process"]["count"] == 8
    assert d["phases"]["acquire"]["count"] == 8
    assert d["phases"]["ensure_template"]["count"] == 2
    assert (d["claims"], d["tasks_ok"], d["tasks_err"]) == (8, 8, 0)
    assert d["warm_replicas_total"] == 4 and d["warm_replicas_peak"] >= 2
    assert d["strategy"] == strategy
    assert d["environment"]["mock"]["tasks"] == 8
    assert "TOTAL" in rep.summary()


def test_report_counts_errors_and_phase_status():
    fleet = _mock_fleet("none", n_tasks=4, observability=ObservabilityConfig(enable_metrics=False))

    def process(task, handle):
        if task.id in ("t1", "t3"):
            raise RuntimeError("boom")
        return "ok"

    results = fleet.run(process, concurrency=2)
    assert [isinstance(r, RuntimeError) for r in results] == [False, True, False, True]
    assert (fleet.report.tasks_ok, fleet.report.tasks_err) == (2, 2)
    assert fleet.report.phases["process"][0] == 4


def test_report_write(tmp_path):
    fleet = _mock_fleet("naive", n_tasks=3, observability=ObservabilityConfig(enable_metrics=False))
    fleet.run(lambda task, handle: None)
    base = fleet.report.write(tmp_path / "reports")
    txt = base.with_name(base.name + ".txt")
    js = base.with_name(base.name + ".json")
    assert base.name.startswith("naive_3tasks_") and len(base.name.split("_")[-1]) == 15
    assert txt.read_text().startswith("── Run report (strategy=naive) ──")
    assert set(json.loads(js.read_text())) == REPORT_KEYS


async def test_report_async_fleet_parity():
    fleet = AsyncSandboxFleet(FleetConfig(backend="mock", strategy="naive",
                                          observability=ObservabilityConfig(enable_metrics=False)))
    fleet.load_tasks([Task(id=f"t{i}", image="img") for i in range(5)])

    async def process(task, handle):
        return (await handle.exec_async("echo hi")).exit_code

    assert await fleet.run(process) == [0] * 5
    d = fleet.report.to_dict()
    assert {"acquire", "process", "release", "ensure_template"} <= set(d["phases"])
    assert (d["claims"], d["tasks_ok"]) == (5, 5)


def test_report_phases_outside_run_are_not_counted():
    fleet = _mock_fleet("naive", n_tasks=2, observability=ObservabilityConfig(enable_metrics=False))
    fleet.run(lambda task, handle: None)
    before = fleet.report.to_dict()
    fleet.close()  # a teardown after the run does not change the finished report
    assert fleet.report.to_dict() == before


def test_report_summary_order_has_reap():
    rep = RunReport("naive")
    for name in ("teardown", "reap", "release"):
        rep.add_phase(name, 0.5)
    rows = [line.split()[0] for line in rep.summary().splitlines()[1:]
            if line.strip() and not line.strip().startswith(("-", "claims=", "faults:"))]
    assert rows == ["release", "reap", "teardown", "TOTAL"]


def test_report_clamps_negative_phase_duration():
    """P-8: a negative duration counts as 0, so 0 <= max_s <= total_s <= count * max_s."""
    rep = RunReport("naive")
    rep.add_phase("acquire", 2.0)
    rep.add_phase("acquire", -5.0)
    count, total, mx = rep.phases["acquire"]
    assert (count, total, mx) == (2, 2.0, 2.0)
    assert 0 <= mx <= total <= count * mx
    assert rep.to_dict()["phases"]["acquire"] == {"count": 2, "total_s": 2.0, "max_s": 2.0}
    rep.add_phase("plan", -1.0)
    assert rep.phases["plan"] == [1, 0.0, 0.0]


def test_report_phase_bounds_hold_in_to_dict_for_short_phases():
    """AC-7: the rounded phase stats keep 0 <= max_s <= total_s <= count * max_s.

    Rounded separately, 3 phases of 0.004 s gave total_s 0.01 and max_s 0.0.
    """
    rep = RunReport("naive")
    for _ in range(3):
        rep.add_phase("acquire", 0.004)
    rep.add_phase("plan", 0.004)
    phases = rep.to_dict()["phases"]
    for p in phases.values():
        assert 0 <= p["max_s"] <= p["total_s"] <= p["count"] * p["max_s"], p
    assert phases["acquire"] == {"count": 3, "total_s": 0.01, "max_s": 0.01}
    assert phases["plan"] == {"count": 1, "total_s": 0.01, "max_s": 0.01}


def _summary_rows(text: str) -> dict[str, tuple[str, int, str]]:
    """Phase rows of summary(): name -> (total, n, max) as printed."""
    rows = {}
    for m in re.finditer(r"^  (\S+)\s+(\S+)s  \(n=(\d+), max=(\S+)s\)$", text, re.M):
        rows[m[1]] = (m[2], int(m[3]), m[4])
    return rows


def test_report_summary_rows_match_to_dict(tmp_path):
    """The .txt and .json from one write() show the same phase values.

    summary() formatted the raw stats, so 3 phases of 0.004 s printed
    max=0.00s next to "max_s": 0.01 in the JSON.
    """
    rep = RunReport("naive")
    for _ in range(3):
        rep.add_phase("acquire", 0.004)
    base = rep.write(tmp_path)
    txt = base.with_name(base.name + ".txt").read_text()
    js = json.loads(base.with_name(base.name + ".json").read_text())
    assert js["phases"]["acquire"] == {"count": 3, "total_s": 0.01, "max_s": 0.01}
    assert _summary_rows(txt) == {"acquire": ("0.01", 3, "0.01")}


def test_report_infinite_phase_duration_writes(tmp_path):
    """An infinite duration does not make to_dict() or write() raise (math.ceil(inf))."""
    rep = RunReport("naive")
    rep.add_phase("acquire", float("inf"))
    rep.add_phase("plan", 0.004)
    phases = rep.to_dict()["phases"]
    assert phases["acquire"] == {"count": 1, "total_s": float("inf"), "max_s": float("inf")}
    base = rep.write(tmp_path)
    js = json.loads(base.with_name(base.name + ".json").read_text())
    assert js["phases"]["acquire"]["max_s"] == float("inf")
    assert js["phases"]["plan"] == {"count": 1, "total_s": 0.01, "max_s": 0.01}
    assert _summary_rows(base.with_name(base.name + ".txt").read_text())["acquire"] == (
        "inf", 1, "inf"
    )


# Durations around the 0.01 s rounding step (where rounding total_s and max_s
# apart breaks the bound), negative ones (clamped) and the wide range of P-8.
# Runs of one duration on the 0.01 s grid reach total_s == count * max_s,
# where the float product can land just under the rounded total (3 * 0.29).
_durations = st.one_of(
    st.floats(0, 0.03),
    st.sampled_from([0.004, 0.005, 0.0049999, 0.0050001]),
    st.integers(0, 100).map(lambda k: k / 100),
    st.floats(-1e3, 1e4, allow_nan=False),
)
_phase_runs = st.tuples(
    st.sampled_from(["acquire", "process", "release", "reap", "teardown", "custom"]),
    _durations,
    st.integers(1, 5),
)


@settings(max_examples=300, deadline=None)
@given(st.lists(_phase_runs, max_size=20))
@example([("acquire", 0.004, 3)])  # #273: total_s 0.01, max_s 0.0
@example([("acquire", 0.29, 3)])  # 3 * 0.29 == 0.8699999999999999 < round(total_s) 0.87
def test_phase_stats_consistent(runs):
    """P-8: every phase keeps 0 <= max_s <= total_s <= count * max_s, raw and in to_dict()."""
    ops = [(name, dur) for name, dur, n in runs for _ in range(n)]
    rep = RunReport("naive")
    for name, dur in ops:
        rep.add_phase(name, dur)
    phases = rep.to_dict()["phases"]
    assert set(phases) == {name for name, _ in ops}
    for name, (count, total, mx) in rep.phases.items():
        assert count == sum(1 for n, _ in ops if n == name)
        assert 0 <= mx <= total <= count * mx * (1 + 1e-12)
        p = phases[name]
        assert p["count"] == count
        assert 0 <= p["max_s"] <= p["total_s"] <= p["count"] * p["max_s"], p
        # Rounding moves each value by less than 0.01 s.
        assert abs(p["max_s"] - mx) < 0.01 and abs(p["total_s"] - total) < 0.01 + 1e-9, (p, total, mx)
    # summary() prints the to_dict() values, so the .txt and .json agree.
    rows = _summary_rows(rep.summary())
    assert rows == {
        name: (f"{p['total_s']:.2f}", p["count"], f"{p['max_s']:.2f}") for name, p in phases.items()
    }


def test_report_task_done_clamps_negative_duration():
    obs = Observer(ObservabilityConfig(enable_metrics=False))
    with obs.run("naive") as rep:
        obs.task_done("mock", "fam", "ok", -5.0)
    assert (rep.tasks_ok, rep.tasks_err) == (1, 0)
    assert all(0 <= c[2] <= c[1] for c in rep.phases.values())


def test_report_task_done_negative_duration_observes_zero():
    _, reg = _custom_registry()
    obs = Observer(ObservabilityConfig(enable_metrics=True), registry=reg)
    with obs.run("naive") as rep:
        obs.task_done("mock", "fam", "ok", -5.0)
    assert rep.tasks_ok == 1
    labels = {"strategy": "naive", "backend": "mock", "family": "fam", "status": "ok"}
    assert reg.get_sample_value("ate_env_fleet_task_latency_seconds_count", labels) == 1
    assert reg.get_sample_value("ate_env_fleet_task_latency_seconds_sum", labels) == 0.0


def test_repo_family():
    assert repo_family("sweb.eval.x86_64.astropy__astropy-12907:latest") == "astropy"
    assert repo_family("docker.io/swebench/sweb.eval.x86_64.django_1776_django-11099:v1") == "django"
    assert repo_family(Task(id="1", image="x", metadata={"repo": "django/django"})) == "django"
    assert repo_family(Task(id="1", image="sweb.eval.arm64.sympy__sympy-1:latest")) == "sympy"
    assert repo_family("python:3.11") == "unknown"
    assert repo_family(None) == "unknown"


def test_observer_without_layers_is_report_only():
    obs = Observer(ObservabilityConfig(enable_metrics=False))
    assert obs.metrics is False and obs.tracer is None
    with obs.run("naive") as rep:
        with pytest.raises(ValueError):
            with obs.phase("acquire"):
                raise ValueError("x")
        obs.claim("mock")
        obs.claim("mock", "error")
        obs.warm_add("mock", 3)
        obs.warm_remove("mock", 2)
        obs.warm_add("mock", 1)
        obs.task_done("mock", "fam", "ok", 0.1)
    assert rep.phases["acquire"][0] == 1
    assert (rep.claims, rep.warm_total, rep.peak_warm, rep.tasks_ok) == (1, 4, 3, 1)
    obs.warm_reset()


def test_missing_metrics_extra_logs_one_warning(monkeypatch, caplog):
    monkeypatch.setattr(client_metrics, "_PROM", False)
    monkeypatch.setattr(client_metrics, "_MISSING_LOGGED", False)
    monkeypatch.setattr(observability, "_METRICS_READY", False)
    caplog.set_level(logging.WARNING)
    for _ in range(3):
        assert Observer(ObservabilityConfig(enable_metrics=True)).metrics is False
    fleet = _mock_fleet("naive", n_tasks=2)
    fleet.run(lambda task, handle: None)
    assert fleet.report.tasks_ok == 2
    warnings = [r for r in caplog.records if "metrics" in r.getMessage().lower()]
    assert len(warnings) == 1
    assert "ate-env-rl[metrics]" in warnings[0].getMessage()
    with pytest.raises(RuntimeError, match="metrics"):
        serve_metrics(0)


# --- Prometheus registry (AC-8) -------------------------------------------- #

FLEET_LABELS = {
    "ate_env_fleet_phase_latency_seconds": ("phase", "backend", "family", "strategy", "status"),
    "ate_env_fleet_task_latency_seconds": ("strategy", "backend", "family", "status"),
    "ate_env_fleet_run_latency_seconds": ("strategy", "status"),
    "ate_env_fleet_claims_total": ("backend", "status"),
    "ate_env_fleet_tasks_total": ("strategy", "status"),
    "ate_env_fleet_warm_replicas": ("backend",),
    "ate_env_fleet_release_failures_total": ("backend",),
    "ate_env_fleet_faults_total": ("strategy", "backend", "tier", "category"),
    "ate_env_fleet_ttl_late_renewals_total": ("backend",),
    "ate_env_fleet_ttl_lost_environments_total": ("backend", "state"),
}
CLIENT_FAMILIES = (
    "ate_env_client_acquire_seconds", "ate_env_client_exec_seconds",
    "ate_env_client_suspend_seconds", "ate_env_client_warm_claim_seconds",
    "ate_env_client_release_seconds",
)


def _collector(registry, name):
    reg = registry._names_to_collectors
    return reg.get(name) or reg.get(name.removesuffix("_total"))


def test_registry_untouched_at_import():
    pytest.importorskip("prometheus_client")
    code = textwrap.dedent(
        """
        import sys
        import prometheus_client
        before = set(prometheus_client.REGISTRY._names_to_collectors)
        import ate_env_rl, ate_env_rl.observability, ate_env_rl.telemetry, ate_env_rl.telemetry.metrics
        after = set(prometheus_client.REGISTRY._names_to_collectors)
        assert after == before, sorted(after - before)
        print("registered at import:", sorted(after - before))
        """
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert "registered at import: []" in out.stdout


def test_registry_import_does_not_load_prometheus():
    code = "import sys, ate_env_rl, ate_env_rl.observability; assert 'prometheus_client' not in sys.modules"
    subprocess.run([sys.executable, "-c", code], check=True)


def test_registry_observer_registers_documented_labels_once():
    prom = pytest.importorskip("prometheus_client")
    first = Observer(ObservabilityConfig(enable_metrics=True))
    assert first.metrics
    second = Observer(ObservabilityConfig(enable_metrics=True))
    assert second.metrics
    importlib.reload(observability)  # module reload re-registers through _metric
    third = observability.Observer(ObservabilityConfig(enable_metrics=True))
    assert third.metrics
    assert observability.PHASE_LATENCY is _collector(prom.REGISTRY, "ate_env_fleet_phase_latency_seconds")
    for name, labels in FLEET_LABELS.items():
        collector = _collector(prom.REGISTRY, name)
        assert collector is not None, name
        assert tuple(collector._labelnames) == labels, name


def test_registry_serve_metrics_answers():
    pytest.importorskip("prometheus_client")
    Observer(ObservabilityConfig(enable_metrics=True))
    server, thread = serve_metrics(port=0, addr="127.0.0.1")
    try:
        port = server.server_address[1]
        body = urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5).read().decode()
    finally:
        server.shutdown()
        server.server_close()
    assert "ate_env_fleet_phase_latency_seconds" in body


def test_registry_metrics_after_mock_run():
    prom = pytest.importorskip("prometheus_client")
    fleet = _mock_fleet("naive", n_tasks=4)
    fleet.run(lambda task, handle: handle.exec("echo hi").exit_code)

    def value(name, **labels):
        return prom.REGISTRY.get_sample_value(name, labels) or 0.0

    assert value("ate_env_fleet_phase_latency_seconds_count", phase="process", backend="mock",
                 family="repo0", strategy="naive", status="ok") >= 2
    assert value("ate_env_fleet_run_latency_seconds_count", strategy="naive", status="ok") >= 1
    assert value("ate_env_fleet_claims_total", backend="mock", status="ok") >= 4
    assert value("ate_env_fleet_tasks_total", strategy="naive", status="ok") >= 4
    assert value("ate_env_client_exec_seconds_count", status="ok") >= 4


# --- cardinality (AC-9) ---------------------------------------------------- #

FAMILIES = ("django", "astropy", "sympy", "requests", "flask")
FORBIDDEN_LABELS = {"env_id", "instance", "image", "run_id", "id", "env", "actor"}


_CARDINALITY_SCRIPT = textwrap.dedent(
    """
    import json
    import prometheus_client
    from ate_env_rl import FleetConfig, SandboxFleet, Task

    FAMILIES = ("django", "astropy", "sympy", "requests", "flask")
    images = [f"sweb.eval.x86_64.{FAMILIES[i % 5]}__{FAMILIES[i % 5]}-{1000 + i}:latest"
              for i in range(50)]
    tasks = [Task(id=f"instance-{i}", image=images[i % 50]) for i in range(200)]
    fleet = SandboxFleet(FleetConfig(backend="mock", strategy="sliding", batch_size=10,
                                     max_warmpool_replicas=2))
    fleet.load_tasks(tasks)
    env_ids = set()

    def process(task, handle):
        env_ids.add(handle.sandbox_id)
        return handle.exec("echo hi").exit_code

    assert fleet.run(process, concurrency=8) == [0] * 200
    samples = []
    for metric in prometheus_client.REGISTRY.collect():
        if metric.name.startswith(("ate_env_fleet_", "ate_env_client_")):
            samples += [[metric.name, s.labels] for s in metric.samples]
    print(json.dumps({
        "samples": samples,
        "env_ids": sorted(env_ids),
        "run_id": fleet.run_id,
        "task_ids": [t.id for t in tasks],
        "images": images,
    }))
    """
)


def test_cardinality_bounded_labels_over_many_images():
    pytest.importorskip("prometheus_client")
    out = subprocess.run([sys.executable, "-c", _CARDINALITY_SCRIPT],
                         capture_output=True, text=True, check=True)
    data = json.loads(out.stdout.strip().splitlines()[-1])
    assert data["samples"]
    families: set[str] = set()
    values: set[str] = set()
    for name, labels in data["samples"]:
        assert not (set(labels) & FORBIDDEN_LABELS), (name, labels)
        values.update(labels.values())
        if "family" in labels:
            families.add(labels["family"])
    # "-" is the placeholder for phases without a task (preflight, plan, teardown).
    assert families - {"-"} == set(FAMILIES)
    assert len(families - {"-"}) <= 5
    forbidden = (set(data["env_ids"]) | {data["run_id"]} | set(data["task_ids"])
                 | set(data["images"]))
    assert not (values & forbidden)
    assert not any(":" in v or "@" in v or "/" in v for v in values), values


def _family_of(repo):
    return repo_family(Task(id="1", image="x", metadata={"repo": repo}))


def test_cardinality_reserved_repo_names(monkeypatch):
    """P-3: a repo named other or unknown is not confused with the reserved values."""
    monkeypatch.setattr(observability, "_FAMILIES", set())
    assert _family_of("acme/other") == "other_repo"
    assert _family_of("acme/unknown") == "unknown_repo"
    assert _family_of("ACME/Other") == "other_repo"
    assert repo_family("sweb.eval.x86_64.unknown__unknown-1:latest") == "unknown_repo"
    assert repo_family("python:3.11") == "unknown"
    assert not ({"other", "unknown"} & observability._FAMILIES)
    assert observability._FAMILIES == {"other_repo", "unknown_repo"}


def test_cardinality_escaped_repo_names_stay_unique(monkeypatch):
    """P-3: a repo literally named other_repo does not share a label with repo other."""
    monkeypatch.setattr(observability, "_FAMILIES", set())
    repos = ["other", "other_repo", "other_repo_repo", "unknown", "unknown_repo"]
    labels = [_family_of(f"acme/{r}") for r in repos]
    assert labels == [
        "other_repo",
        "other_repo_repo",
        "other_repo_repo_repo",
        "unknown_repo",
        "unknown_repo_repo",
    ]
    assert len(set(labels)) == len(repos)
    # Names that only look similar are not escaped.
    assert _family_of("acme/other_repos") == "other_repos"
    assert _family_of("acme/my_other_repo") == "my_other_repo"


def test_cardinality_full_registry_only_new_families_get_other(monkeypatch):
    """P-1..P-3: past MAX_FAMILIES only new families are "other"; known ones keep their name."""
    monkeypatch.setattr(observability, "_FAMILIES", set())
    names = [f"fam{i}" for i in range(observability.MAX_FAMILIES)]
    assert [_family_of(f"org/{n}") for n in names] == names
    assert _family_of("org/newfam") == "other"
    assert _family_of("acme/other") == "other"  # other_repo is new, and the registry is full
    assert [_family_of(f"org/{n}") for n in names] == names
    assert observability._FAMILIES == set(names)

    # A reserved-name repo registered before the registry fills keeps its label.
    monkeypatch.setattr(observability, "_FAMILIES", set())
    assert _family_of("acme/other") == "other_repo"
    for n in names[1:]:
        _family_of(f"org/{n}")
    assert len(observability._FAMILIES) == observability.MAX_FAMILIES
    assert _family_of("acme/other") == "other_repo"
    assert _family_of("org/newfam") == "other"
    assert not ({"other", "unknown"} & observability._FAMILIES)

# --- PR #109 review findings ----------------------------------------------- #


def _custom_registry():
    prom = pytest.importorskip("prometheus_client")
    return prom, prom.CollectorRegistry()


def test_warm_gauge_adds_up_across_observers_and_resets_only_own_share():
    """Finding 1: two fleets with one backend label add up; a reset removes only its share."""
    _, reg = _custom_registry()
    a = Observer(ObservabilityConfig(enable_metrics=True), registry=reg)
    b = Observer(ObservabilityConfig(enable_metrics=True), registry=reg)

    def gauge():
        return reg.get_sample_value("ate_env_fleet_warm_replicas", {"backend": "substrate"})

    a.warm_add("substrate", 4)
    b.warm_add("substrate", 1)
    assert gauge() == 5
    a.warm_remove("substrate", 1)
    assert gauge() == 4
    b.warm_remove("substrate", 7)  # more than b holds: b only removes its own 1
    assert gauge() == 3
    b.warm_add("substrate", 2)
    a.warm_reset()  # a's 3 go; b's 2 stay
    assert gauge() == 2
    b.warm_reset()
    assert gauge() == 0


def test_family_label_is_capped(monkeypatch):
    """Finding 3: distinct families past MAX_FAMILIES are reported as "other"."""
    monkeypatch.setattr(observability, "MAX_FAMILIES", 3)
    monkeypatch.setattr(observability, "_FAMILIES", set())
    got = [repo_family(Task(id=str(i), image="x", metadata={"repo": f"org/repo{i}"}))
           for i in range(3000)]
    assert got[:3] == ["repo0", "repo1", "repo2"]
    assert set(got[3:]) == {"other"}
    assert repo_family(Task(id="a", image="x", metadata={"repo": "org/repo1"})) == "repo1"
    assert repo_family("python:3.11") == "unknown"  # does not use up the cap


def test_report_write_never_overwrites(tmp_path, monkeypatch):
    """Finding 4: two reports in the same second get distinct names."""
    import datetime as real_datetime

    class FrozenDatetime(real_datetime.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 10, 23, 12, 0, 0)

    monkeypatch.setattr(observability.datetime, "datetime", FrozenDatetime)
    first, second = RunReport("naive"), RunReport("naive")
    first.add_task("ok")
    second.add_task("error")
    a = first.write(tmp_path)
    b = second.write(tmp_path)
    assert a.name == "naive_1tasks_20261023-120000"
    assert b.name == "naive_1tasks_20261023-120000-1"
    assert json.loads(a.with_name(a.name + ".json").read_text())["tasks_ok"] == 1
    assert json.loads(b.with_name(b.name + ".json").read_text())["tasks_err"] == 1


async def test_async_report_holds_only_the_phases_inside_run():
    """Finding 5: under ``async with``, setup and teardown phases are not in the report."""
    fleet = AsyncSandboxFleet(FleetConfig(backend="mock", strategy="naive",
                                          observability=ObservabilityConfig(enable_metrics=False)))
    fleet.load_tasks([Task(id=f"t{i}", image="img") for i in range(2)])
    async with fleet:
        await fleet.run(lambda task, handle: None)
    phases = set(fleet.report.to_dict()["phases"])
    assert {"acquire", "process", "release"} <= phases
    assert not phases & {"preflight", "plan", "warm_pool", "teardown"}


def test_overlapping_runs_on_one_observer_raise():
    """Finding 6: a second run() while one is in progress raises; the first report is intact."""
    obs = Observer(ObservabilityConfig(enable_metrics=False))
    with obs.run("slow") as slow:
        with pytest.raises(RuntimeError, match="already in progress"):
            with obs.run("fast"):
                pass
        with obs.phase("process"):
            pass
    assert slow.phases["process"][0] == 1
    with obs.run("next") as nxt:  # the observer is free again
        pass
    assert nxt.strategy == "next"


async def test_overlapping_async_fleet_runs_raise():
    import asyncio

    fleet = AsyncSandboxFleet(FleetConfig(backend="mock", strategy="naive",
                                          observability=ObservabilityConfig(enable_metrics=False)))
    fleet.load_tasks([Task(id="t0", image="img")])
    gate = asyncio.Event()

    async def slow(task, handle):
        await gate.wait()

    first = asyncio.ensure_future(fleet.run(slow))
    await asyncio.sleep(0.05)
    with pytest.raises(RuntimeError, match="already in progress"):
        await fleet.run(slow)
    gate.set()
    await first
    assert fleet.report.tasks_ok == 1


def test_serve_metrics_custom_registry():
    """Findings 7 and 8: Observer and serve_metrics accept a registry."""
    prom, reg = _custom_registry()
    obs = Observer(ObservabilityConfig(enable_metrics=True), registry=reg)
    with obs.run("custom-reg-only"):
        with obs.phase("process", backend="mock", family="fam"):
            pass
    server, _thread = serve_metrics(port=0, addr="127.0.0.1", registry=reg)
    try:
        port = server.server_address[1]
        body = urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5).read().decode()
    finally:
        server.shutdown()
        server.server_close()
    assert 'ate_env_fleet_phase_latency_seconds_count{backend="mock",family="fam"' in body
    assert "ate_env_client_" not in body  # client histograms stay on the global registry
    assert prom.REGISTRY.get_sample_value(
        "ate_env_fleet_run_latency_seconds_count", {"strategy": "custom-reg-only", "status": "ok"}
    ) is None
    assert reg.get_sample_value(
        "ate_env_fleet_run_latency_seconds_count", {"strategy": "custom-reg-only", "status": "ok"}
    ) == 1


def test_metric_helper_checks_type_and_labels():
    """Finding 8: a reuse with another type or other labels is an error, not a silent reuse."""
    prom, reg = _custom_registry()
    m = client_metrics._metric(prom.Counter, "ate_env_test_typed_total", "t", ["a"], registry=reg)
    assert client_metrics._metric(prom.Counter, "ate_env_test_typed_total", "t", ["a"],
                                  registry=reg) is m
    with pytest.raises(ValueError, match="already exists"):
        client_metrics._metric(prom.Gauge, "ate_env_test_typed_total", "t", ["a"], registry=reg)
    with pytest.raises(ValueError, match="already exists"):
        client_metrics._metric(prom.Counter, "ate_env_test_typed_total", "t", ["b"], registry=reg)
    # The same name on another registry is another collector.
    other = prom.CollectorRegistry()
    assert client_metrics._metric(prom.Counter, "ate_env_test_typed_total", "t", ["a"],
                                  registry=other) is not m


def test_service_name_precedence_is_logged(caplog):
    """Finding 9: both tracing switches on logs which service name wins."""
    from ate_env_rl import TracerConfig

    caplog.set_level(logging.DEBUG, logger="ate_env_rl.fleet")
    SandboxFleet(FleetConfig(
        backend="mock",
        tracing=TracerConfig(enable_tracing=True, trace_service_name="trainer"),
        observability=ObservabilityConfig(enable_metrics=False, enable_tracing=True),
    ))
    msgs = [r.getMessage() for r in caplog.records if r.name == "ate_env_rl.fleet"]
    assert any("'ate-env-fleet'" in m and "'trainer'" in m for m in msgs), msgs


def test_default_metrics_without_extra_logs_info_not_warning(monkeypatch, caplog):
    """Finding 10: the default setting does not warn about an extra nobody asked for."""
    monkeypatch.setattr(client_metrics, "_PROM", False)
    monkeypatch.setattr(client_metrics, "_MISSING_LOGGED", False)
    monkeypatch.setattr(observability, "_METRICS_OFF_LOGGED", False)
    caplog.set_level(logging.INFO)
    for _ in range(2):
        assert Observer(ObservabilityConfig()).metrics is False
    records = [r for r in caplog.records if "metrics" in r.getMessage().lower()]
    assert [r.levelno for r in records] == [logging.INFO]


def test_shared_driver_logs_a_warning(caplog):
    """Finding 12: a second fleet on one driver warns that it takes over the events."""
    from ate_env_rl.backend.mock import MockBackendDriver

    driver = MockBackendDriver()
    cfg = FleetConfig(backend="mock", observability=ObservabilityConfig(enable_metrics=False))
    caplog.set_level(logging.WARNING, logger="ate_env_rl.fleet")
    first = SandboxFleet(cfg, driver=driver)
    assert not caplog.records
    second = SandboxFleet(cfg, driver=driver)
    assert driver.observer is second.observer and driver.observer is not first.observer
    assert any("already belongs to another fleet" in r.getMessage() for r in caplog.records)


async def test_async_run_releases_without_blocking_the_loop(monkeypatch):
    """Finding 13: AsyncSandboxFleet.run releases with release_async, never the sync release."""
    from ate_env_rl.handle import SandboxHandle

    def no_sync_release(self):
        raise AssertionError("sync release() called on the event loop")

    monkeypatch.setattr(SandboxHandle, "release", no_sync_release)
    fleet = AsyncSandboxFleet(FleetConfig(backend="mock", strategy="naive",
                                          observability=ObservabilityConfig(enable_metrics=False)))
    fleet.load_tasks([Task(id=f"t{i}", image="img") for i in range(3)])
    assert await fleet.run(lambda task, handle: 1) == [1, 1, 1]
    assert fleet.report.phases["release"][0] == 3


async def test_cancelled_phase_has_status_cancelled():
    """Finding 14: a cancelled phase is labeled cancelled, not error."""
    import asyncio

    _, reg = _custom_registry()
    obs = Observer(ObservabilityConfig(enable_metrics=True), registry=reg)

    async def straggler():
        with obs.phase("process", backend="mock", family="fam"):
            await asyncio.sleep(10)

    task = asyncio.ensure_future(straggler())
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    labels = {"phase": "process", "backend": "mock", "family": "fam", "strategy": "-"}
    assert reg.get_sample_value("ate_env_fleet_phase_latency_seconds_count",
                                {**labels, "status": "cancelled"}) == 1
    assert reg.get_sample_value("ate_env_fleet_phase_latency_seconds_count",
                                {**labels, "status": "error"}) is None


def test_cancelled_task_has_status_cancelled():
    """An interrupted task in process_parallel is labeled cancelled, not error."""
    from types import SimpleNamespace

    from ate_env_rl.strategies import process_parallel

    _, reg = _custom_registry()
    obs = Observer(ObservabilityConfig(enable_metrics=True), registry=reg)
    fleet = SimpleNamespace(observer=obs, backend_label="mock",
                            acquire=lambda task: object(), release=lambda handle: None)

    def interrupted(task, handle):
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        process_parallel(fleet, [Task(id="t0", image="img", metadata={"repo": "o/fam"})],
                         interrupted, concurrency=1)
    labels = {"strategy": "-", "backend": "mock", "family": "fam"}
    assert reg.get_sample_value("ate_env_fleet_tasks_total",
                                {"strategy": "-", "status": "cancelled"}) == 1
    assert reg.get_sample_value("ate_env_fleet_tasks_total",
                                {"strategy": "-", "status": "error"}) is None
    assert reg.get_sample_value("ate_env_fleet_task_latency_seconds_count",
                                {**labels, "status": "cancelled"}) == 1


async def test_cancelled_async_task_has_status_cancelled():
    """A straggler cancelled in AsyncSandboxFleet.run is labeled cancelled, not error."""
    import asyncio

    prom = pytest.importorskip("prometheus_client")
    get = prom.REGISTRY.get_sample_value

    def tasks_total(status):
        return get("ate_env_fleet_tasks_total", {"strategy": "naive", "status": status}) or 0.0

    before = {s: tasks_total(s) for s in ("cancelled", "error")}
    fleet = AsyncSandboxFleet(FleetConfig(backend="mock", strategy="naive",
                                          observability=ObservabilityConfig(enable_metrics=True)))
    fleet.load_tasks([Task(id="t0", image="img")])
    started = asyncio.Event()

    async def straggler(task, handle):
        started.set()
        await asyncio.sleep(10)

    run = asyncio.ensure_future(fleet.run(straggler))
    await asyncio.wait_for(started.wait(), timeout=5)
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run
    assert tasks_total("cancelled") == before["cancelled"] + 1
    assert tasks_total("error") == before["error"]


def test_registry_new_custom_registry_gets_its_own_collectors():
    """An Observer on a new registry records there, even when the id is reused."""
    import gc

    seen_ids = set()
    for _ in range(50):
        _, reg = _custom_registry()
        seen_ids.add(id(reg))
        obs = Observer(ObservabilityConfig(enable_metrics=True), registry=reg)
        obs.task_done("mock", "fam", "ok", 0.1)
        assert reg.get_sample_value("ate_env_fleet_tasks_total",
                                    {"strategy": "-", "status": "ok"}) == 1
        del obs, reg
        gc.collect()
    # CPython reuses the freed id almost every time, so the loop hit the reuse case.
    assert len(seen_ids) < 50


# --- Fault classification (AC-23, AC-24, AC-26) ---------------------------- #


FAULT_CLASSIFICATION_KEYS = {
    "all_rollouts",
    "infra_dropped",
    "tier1_dropped",
    "tier2_policy",
    "tier3_dropped",
    "infra_fault_rate",
    "target_rate",
    "meets_target",
    "categories",
}


def _with_cause(exc: BaseException, cause: BaseException) -> BaseException:
    exc.__cause__ = cause
    return exc


async def test_classify_fault_depends_on_phase_and_error_type_ac26():
    """AC-26.1..AC-26.3: every row of the 16-row table, plus handle/runtime wrapping."""
    import asyncio
    import concurrent.futures

    import grpc

    from ate_env_rl.backend.mock import MockBackendDriver
    from ate_env_rl.errors import (
        START_FAILURE_CRASHED,
        START_FAILURE_NO_CAPACITY,
        CommandExecutionError,
        CommandStartError,
        CommandTimeoutError,
        EnvError,
        FailedPreconditionError,
        InfrastructureError,
        InvalidArgumentError,
        NotFoundError,
        PermissionDeniedError,
        PreflightError,
        ProcessExitedError,
        RpcError,
        SandboxProtocolError,
        SandboxStartError,
        SandboxUnavailableError,
    )
    from ate_env_rl.faults import (
        DEFAULT_INFRA_FAULT_RATE_TARGET,
        PERMITTED_FAULT_PAIRS,
        classify_fault,
    )
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.runtime.substrate_env_client import SubstrateEnvClientRuntime
    from ate_env_rl.types import ExecResult

    assert DEFAULT_INFRA_FAULT_RATE_TARGET == 0.02
    assert len(PERMITTED_FAULT_PAIRS) == 13

    for bad_phase in (None, "", "after_episode", "teardown", 123, []):
        with pytest.raises(ValueError, match="phase"):
            classify_fault(RuntimeError("x"), bad_phase)  # type: ignore[arg-type]

    oom_res = ExecResult(exit_code=137, stdout="", stderr="", timed_out=False)
    nonzero_res = ExecResult(exit_code=2, stdout="", stderr="", timed_out=False)
    timed_out_res = ExecResult(exit_code=None, stdout="", stderr="", timed_out=True)

    # Rows 1-6 apply in both phases.
    any_phase_cases = [
        (asyncio.CancelledError(), ("tier2_policy", "nonzero_exit")),
        (KeyboardInterrupt(), ("tier2_policy", "nonzero_exit")),
        (CommandTimeoutError("t", result=timed_out_res), ("tier2_policy", "command_timeout")),
        (CommandTimeoutError("t"), ("tier2_policy", "command_timeout")),
        (CommandExecutionError("oom", result=oom_res), ("tier2_policy", "guest_oom")),
        (CommandExecutionError("fail", result=nonzero_res), ("tier2_policy", "nonzero_exit")),
        (CommandExecutionError("fail", result=None), ("tier2_policy", "nonzero_exit")),
        (CommandExecutionError("fail", result=timed_out_res), ("tier2_policy", "nonzero_exit")),
        (CommandStartError("no bin"), ("tier2_policy", "nonzero_exit")),
        (
            SandboxStartError("full", reason=START_FAILURE_NO_CAPACITY),
            ("tier1_before_episode", "no_capacity"),
        ),
    ]
    for exc, expected in any_phase_cases:
        assert classify_fault(exc, "before_episode") == expected
        assert classify_fault(exc, "during_episode") == expected
        assert expected in PERMITTED_FAULT_PAIRS

    # Rows 7-11 (before_episode).
    before_cases = [
        # Row 7: SandboxStartError (reason is None) wrapping timeout / deadline.
        (
            _with_cause(SandboxStartError("t"), TimeoutError("inner")),
            ("tier1_before_episode", "create_timeout"),
        ),
        (
            _with_cause(SandboxStartError("t"), asyncio.TimeoutError("inner")),
            ("tier1_before_episode", "create_timeout"),
        ),
        (
            _with_cause(SandboxStartError("t"), concurrent.futures.TimeoutError("inner")),
            ("tier1_before_episode", "create_timeout"),
        ),
        (
            _with_cause(
                SandboxStartError("t"), RpcError("inner", grpc.StatusCode.DEADLINE_EXCEEDED)
            ),
            ("tier1_before_episode", "create_timeout"),
        ),
        (
            SandboxStartError("t", status="grpc DEADLINE_EXCEEDED"),
            ("tier1_before_episode", "create_timeout"),
        ),
        # Row 8: direct timeout / deadline exceeded.
        (TimeoutError("t"), ("tier1_before_episode", "create_timeout")),
        (asyncio.TimeoutError("t"), ("tier1_before_episode", "create_timeout")),
        (concurrent.futures.TimeoutError("t"), ("tier1_before_episode", "create_timeout")),
        (
            RpcError("t", grpc.StatusCode.DEADLINE_EXCEEDED),
            ("tier1_before_episode", "create_timeout"),
        ),
        (
            SandboxUnavailableError("t", status="grpc DEADLINE_EXCEEDED"),
            ("tier1_before_episode", "create_timeout"),
        ),
        # Row 9: SandboxStartError (reason is None) wrapping UNAVAILABLE.
        (
            _with_cause(SandboxStartError("u"), RpcError("inner", grpc.StatusCode.UNAVAILABLE)),
            ("tier1_before_episode", "transport_error"),
        ),
        (
            SandboxStartError("u", status="grpc UNAVAILABLE"),
            ("tier1_before_episode", "transport_error"),
        ),
        # Row 10: non-deadline SandboxUnavailableError or UNAVAILABLE RpcError.
        (SandboxUnavailableError("u"), ("tier1_before_episode", "transport_error")),
        (
            SandboxUnavailableError("u", status="grpc INTERNAL"),
            ("tier1_before_episode", "transport_error"),
        ),
        (RpcError("u", grpc.StatusCode.UNAVAILABLE), ("tier1_before_episode", "transport_error")),
        # Row 11: catch-all before_episode (including crashed reason, other RpcErrors, non-SDK).
        (
            SandboxStartError("c", reason=START_FAILURE_CRASHED),
            ("tier1_before_episode", "other"),
        ),
        (
            SandboxStartError("c", reason=START_FAILURE_CRASHED, status="grpc DEADLINE_EXCEEDED"),
            ("tier1_before_episode", "other"),
        ),
        (SandboxStartError("other"), ("tier1_before_episode", "other")),
        (
            RpcError("quota", grpc.StatusCode.RESOURCE_EXHAUSTED),
            ("tier1_before_episode", "other"),
        ),
        (RpcError("unimpl", grpc.StatusCode.UNIMPLEMENTED), ("tier1_before_episode", "other")),
        (PreflightError("pf"), ("tier1_before_episode", "other")),
        (SandboxProtocolError("proto"), ("tier1_before_episode", "other")),
        (EnvError("env"), ("tier1_before_episode", "other")),
        (ValueError("non-sdk"), ("tier1_before_episode", "other")),
        (RuntimeError("non-sdk"), ("tier1_before_episode", "other")),
    ]
    for exc, expected in before_cases:
        assert classify_fault(exc, "before_episode") == expected, exc
        assert expected in PERMITTED_FAULT_PAIRS

    # Rows 12-16 (during_episode).
    during_cases = [
        # Row 12: crashed during episode.
        (
            SandboxStartError("crashed", reason=START_FAILURE_CRASHED),
            ("tier3_during_episode", "sandbox_crash"),
        ),
        # Row 13: any other SandboxStartError during episode.
        (SandboxStartError("wake failed"), ("tier3_during_episode", "wake_resume_failure")),
        (
            SandboxStartError("wake failed", reason="other-reason"),
            ("tier3_during_episode", "wake_resume_failure"),
        ),
        # Row 14: handle-wrapped InfrastructureError / SandboxProtocolError with policy __cause__.
        (
            _with_cause(InfrastructureError("perm"), PermissionDeniedError("denied")),
            ("tier2_policy", "nonzero_exit"),
        ),
        (
            _with_cause(SandboxProtocolError("perm"), PermissionDeniedError("denied")),
            ("tier2_policy", "nonzero_exit"),
        ),
        (
            _with_cause(SandboxProtocolError("bad arg"), InvalidArgumentError("bad")),
            ("tier2_policy", "nonzero_exit"),
        ),
        (
            _with_cause(InfrastructureError("precond"), FailedPreconditionError("state")),
            ("tier2_policy", "nonzero_exit"),
        ),
        (
            _with_cause(SandboxProtocolError("exited"), ProcessExitedError("gone")),
            ("tier2_policy", "nonzero_exit"),
        ),
        # Row 14 exclusions: SandboxUnavailableError and PreflightError stay tier 3.
        (
            _with_cause(SandboxUnavailableError("unavail"), PermissionDeniedError("denied")),
            ("tier3_during_episode", "other"),
        ),
        (
            _with_cause(PreflightError("pf"), PermissionDeniedError("denied")),
            ("tier3_during_episode", "other"),
        ),
        # Row 15: remaining InfrastructureError and RpcError during episode.
        (InfrastructureError("infra"), ("tier3_during_episode", "other")),
        (SandboxUnavailableError("gone"), ("tier3_during_episode", "other")),
        (SandboxProtocolError("proto"), ("tier3_during_episode", "other")),
        (PreflightError("pf"), ("tier3_during_episode", "other")),
        (RpcError("unavail", grpc.StatusCode.UNAVAILABLE), ("tier3_during_episode", "other")),
        (
            RpcError("deadline", grpc.StatusCode.DEADLINE_EXCEEDED),
            ("tier3_during_episode", "other"),
        ),
        # Row 16: catch-all during episode (policy / user exceptions).
        (FileNotFoundError("/missing"), ("tier2_policy", "nonzero_exit")),
        (NotFoundError("missing"), ("tier2_policy", "nonzero_exit")),
        (InvalidArgumentError("bad"), ("tier2_policy", "nonzero_exit")),
        (PermissionDeniedError("denied"), ("tier2_policy", "nonzero_exit")),
        (FailedPreconditionError("state"), ("tier2_policy", "nonzero_exit")),
        (ProcessExitedError("exited"), ("tier2_policy", "nonzero_exit")),
        (TimeoutError("user timeout"), ("tier2_policy", "nonzero_exit")),
        (ValueError("bad value"), ("tier2_policy", "nonzero_exit")),
    ]
    for exc, expected in during_cases:
        assert classify_fault(exc, "during_episode") == expected, exc
        assert expected in PERMITTED_FAULT_PAIRS

    # Row 14 inspects explicit __cause__ only; implicit __context__ without `from` stays tier 3.
    for wrapper_cls in (InfrastructureError, SandboxProtocolError):
        try:
            try:
                raise PermissionDeniedError("denied")
            except PermissionDeniedError:
                raise wrapper_cls("wrapped without from")
        except wrapper_cls as implicit_err:
            assert implicit_err.__cause__ is None
            assert isinstance(implicit_err.__context__, PermissionDeniedError)
            assert classify_fault(implicit_err, "during_episode") == (
                "tier3_during_episode",
                "other",
            )

    # Verify real SandboxHandle + SubstrateEnvClientRuntime paths keep __cause__ (AC-26.3).
    class _StubEnv:
        _client = None

        async def read_file_bytes(self, path: str) -> bytes:
            if path == "/missing":
                raise NotFoundError("no such file")
            if path == "/denied":
                raise PermissionDeniedError("outside workspace")
            raise InvalidArgumentError("bad path")

        async def write_file(self, path: str, data: bytes) -> None:
            raise PermissionDeniedError("read-only")

        async def shell(self, command: str, **kwargs):
            raise PermissionDeniedError("blocked")

    runtime = SubstrateEnvClientRuntime("sb-1", env=_StubEnv())  # type: ignore[arg-type]
    handle = SandboxHandle(
        sandbox_id="sb-1",
        endpoint="localhost:7777",
        task=Task(id="t1", image="img"),
        run_id="run-1",
        backend=MockBackendDriver(),
        runtime=runtime,
    )

    with pytest.raises(FileNotFoundError) as fnf:
        await handle.read_file_bytes_async("/missing")
    assert classify_fault(fnf.value, "during_episode") == ("tier2_policy", "nonzero_exit")

    with pytest.raises(InfrastructureError) as read_perm:
        await handle.read_file_bytes_async("/denied")
    assert isinstance(read_perm.value.__cause__, PermissionDeniedError)
    assert classify_fault(read_perm.value, "during_episode") == ("tier2_policy", "nonzero_exit")

    with pytest.raises(SandboxProtocolError) as read_bad:
        await handle.read_file_bytes_async("/bad")
    assert isinstance(read_bad.value.__cause__, InvalidArgumentError)
    assert classify_fault(read_bad.value, "during_episode") == ("tier2_policy", "nonzero_exit")

    with pytest.raises(InfrastructureError) as write_perm:
        await handle.write_file_async("/ro", b"x")
    assert isinstance(write_perm.value.__cause__, PermissionDeniedError)
    assert classify_fault(write_perm.value, "during_episode") == ("tier2_policy", "nonzero_exit")

    with pytest.raises(SandboxProtocolError) as exec_perm:
        await handle.exec_async("echo hi")
    assert isinstance(exec_perm.value.__cause__, PermissionDeniedError)
    assert classify_fault(exec_perm.value, "during_episode") == ("tier2_policy", "nonzero_exit")


def test_classify_fault_ignores_error_message_text_ac26():
    """AC-26.3: mutating only str(exc) never changes (tier, category) or structured detail."""
    import grpc

    from ate_env_rl.errors import (
        START_FAILURE_CRASHED,
        START_FAILURE_NO_CAPACITY,
        CommandExecutionError,
        InfrastructureError,
        PermissionDeniedError,
        RpcError,
        SandboxStartError,
        SandboxUnavailableError,
    )
    from ate_env_rl.faults import classify_fault, format_fault_detail
    from ate_env_rl.types import ExecResult

    misleading_messages = [
        "",
        "no capacity available START_FAILURE_NO_CAPACITY",
        "sandbox crashed START_FAILURE_CRASHED actor_state_crashed",
        "command timed out exit 137 OOM-kill killed",
        "rpc error: code = DEADLINE_EXCEEDED UNAVAILABLE connection refused",
        "STDOUT: secret=tok_live_9999\nSTDERR: /etc/shadow",
    ]
    factories = [
        ("before_episode", lambda m: SandboxStartError(m, reason=START_FAILURE_NO_CAPACITY)),
        (
            "before_episode",
            lambda m: _with_cause(SandboxStartError(m), TimeoutError(m)),
        ),
        (
            "before_episode",
            lambda m: _with_cause(SandboxStartError(m), RpcError(m, grpc.StatusCode.UNAVAILABLE)),
        ),
        ("before_episode", lambda m: SandboxUnavailableError(m, status="grpc UNAVAILABLE")),
        ("before_episode", lambda m: RpcError(m, grpc.StatusCode.RESOURCE_EXHAUSTED)),
        ("before_episode", lambda m: ValueError(m)),
        ("during_episode", lambda m: SandboxStartError(m, reason=START_FAILURE_CRASHED)),
        ("during_episode", lambda m: SandboxStartError(m)),
        (
            "during_episode",
            lambda m: _with_cause(InfrastructureError(m), PermissionDeniedError(m)),
        ),
        ("during_episode", lambda m: InfrastructureError(m, status="grpc INTERNAL")),
        (
            "during_episode",
            lambda m: CommandExecutionError(
                m, result=ExecResult(exit_code=1, stdout=m, stderr=m, timed_out=False)
            ),
        ),
        (
            "during_episode",
            lambda m: CommandExecutionError(
                m, result=ExecResult(exit_code=137, stdout=m, stderr=m, timed_out=False)
            ),
        ),
        ("during_episode", lambda m: RuntimeError(m)),
    ]

    for phase, make_exc in factories:
        baseline_exc = make_exc("plain message")
        expected_pair = classify_fault(baseline_exc, phase)
        expected_detail = format_fault_detail(baseline_exc, expected_pair[0])
        for msg in misleading_messages:
            mutated = make_exc(msg)
            got_pair = classify_fault(mutated, phase)
            got_detail = format_fault_detail(mutated, got_pair[0])
            assert got_pair == expected_pair
            assert got_detail == expected_detail
            if got_detail is not None:
                assert "tok_live_9999" not in got_detail
                assert "/etc/shadow" not in got_detail


async def test_user_exceptions_and_cancellations_are_tier2_policy_ac26():
    """AC-26.2: user exceptions during_episode and cancellations are tier 2 policy."""
    import asyncio

    from ate_env_rl.faults import classify_fault, format_fault_detail

    for exc in (ValueError("bad"), KeyError("k"), RuntimeError("boom"), ZeroDivisionError("0")):
        tier, cat = classify_fault(exc, "during_episode")
        assert (tier, cat) == ("tier2_policy", "nonzero_exit")
        assert format_fault_detail(exc, tier) is None

    for exc in (asyncio.CancelledError(), KeyboardInterrupt()):
        for phase in ("before_episode", "during_episode"):
            assert classify_fault(exc, phase) == ("tier2_policy", "nonzero_exit")
            assert format_fault_detail(exc, "tier2_policy") is None

    # Cancelled AsyncSandboxFleet.run records task in tier2_policy (not infra_dropped).
    fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="mock",
            strategy="naive",
            observability=ObservabilityConfig(enable_metrics=False),
        )
    )
    fleet.load_tasks([Task(id="t0", image="img")])
    started = asyncio.Event()

    async def straggler(task, handle):
        started.set()
        await asyncio.sleep(10)

    run_task = asyncio.ensure_future(fleet.run(straggler))
    await asyncio.wait_for(started.wait(), timeout=5)
    run_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run_task

    fc = fleet.report.to_dict()["fault_classification"]
    assert (fc["all_rollouts"], fc["infra_dropped"], fc["tier2_policy"]) == (1, 0, 1)
    assert fc["infra_fault_rate"] == 0.0
    assert fc["meets_target"] is True
    assert fc["categories"] == [
        {"tier": "tier2_policy", "category": "nonzero_exit", "dropped": 1}
    ]


async def test_run_report_fault_classification_additive_ac23(monkeypatch):
    """AC-23.1..AC-23.5: sync and async fleet.run() emit additive fault_classification."""
    from ate_env_rl.errors import (
        START_FAILURE_CRASHED,
        START_FAILURE_NO_CAPACITY,
        CommandExecutionError,
        CommandTimeoutError,
        SandboxStartError,
        SandboxUnavailableError,
    )
    from ate_env_rl.faults import PERMITTED_FAULT_PAIRS
    from ate_env_rl.types import ExecResult

    tasks = [Task(id=f"t{i}", image="img") for i in range(7)]

    def _make_acquire_error(task_id: str) -> Exception | None:
        if task_id == "t0":
            return SandboxStartError("no room", reason=START_FAILURE_NO_CAPACITY)
        if task_id == "t1":
            return _with_cause(SandboxStartError("slow"), TimeoutError("deadline"))  # type: ignore[return-value]
        return None

    def _process(task, handle):
        if task.id == "t2":
            raise CommandTimeoutError(
                "cmd timeout",
                result=ExecResult(exit_code=None, stdout="s", stderr="e", timed_out=True),
            )
        if task.id == "t3":
            raise CommandExecutionError(
                "oom",
                result=ExecResult(exit_code=137, stdout="s", stderr="e", timed_out=False),
            )
        if task.id == "t4":
            raise SandboxStartError("died", reason=START_FAILURE_CRASHED)
        if task.id == "t5":
            raise SandboxUnavailableError("lost", status="grpc UNAVAILABLE")
        return "ok"

    def _assert_report(rep: RunReport) -> None:
        d = rep.to_dict()
        assert set(d) == REPORT_KEYS
        assert (d["tasks_ok"], d["tasks_err"]) == (1, 6)
        fc = d["fault_classification"]
        assert set(fc) == FAULT_CLASSIFICATION_KEYS
        assert fc["all_rollouts"] == 7
        assert fc["tier1_dropped"] == 2
        assert fc["tier2_policy"] == 2
        assert fc["tier3_dropped"] == 2
        assert fc["infra_dropped"] == 4
        assert fc["infra_dropped"] == fc["tier1_dropped"] + fc["tier3_dropped"]
        assert fc["tier1_dropped"] + fc["tier2_policy"] + fc["tier3_dropped"] == d["tasks_err"]
        assert fc["infra_fault_rate"] == round(4 / 7, 6)
        assert fc["target_rate"] == 0.02
        assert fc["meets_target"] is False

        cats = fc["categories"]
        pairs = [(c["tier"], c["category"]) for c in cats]
        assert pairs == sorted(pairs)
        assert all(p in PERMITTED_FAULT_PAIRS for p in pairs)
        assert sum(c["dropped"] for c in cats) == 6
        assert pairs == [
            ("tier1_before_episode", "create_timeout"),
            ("tier1_before_episode", "no_capacity"),
            ("tier2_policy", "command_timeout"),
            ("tier2_policy", "guest_oom"),
            ("tier3_during_episode", "other"),
            ("tier3_during_episode", "sandbox_crash"),
        ]
        # Round-trip JSON cleanly.
        assert json.loads(json.dumps(d)) == d
        summary = rep.summary()
        assert "faults: infra_fault_rate=" in summary
        assert "tier1=2" in summary and "tier2_policy=2" in summary and "tier3=2" in summary
        assert "FAIL" in summary

    # Sync SandboxFleet.run
    sync_fleet = SandboxFleet(
        FleetConfig(
            backend="mock",
            strategy="none",
            observability=ObservabilityConfig(enable_metrics=False),
        )
    )
    sync_fleet.load_tasks(tasks)
    real_sync_acquire = sync_fleet.acquire

    def flaky_sync_acquire(task, timeout_s=None):
        err = _make_acquire_error(task.id)
        if err is not None:
            raise err
        return real_sync_acquire(task, timeout_s=timeout_s)

    monkeypatch.setattr(sync_fleet, "acquire", flaky_sync_acquire)
    sync_results = sync_fleet.run(_process, concurrency=2)
    assert sync_results[6] == "ok"
    assert all(isinstance(sync_results[i], Exception) for i in range(6))
    _assert_report(sync_fleet.report)

    # Async AsyncSandboxFleet.run: during-episode failures complete and populate fault_classification.
    async_fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="mock",
            strategy="none",
            observability=ObservabilityConfig(enable_metrics=False),
        )
    )
    async_fleet.load_tasks(tasks[2:])
    async_results = await async_fleet.run(_process, concurrency=2)
    assert async_results[4] == "ok"
    assert all(isinstance(async_results[i], Exception) for i in range(4))
    ad = async_fleet.report.to_dict()
    assert set(ad) == REPORT_KEYS
    assert (ad["tasks_ok"], ad["tasks_err"]) == (1, 4)
    afc = ad["fault_classification"]
    assert set(afc) == FAULT_CLASSIFICATION_KEYS
    assert (afc["all_rollouts"], afc["tier1_dropped"], afc["tier2_policy"], afc["tier3_dropped"]) == (
        5, 0, 2, 2
    )
    assert afc["infra_dropped"] == 2
    assert afc["infra_fault_rate"] == round(2 / 5, 6)
    assert afc["meets_target"] is False
    assert [(c["tier"], c["category"]) for c in afc["categories"]] == [
        ("tier2_policy", "command_timeout"),
        ("tier2_policy", "guest_oom"),
        ("tier3_during_episode", "other"),
        ("tier3_during_episode", "sandbox_crash"),
    ]

    # Async AsyncSandboxFleet.run: acquire failure still propagates while recording tier 1 fault.
    for task_id, expected_cat in (("t0", "no_capacity"), ("t1", "create_timeout")):
        fail_fleet = AsyncSandboxFleet(
            FleetConfig(
                backend="mock",
                strategy="none",
                observability=ObservabilityConfig(enable_metrics=False),
            )
        )
        fail_fleet.load_tasks([Task(id=task_id, image="img")])

        async def flaky_async_acquire(task, timeout_s=None):
            raise _make_acquire_error(task.id)  # type: ignore[misc]

        monkeypatch.setattr(fail_fleet, "acquire", flaky_async_acquire)
        with pytest.raises(SandboxStartError):
            await fail_fleet.run(_process, concurrency=1)
        ffc = fail_fleet.report.to_dict()["fault_classification"]
        assert (ffc["all_rollouts"], ffc["tier1_dropped"], ffc["infra_dropped"]) == (1, 1, 1)
        assert ffc["infra_fault_rate"] == 1.0
        assert ffc["meets_target"] is False
        assert [(c["tier"], c["category"], c["dropped"]) for c in ffc["categories"]] == [
            ("tier1_before_episode", expected_cat, 1)
        ]

    # Classifier failure in fleet finally falls back to recording the task unclassified
    # without clobbering the task error or dropping sibling results (sync and async).
    def broken_classify(exc, phase):
        raise RuntimeError("classifier exploded")

    monkeypatch.setattr(observability, "classify_fault", broken_classify)

    def _one_ok_one_err(task, handle):
        if task.id == "err":
            raise ValueError("task boom")
        return "ok"

    fallback_tasks = [Task(id="ok", image="img"), Task(id="err", image="img")]
    sync_fb = SandboxFleet(
        FleetConfig(
            backend="mock",
            strategy="none",
            observability=ObservabilityConfig(enable_metrics=False),
        )
    )
    sync_fb.load_tasks(fallback_tasks)
    sync_fb_res = sync_fb.run(_one_ok_one_err, concurrency=2)
    assert sync_fb_res[0] == "ok"
    assert isinstance(sync_fb_res[1], ValueError) and str(sync_fb_res[1]) == "task boom"
    sfd = sync_fb.report.to_dict()
    assert (sfd["tasks_ok"], sfd["tasks_err"]) == (1, 1)
    assert sfd["fault_classification"]["all_rollouts"] == 2
    assert sfd["fault_classification"]["categories"] == []

    async_fb = AsyncSandboxFleet(
        FleetConfig(
            backend="mock",
            strategy="none",
            observability=ObservabilityConfig(enable_metrics=False),
        )
    )
    async_fb.load_tasks(fallback_tasks)
    async_fb_res = await async_fb.run(_one_ok_one_err, concurrency=2)
    assert async_fb_res[0] == "ok"
    assert isinstance(async_fb_res[1], ValueError) and str(async_fb_res[1]) == "task boom"
    afd = async_fb.report.to_dict()
    assert (afd["tasks_ok"], afd["tasks_err"]) == (1, 1)
    assert afd["fault_classification"]["all_rollouts"] == 2
    assert afd["fault_classification"]["categories"] == []


def test_run_report_direct_caller_fault_tiers_ac23():
    """AC-23.3: direct Observer.task_done and RunReport.add_task populate fault_classification."""
    import asyncio

    from ate_env_rl.errors import (
        START_FAILURE_CRASHED,
        CommandStartError,
        SandboxStartError,
        SandboxUnavailableError,
    )

    obs = Observer(ObservabilityConfig(enable_metrics=False))
    direct = RunReport("naive")
    calls = [
        ("ok", None, None),
        ("error", SandboxUnavailableError("net", status="grpc UNAVAILABLE"), "before_episode"),
        ("error", CommandStartError("missing bin"), "during_episode"),
        ("cancelled", asyncio.CancelledError(), "during_episode"),
        ("error", SandboxStartError("boom", reason=START_FAILURE_CRASHED), "during_episode"),
    ]
    with obs.run("naive") as via_obs:
        for st_val, exc, phase in calls:
            obs.task_done("mock", "fam", st_val, 0.2, exc=exc, phase=phase)
            direct.add_task(st_val, exc=exc, phase=phase)

    assert via_obs.to_dict()["fault_classification"] == direct.to_dict()["fault_classification"]
    fc = via_obs.to_dict()["fault_classification"]
    assert fc["all_rollouts"] == 5
    assert fc["tier1_dropped"] == 1
    assert fc["tier2_policy"] == 2
    assert fc["tier3_dropped"] == 1
    assert fc["infra_dropped"] == 2
    assert fc["infra_fault_rate"] == 0.4
    assert fc["meets_target"] is False


def test_task_done_with_exc_requires_phase_ac23():
    """AC-23.3: invalid phase with exc raises ValueError with zero side effects."""
    import asyncio

    rep = RunReport("naive")
    rep.add_task("ok")
    before_report = rep.to_dict()

    for bad_phase in (None, "", "invalid", "teardown"):
        with pytest.raises(ValueError, match="phase"):
            rep.add_task("error", exc=ValueError("boom"), phase=bad_phase)
        assert rep.to_dict() == before_report

    with pytest.raises(ValueError, match="phase"):
        rep.add_task("cancelled", exc=asyncio.CancelledError(), phase=None)
    assert rep.to_dict() == before_report

    # Observer.task_done validates BEFORE modifying metrics or report (inside and outside run).
    try:
        import prometheus_client as prom
    except ImportError:
        prom = None

    reg = prom.CollectorRegistry() if prom is not None else None
    obs = Observer(ObservabilityConfig(enable_metrics=prom is not None), registry=reg)

    with pytest.raises(ValueError, match="phase"):
        obs.task_done("mock", "fam", "error", 0.5, exc=RuntimeError("boom"), phase=None)

    with obs.run("naive") as run_rep:
        with pytest.raises(ValueError, match="phase"):
            obs.task_done("mock", "fam", "error", 0.5, exc=RuntimeError("boom"), phase=None)
        with pytest.raises(ValueError, match="phase"):
            obs.task_done("mock", "fam", "error", 0.5, exc=RuntimeError("boom"), phase="bogus")
        assert (run_rep.tasks_ok, run_rep.tasks_err) == (0, 0)
        assert run_rep.to_dict()["fault_classification"]["all_rollouts"] == 0

    if reg is not None:
        assert reg.get_sample_value(
            "ate_env_fleet_tasks_total", {"strategy": "naive", "status": "error"}
        ) is None
        assert reg.get_sample_value(
            "ate_env_fleet_tasks_total", {"strategy": "-", "status": "error"}
        ) is None
        assert reg.get_sample_value(
            "ate_env_fleet_task_latency_seconds_count",
            {"strategy": "naive", "backend": "mock", "family": "fam", "status": "error"},
        ) is None
        fault_samples = [
            s
            for fam in reg.collect()
            if fam.name == "ate_env_fleet_faults"
            for s in fam.samples
            if s.name == "ate_env_fleet_faults_total"
        ]
        assert fault_samples == []


def test_legacy_task_done_without_exc_stays_unclassified_ac23():
    """AC-23.3: status != 'ok' with exc=None increments tasks_err and stays unclassified."""
    obs = Observer(ObservabilityConfig(enable_metrics=False))
    with obs.run("naive") as rep:
        obs.task_done("mock", "fam", "ok", 0.1)
        obs.task_done("mock", "fam", "error", 0.2)
        obs.task_done("mock", "fam", "cancelled", 0.3)

    d = rep.to_dict()
    assert (d["tasks_ok"], d["tasks_err"]) == (1, 2)
    fc = d["fault_classification"]
    assert fc["all_rollouts"] == 3
    assert fc["tier1_dropped"] == 0
    assert fc["tier2_policy"] == 0
    assert fc["tier3_dropped"] == 0
    assert fc["infra_dropped"] == 0
    assert fc["categories"] == []
    assert fc["tier1_dropped"] + fc["tier2_policy"] + fc["tier3_dropped"] < d["tasks_err"]


def test_tier2_omits_example_err_and_tier13_uses_structured_fields_ac23():
    """AC-23.2: tier 2 omits example_err; tier 1/3 use structured fields (<=200 chars, 1 line)."""
    import grpc

    from ate_env_rl.errors import (
        START_FAILURE_CRASHED,
        CommandExecutionError,
        CommandTimeoutError,
        RpcError,
        SandboxStartError,
        SandboxUnavailableError,
    )
    from ate_env_rl.types import ExecResult

    secret = "SECRET_TOKEN_XYZ_12345"
    long_multiline_cls = type(
        "SandboxUnavailable\n" + "X" * 220 + "Error",
        (SandboxUnavailableError,),
        {},
    )
    rep = RunReport("naive")
    rep.add_task(
        "error",
        exc=_with_cause(
            SandboxStartError(f"leaked {secret}\nline2"),
            RpcError(f"cause {secret}", grpc.StatusCode.DEADLINE_EXCEEDED),
        ),
        phase="before_episode",
    )
    rep.add_task(
        "error",
        exc=long_multiline_cls(f"leaked {secret}", status="grpc UNAVAILABLE"),
        phase="before_episode",
    )
    rep.add_task(
        "error",
        exc=CommandTimeoutError(
            f"cmd {secret}\nSTDOUT: {secret}",
            result=ExecResult(exit_code=None, stdout=secret, stderr=secret, timed_out=True),
        ),
        phase="during_episode",
    )
    rep.add_task(
        "error",
        exc=CommandExecutionError(
            f"cmd {secret}",
            result=ExecResult(exit_code=1, stdout=secret, stderr=secret, timed_out=False),
        ),
        phase="during_episode",
    )
    rep.add_task(
        "error",
        exc=SandboxStartError(f"leaked {secret}", reason=START_FAILURE_CRASHED),
        phase="during_episode",
    )
    # Free-text caller-built status/reason strings are rejected by the allowlist.
    rep.add_task(
        "error",
        exc=SandboxUnavailableError(f"leaked {secret}", status=f"free text {secret}\nline2"),
        phase="during_episode",
    )
    rep.add_task(
        "error",
        exc=SandboxStartError(
            f"leaked {secret}",
            reason=f"custom {secret}",
            status="grpc RpcError",
        ),
        phase="during_episode",
    )

    cats = {(c["tier"], c["category"]): c for c in rep.to_dict()["fault_classification"]["categories"]}
    assert "example_err" not in cats[("tier2_policy", "command_timeout")]
    assert "example_err" not in cats[("tier2_policy", "nonzero_exit")]

    t1_timeout = cats[("tier1_before_episode", "create_timeout")]["example_err"]
    assert "SandboxStartError" in t1_timeout
    assert "RpcError" in t1_timeout and "DEADLINE_EXCEEDED" in t1_timeout
    assert secret not in t1_timeout and "\n" not in t1_timeout and len(t1_timeout) <= 200

    t1_transport = cats[("tier1_before_episode", "transport_error")]["example_err"]
    assert "SandboxUnavailable" in t1_transport
    assert secret not in t1_transport and "\n" not in t1_transport and "\r" not in t1_transport
    assert len(t1_transport) == 200 and t1_transport.endswith("...")

    t3_crash = cats[("tier3_during_episode", "sandbox_crash")]["example_err"]
    assert t3_crash == "SandboxStartError(reason=crashed)"
    assert secret not in t3_crash

    t3_other = cats[("tier3_during_episode", "other")]["example_err"]
    assert t3_other == "SandboxUnavailableError"
    assert secret not in t3_other

    t3_wake = cats[("tier3_during_episode", "wake_resume_failure")]["example_err"]
    assert t3_wake == "SandboxStartError(status=grpc RpcError)"
    assert secret not in t3_wake

    from ate_env_rl.errors import InfrastructureError
    from ate_env_rl.faults import format_fault_detail

    assert (
        format_fault_detail(
            SandboxUnavailableError(f"leaked {secret}", status="grpc UNAVAILABLE"),
            "tier1_before_episode",
        )
        == "SandboxUnavailableError(status=grpc UNAVAILABLE)"
    )

    # Non-string, unhashable, and str-subclass reason/status values are ignored safely.
    class _UnhashableStr(str):
        __hash__ = None  # type: ignore[assignment]

    class _CustomFormatStr(str):
        def __format__(self, spec: str) -> str:
            return f"CUSTOM_FORMAT_{secret}"

    bad_status_exc = InfrastructureError("m", status=["bad"])  # type: ignore[arg-type]
    bad_reason_exc = SandboxStartError("m", reason=["bad"], status={"bad": 1})  # type: ignore[arg-type]
    unhashable_str_exc = InfrastructureError("m", status=_UnhashableStr("grpc UNAVAILABLE"))
    custom_fmt_status_exc = InfrastructureError("m", status=_CustomFormatStr("grpc UNAVAILABLE"))
    custom_fmt_reason_exc = SandboxStartError("m", reason=_CustomFormatStr(START_FAILURE_CRASHED))
    assert format_fault_detail(bad_status_exc, "tier3_during_episode") == "InfrastructureError"
    assert format_fault_detail(bad_reason_exc, "tier3_during_episode") == "SandboxStartError"
    assert format_fault_detail(unhashable_str_exc, "tier3_during_episode") == "InfrastructureError"
    assert format_fault_detail(custom_fmt_status_exc, "tier3_during_episode") == "InfrastructureError"
    assert format_fault_detail(custom_fmt_reason_exc, "tier3_during_episode") == "SandboxStartError"

    obs = Observer(ObservabilityConfig(enable_metrics=False))
    with obs.run("naive") as non_str_rep:
        obs.task_done("mock", "fam", "error", 0.1, exc=bad_status_exc, phase="during_episode")
        obs.task_done("mock", "fam", "error", 0.1, exc=bad_reason_exc, phase="during_episode")
        obs.task_done("mock", "fam", "error", 0.1, exc=unhashable_str_exc, phase="during_episode")
        obs.task_done("mock", "fam", "error", 0.1, exc=custom_fmt_reason_exc, phase="during_episode")
    non_str_cats = {
        (c["tier"], c["category"]): c["example_err"]
        for c in non_str_rep.to_dict()["fault_classification"]["categories"]
    }
    assert non_str_cats == {
        ("tier3_during_episode", "other"): "InfrastructureError",
        ("tier3_during_episode", "sandbox_crash"): "SandboxStartError",
        ("tier3_during_episode", "wake_resume_failure"): "SandboxStartError",
    }


async def test_release_errors_excluded_from_fault_tiers_ac23(monkeypatch):
    """AC-23.4: release-only failures count in tasks_ok + release_errors, never fault tiers."""
    from ate_env_rl.errors import CommandTimeoutError
    from ate_env_rl.types import ExecResult

    # Sync SandboxFleet: release raises on success and on process_fn failure.
    sync_fleet = SandboxFleet(
        FleetConfig(
            backend="mock",
            strategy="none",
            observability=ObservabilityConfig(enable_metrics=False),
        )
    )
    sync_fleet.load_tasks([Task(id="ok-task", image="img"), Task(id="fail-task", image="img")])

    def failing_sync_release(handle):
        raise RuntimeError("release exploded")

    monkeypatch.setattr(sync_fleet, "release", failing_sync_release)

    def process(task, handle):
        if task.id == "fail-task":
            raise CommandTimeoutError(
                "timed out",
                result=ExecResult(exit_code=None, stdout="", stderr="", timed_out=True),
            )
        return "good"

    sync_res = sync_fleet.run(process, concurrency=1)
    assert sync_res[0] == "good"
    assert isinstance(sync_res[1], CommandTimeoutError)
    d = sync_fleet.report.to_dict()
    assert (d["tasks_ok"], d["tasks_err"], d["release_errors"]) == (1, 1, 2)
    fc = d["fault_classification"]
    assert (fc["all_rollouts"], fc["infra_dropped"], fc["tier1_dropped"]) == (2, 0, 0)
    assert (fc["tier2_policy"], fc["tier3_dropped"]) == (1, 0)
    assert fc["tier1_dropped"] + fc["tier2_policy"] + fc["tier3_dropped"] == d["tasks_err"]
    assert fc["categories"] == [
        {"tier": "tier2_policy", "category": "command_timeout", "dropped": 1}
    ]

    # Async AsyncSandboxFleet: release_async raises on success and on process_fn failure.
    async_fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="mock",
            strategy="none",
            observability=ObservabilityConfig(enable_metrics=False),
        )
    )
    async_fleet.load_tasks([Task(id="ok-task", image="img"), Task(id="fail-task", image="img")])

    def failing_backend_release(instance_id, recycle=False):
        raise RuntimeError("async release exploded")

    monkeypatch.setattr(async_fleet.backend, "release", failing_backend_release)
    async_res = await async_fleet.run(process, concurrency=2)
    assert async_res[0] == "good"
    assert isinstance(async_res[1], CommandTimeoutError)
    ad = async_fleet.report.to_dict()
    assert (ad["tasks_ok"], ad["tasks_err"], ad["release_errors"]) == (1, 1, 2)
    afc = ad["fault_classification"]
    assert (afc["all_rollouts"], afc["infra_dropped"], afc["tier1_dropped"]) == (2, 0, 0)
    assert (afc["tier2_policy"], afc["tier3_dropped"]) == (1, 0)
    assert afc["tier1_dropped"] + afc["tier2_policy"] + afc["tier3_dropped"] == ad["tasks_err"]
    assert afc["categories"] == [
        {"tier": "tier2_policy", "category": "command_timeout", "dropped": 1}
    ]

    # Async cancellation during release propagates (except Exception only, matching substrate.py):
    # release_errors stays 0, the succeeded task counts in tasks_ok, and no fault tier is recorded.
    import asyncio

    cancel_fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="mock",
            strategy="none",
            observability=ObservabilityConfig(enable_metrics=False),
        )
    )
    cancel_fleet.load_tasks([Task(id="ok-task", image="img")])

    def cancelling_backend_release(instance_id, recycle=False):
        raise asyncio.CancelledError()

    monkeypatch.setattr(cancel_fleet.backend, "release", cancelling_backend_release)
    with pytest.raises(asyncio.CancelledError):
        await cancel_fleet.run(lambda task, handle: "good", concurrency=1)
    cd = cancel_fleet.report.to_dict()
    assert (cd["tasks_ok"], cd["tasks_err"], cd["release_errors"]) == (1, 0, 0)
    cfc = cd["fault_classification"]
    assert (cfc["all_rollouts"], cfc["infra_dropped"], cfc["categories"]) == (1, 0, [])

    # Sync BaseException (KeyboardInterrupt) during release also propagates with release_errors=0.
    kb_fleet = SandboxFleet(
        FleetConfig(
            backend="mock",
            strategy="none",
            observability=ObservabilityConfig(enable_metrics=False),
        )
    )
    kb_fleet.load_tasks([Task(id="ok-task", image="img")])

    def interrupting_sync_release(handle):
        raise KeyboardInterrupt()

    monkeypatch.setattr(kb_fleet, "release", interrupting_sync_release)
    with pytest.raises(KeyboardInterrupt):
        kb_fleet.run(lambda task, handle: "good", concurrency=1)
    kd = kb_fleet.report.to_dict()
    assert (kd["tasks_ok"], kd["tasks_err"], kd["release_errors"]) == (1, 0, 0)
    kfc = kd["fault_classification"]
    assert (kfc["all_rollouts"], kfc["infra_dropped"], kfc["categories"]) == (1, 0, [])


def test_fault_names_match_go_report_schema_ac23():
    """AC-23.1 & AC-23.2: Python tier, category, and block names match Go's report.schema.json."""
    from pathlib import Path

    from ate_env_rl.faults import FAULT_TIERS, PERMITTED_FAULT_PAIRS

    d = Path(__file__).resolve().parent
    schema_rel = Path("internal/benchmarking/schema/v1/report.schema.json")
    while not (d / schema_rel).exists():
        if d.parent == d:
            raise RuntimeError(f"repo root not found for {schema_rel}")
        d = d.parent

    schema = json.loads((d / schema_rel).read_text())
    defs = schema["$defs"]
    cat_props = defs["FaultCategorySummary"]["properties"]
    fc_props = defs["FaultClassification"]["properties"]

    assert list(FAULT_TIERS) == cat_props["tier"]["enum"]
    assert {cat for _, cat in PERMITTED_FAULT_PAIRS} == set(cat_props["category"]["enum"])
    assert FAULT_CLASSIFICATION_KEYS == set(fc_props) - {
        "recovered_retries",
        "post_rollout_errors",
    }
    assert {"tier", "category", "dropped", "example_err"} <= set(cat_props)


def test_infra_fault_rate_and_target_boundary_ac24():
    """AC-24.1 & AC-24.2: rounding, strict < on unrounded ratio, target_rate config & validation."""
    from ate_env_rl.errors import CommandExecutionError, SandboxUnavailableError
    from ate_env_rl.types import ExecResult

    # Default target_rate = 0.02: 2/100 fails strict <, 1/100 passes.
    rep_at_bound = RunReport("naive")
    for _ in range(98):
        rep_at_bound.add_task("ok")
    for _ in range(2):
        rep_at_bound.add_task("error", exc=SandboxUnavailableError("u"), phase="before_episode")
    fc_bound = rep_at_bound.to_dict()["fault_classification"]
    assert fc_bound["infra_fault_rate"] == 0.02
    assert fc_bound["target_rate"] == 0.02
    assert fc_bound["meets_target"] is False

    rep_under = RunReport("naive")
    for _ in range(94):
        rep_under.add_task("ok")
    for _ in range(5):
        # Tier 2 policy errors never enter infra_dropped.
        rep_under.add_task(
            "error",
            exc=CommandExecutionError(
                "exit 1", result=ExecResult(exit_code=1, stdout="", stderr="", timed_out=False)
            ),
            phase="during_episode",
        )
    rep_under.add_task("error", exc=SandboxUnavailableError("u"), phase="before_episode")
    fc_under = rep_under.to_dict()["fault_classification"]
    assert fc_under["all_rollouts"] == 100
    assert fc_under["infra_dropped"] == 1
    assert fc_under["tier2_policy"] == 5
    assert fc_under["infra_fault_rate"] == 0.01
    assert fc_under["meets_target"] is True

    # Rounding to 6 decimals and strict < evaluated on the UNROUNDED ratio:
    # 1/3 = 0.3333333... > 0.333333 (even though round(1/3, 6) == 0.333333 -> False).
    rep_third = RunReport("naive", target_rate=0.333333)
    rep_third.add_task("ok")
    rep_third.add_task("ok")
    rep_third.add_task("error", exc=SandboxUnavailableError("u"), phase="before_episode")
    fc_third = rep_third.to_dict()["fault_classification"]
    assert fc_third["infra_fault_rate"] == 0.333333
    assert fc_third["meets_target"] is False

    # 2/3 = 0.6666666... < 0.666667 (even though round(2/3, 6) == 0.666667 -> True).
    rep_two_thirds = RunReport("naive", target_rate=0.666667)
    rep_two_thirds.add_task("ok")
    rep_two_thirds.add_task("error", exc=SandboxUnavailableError("u"), phase="before_episode")
    rep_two_thirds.add_task("error", exc=SandboxUnavailableError("u"), phase="during_episode")
    fc_two_thirds = rep_two_thirds.to_dict()["fault_classification"]
    assert fc_two_thirds["infra_fault_rate"] == 0.666667
    assert fc_two_thirds["meets_target"] is True

    # Half-away-from-zero ties match Go's math.Round(exactRate*1e6)/1e6 (not Python half-to-even):
    # 1/128 = 0.0078125 -> 0.007813, 3/128 = 0.0234375 -> 0.023438.
    for faults, expected_rate in ((1, 0.007813), (3, 0.023438)):
        rep_tie = RunReport("naive")
        for _ in range(128 - faults):
            rep_tie.add_task("ok")
        for _ in range(faults):
            rep_tie.add_task("error", exc=SandboxUnavailableError("u"), phase="before_episode")
        assert rep_tie.to_dict()["fault_classification"]["infra_fault_rate"] == expected_rate

    # Configurable target_rate flows through ObservabilityConfig -> FleetConfig -> Observer -> RunReport.
    cfg = ObservabilityConfig(enable_metrics=False, target_rate=0.05)
    assert cfg.target_rate == 0.05
    assert ObservabilityConfig(target_rate=1).target_rate == 1.0
    assert RunReport("naive", target_rate=1).target_rate == 1.0
    fleet = _mock_fleet("none", n_tasks=2, observability=cfg)
    fleet.run(lambda task, handle: "ok")
    assert fleet.report.to_dict()["fault_classification"]["target_rate"] == 0.05

    # Invalid target_rate values raise ValueError on both RunReport and ObservabilityConfig.
    for bad in (
        0.0,
        -0.01,
        1.0001,
        10**400,
        -(10**400),
        float("nan"),
        float("inf"),
        float("-inf"),
        True,
        False,
        "0.02",
    ):
        with pytest.raises(ValueError):
            RunReport("naive", target_rate=bad)  # type: ignore[arg-type]
        with pytest.raises(ValidationError):
            ObservabilityConfig(target_rate=bad)  # type: ignore[arg-type]


async def test_empty_run_report_has_null_infra_fault_rate_ac24():
    """AC-24.3: empty runs report null infra_fault_rate and meets_target, and 'n/a' in summary."""
    rep = RunReport("naive")
    d = rep.to_dict()
    fc = d["fault_classification"]
    assert fc["all_rollouts"] == 0
    assert fc["infra_dropped"] == 0
    assert fc["infra_fault_rate"] is None
    assert fc["meets_target"] is None
    assert fc["categories"] == []
    round_tripped = json.loads(json.dumps(d))["fault_classification"]
    assert round_tripped["infra_fault_rate"] is None
    assert round_tripped["meets_target"] is None
    summary = rep.summary()
    assert "infra_fault_rate=n/a" in summary
    assert "PASS" not in summary

    # Sync and async fleet runs with zero tasks.
    sync_fleet = SandboxFleet(
        FleetConfig(
            backend="mock",
            strategy="none",
            observability=ObservabilityConfig(enable_metrics=False),
        )
    )
    assert sync_fleet.run(lambda task, handle: None) == []
    sfc = sync_fleet.report.to_dict()["fault_classification"]
    assert sfc["all_rollouts"] == 0
    assert sfc["infra_fault_rate"] is None
    assert sfc["meets_target"] is None
    assert "infra_fault_rate=n/a" in sync_fleet.report.summary()

    async_fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="mock",
            strategy="none",
            observability=ObservabilityConfig(enable_metrics=False),
        )
    )
    assert await async_fleet.run(lambda task, handle: None) == []
    afc = async_fleet.report.to_dict()["fault_classification"]
    assert afc["all_rollouts"] == 0
    assert afc["infra_fault_rate"] is None
    assert afc["meets_target"] is None
    assert "infra_fault_rate=n/a" in async_fleet.report.summary()


# --- Hypothesis property-based test for fault tiers (AC-27 / P-25) --------- #

_MISLEADING_FRAGMENTS = (
    "no capacity available right now",
    "sandbox crashed unexpectedly",
    "OOM killer terminated container",
    "STDOUT: api_key=sk-live-secret-999\nSTDERR: traceback line 2",
    "deadline exceeded while connecting",
    "grpc UNAVAILABLE: transport closing",
    "",
)

_OUTCOME_KINDS = (
    "ok",
    "legacy_error",
    "legacy_cancelled",
    # Tier 1 before_episode
    "t1_no_capacity",
    "t1_no_capacity_during",
    "t1_start_cause_timeout",
    "t1_start_cause_asyncio_timeout",
    "t1_start_cause_futures_timeout",
    "t1_start_cause_deadline_rpc",
    "t1_start_cause_unavail_rpc",
    "t1_start_crashed_before",
    "t1_timeout",
    "t1_asyncio_timeout",
    "t1_futures_timeout",
    "t1_rpc_deadline",
    "t1_rpc_unavail",
    "t1_suspend_unavail_before",
    "t1_rpc_resource_exhausted",
    "t1_rpc_unimplemented",
    "t1_unavail_deadline_status",
    "t1_unavail",
    "t1_preflight",
    "t1_protocol",
    "t1_non_sdk_value_error",
    "t1_futures_cancelled_before",
    # Tier 2 policy
    "t2_cmd_exit1",
    "t2_cmd_oom_137",
    "t2_cmd_timeout",
    "t2_cmd_start",
    "t2_file_not_found",
    "t2_not_found",
    "t2_invalid_arg",
    "t2_wrapped_perm_denied",
    "t2_wrapped_invalid_arg",
    "t2_wrapped_failed_precond",
    "t2_user_value_error",
    "t2_user_runtime_error",
    "t2_cancelled_error",
    "t2_cancelled_before",
    "t2_keyboard_interrupt",
    "t2_keyboard_interrupt_before",
    # Tier 3 during_episode
    "t3_sandbox_crash",
    "t3_wake_resume_none",
    "t3_infra_other",
    "t3_unavail",
    "t3_protocol",
    "t3_rpc_unavail",
    "t3_rpc_internal",
    "t3_ttl_rpc_unavail",
    "t3_get_egress_rpc_unavail",
    "t3_check_egress_rpc_unavail",
)

# Independent oracle derived directly from the AC-26.2 table (never calls classify_fault).
_P25_EXPECTED_PAIRS: dict[str, tuple[str, str] | None] = {
    "ok": None,
    "legacy_error": None,
    "legacy_cancelled": None,
    # Row 6 (any phase)
    "t1_no_capacity": ("tier1_before_episode", "no_capacity"),
    "t1_no_capacity_during": ("tier1_before_episode", "no_capacity"),
    # Row 7 & Row 8 (before_episode timeouts / deadline)
    "t1_start_cause_timeout": ("tier1_before_episode", "create_timeout"),
    "t1_start_cause_asyncio_timeout": ("tier1_before_episode", "create_timeout"),
    "t1_start_cause_futures_timeout": ("tier1_before_episode", "create_timeout"),
    "t1_start_cause_deadline_rpc": ("tier1_before_episode", "create_timeout"),
    "t1_timeout": ("tier1_before_episode", "create_timeout"),
    "t1_asyncio_timeout": ("tier1_before_episode", "create_timeout"),
    "t1_futures_timeout": ("tier1_before_episode", "create_timeout"),
    "t1_rpc_deadline": ("tier1_before_episode", "create_timeout"),
    "t1_unavail_deadline_status": ("tier1_before_episode", "create_timeout"),
    # Row 9 & Row 10 (before_episode transport)
    "t1_start_cause_unavail_rpc": ("tier1_before_episode", "transport_error"),
    "t1_rpc_unavail": ("tier1_before_episode", "transport_error"),
    "t1_suspend_unavail_before": ("tier1_before_episode", "transport_error"),
    "t1_unavail": ("tier1_before_episode", "transport_error"),
    # Row 11 (before_episode catch-all)
    "t1_start_crashed_before": ("tier1_before_episode", "other"),
    "t1_rpc_resource_exhausted": ("tier1_before_episode", "other"),
    "t1_rpc_unimplemented": ("tier1_before_episode", "other"),
    "t1_preflight": ("tier1_before_episode", "other"),
    "t1_protocol": ("tier1_before_episode", "other"),
    "t1_non_sdk_value_error": ("tier1_before_episode", "other"),
    "t1_futures_cancelled_before": ("tier1_before_episode", "other"),
    # Rows 1-5, 14, 16 (tier 2 policy)
    "t2_cmd_exit1": ("tier2_policy", "nonzero_exit"),
    "t2_cmd_oom_137": ("tier2_policy", "guest_oom"),
    "t2_cmd_timeout": ("tier2_policy", "command_timeout"),
    "t2_cmd_start": ("tier2_policy", "nonzero_exit"),
    "t2_file_not_found": ("tier2_policy", "nonzero_exit"),
    "t2_not_found": ("tier2_policy", "nonzero_exit"),
    "t2_invalid_arg": ("tier2_policy", "nonzero_exit"),
    "t2_wrapped_perm_denied": ("tier2_policy", "nonzero_exit"),
    "t2_wrapped_invalid_arg": ("tier2_policy", "nonzero_exit"),
    "t2_wrapped_failed_precond": ("tier2_policy", "nonzero_exit"),
    "t2_user_value_error": ("tier2_policy", "nonzero_exit"),
    "t2_user_runtime_error": ("tier2_policy", "nonzero_exit"),
    "t2_cancelled_error": ("tier2_policy", "nonzero_exit"),
    "t2_cancelled_before": ("tier2_policy", "nonzero_exit"),
    "t2_keyboard_interrupt": ("tier2_policy", "nonzero_exit"),
    "t2_keyboard_interrupt_before": ("tier2_policy", "nonzero_exit"),
    # Rows 12, 13, 15 (tier 3 during_episode)
    "t3_sandbox_crash": ("tier3_during_episode", "sandbox_crash"),
    "t3_wake_resume_none": ("tier3_during_episode", "wake_resume_failure"),
    "t3_infra_other": ("tier3_during_episode", "other"),
    "t3_unavail": ("tier3_during_episode", "other"),
    "t3_protocol": ("tier3_during_episode", "other"),
    "t3_rpc_unavail": ("tier3_during_episode", "other"),
    "t3_rpc_internal": ("tier3_during_episode", "other"),
    "t3_ttl_rpc_unavail": ("tier3_during_episode", "other"),
    "t3_get_egress_rpc_unavail": ("tier3_during_episode", "other"),
    "t3_check_egress_rpc_unavail": ("tier3_during_episode", "other"),
}


def _build_p25_outcome(kind: str, msg: str) -> tuple[str, BaseException | None, str | None, str]:
    """Build (status, exc, phase, client_op) for one generated AC-27 outcome."""
    import asyncio

    import grpc

    from ate_env_rl.errors import (
        START_FAILURE_CRASHED,
        START_FAILURE_NO_CAPACITY,
        CommandExecutionError,
        CommandStartError,
        CommandTimeoutError,
        FailedPreconditionError,
        InfrastructureError,
        InvalidArgumentError,
        NotFoundError,
        PermissionDeniedError,
        PreflightError,
        RpcError,
        SandboxProtocolError,
        SandboxStartError,
        SandboxUnavailableError,
    )
    from ate_env_rl.types import ExecResult

    if kind == "ok":
        return ("ok", None, None, "exec")
    if kind == "legacy_error":
        return ("error", None, None, "exec")
    if kind == "legacy_cancelled":
        return ("cancelled", None, None, "exec")

    # Tier 1 (before_episode) and row 6 (any phase)
    if kind == "t1_no_capacity":
        return ("error", SandboxStartError(msg, reason=START_FAILURE_NO_CAPACITY), "before_episode", "acquire")
    if kind == "t1_no_capacity_during":
        return ("error", SandboxStartError(msg, reason=START_FAILURE_NO_CAPACITY), "during_episode", "exec")
    if kind == "t1_start_cause_timeout":
        return ("error", _with_cause(SandboxStartError(msg), TimeoutError(msg)), "before_episode", "acquire")
    if kind == "t1_start_cause_asyncio_timeout":
        return ("error", _with_cause(SandboxStartError(msg), asyncio.TimeoutError(msg)), "before_episode", "acquire")
    if kind == "t1_start_cause_futures_timeout":
        return (
            "error",
            _with_cause(SandboxStartError(msg), concurrent.futures.TimeoutError(msg)),
            "before_episode",
            "acquire",
        )
    if kind == "t1_start_cause_deadline_rpc":
        return ("error", _with_cause(SandboxStartError(msg), RpcError(msg, grpc.StatusCode.DEADLINE_EXCEEDED)), "before_episode", "acquire")
    if kind == "t1_start_cause_unavail_rpc":
        return ("error", _with_cause(SandboxStartError(msg), RpcError(msg, grpc.StatusCode.UNAVAILABLE)), "before_episode", "acquire")
    if kind == "t1_start_crashed_before":
        return ("error", SandboxStartError(msg, reason=START_FAILURE_CRASHED), "before_episode", "create_environment")
    if kind == "t1_timeout":
        return ("error", TimeoutError(msg), "before_episode", "acquire")
    if kind == "t1_asyncio_timeout":
        return ("error", asyncio.TimeoutError(msg), "before_episode", "acquire")
    if kind == "t1_futures_timeout":
        return ("error", concurrent.futures.TimeoutError(msg), "before_episode", "acquire")
    if kind == "t1_rpc_deadline":
        return ("error", RpcError(msg, grpc.StatusCode.DEADLINE_EXCEEDED), "before_episode", "create_environment")
    if kind == "t1_rpc_unavail":
        return ("error", RpcError(msg, grpc.StatusCode.UNAVAILABLE), "before_episode", "create_environment")
    if kind == "t1_suspend_unavail_before":
        return ("error", RpcError(msg, grpc.StatusCode.UNAVAILABLE), "before_episode", "suspend_environment")
    if kind == "t1_rpc_resource_exhausted":
        return ("error", RpcError(msg, grpc.StatusCode.RESOURCE_EXHAUSTED), "before_episode", "create_environment")
    if kind == "t1_rpc_unimplemented":
        return ("error", RpcError(msg, grpc.StatusCode.UNIMPLEMENTED), "before_episode", "create_environment")
    if kind == "t1_unavail_deadline_status":
        return ("error", SandboxUnavailableError(msg, status="grpc DEADLINE_EXCEEDED"), "before_episode", "acquire")
    if kind == "t1_unavail":
        return ("error", SandboxUnavailableError(msg, status="grpc UNAVAILABLE"), "before_episode", "acquire")
    if kind == "t1_preflight":
        return ("error", PreflightError(msg), "before_episode", "acquire")
    if kind == "t1_protocol":
        return ("error", SandboxProtocolError(msg), "before_episode", "acquire")
    if kind == "t1_non_sdk_value_error":
        return ("error", ValueError(msg), "before_episode", "acquire")
    if kind == "t1_futures_cancelled_before":
        return ("error", concurrent.futures.CancelledError(msg), "before_episode", "acquire")

    # Tier 2 (policy)
    if kind == "t2_cmd_exit1":
        return (
            "error",
            CommandExecutionError(msg, result=ExecResult(exit_code=1, stdout=msg, stderr=msg, timed_out=False)),
            "during_episode",
            "exec",
        )
    if kind == "t2_cmd_oom_137":
        return (
            "error",
            CommandExecutionError(msg, result=ExecResult(exit_code=137, stdout=msg, stderr=msg, timed_out=False)),
            "during_episode",
            "exec",
        )
    if kind == "t2_cmd_timeout":
        return (
            "error",
            CommandTimeoutError(msg, result=ExecResult(exit_code=None, stdout=msg, stderr=msg, timed_out=True)),
            "during_episode",
            "exec",
        )
    if kind == "t2_cmd_start":
        return ("error", CommandStartError(msg), "during_episode", "exec")
    if kind == "t2_file_not_found":
        return ("error", FileNotFoundError(msg), "during_episode", "read_file")
    if kind == "t2_not_found":
        return ("error", NotFoundError(msg), "during_episode", "get_environment")
    if kind == "t2_invalid_arg":
        return ("error", InvalidArgumentError(msg), "during_episode", "set_environment_egress_policy")
    if kind == "t2_wrapped_perm_denied":
        return ("error", _with_cause(InfrastructureError(msg), PermissionDeniedError(msg)), "during_episode", "write_file")
    if kind == "t2_wrapped_invalid_arg":
        return ("error", _with_cause(SandboxProtocolError(msg), InvalidArgumentError(msg)), "during_episode", "write_file")
    if kind == "t2_wrapped_failed_precond":
        return ("error", _with_cause(InfrastructureError(msg), FailedPreconditionError(msg)), "during_episode", "exec")
    if kind == "t2_user_value_error":
        return ("error", ValueError(msg), "during_episode", "shell")
    if kind == "t2_user_runtime_error":
        return ("error", RuntimeError(msg), "during_episode", "shell")
    if kind == "t2_cancelled_error":
        return ("cancelled", asyncio.CancelledError(msg), "during_episode", "exec")
    if kind == "t2_cancelled_before":
        return ("cancelled", asyncio.CancelledError(msg), "before_episode", "acquire")
    if kind == "t2_keyboard_interrupt":
        return ("cancelled", KeyboardInterrupt(msg), "during_episode", "exec")
    if kind == "t2_keyboard_interrupt_before":
        return ("cancelled", KeyboardInterrupt(msg), "before_episode", "acquire")

    # Tier 3 (during_episode)
    if kind == "t3_sandbox_crash":
        return ("error", SandboxStartError(msg, reason=START_FAILURE_CRASHED), "during_episode", "exec")
    if kind == "t3_wake_resume_none":
        return ("error", SandboxStartError(msg), "during_episode", "exec")
    if kind == "t3_infra_other":
        return ("error", InfrastructureError(msg), "during_episode", "exec")
    if kind == "t3_unavail":
        return ("error", SandboxUnavailableError(msg, status="grpc UNAVAILABLE"), "during_episode", "read_file")
    if kind == "t3_protocol":
        return ("error", SandboxProtocolError(msg), "during_episode", "write_file")
    if kind == "t3_rpc_unavail":
        return ("error", RpcError(msg, grpc.StatusCode.UNAVAILABLE), "during_episode", "fork_environment")
    if kind == "t3_rpc_internal":
        return ("error", RpcError(msg, grpc.StatusCode.INTERNAL), "during_episode", "start_process")
    if kind == "t3_ttl_rpc_unavail":
        return ("error", RpcError(msg, grpc.StatusCode.UNAVAILABLE), "during_episode", "set_environment_time_to_live")
    if kind == "t3_get_egress_rpc_unavail":
        return ("error", RpcError(msg, grpc.StatusCode.UNAVAILABLE), "during_episode", "get_environment_egress_policy")
    if kind == "t3_check_egress_rpc_unavail":
        return ("error", RpcError(msg, grpc.StatusCode.UNAVAILABLE), "during_episode", "check_environment_egress")
    raise AssertionError(f"unexpected outcome kind: {kind}")


_TIER2_KINDS = tuple(k for k in _OUTCOME_KINDS if k.startswith("t2_"))
_FAIL_KINDS = tuple(k for k in _OUTCOME_KINDS if k != "ok")

_P25_OTEL_TRACER = None
_P25_OTEL_EXPORTER = None


def _p25_local_tracer():
    """Return a local (non-global) OTel tracer + InMemorySpanExporter when tracing extra exists."""
    global _P25_OTEL_TRACER, _P25_OTEL_EXPORTER
    if _P25_OTEL_TRACER is None:
        try:
            from opentelemetry.sdk.trace import TracerProvider
            from opentelemetry.sdk.trace.export import SimpleSpanProcessor
            from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
                InMemorySpanExporter,
            )
        except ImportError:
            return None, None
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        _P25_OTEL_TRACER = provider.get_tracer("p25_test")
        _P25_OTEL_EXPORTER = exporter
    _P25_OTEL_EXPORTER.clear()
    return _P25_OTEL_TRACER, _P25_OTEL_EXPORTER


# Weight "ok" alongside failing kinds so most non-empty sequences include at least
# one "ok" task for the tier-2 swap invariance check.
_p25_outcome_st = st.tuples(
    st.one_of(st.just("ok"), st.sampled_from(_FAIL_KINDS)),
    st.one_of(
        st.sampled_from(_MISLEADING_FRAGMENTS),
        st.text(min_size=0, max_size=40),
    ),
)


@settings(max_examples=120, deadline=None)
@given(
    outcomes=st.lists(_p25_outcome_st, min_size=0, max_size=100),
    target_rate=st.floats(min_value=1e-6, max_value=1.0, allow_nan=False, allow_infinity=False),
    target_mode=st.sampled_from(("random", "exact_boundary", "just_above", "just_below")),
    tier2_replacement=st.sampled_from(_TIER2_KINDS),
    alt_suffix=st.text(min_size=1, max_size=24),
)
@example(
    outcomes=[],
    target_rate=0.02,
    target_mode="random",
    tier2_replacement="t2_cmd_exit1",
    alt_suffix="alt",
)
@example(
    outcomes=[("ok", ""), ("t2_cmd_oom_137", "OOM"), ("t2_cancelled_before", "cancel")],
    target_rate=0.02,
    target_mode="random",
    tier2_replacement="t2_cmd_timeout",
    alt_suffix="alt",
)
@example(
    outcomes=[
        ("legacy_error", ""),
        ("t1_no_capacity", "no capacity"),
        ("t1_futures_timeout", "timeout"),
        ("t3_sandbox_crash", "crashed"),
    ],
    target_rate=0.02,
    target_mode="exact_boundary",
    tier2_replacement="t2_user_value_error",
    alt_suffix="alt",
)
@example(
    # Half-away-from-zero tie: 1/128 = 0.0078125 -> 0.007813 (not half-to-even 0.007812)
    # and exact_rate == target_rate -> meets_target is False (strict <).
    outcomes=[("t1_no_capacity", "tie")] + [("ok", "")] * 127,
    target_rate=0.02,
    target_mode="exact_boundary",
    tier2_replacement="t2_cancelled_before",
    alt_suffix="alt",
)
def test_fault_tier_accounting_properties_ac27(
    outcomes, target_rate, target_mode, tier2_replacement, alt_suffix
):
    """AC-27 / P-25: fault-tier accounting, oracle parity, tier 2 invariance, closed labels."""
    from ate_env_rl.faults import (
        FAULT_TIER_BEFORE_EPISODE,
        FAULT_TIER_DURING_EPISODE,
        FAULT_TIER_POLICY,
        PERMITTED_FAULT_PAIRS,
        classify_fault,
        format_fault_detail,
    )
    from ate_env_rl.telemetry import tracing as client_tracing

    assert set(_P25_EXPECTED_PAIRS) == set(_OUTCOME_KINDS)
    assert {
        _build_p25_outcome(k, "")[3]
        for k in _OUTCOME_KINDS
        if _P25_EXPECTED_PAIRS[k] is not None
    } == client_metrics.CLIENT_FAULT_OPERATIONS

    expected_infra_pre = sum(
        1
        for k, _ in outcomes
        if _P25_EXPECTED_PAIRS[k] is not None
        and _P25_EXPECTED_PAIRS[k][0] != FAULT_TIER_POLICY
    )
    effective_target_rate = target_rate
    if outcomes and expected_infra_pre > 0:
        exact_rate_pre = expected_infra_pre / len(outcomes)
        if target_mode == "exact_boundary":
            effective_target_rate = exact_rate_pre
        elif target_mode == "just_above":
            effective_target_rate = min(1.0, math.nextafter(exact_rate_pre, math.inf))
        elif target_mode == "just_below":
            effective_target_rate = max(1e-6, math.nextafter(exact_rate_pre, 0.0))

    try:
        import prometheus_client as prom
    except ImportError:
        prom = None

    tracer, exporter = _p25_local_tracer()

    # Fresh isolated Prometheus registries when metrics extra is installed.
    fleet_reg = prom.CollectorRegistry() if prom is not None else None
    obs = Observer(
        ObservabilityConfig(enable_metrics=prom is not None, target_rate=effective_target_rate),
        registry=fleet_reg,
    )
    obs.tracer = tracer

    prev_client_faults = client_metrics._CLIENT_FAULTS
    prev_enabled = client_metrics._ENABLED
    client_reg = None
    if prom is not None:
        client_reg = prom.CollectorRegistry()
        client_metrics._CLIENT_FAULTS = prom.Counter(
            "ate_env_client_faults_total",
            "Client faults (P-25 isolated)",
            ["operation", "tier", "category"],
            registry=client_reg,
        )
        client_metrics._ENABLED = True

    try:
        # AC-27.1: phase=None with exc always raises ValueError with zero side effects.
        with obs.run("p25", backend="mock") as rep:
            with pytest.raises(ValueError, match="phase"):
                obs.task_done("mock", "fam", "error", 0.1, exc=RuntimeError("probe"), phase=None)
            assert (rep.tasks_ok, rep.tasks_err) == (0, 0)
            if fleet_reg is not None:
                assert (
                    fleet_reg.get_sample_value(
                        "ate_env_fleet_tasks_total", {"strategy": "p25", "status": "error"}
                    )
                    is None
                )
                assert [
                    s
                    for fam in fleet_reg.collect()
                    if fam.name == "ate_env_fleet_faults"
                    for s in fam.samples
                    if s.name == "ate_env_fleet_faults_total"
                ] == []

            alt_rep = RunReport("p25", target_rate=effective_target_rate)
            swapped_rep = RunReport("p25", target_rate=effective_target_rate)
            swapped_one_ok = False
            has_legacy_unclassified = False
            sentinels: list[str] = []
            expected_t1 = 0
            expected_t2 = 0
            expected_t3 = 0
            expected_pair_counts: dict[tuple[str, str], int] = {}
            expected_client_counts: dict[tuple[str, str, str], int] = {}
            expected_span_pairs: list[tuple[str, str]] = []

            for idx, (kind, raw_msg) in enumerate(outcomes):
                sentinel = f"P25_SECRET_{idx}_TOKEN"
                sentinels.append(sentinel)
                msg_a = f"{sentinel}:{raw_msg}"
                msg_b = f"ALT_SECRET_{idx}_{alt_suffix}:different text"

                status, exc_a, phase, op = _build_p25_outcome(kind, msg_a)
                _, exc_b, _, _ = _build_p25_outcome(kind, msg_b)
                expected_pair = _P25_EXPECTED_PAIRS[kind]

                obs.task_done("mock", "fam", status, 0.1, exc=exc_a, phase=phase)
                alt_rep.add_task(status, exc=exc_b, phase=phase)

                if status == "ok" and not swapped_one_ok:
                    swapped_one_ok = True
                    sw_status, sw_exc, sw_phase, _ = _build_p25_outcome(tier2_replacement, msg_a)
                    swapped_rep.add_task(sw_status, exc=sw_exc, phase=sw_phase)
                else:
                    swapped_rep.add_task(status, exc=exc_a, phase=phase)

                if status != "ok" and exc_a is None:
                    assert expected_pair is None
                    has_legacy_unclassified = True
                elif status != "ok" and exc_a is not None:
                    assert phase is not None and exc_b is not None and expected_pair is not None
                    pair_a = classify_fault(exc_a, phase)
                    pair_b = classify_fault(exc_b, phase)
                    assert pair_a == expected_pair, (kind, phase, pair_a, expected_pair)
                    assert pair_b == expected_pair
                    assert pair_a in PERMITTED_FAULT_PAIRS
                    if expected_pair[0] == FAULT_TIER_BEFORE_EPISODE:
                        expected_t1 += 1
                    elif expected_pair[0] == FAULT_TIER_POLICY:
                        expected_t2 += 1
                    elif expected_pair[0] == FAULT_TIER_DURING_EPISODE:
                        expected_t3 += 1
                    expected_pair_counts[expected_pair] = (
                        expected_pair_counts.get(expected_pair, 0) + 1
                    )
                    client_key = (op, expected_pair[0], expected_pair[1])
                    expected_client_counts[client_key] = (
                        expected_client_counts.get(client_key, 0) + 1
                    )
                    detail_a = format_fault_detail(exc_a, pair_a[0])
                    detail_b = format_fault_detail(exc_b, pair_b[0])
                    assert detail_a == detail_b
                    if pair_a[0] == FAULT_TIER_POLICY:
                        assert detail_a is None
                    else:
                        assert isinstance(detail_a, str) and detail_a
                        assert len(detail_a) <= 200
                        assert "\n" not in detail_a and "\r" not in detail_a
                        assert sentinel not in detail_a

                    # Exercise client fault counter + span attributes on the same failure.
                    client_metrics.record_client_fault(op, exc_a, phase)
                    if tracer is not None:
                        span_phase = "acquire" if phase == "before_episode" else "process"
                        try:
                            with obs.phase(span_phase, backend="mock", family="fam"):
                                raise exc_a
                        except BaseException:
                            pass
                        with client_tracing.start_span(tracer, f"ate_env_client.{op}") as sp:
                            client_tracing.set_fault_attributes(sp, exc_a, phase)
                        expected_span_pairs.extend([expected_pair, expected_pair])

        fc = rep.to_dict()["fault_classification"]
        alt_fc = alt_rep.to_dict()["fault_classification"]
        swapped_fc = swapped_rep.to_dict()["fault_classification"]

        # 1. Independent oracle parity & infra_dropped == tier1_dropped + tier3_dropped
        assert fc["tier1_dropped"] == expected_t1
        assert fc["tier2_policy"] == expected_t2
        assert fc["tier3_dropped"] == expected_t3
        assert fc["infra_dropped"] == fc["tier1_dropped"] + fc["tier3_dropped"]

        # 2. Tier sum <= tasks_err (== when every failed task passes exc), all_rollouts == ok + err
        tier_sum = fc["tier1_dropped"] + fc["tier2_policy"] + fc["tier3_dropped"]
        assert fc["all_rollouts"] == rep.tasks_ok + rep.tasks_err == len(outcomes)
        assert tier_sum <= rep.tasks_err
        if not has_legacy_unclassified:
            assert tier_sum == rep.tasks_err
        else:
            assert tier_sum < rep.tasks_err

        # 3. Empty-run null invariant, half-away-from-zero 6-decimal rounding, strict < target
        if fc["all_rollouts"] == 0:
            assert fc["infra_fault_rate"] is None
            assert fc["meets_target"] is None
        else:
            exact = fc["infra_dropped"] / fc["all_rollouts"]
            assert fc["infra_fault_rate"] == math.floor(exact * 1e6 + 0.5) / 1e6
            assert fc["meets_target"] is (exact < effective_target_rate)
            if exact == effective_target_rate:
                assert fc["meets_target"] is False

        # 4. Tier 2 invariance: replacing an ok task with any tier2_policy leaves infra metrics unchanged
        assert swapped_fc["infra_dropped"] == fc["infra_dropped"]
        assert swapped_fc["infra_fault_rate"] == fc["infra_fault_rate"]
        assert swapped_fc["meets_target"] == fc["meets_target"]
        if swapped_one_ok:
            assert swapped_fc["tier2_policy"] == fc["tier2_policy"] + 1
        if outcomes and all(
            k == "ok" or k.startswith("t2_") or k.startswith("legacy_") for k, _ in outcomes
        ):
            assert fc["infra_dropped"] == 0
            assert fc["infra_fault_rate"] == 0.0
            assert fc["meets_target"] is True

        # 5. Message-string invariance across the whole RunReport.fault_classification
        assert fc == alt_fc

        # 6. Closed Go pairs, oracle counts & detail omission/allowlist on RunReport
        assert sum(c["dropped"] for c in fc["categories"]) == tier_sum
        assert {(c["tier"], c["category"]): c["dropped"] for c in fc["categories"]} == expected_pair_counts
        for cat in fc["categories"]:
            assert (cat["tier"], cat["category"]) in PERMITTED_FAULT_PAIRS
            if cat["tier"] == FAULT_TIER_POLICY:
                assert "example_err" not in cat
            elif "example_err" in cat:
                assert len(cat["example_err"]) <= 200
                assert "\n" not in cat["example_err"] and "\r" not in cat["example_err"]
                for s in sentinels:
                    assert s not in cat["example_err"]

        # 7. Prometheus fleet + client fault counters match oracle & stay strictly within Go's 13 pairs
        if fleet_reg is not None and client_reg is not None:
            fleet_counts: dict[tuple[str, str], float] = {}
            for fam in fleet_reg.collect():
                if fam.name == "ate_env_fleet_faults":
                    for s in fam.samples:
                        if s.name == "ate_env_fleet_faults_total":
                            pair = (s.labels["tier"], s.labels["category"])
                            assert pair in PERMITTED_FAULT_PAIRS
                            fleet_counts[pair] = fleet_counts.get(pair, 0.0) + s.value
            fleet_total = sum(fleet_counts.values())
            assert fleet_counts == {k: float(v) for k, v in expected_pair_counts.items()}
            err_c = fleet_reg.get_sample_value(
                "ate_env_fleet_tasks_total", {"strategy": "p25", "status": "error"}
            ) or 0.0
            can_c = fleet_reg.get_sample_value(
                "ate_env_fleet_tasks_total", {"strategy": "p25", "status": "cancelled"}
            ) or 0.0
            assert fleet_total == tier_sum
            if not has_legacy_unclassified:
                assert fleet_total == err_c + can_c
            else:
                assert fleet_total < err_c + can_c

            client_counts: dict[tuple[str, str, str], float] = {}
            for fam in client_reg.collect():
                if fam.name == "ate_env_client_faults":
                    for s in fam.samples:
                        if s.name == "ate_env_client_faults_total":
                            assert s.labels["operation"] in client_metrics.CLIENT_FAULT_OPERATIONS
                            pair = (s.labels["tier"], s.labels["category"])
                            assert pair in PERMITTED_FAULT_PAIRS
                            key = (s.labels["operation"], pair[0], pair[1])
                            client_counts[key] = client_counts.get(key, 0.0) + s.value
            client_total = sum(client_counts.values())
            assert client_counts == {k: float(v) for k, v in expected_client_counts.items()}
            assert client_total == tier_sum

        # 8. OTel spans: oracle pairs, closed pairs, tier 2 omits detail, tier 1/3 never leak message text
        if exporter is not None:
            observed_span_pairs: list[tuple[str, str]] = []
            for sp in exporter.get_finished_spans():
                if "ate_env.fault.tier" not in sp.attributes:
                    continue
                attrs = dict(sp.attributes)
                pair = (attrs["ate_env.fault.tier"], attrs["ate_env.fault.category"])
                observed_span_pairs.append(pair)
                assert pair in PERMITTED_FAULT_PAIRS
                if pair[0] == FAULT_TIER_POLICY:
                    assert "ate_env.fault.detail" not in attrs
                else:
                    detail = attrs["ate_env.fault.detail"]
                    assert isinstance(detail, str) and 0 < len(detail) <= 200
                    assert "\n" not in detail and "\r" not in detail
                    for s in sentinels:
                        assert s not in detail
            assert observed_span_pairs == expected_span_pairs
    finally:
        client_metrics._CLIENT_FAULTS = prev_client_faults
        client_metrics._ENABLED = prev_enabled


def test_fl94_classify_fault_sandbox_lost():
    """FL-94: classify_fault classifies SandboxLostError across during_episode and before_episode."""
    from ate_env_rl.errors import PermissionDeniedError, SandboxLostError
    from ate_env_rl.faults import PERMITTED_FAULT_PAIRS, classify_fault

    all_reasons = ("crashed", "deleted", "unreachable", "replaced", "restarted")

    # during_episode: crashed -> sandbox_crash; other four reasons (and None/unknown) -> other.
    crashed_pair = classify_fault(
        SandboxLostError("arbitrary text no capacity", reason="crashed", crash_reason="oom"),
        "during_episode",
    )
    assert crashed_pair == ("tier3_during_episode", "sandbox_crash")
    assert crashed_pair in PERMITTED_FAULT_PAIRS

    for reason in ("deleted", "unreachable", "replaced", "restarted", None, "other"):
        pair = classify_fault(
            SandboxLostError("crashed text ignored", reason=reason),
            "during_episode",
        )
        assert pair == ("tier3_during_episode", "other"), reason
        assert pair in PERMITTED_FAULT_PAIRS

    # Even with a policy __cause__, SandboxLostError subclasses SandboxUnavailableError and stays tier 3.
    wrapped = SandboxLostError("lost", reason="deleted")
    wrapped.__cause__ = PermissionDeniedError("denied")
    assert classify_fault(wrapped, "during_episode") == ("tier3_during_episode", "other")

    # before_episode: follows SandboxUnavailableError across all five reasons.
    for reason in all_reasons:
        timeout_pair = classify_fault(
            SandboxLostError("lost", reason=reason, status="grpc DEADLINE_EXCEEDED"),
            "before_episode",
        )
        assert timeout_pair == ("tier1_before_episode", "create_timeout"), reason
        assert timeout_pair in PERMITTED_FAULT_PAIRS

        for status in (None, "grpc UNAVAILABLE", "grpc INTERNAL"):
            transport_pair = classify_fault(
                SandboxLostError("lost", reason=reason, status=status),
                "before_episode",
            )
            assert transport_pair == ("tier1_before_episode", "transport_error"), (reason, status)
            assert transport_pair in PERMITTED_FAULT_PAIRS


def test_fl94_fault_detail_keeps_reason():
    """FL-94: format_fault_detail writes reason=<reason> for FL-88 reasons and omits others."""
    from ate_env_rl.errors import SandboxLostError, SandboxStartError
    from ate_env_rl.faults import format_fault_detail

    secret = "SECRET_CRASH_DETAIL_99"
    for reason in ("crashed", "deleted", "unreachable", "replaced", "restarted"):
        exc = SandboxLostError(
            f"message {secret}",
            reason=reason,
            crash_reason=f"crash {secret}",
            status="grpc UNAVAILABLE",
        )
        detail = format_fault_detail(exc, "tier3_during_episode")
        assert detail == f"SandboxLostError(reason={reason}, status=grpc UNAVAILABLE)"
        assert secret not in detail

        detail_t1 = format_fault_detail(
            SandboxLostError(f"msg {secret}", reason=reason), "tier1_before_episode"
        )
        assert detail_t1 == f"SandboxLostError(reason={reason})"
        assert format_fault_detail(exc, "tier2_policy") is None

    # Chained cause from FL-93 keeps structured fields only.
    chained = SandboxLostError(
        f"msg {secret}",
        reason="crashed",
        crash_reason=secret,
        status="grpc FAILED_PRECONDITION",
    )
    chained.__cause__ = SandboxStartError(f"inner {secret}", reason="crashed")
    detail_chained = format_fault_detail(chained, "tier3_during_episode")
    assert (
        detail_chained
        == "SandboxLostError(reason=crashed, status=grpc FAILED_PRECONDITION, cause=SandboxStartError)"
    )
    assert secret not in detail_chained

    # Any other reason value (unknown str, None, non-str, str subclass) is omitted.
    class _CustomStr(str):
        def __format__(self, spec: str) -> str:
            return f"CUSTOM_{secret}"

    for bad_reason in ("custom", f"bad {secret}", "", None, ["crashed"], _CustomStr("crashed")):
        exc = SandboxLostError(f"msg {secret}", reason=bad_reason)  # type: ignore[arg-type]
        detail = format_fault_detail(exc, "tier3_during_episode")
        assert detail == "SandboxLostError", bad_reason
        assert secret not in detail
