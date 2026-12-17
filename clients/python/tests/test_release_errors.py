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

"""A failed delete on release is recorded, not swallowed.

``release`` keeps not raising (cleanup must not crash a trainer), but the
failure reaches the RunReport, the Prometheus series, the release span and
the run's reap, which retries the delete and raises if it still fails.
"""

from __future__ import annotations

import asyncio

import grpc
import pytest

import ate_env_rl.async_fleet as async_fleet_mod
import ate_env_rl.fleet as fleet_mod
from ate_env_rl import AsyncSandboxFleet, FleetConfig, SandboxFleet, Task
from ate_env_rl._gen.ateenv.v1alpha import env_pb2
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.backend.substrate import SubstrateBackendDriver
from ate_env_rl.config import ObservabilityConfig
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
    ProcessExitedError,
    ProcessLostError,
    RpcError,
    SandboxLostError,
    SandboxProtocolError,
    SandboxStartError,
    SandboxUnavailableError,
    _is_sandbox_loss_error,
)
from ate_env_rl.observability import Observer, RunReport

from .fakes import FakeProc

IMG = "docker.io/library/python@sha256:" + "c" * 64


def _failing_delete(client, exc):
    real = client.delete
    calls: list[str] = []

    async def delete(id, *, atespace="ate-env"):
        calls.append(id)
        if exc is not None:
            raise exc
        return await real(id, atespace=atespace)

    client.delete = delete
    return calls, real


async def _driver_with_actor(client):
    driver = SubstrateBackendDriver(client=client, atespace="ate-env", worker_family="c2")
    obs = Observer(ObservabilityConfig(enable_metrics=False))
    driver.observer = obs
    inst = await driver.acquire_async("tmpl-x", run_id="run-1")
    return driver, obs, inst


async def test_failed_delete_does_not_raise_and_is_counted(fake_stack):
    client, fakes = fake_stack
    driver, obs, inst = await _driver_with_actor(client)
    _failing_delete(client, FailedPreconditionError("ReleaseExternalSnapshots: 403"))

    with obs.run("t") as report:
        await driver.release_async(inst.instance_id)  # must not raise

    assert report.release_errors == 1
    assert report.to_dict()["release_errors"] == 1
    assert "release_errors=1" in report.summary()
    # Still owned, so the run's reap tries again.
    assert inst.instance_id in driver._owned_actors


async def test_reap_retries_a_failed_release_and_raises_if_it_still_fails(fake_stack):
    client, fakes = fake_stack
    driver, _, inst = await _driver_with_actor(client)
    calls, _ = _failing_delete(client, FailedPreconditionError("403"))

    await driver.release_async(inst.instance_id)
    with pytest.raises(InfrastructureError, match="Failed to delete 1 environments"):
        await driver.reap_async("run-1")
    assert calls == [inst.instance_id, inst.instance_id]


async def test_reap_cleans_up_after_a_transient_release_failure(fake_stack):
    client, fakes = fake_stack
    driver, _, inst = await _driver_with_actor(client)
    _, real = _failing_delete(client, FailedPreconditionError("transient"))
    await driver.release_async(inst.instance_id)

    client.delete = real  # the cause is fixed before teardown
    assert await driver.reap_async("run-1") == 1
    assert ("ate-env", inst.instance_id) not in fakes.environments.environments
    assert inst.instance_id not in driver._owned_actors


async def test_not_found_on_delete_counts_as_released(fake_stack):
    client, fakes = fake_stack
    driver, obs, inst = await _driver_with_actor(client)
    _failing_delete(client, NotFoundError("environment already gone"))

    with obs.run("t") as report:
        await driver.release_async(inst.instance_id)
    assert report.release_errors == 0
    assert inst.instance_id not in driver._owned_actors
    assert await driver.reap_async("run-1") == 0


async def test_successful_release_records_no_error(fake_stack):
    client, fakes = fake_stack
    driver, obs, inst = await _driver_with_actor(client)
    with obs.run("t") as report:
        await driver.release_async(inst.instance_id)
    assert report.release_errors == 0
    assert "release_errors" not in report.summary()
    assert ("ate-env", inst.instance_id) not in fakes.environments.environments


async def test_fleet_run_report_and_metric_show_failed_releases(fake_stack):
    prom = pytest.importorskip("prometheus_client")
    client, fakes = fake_stack
    cfg = FleetConfig(backend="substrate", endpoint=client.endpoint, template="tmpl-test",
                      observability=ObservabilityConfig(enable_metrics=True))
    fleet = AsyncSandboxFleet(cfg)
    fleet.load_tasks([Task(id=f"t{i}", image=IMG) for i in range(3)])
    before = prom.REGISTRY.get_sample_value(
        "ate_env_fleet_release_failures_total", {"backend": "substrate"}) or 0.0
    _failing_delete(fleet.backend.client, FailedPreconditionError("403"))
    try:
        await fleet.run(lambda task, handle: None)
        assert fleet.report.release_errors == 3
        assert fleet.report.tasks_ok == 3  # the work itself succeeded
        fc = fleet.report.to_dict()["fault_classification"]
        assert (fc["all_rollouts"], fc["infra_dropped"], fc["categories"]) == (3, 0, [])
        after = prom.REGISTRY.get_sample_value(
            "ate_env_fleet_release_failures_total", {"backend": "substrate"})
        assert after - before == 3
        with pytest.raises(InfrastructureError):
            await fleet.teardown()
    finally:
        fleet.close()


async def test_release_span_is_marked_error(fake_stack):
    pytest.importorskip("opentelemetry.sdk")
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )

    # A local provider: never install the global one, which other tests own.
    provider = TracerProvider()
    exporter = InMemorySpanExporter()
    provider.add_span_processor(SimpleSpanProcessor(exporter))

    client, _ = fake_stack
    driver = SubstrateBackendDriver(client=client, atespace="ate-env", worker_family="c2")
    driver.tracer = provider.get_tracer("test")
    inst = await driver.acquire_async("tmpl-x", run_id="run-1")
    _failing_delete(client, FailedPreconditionError("gs://bucket/secret-path 403"))
    exporter.clear()
    await driver.release_async(inst.instance_id)

    release = [s for s in exporter.get_finished_spans() if s.name == "ate_env_client.release"]
    assert len(release) == 1
    assert release[0].status.status_code == trace.StatusCode.ERROR
    assert release[0].attributes["error.type"] == "FailedPreconditionError"
    assert "secret-path" not in (release[0].status.description or "")


def test_run_report_defaults_have_no_release_errors():
    r = RunReport("s")
    assert r.to_dict()["release_errors"] == 0


async def test_cancelled_release_propagates_and_keeps_the_environment_owned(fake_stack):
    import asyncio

    client, _fakes = fake_stack
    driver, obs, inst = await _driver_with_actor(client)
    _failing_delete(client, asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        with obs.run("t") as report:
            await driver.release_async(inst.instance_id)
    # Not recorded as a release failure, and still owned so reap retries it.
    assert report.release_errors == 0
    assert inst.instance_id in driver._owned_actors



class _FailingReap(Exception):
    pass


def _async_fleet_with_failing_reap(monkeypatch):
    fleet = AsyncSandboxFleet(FleetConfig(backend="mock", strategy="naive"))
    closed = []

    def reap(run_id):
        raise InfrastructureError("could not delete 1 environment(s)")

    async def close_async():
        closed.append(True)

    monkeypatch.setattr(fleet.backend, "reap", reap)
    monkeypatch.setattr(fleet, "close_async", close_async)  # what the exit awaits
    return fleet, closed


async def test_async_fleet_exit_keeps_the_body_exception(monkeypatch, caplog):
    fleet, closed = _async_fleet_with_failing_reap(monkeypatch)
    with pytest.raises(_FailingReap):
        async with fleet:
            raise _FailingReap("body failed")
    assert closed == [True]
    assert "Fleet teardown failed" in caplog.text


async def test_async_fleet_exit_raises_teardown_error_when_body_succeeds(monkeypatch):
    fleet, closed = _async_fleet_with_failing_reap(monkeypatch)
    with pytest.raises(InfrastructureError, match="could not delete"):
        async with fleet:
            pass
    assert closed == [True]


_STRATEGIES = ["none", "naive", "sliding", "pipelined"]


def _fleet_with_failing_reap(monkeypatch, strategy):
    from ate_env_rl import SandboxFleet

    fleet = SandboxFleet(FleetConfig(backend="mock", strategy=strategy, window_size=1))
    fleet.add_tasks([Task(id=f"t-{i}", image=f"img-{i}") for i in range(2)])

    def reap(run_id):
        raise InfrastructureError("could not delete 1 environment(s)")

    monkeypatch.setattr(fleet.backend, "reap", reap)
    return fleet


@pytest.mark.parametrize("strategy", _STRATEGIES)
def test_fleet_run_keeps_an_interrupt_when_the_teardown_fails(monkeypatch, caplog, strategy):
    fleet = _fleet_with_failing_reap(monkeypatch, strategy)

    def interrupted(task, handle):
        raise KeyboardInterrupt

    # The teardown error in the interrupt's place would turn a Ctrl-C into a
    # failed run with the wrong cause.
    with pytest.raises(KeyboardInterrupt):
        fleet.run(interrupted)
    assert "Fleet teardown failed after a failed run" in caplog.text
    assert "could not delete 1 environment(s)" in caplog.text


@pytest.mark.parametrize("strategy", ["naive", "sliding", "pipelined"])
def test_fleet_run_keeps_a_warm_error_when_the_teardown_fails(monkeypatch, caplog, strategy):
    fleet = _fleet_with_failing_reap(monkeypatch, strategy)

    def no_warm(*args, **kwargs):
        raise _FailingReap("warm failed")

    # naive warms in setup(), the window strategies in _warm_pools().
    monkeypatch.setattr(fleet, "setup" if strategy == "naive" else "_warm_pools", no_warm)
    with pytest.raises(_FailingReap, match="warm failed"):
        fleet.run(lambda task, handle: None)
    assert "Fleet teardown failed after a failed run" in caplog.text


@pytest.mark.parametrize("strategy", _STRATEGIES)
def test_fleet_run_raises_the_teardown_error_when_the_run_succeeds(monkeypatch, strategy):
    fleet = _fleet_with_failing_reap(monkeypatch, strategy)
    with pytest.raises(InfrastructureError, match="could not delete"):
        fleet.run(lambda task, handle: None)


def test_fleet_exit_keeps_the_body_exception_and_logs_the_teardown_error(monkeypatch, caplog):
    fleet = _fleet_with_failing_reap(monkeypatch, "naive")
    with pytest.raises(_FailingReap, match="body failed"):
        with fleet:
            raise _FailingReap("body failed")
    # The teardown error is not raised, so the log is the only place it shows.
    assert "Fleet teardown failed after an error in the body" in caplog.text
    assert "could not delete 1 environment(s)" in caplog.text


def test_fleet_exit_raises_the_teardown_error_when_the_body_succeeds(monkeypatch, caplog):
    fleet = _fleet_with_failing_reap(monkeypatch, "naive")
    with pytest.raises(InfrastructureError, match="could not delete"):
        with fleet:
            pass
    # Raised, so not also logged as a teardown that lost to a body error.
    assert "Fleet teardown failed" not in caplog.text


def test_pipelined_keeps_a_prefetch_error_when_the_teardown_fails(monkeypatch, caplog):
    fleet = _fleet_with_failing_reap(monkeypatch, "pipelined")
    real_warm = fleet._warm_pools
    warmed: list[list[str]] = []
    processed: list[str] = []

    def warm_pools(pools, **kwargs):
        warmed.append([img for img, _policy in pools])
        if len(warmed) > 1:  # window 1, warmed by the prefetch thread
            raise _FailingReap("prefetch failed")
        return real_warm(pools, **kwargs)

    monkeypatch.setattr(fleet, "_warm_pools", warm_pools)
    with pytest.raises(_FailingReap, match="prefetch failed"):
        fleet.run(lambda task, handle: processed.append(task.id))
    # Window 0 warmed and ran; the error is the one of the prefetch of window 1.
    assert warmed == [["img-0"], ["img-1"]]
    assert processed == ["t-0"]
    assert "Fleet teardown failed after a failed run" in caplog.text
    assert "could not delete 1 environment(s)" in caplog.text


@pytest.mark.parametrize("strategy", _STRATEGIES)
def test_strategy_without_teardown_does_not_tear_down_after_a_failed_body(
    monkeypatch, caplog, strategy
):
    from ate_env_rl.strategies import STRATEGIES

    fleet = _fleet_with_failing_reap(monkeypatch, strategy)
    teardowns: list[bool] = []
    monkeypatch.setattr(fleet, "teardown", lambda: teardowns.append(True))

    def interrupted(task, handle):
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        STRATEGIES[strategy](fleet, interrupted, 1, teardown=False)
    assert teardowns == []
    assert "Fleet teardown failed" not in caplog.text


@pytest.mark.parametrize("strategy", _STRATEGIES)
def test_strategy_without_teardown_does_not_tear_down_after_a_run_that_succeeds(
    monkeypatch, strategy
):
    from ate_env_rl.strategies import STRATEGIES

    fleet = _fleet_with_failing_reap(monkeypatch, strategy)
    teardowns: list[bool] = []
    monkeypatch.setattr(fleet, "teardown", lambda: teardowns.append(True))
    assert STRATEGIES[strategy](fleet, lambda task, handle: task.id, 1, teardown=False) == [
        "t-0",
        "t-1",
    ]
    assert teardowns == []


def test_fleet_close_logs_the_backend_close_error_that_the_teardown_error_replaces(
    monkeypatch, caplog
):
    fleet = _fleet_with_failing_reap(monkeypatch, "naive")

    def close():
        raise RuntimeError("channel close failed")

    monkeypatch.setattr(fleet.backend, "close", close, raising=False)
    # close() raises one error, the teardown's; the backend's is logged.
    with pytest.raises(InfrastructureError, match="could not delete"):
        fleet.close()
    assert "Backend close failed after a failed teardown" in caplog.text
    assert "channel close failed" in caplog.text


def test_fleet_close_raises_the_backend_close_error_when_the_teardown_succeeds(
    monkeypatch, caplog
):
    from ate_env_rl import SandboxFleet

    fleet = SandboxFleet(FleetConfig(backend="mock"))

    def close():
        raise RuntimeError("channel close failed")

    monkeypatch.setattr(fleet.backend, "close", close, raising=False)
    with pytest.raises(RuntimeError, match="channel close failed"):
        fleet.close()
    assert "Backend close failed" not in caplog.text


class _SubUnavailable(SandboxUnavailableError):
    pass


class _SubStart(SandboxStartError):
    pass


@pytest.mark.parametrize(
    ("exc", "not_found_means_lost", "expected"),
    [
        pytest.param(SandboxUnavailableError("u"), False, True, id="unavailable"),
        pytest.param(SandboxStartError("s", reason=START_FAILURE_CRASHED), False, True, id="start"),
        pytest.param(_SubUnavailable("su"), False, True, id="sub-unavailable"),
        pytest.param(_SubStart("ss"), False, True, id="sub-start"),
        pytest.param(RpcError("nf", grpc.StatusCode.NOT_FOUND), False, True, id="rpc-not-found"),
        pytest.param(RpcError("un", grpc.StatusCode.UNAVAILABLE), False, True, id="rpc-unavail"),
        pytest.param(RpcError("in", grpc.StatusCode.INTERNAL), False, True, id="rpc-internal"),
        pytest.param(RpcError("ab", grpc.StatusCode.ABORTED), False, True, id="rpc-aborted"),
        pytest.param(RpcError("uk", grpc.StatusCode.UNKNOWN), False, True, id="rpc-unknown"),
        pytest.param(RpcError("no-code", None), False, True, id="rpc-none"),
        pytest.param(
            RpcError("dl", grpc.StatusCode.DEADLINE_EXCEEDED), False, False, id="rpc-deadline"
        ),
        pytest.param(
            RpcError("re", grpc.StatusCode.RESOURCE_EXHAUSTED), False, False, id="rpc-exhausted"
        ),
        pytest.param(
            RpcError("ui", grpc.StatusCode.UNIMPLEMENTED), False, False, id="rpc-unimplemented"
        ),
        pytest.param(
            RpcError("ia", grpc.StatusCode.INVALID_ARGUMENT), False, False, id="rpc-invalid-arg"
        ),
        pytest.param(
            RpcError("pd", grpc.StatusCode.PERMISSION_DENIED), False, False, id="rpc-perm-denied"
        ),
        pytest.param(
            RpcError("fp", grpc.StatusCode.FAILED_PRECONDITION), False, False, id="rpc-failed-pre"
        ),
        pytest.param(NotFoundError("environment x missing"), False, True, id="nf-environment"),
        pytest.param(NotFoundError("Actor y gone"), False, True, id="nf-actor"),
        pytest.param(
            NotFoundError('not found: actor "dev1" not found'),
            False,
            True,
            id="nf-substrate-actor",
        ),
        pytest.param(
            NotFoundError('ate: getting "dev1": not found: actor "dev1" not found'),
            False,
            True,
            id="nf-wrapped-actor",
        ),
        pytest.param(
            NotFoundError('file "/src/actor_critic.py" not found'),
            False,
            False,
            id="nf-guest-file-actor-path",
        ),
        pytest.param(
            NotFoundError('file "/app/environment.yml" not found'),
            False,
            False,
            id="nf-guest-file-env-path",
        ),
        pytest.param(
            NotFoundError("open /src/actor_critic.py: no such file or directory"),
            False,
            False,
            id="nf-open-file-actor-path",
        ),
        pytest.param(
            NotFoundError("open /app/environment.yml: no such file or directory"),
            False,
            False,
            id="nf-open-file-env-path",
        ),
        pytest.param(NotFoundError("no such file"), False, False, id="nf-file-default"),
        pytest.param(NotFoundError("no such file"), True, True, id="nf-file-check-egress"),
        pytest.param(CommandStartError("cs"), False, False, id="command-start"),
        pytest.param(
            ProcessLostError('process proc-1 lost after 0 output bytes: process "proc-1" not found'),
            False,
            False,
            id="process-lost",
        ),
        pytest.param(
            ProcessLostError('process proc-1 lost after 0 output bytes: process "proc-1" not found'),
            True,
            False,
            id="process-lost-not-found-means-lost",
        ),
        pytest.param(SandboxProtocolError("sp"), False, False, id="sandbox-protocol"),
        pytest.param(ProcessExitedError("pe"), False, False, id="process-exited"),
        pytest.param(InfrastructureError("bare"), False, False, id="bare-infra"),
        pytest.param(CommandTimeoutError("to"), False, False, id="command-timeout"),
        pytest.param(asyncio.CancelledError("cancel"), False, False, id="cancelled"),
    ],
)
def test_fl58_is_sandbox_loss_error(exc, not_found_means_lost, expected):
    """FL-58: _is_sandbox_loss_error classifies loss subclasses, raw RPCs, and non-loss errors."""
    assert _is_sandbox_loss_error(exc, not_found_means_lost=not_found_means_lost) is expected


_FL58_ERROR_PARAMS = [
    pytest.param(
        SandboxUnavailableError,
        lambda label, sid: SandboxUnavailableError(f"{label} failed", sandbox_id=sid),
        id="SandboxUnavailableError",
    ),
    pytest.param(
        SandboxStartError,
        lambda label, sid: SandboxStartError(
            f"{label} failed", sandbox_id=sid, reason=START_FAILURE_CRASHED
        ),
        id="SandboxStartError-crashed",
    ),
    pytest.param(
        SandboxStartError,
        lambda label, sid: SandboxStartError(
            f"{label} failed", sandbox_id=sid, reason=START_FAILURE_NO_CAPACITY
        ),
        id="SandboxStartError-no-capacity",
    ),
    pytest.param(
        SandboxStartError,
        lambda label, sid: SandboxStartError(f"{label} failed", sandbox_id=sid, reason=None),
        id="SandboxStartError-none",
    ),
    pytest.param(
        _SubUnavailable,
        lambda label, sid: _SubUnavailable(f"{label} failed", sandbox_id=sid),
        id="SubUnavailable",
    ),
    pytest.param(
        _SubStart,
        lambda label, sid: _SubStart(f"{label} failed", sandbox_id=sid),
        id="SubStart",
    ),
]

_FL58_SYNC_CALLS = [
    pytest.param("exec", "exec", lambda h: h.exec("echo hi"), id="exec"),
    pytest.param("write_file", "write_file", lambda h: h.write_file("/a", "b"), id="write_file"),
    pytest.param(
        "read_file_bytes", "read_file_bytes", lambda h: h.read_file_bytes("/a"), id="read_file"
    ),
    pytest.param("initialize", "initialize", lambda h: h.initialize("echo init"), id="initialize"),
    pytest.param(
        "check_egress",
        "check_egress",
        lambda h: h.check_egress(["example.com"]),
        id="check_egress",
    ),
]

_FL58_ASYNC_CALLS = [
    pytest.param("exec_async", "exec_async", lambda h: h.exec_async("echo hi"), id="exec_async"),
    pytest.param(
        "write_file_async",
        "write_file_async",
        lambda h: h.write_file_async("/a", "b"),
        id="write_file_async",
    ),
    pytest.param(
        "read_file_bytes_async",
        "read_file_bytes_async",
        lambda h: h.read_file_bytes_async("/a"),
        id="read_file_async",
    ),
    pytest.param(
        "check_egress_async",
        "check_egress_async",
        lambda h: h.check_egress_async(["example.com"]),
        id="check_egress_async",
    ),
]


@pytest.mark.parametrize("via", ["fleet", "handle"])
@pytest.mark.parametrize(("err_cls", "err_factory"), _FL58_ERROR_PARAMS)
@pytest.mark.parametrize(("label", "rt_attr", "call_fn"), _FL58_SYNC_CALLS)
async def test_fl58_recycle_deletes_after_sandbox_loss_error(
    fake_stack,
    monkeypatch,
    lifecycle_rpc_spy,
    phase_recorder,
    label,
    rt_attr,
    call_fn,
    err_cls,
    err_factory,
    via,
):
    """FL-58: all 5 sync guest methods delete on recycle after sandbox-loss errors."""
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    ctx = f"({label}, {err_cls.__name__}, {via})"

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="tmpl-test")
        )
        phases = phase_recorder(fleet._obs)
        try:
            h = fleet.acquire(Task(id=f"sync-{label}-{via}", image=IMG))

            def _fail(*args, **kwargs):
                raise err_factory(label, h.sandbox_id)

            monkeypatch.setattr(h.runtime, rt_attr, _fail)
            with pytest.raises(err_cls):
                call_fn(h)
            suspends.clear()
            deletes.clear()
            phases.clear()
            if via == "fleet":
                fleet.recycle(h)
                assert phases == ["release"], f"{ctx}: expected release phase, got {phases}"
            else:
                h.recycle()
            assert ("ate-env", h.sandbox_id) not in fakes.environments.environments, ctx
            assert suspends == [], f"{ctx}: unexpected suspend {suspends}"
            assert deletes == [h.sandbox_id], f"{ctx}: expected delete, got {deletes}"
            assert fleet.pool_size(IMG) == 0, ctx
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


@pytest.mark.parametrize("via", ["fleet", "handle"])
@pytest.mark.parametrize(("err_cls", "err_factory"), _FL58_ERROR_PARAMS)
@pytest.mark.parametrize(("label", "rt_attr", "call_fn"), _FL58_ASYNC_CALLS)
async def test_fl58_recycle_deletes_after_sandbox_loss_error_async(
    fake_stack,
    monkeypatch,
    lifecycle_rpc_spy,
    phase_recorder,
    label,
    rt_attr,
    call_fn,
    err_cls,
    err_factory,
    via,
):
    """FL-58: all 4 async guest methods delete on recycle after sandbox-loss errors."""
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    ctx = f"({label}, {err_cls.__name__}, {via})"

    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="tmpl-test")
    )
    phases = phase_recorder(fleet.observer)
    try:
        h = await fleet.acquire(Task(id=f"async-{label}-{via}", image=IMG))

        async def _fail_async(*args, **kwargs):
            raise err_factory(label, h.sandbox_id)

        monkeypatch.setattr(h.runtime, rt_attr, _fail_async)
        with pytest.raises(err_cls):
            await call_fn(h)
        suspends.clear()
        deletes.clear()
        phases.clear()
        if via == "fleet":
            await fleet.recycle(h)
            assert phases == ["release"], f"{ctx}: expected release phase, got {phases}"
        else:
            await h.recycle_async()
        assert ("ate-env", h.sandbox_id) not in fakes.environments.environments, ctx
        assert suspends == [], f"{ctx}: unexpected suspend {suspends}"
        assert deletes == [h.sandbox_id], f"{ctx}: expected delete, got {deletes}"
        assert fleet.pool_size(IMG) == 0, ctx
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl58_mock_trace_records_delete_after_sandbox_loss(monkeypatch):
    """FL-58: trace mode emits 'delete' rather than 'suspend' on MockBackendDriver."""
    trace_events: list[str] = []
    monkeypatch.setattr(fleet_mod, "is_trace_mode", lambda: True)
    monkeypatch.setattr(async_fleet_mod, "is_trace_mode", lambda: True)
    monkeypatch.setattr(fleet_mod, "record_trace_event", lambda ev, **kw: trace_events.append(ev))
    monkeypatch.setattr(
        async_fleet_mod, "record_trace_event", lambda ev, **kw: trace_events.append(ev)
    )

    mock_sync = SandboxFleet(driver=MockBackendDriver())
    try:
        h_mock = mock_sync.acquire(Task(id="mock-sync", image=IMG))
        h_mock.runtime.set_response(
            "dead", SandboxUnavailableError("lost", sandbox_id=h_mock.sandbox_id)
        )
        with pytest.raises(SandboxUnavailableError):
            h_mock.exec("dead")
        trace_events.clear()
        mock_sync.recycle(h_mock)
        assert trace_events == ["delete"]
        assert h_mock.sandbox_id not in mock_sync.backend.instances
    finally:
        mock_sync.close()

    mock_async = AsyncSandboxFleet(driver=MockBackendDriver())
    try:
        h_mock_async = await mock_async.acquire(Task(id="mock-async", image=IMG))
        h_mock_async.runtime.set_response(
            "dead", SandboxStartError("crashed", sandbox_id=h_mock_async.sandbox_id)
        )
        with pytest.raises(SandboxStartError):
            await h_mock_async.exec_async("dead")
        trace_events.clear()
        await mock_async.recycle(h_mock_async)
        assert trace_events == ["delete"]
        assert h_mock_async.sandbox_id not in mock_async.backend.instances
    finally:
        await mock_async.teardown()
        await mock_async.close_async()


async def test_fl58_recycle_deletes_when_suspend_would_succeed(
    fake_stack, monkeypatch, lifecycle_rpc_spy, phase_recorder
):
    """FL-58: real gRPC sandbox-loss errors delete on recycle while actors are RUNNING."""
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="tmpl-test")
        )
        phases = phase_recorder(fleet._obs)
        try:
            h_unavail = fleet.acquire(Task(id="t-unavail", image=IMG))
            h_start = fleet.acquire(Task(id="t-start", image=IMG))
            h_egress_unavail = fleet.acquire(Task(id="t-egress-unavail", image=IMG))
            h_egress_unknown = fleet.acquire(Task(id="t-egress-unknown", image=IMG))
            h_egress_none = fleet.acquire(Task(id="t-egress-none", image=IMG))
            h_egress_gone = fleet.acquire(Task(id="t-egress-gone", image=IMG))
            h_egress_reworded = fleet.acquire(Task(id="t-egress-reworded", image=IMG))
            h_healthy = fleet.acquire(Task(id="t-healthy", image=IMG))
            all_handles = (
                h_unavail,
                h_start,
                h_egress_unavail,
                h_egress_unknown,
                h_egress_none,
                h_egress_gone,
                h_egress_reworded,
                h_healthy,
            )
            for h in all_handles:
                env = fakes.environments.environments[("ate-env", h.sandbox_id)]
                assert env.status == env_pb2.ENVIRONMENT_STATUS_RUNNING

            # Empty start-failure reason maps to RpcError(UNAVAILABLE) -> SandboxUnavailableError.
            fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "guest unreachable", "")
            with pytest.raises(SandboxUnavailableError):
                h_unavail.exec("echo hi")
            assert (
                fakes.environments.environments[("ate-env", h_unavail.sandbox_id)].status
                == env_pb2.ENVIRONMENT_STATUS_RUNNING
            )

            fakes.processes.start_failure = (
                grpc.StatusCode.UNAVAILABLE,
                "guest crashed",
                START_FAILURE_CRASHED,
            )
            with pytest.raises(SandboxLostError) as exc_start:
                h_start.exec("echo hi")
            assert exc_start.value.reason == START_FAILURE_CRASHED
            assert isinstance(exc_start.value.__cause__, SandboxStartError)
            assert (
                fakes.environments.environments[("ate-env", h_start.sandbox_id)].status
                == env_pb2.ENVIRONMENT_STATUS_RUNNING
            )
            fakes.processes.start_failure = None

            # Unmapped check_egress raises raw RpcError (UNAVAILABLE/UNKNOWN/None) or NotFoundError.
            fakes.environments.egress_start_failure = (
                grpc.StatusCode.UNAVAILABLE,
                "guest unreachable",
                "",
            )
            with pytest.raises(RpcError):
                h_egress_unavail.check_egress(["pypi.org"])

            fakes.environments.egress_start_failure = (
                grpc.StatusCode.UNKNOWN,
                "unknown transport error",
                "",
            )
            with pytest.raises(RpcError):
                h_egress_unknown.check_egress(["pypi.org"])
            fakes.environments.egress_start_failure = None

            monkeypatch.setattr(
                h_egress_none.runtime,
                "check_egress",
                lambda *a, **kw: (_ for _ in ()).throw(RpcError("no code", None)),
            )
            with pytest.raises(RpcError):
                h_egress_none.check_egress(["pypi.org"])

            fakes.environments.environments.pop(("ate-env", h_egress_gone.sandbox_id))
            with pytest.raises(NotFoundError):
                h_egress_gone.check_egress(["pypi.org"])

            monkeypatch.setattr(
                h_egress_reworded.runtime,
                "check_egress",
                lambda *a, **kw: (_ for _ in ()).throw(NotFoundError("env x missing")),
            )
            with pytest.raises(NotFoundError):
                h_egress_reworded.check_egress(["pypi.org"])

            # Prove suspend succeeds on the same stack for a healthy RUNNING actor.
            suspends.clear()
            deletes.clear()
            phases.clear()
            fleet.recycle(h_healthy)
            assert suspends == [h_healthy.sandbox_id]
            assert deletes == []
            assert phases == ["recycle"]
            assert fleet.pool_size(IMG) == 1

            # All lost handles delete without calling suspend.
            lost = (
                h_unavail,
                h_start,
                h_egress_unavail,
                h_egress_unknown,
                h_egress_none,
                h_egress_gone,
                h_egress_reworded,
            )
            suspends.clear()
            deletes.clear()
            phases.clear()
            fleet.recycle(h_unavail)
            assert phases == ["release"]
            h_start.recycle()
            fleet.recycle(h_egress_unavail)
            h_egress_unknown.recycle()
            fleet.recycle(h_egress_none)
            h_egress_gone.recycle()
            fleet.recycle(h_egress_reworded)
            assert suspends == []
            assert deletes == [h.sandbox_id for h in lost]
            for h in lost:
                assert ("ate-env", h.sandbox_id) not in fakes.environments.environments
            assert fleet.pool_size(IMG) == 1
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl58_healthy_sandbox_errors_still_recycle(
    fake_stack, monkeypatch, lifecycle_rpc_spy, phase_recorder
):
    """FL-58: healthy-sandbox errors, permission denied, deadlines, cancellations and a lost process still pool."""
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="tmpl-test")
        )
        phases = phase_recorder(fleet._obs)
        try:
            h_cmd_start = fleet.acquire(Task(id="t-cmd-start", image=IMG))

            def _fail_cmd_start(*args, **kwargs):
                raise CommandStartError("missing binary", sandbox_id=h_cmd_start.sandbox_id)

            monkeypatch.setattr(h_cmd_start.runtime, "exec", _fail_cmd_start)
            with pytest.raises(CommandStartError):
                h_cmd_start.exec(["missing-bin"])

            # A lost process (a cold boot on resume, or the guest pruned the
            # exited process) leaves a running sandbox, so it pools.
            h_lost_proc = fleet.acquire(Task(id="t-lost-proc", image=IMG))

            def _fail_lost_proc(*args, **kwargs):
                raise ProcessLostError(
                    "process proc-9 lost after 0 output bytes: process \"proc-9\" not found",
                    sandbox_id=h_lost_proc.sandbox_id,
                    status="grpc NOT_FOUND",
                    process_id="proc-9",
                )

            monkeypatch.setattr(h_lost_proc.runtime, "exec", _fail_lost_proc)
            with pytest.raises(ProcessLostError):
                h_lost_proc.exec("sleep 600")

            h_proto = fleet.acquire(Task(id="t-proto", image=IMG))
            with pytest.raises(SandboxProtocolError):
                h_proto.write_file("", "x")

            h_perm_read = fleet.acquire(Task(id="t-perm-read", image=IMG))
            with pytest.raises(InfrastructureError):
                h_perm_read.read_file_bytes("../x")

            h_perm_write = fleet.acquire(Task(id="t-perm-write", image=IMG))
            with pytest.raises(InfrastructureError):
                h_perm_write.write_file("../x", b"x")

            h_exec_err = fleet.acquire(Task(id="t-exec-err", image=IMG))
            fakes.processes.next_procs.append(FakeProc(exit_code=1))
            with pytest.raises(CommandExecutionError):
                h_exec_err.exec("false")

            h_fnf = fleet.acquire(Task(id="t-fnf", image=IMG))
            with pytest.raises(FileNotFoundError):
                h_fnf.read_file_bytes("/missing.txt")

            h_bad_egress = fleet.acquire(Task(id="t-bad-egress", image=IMG))
            with pytest.raises(InvalidArgumentError):
                h_bad_egress.check_egress(["not a host!"])

            h_egress_deadline = fleet.acquire(Task(id="t-egress-deadline", image=IMG))
            fakes.environments.egress_start_failure = (
                grpc.StatusCode.DEADLINE_EXCEEDED,
                "deadline exceeded",
                "",
            )
            with pytest.raises(RpcError):
                h_egress_deadline.check_egress(["pypi.org"])
            fakes.environments.egress_start_failure = None

            h_cancel = fleet.acquire(Task(id="t-cancel", image=IMG))

            def _fail_cancel(*args, **kwargs):
                raise asyncio.CancelledError("caller timed out")

            monkeypatch.setattr(h_cancel.runtime, "exec", _fail_cancel)
            with pytest.raises(asyncio.CancelledError):
                h_cancel.exec("echo hi")

            suspends.clear()
            deletes.clear()
            phases.clear()

            fleet.recycle(h_cmd_start)
            fleet.recycle(h_proto)
            assert phases == ["recycle", "recycle"]

            h_perm_read.recycle()
            h_perm_write.recycle()
            h_exec_err.recycle()
            h_fnf.recycle()
            h_bad_egress.recycle()
            h_egress_deadline.recycle()
            h_cancel.recycle()
            h_lost_proc.recycle()

            expected = [
                h_cmd_start.sandbox_id,
                h_proto.sandbox_id,
                h_perm_read.sandbox_id,
                h_perm_write.sandbox_id,
                h_exec_err.sandbox_id,
                h_fnf.sandbox_id,
                h_bad_egress.sandbox_id,
                h_egress_deadline.sandbox_id,
                h_cancel.sandbox_id,
                h_lost_proc.sandbox_id,
            ]
            assert suspends == expected
            assert deletes == []
            assert fleet.pool_size(IMG) == len(expected)
            for sid in expected:
                assert ("ate-env", sid) in fakes.environments.environments
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl58_failed_delete_keeps_actor_owned_for_reap(
    fake_stack, lifecycle_rpc_spy, phase_recorder
):
    """FL-58: a failed delete after sandbox loss counts release_errors and keeps actor for reap."""
    client, fakes = fake_stack
    suspends, _ = lifecycle_rpc_spy

    def _run() -> None:
        # 1. Persistent delete failure: recycle records release_errors, teardown retries and raises.
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="tmpl-test")
        )
        phases = phase_recorder(fleet._obs)
        try:
            h = fleet.acquire(Task(id="t-persist", image=IMG))
            fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "guest unreachable", "")
            with pytest.raises(SandboxUnavailableError):
                h.exec("echo hi")
            fakes.processes.start_failure = None

            calls, _ = _failing_delete(fleet.backend.client, FailedPreconditionError("403"))
            suspends.clear()
            phases.clear()
            with fleet._obs.run("t") as report:
                fleet.recycle(h)

            assert suspends == []
            assert phases == ["release"]
            assert report.release_errors == 1
            assert fleet.pool_size(IMG) == 0
            assert h.sandbox_id in fleet.backend._owned_actors
            assert ("ate-env", h.sandbox_id) in fakes.environments.environments
            with pytest.raises(InfrastructureError, match="Failed to delete 1 environments"):
                fleet.teardown()
            assert calls == [h.sandbox_id, h.sandbox_id]
        finally:
            fleet.backend.close()

        # 2. Transient delete failure: recycle fails, then teardown deletes after cause clears.
        fleet2 = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="tmpl-test")
        )
        try:
            h2 = fleet2.acquire(Task(id="t-transient", image=IMG))
            fakes.processes.start_failure = (
                grpc.StatusCode.UNAVAILABLE,
                "guest crashed",
                START_FAILURE_CRASHED,
            )
            with pytest.raises(SandboxLostError) as exc_h2:
                h2.exec("echo hi")
            assert exc_h2.value.reason == START_FAILURE_CRASHED
            assert isinstance(exc_h2.value.__cause__, SandboxStartError)
            fakes.processes.start_failure = None

            calls2, real_delete2 = _failing_delete(
                fleet2.backend.client, FailedPreconditionError("transient")
            )
            with fleet2._obs.run("t2") as report2:
                fleet2.recycle(h2)
            assert report2.release_errors == 1
            assert fleet2.pool_size(IMG) == 0
            assert h2.sandbox_id in fleet2.backend._owned_actors

            fleet2.backend.client.delete = real_delete2
            fleet2.teardown()
            assert calls2 == [h2.sandbox_id]
            assert ("ate-env", h2.sandbox_id) not in fakes.environments.environments
            assert h2.sandbox_id not in fleet2.backend._owned_actors
        finally:
            fleet2.close()

    await asyncio.to_thread(_run)


async def test_fl58_read_file_bytes_env_not_found_deletes_and_missing_file_recycles(
    fake_stack, lifecycle_rpc_spy, phase_recorder
):
    """FL-58: read_file_bytes maps env NotFoundError to SandboxUnavailableError and deletes on recycle, while missing guest files (including paths containing actor or environment) still raise FileNotFoundError and recycle."""
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="tmpl-test")
        )
        phases = phase_recorder(fleet._obs)
        try:
            h_deleting = fleet.acquire(Task(id="t-read-deleting", image=IMG))
            h_deleted = fleet.acquire(Task(id="t-read-deleted", image=IMG))
            h_actor = fleet.acquire(Task(id="t-read-actor", image=IMG))
            h_prefixed = fleet.acquire(Task(id="t-read-prefixed", image=IMG))
            h_missing = fleet.acquire(Task(id="t-read-missing", image=IMG))
            h_missing_handle = fleet.acquire(Task(id="t-read-missing-h", image=IMG))
            h_actor_path_fake = fleet.acquire(Task(id="t-read-actor-fake", image=IMG))
            h_env_path_fake = fleet.acquire(Task(id="t-read-env-fake", image=IMG))
            h_actor_path_guest = fleet.acquire(Task(id="t-read-actor-guest", image=IMG))
            h_env_path_guest = fleet.acquire(Task(id="t-read-env-guest", image=IMG))

            fakes.filesystem.start_failure = (
                grpc.StatusCode.NOT_FOUND,
                f"environment ate-env/{h_deleting.sandbox_id} is being deleted",
                "",
            )
            with pytest.raises(SandboxUnavailableError) as deleting_exc:
                h_deleting.read_file_bytes("/a.txt")
            assert deleting_exc.value.sandbox_id == h_deleting.sandbox_id
            assert deleting_exc.value.retryable is True
            assert isinstance(deleting_exc.value.__cause__, NotFoundError)

            fakes.filesystem.start_failure = (
                grpc.StatusCode.NOT_FOUND,
                f'environment "{h_deleted.sandbox_id}" not found',
                "",
            )
            with pytest.raises(SandboxUnavailableError) as deleted_exc:
                h_deleted.read_file_bytes("/a.txt")
            assert deleted_exc.value.sandbox_id == h_deleted.sandbox_id
            assert deleted_exc.value.retryable is True
            assert isinstance(deleted_exc.value.__cause__, NotFoundError)

            fakes.filesystem.start_failure = (
                grpc.StatusCode.NOT_FOUND,
                f"actor ate-env/{h_actor.sandbox_id} not found",
                "",
            )
            with pytest.raises(SandboxUnavailableError) as actor_exc:
                h_actor.read_file_bytes("/a.txt")
            assert actor_exc.value.sandbox_id == h_actor.sandbox_id
            assert actor_exc.value.retryable is True
            assert isinstance(actor_exc.value.__cause__, NotFoundError)

            fakes.filesystem.start_failure = (
                grpc.StatusCode.NOT_FOUND,
                f'not found: actor "{h_prefixed.sandbox_id}" not found',
                "",
            )
            with pytest.raises(SandboxUnavailableError) as prefixed_exc:
                h_prefixed.read_file_bytes("/a.txt")
            assert prefixed_exc.value.sandbox_id == h_prefixed.sandbox_id
            assert prefixed_exc.value.retryable is True
            assert isinstance(prefixed_exc.value.__cause__, NotFoundError)

            # Real guest format (guest/filesystem/service.go) with actor/environment in path.
            fakes.filesystem.start_failure = (
                grpc.StatusCode.NOT_FOUND,
                'file "/src/actor_critic.py" not found',
                "",
            )
            with pytest.raises(FileNotFoundError):
                h_actor_path_guest.read_file_bytes("/src/actor_critic.py")

            fakes.filesystem.start_failure = (
                grpc.StatusCode.NOT_FOUND,
                'file "/app/environment.yml" not found',
                "",
            )
            with pytest.raises(FileNotFoundError):
                h_env_path_guest.read_file_bytes("/app/environment.yml")
            fakes.filesystem.start_failure = None

            # FakeFileSystemService format (open <path>: no such file or directory).
            with pytest.raises(FileNotFoundError):
                h_missing.read_file_bytes("/no-such-file.txt")
            with pytest.raises(FileNotFoundError):
                h_missing_handle.read_file_bytes("/no-such-file.txt")
            with pytest.raises(FileNotFoundError):
                h_actor_path_fake.read_file_bytes("/src/actor_critic.py")
            with pytest.raises(FileNotFoundError):
                h_env_path_fake.read_file_bytes("/app/environment.yml")

            suspends.clear()
            deletes.clear()
            phases.clear()

            fleet.recycle(h_deleting)
            h_deleted.recycle()
            fleet.recycle(h_actor)
            fleet.recycle(h_prefixed)
            assert phases == ["release", "release", "release"]
            assert suspends == []
            assert deletes == [
                h_deleting.sandbox_id,
                h_deleted.sandbox_id,
                h_actor.sandbox_id,
                h_prefixed.sandbox_id,
            ]
            for h in (h_deleting, h_deleted, h_actor, h_prefixed):
                assert ("ate-env", h.sandbox_id) not in fakes.environments.environments
            assert fleet.pool_size(IMG) == 0

            suspends.clear()
            deletes.clear()
            phases.clear()

            healthy_missing = (
                h_missing,
                h_missing_handle,
                h_actor_path_fake,
                h_env_path_fake,
                h_actor_path_guest,
                h_env_path_guest,
            )
            fleet.recycle(h_missing)
            h_missing_handle.recycle()
            fleet.recycle(h_actor_path_fake)
            fleet.recycle(h_env_path_fake)
            fleet.recycle(h_actor_path_guest)
            fleet.recycle(h_env_path_guest)
            assert phases == ["recycle", "recycle", "recycle", "recycle", "recycle"]
            assert suspends == [h.sandbox_id for h in healthy_missing]
            assert deletes == []
            assert fleet.pool_size(IMG) == len(healthy_missing)
            for h in healthy_missing:
                assert ("ate-env", h.sandbox_id) in fakes.environments.environments
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl58_lost_flag_stays_sticky_after_later_success(
    fake_stack, lifecycle_rpc_spy, phase_recorder
):
    """FL-58: once marked lost, a later successful guest call does not clear the flag; recycle still deletes."""
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy

    def _run_sync() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="tmpl-test")
        )
        phases = phase_recorder(fleet._obs)
        try:
            h = fleet.acquire(Task(id="t-sticky-sync", image=IMG))
            fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "transient", "")
            with pytest.raises(SandboxUnavailableError):
                h.exec("echo hi")
            fakes.processes.start_failure = None

            fakes.processes.next_procs.append(FakeProc(chunks=[("stdout", b"ok\n")], exit_code=0))
            res = h.exec("echo ok")
            assert res.ok

            suspends.clear()
            deletes.clear()
            phases.clear()
            fleet.recycle(h)
            assert phases == ["release"]
            assert suspends == []
            assert deletes == [h.sandbox_id]
            assert ("ate-env", h.sandbox_id) not in fakes.environments.environments
            assert fleet.pool_size(IMG) == 0
        finally:
            fleet.close()

    await asyncio.to_thread(_run_sync)

    async_fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="tmpl-test")
    )
    async_phases = phase_recorder(async_fleet.observer)
    try:
        h_async = await async_fleet.acquire(Task(id="t-sticky-async", image=IMG))
        fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "transient", "")
        with pytest.raises(SandboxUnavailableError):
            await h_async.exec_async("echo hi")
        fakes.processes.start_failure = None

        fakes.processes.next_procs.append(FakeProc(chunks=[("stdout", b"ok\n")], exit_code=0))
        res_async = await h_async.exec_async("echo ok")
        assert res_async.ok

        suspends.clear()
        deletes.clear()
        async_phases.clear()
        await async_fleet.recycle(h_async)
        assert async_phases == ["release"]
        assert suspends == []
        assert deletes == [h_async.sandbox_id]
        assert ("ate-env", h_async.sandbox_id) not in fakes.environments.environments
        assert async_fleet.pool_size(IMG) == 0
    finally:
        await async_fleet.teardown()
        await async_fleet.close_async()


async def test_fl58_file_ops_map_non_retryable_rpc_to_protocol_and_recycle(
    fake_stack, lifecycle_rpc_spy, phase_recorder
):
    """FL-58: write_file and read_file_bytes map non-retryable gRPC codes to SandboxProtocolError and pool, while retryable codes map to SandboxUnavailableError and delete."""
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy

    def _run_sync() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="tmpl-test")
        )
        phases = phase_recorder(fleet._obs)
        try:
            non_retryable = (
                grpc.StatusCode.CANCELLED,
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                grpc.StatusCode.UNKNOWN,
            )
            pooled: list = []
            for code in non_retryable:
                hw = fleet.acquire(Task(id=f"s-w-{code.name}", image=IMG))
                hr = fleet.acquire(Task(id=f"s-r-{code.name}", image=IMG))
                fakes.filesystem.start_failure = (code, f"err {code.name}", "")
                with pytest.raises(SandboxProtocolError) as w_exc:
                    hw.write_file("/a.txt", b"x")
                assert w_exc.value.retryable is False
                assert w_exc.value.status == f"grpc {code.name}"
                with pytest.raises(SandboxProtocolError) as r_exc:
                    hr.read_file_bytes("/a.txt")
                assert r_exc.value.retryable is False
                assert r_exc.value.status == f"grpc {code.name}"
                pooled.extend([hw, hr])

            hw_lost = fleet.acquire(Task(id="s-w-unavail", image=IMG))
            hr_lost = fleet.acquire(Task(id="s-r-internal", image=IMG))
            fakes.filesystem.start_failure = (grpc.StatusCode.UNAVAILABLE, "down", "")
            with pytest.raises(SandboxUnavailableError) as w_lost_exc:
                hw_lost.write_file("/a.txt", b"x")
            assert w_lost_exc.value.status == "grpc UNAVAILABLE"
            fakes.filesystem.start_failure = (grpc.StatusCode.INTERNAL, "io fail", "")
            with pytest.raises(SandboxUnavailableError) as r_lost_exc:
                hr_lost.read_file_bytes("/a.txt")
            assert r_lost_exc.value.status == "grpc INTERNAL"
            fakes.filesystem.start_failure = None

            suspends.clear()
            deletes.clear()
            phases.clear()
            for h in pooled:
                fleet.recycle(h)
            assert phases == ["recycle"] * len(pooled)
            assert suspends == [h.sandbox_id for h in pooled]
            assert deletes == []
            assert fleet.pool_size(IMG) == len(pooled)

            suspends.clear()
            deletes.clear()
            phases.clear()
            fleet.recycle(hw_lost)
            fleet.recycle(hr_lost)
            assert phases == ["release", "release"]
            assert suspends == []
            assert deletes == [hw_lost.sandbox_id, hr_lost.sandbox_id]
            assert fleet.pool_size(IMG) == len(pooled)
        finally:
            fleet.close()

    await asyncio.to_thread(_run_sync)

    async_fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="tmpl-test")
    )
    async_phases = phase_recorder(async_fleet.observer)
    try:
        hw_proto = await async_fleet.acquire(Task(id="a-w-re", image=IMG))
        hr_proto = await async_fleet.acquire(Task(id="a-r-unk", image=IMG))
        fakes.filesystem.start_failure = (grpc.StatusCode.RESOURCE_EXHAUSTED, "quota", "")
        with pytest.raises(SandboxProtocolError) as aw_exc:
            await hw_proto.write_file_async("/a.txt", b"x")
        assert aw_exc.value.status == "grpc RESOURCE_EXHAUSTED"
        fakes.filesystem.start_failure = (grpc.StatusCode.UNKNOWN, "unknown", "")
        with pytest.raises(SandboxProtocolError) as ar_exc:
            await hr_proto.read_file_bytes_async("/a.txt")
        assert ar_exc.value.status == "grpc UNKNOWN"

        hw_lost = await async_fleet.acquire(Task(id="a-w-aborted", image=IMG))
        fakes.filesystem.start_failure = (grpc.StatusCode.ABORTED, "aborted", "")
        with pytest.raises(SandboxUnavailableError) as al_exc:
            await hw_lost.write_file_async("/a.txt", b"x")
        assert al_exc.value.status == "grpc ABORTED"
        fakes.filesystem.start_failure = None

        suspends.clear()
        deletes.clear()
        async_phases.clear()
        await async_fleet.recycle(hw_proto)
        await async_fleet.recycle(hr_proto)
        await async_fleet.recycle(hw_lost)
        assert async_phases == ["recycle", "recycle", "release"]
        assert suspends == [hw_proto.sandbox_id, hr_proto.sandbox_id]
        assert deletes == [hw_lost.sandbox_id]
        assert async_fleet.pool_size(IMG) == 2
    finally:
        await async_fleet.teardown()
        await async_fleet.close_async()
