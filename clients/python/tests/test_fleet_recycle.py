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

"""The recycle contract of both Python fleets (FL-10 to FL-13)."""

import asyncio
import concurrent.futures
import threading
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import grpc
import pytest

from ate_env_rl import (
    FleetConfig,
    SandboxFleet,
    SandboxHandle,
    SnapshotPoolKey,
    observability,
)
from ate_env_rl.async_fleet import AsyncSandboxFleet
from ate_env_rl.backend import SubstrateBackendDriver
from ate_env_rl.config import (
    WARM_MAX_PROBE_TIMEOUT_S,
    WARM_MIN_PROBE_TIMEOUT_S,
    ValidationError,
)
from ate_env_rl.errors import InfrastructureError
from ate_env_rl.runtime.mock import MockRuntimeHook
from ate_env_rl.telemetry.trace_recorder import TraceFileSpanProcessor
from ate_env_rl.types import EgressPolicy, Task

from .fakes import FakeProc

IMG = "docker.io/library/python@sha256:" + "c" * 64
TASK = Task(id="episode", image=IMG)


@pytest.fixture(params=["sync", "async"])
def fleet_api(request, fake_stack):
    """Run sync calls off the loop that serves the fake guest."""
    client, _ = fake_stack

    @asynccontextmanager
    async def open_fleet(**options):
        config = FleetConfig(endpoint=client.endpoint, **options)
        if request.param == "async":
            async with AsyncSandboxFleet(config) as fleet:
                yield fleet, lambda fn, *args, **kwargs: fn(*args, **kwargs)
        else:
            fleet = SandboxFleet(config)
            try:
                yield fleet, asyncio.to_thread
            finally:
                await asyncio.to_thread(fleet.close)

    return open_fleet


async def test_fl10_recycle_without_reset_is_unchanged(fleet_api, fake_stack):
    _, fakes = fake_stack
    async with fleet_api() as (fleet, call):
        first = await call(fleet.acquire, TASK)
        for _ in range(3):
            await call(fleet.recycle, first)
            again = await call(fleet.acquire, TASK)
            assert again.sandbox_id == first.sandbox_id
            first = again
        assert fakes.processes.start_calls == 0


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("operation", ["release", "recycle"])
@pytest.mark.parametrize("custom_hook", [True, False])
async def test_fl10_direct_handle_after_reuse(fake_stack, lifecycle_rpc_spy, mode, operation, custom_hook):
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    driver = SubstrateBackendDriver(api_endpoint=client.endpoint)

    async def call(obj, method, *args):
        if mode == "sync":
            return await asyncio.to_thread(getattr(obj, method), *args)
        return await getattr(obj, method + "_async")(*args)

    def handle(raw, runtime, ep):
        return SandboxHandle(
            sandbox_id=raw.instance_id, endpoint=raw.endpoint, task=TASK,
            run_id=raw.run_id, backend=driver, runtime=runtime, data_plane=ep,
        )

    try:
        first = await call(driver, "acquire", "default-template", "r")
        old = handle(first, MockRuntimeHook(), None)
        await call(handle(first, *driver.build_runtime(first)), "recycle")
        second = await call(driver, "acquire", "default-template", "r")
        sid = second.instance_id
        assert sid == first.instance_id
        if custom_hook:
            current = handle(second, MockRuntimeHook(), None)
        else:
            current = handle(second, *driver.build_runtime(second))
        # Neither the first handle nor a new runtime for the old claim owns it.
        await call(old, "release")
        await call(handle(first, *driver.build_runtime(first)), "release")
        assert suspends == [sid] and not deletes
        await call(current, operation)
        await call(current, operation)
        if operation == "release":
            assert deletes == [sid] and not fakes.environments.environments
        else:
            assert suspends == [sid, sid] and not deletes
            assert any(sid in pool for pool in driver._warm_paused_pool.values())
    finally:
        await call(driver, "reap", "r")
        await call(driver, "close")


async def test_fl10_release_with_phase_wrapper(fleet_api, fake_stack, lifecycle_rpc_spy, monkeypatch):
    _, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    async with fleet_api(recycle_reset="reset") as (fleet, call):
        phase = fleet.observer.phase

        def wrapped(name, *, backend="-", family="-"):
            return phase(name, backend=backend, family=family)

        monkeypatch.setattr(fleet.observer, "phase", wrapped)
        a = await call(fleet.acquire, TASK)
        b = await call(fleet.acquire, TASK)
        await call(fleet.release, a)
        fakes.processes.next_procs.append(FakeProc(exit_code=1))
        await call(fleet.recycle, b)
        assert deletes == [a.sandbox_id, b.sandbox_id] and not suspends


async def test_fl10_release_skips_recycle_commands(fleet_api, fake_stack, lifecycle_rpc_spy):
    _, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    async with fleet_api(recycle_reset="reset") as (fleet, call):
        a = await call(fleet.acquire, TASK)
        b = await call(fleet.acquire, TASK)
        await call(fleet.release, a)
        if isinstance(fleet, AsyncSandboxFleet):
            await b.set_egress_policy_async(EgressPolicy())
        else:
            await call(b.set_egress_policy, EgressPolicy())
        await call(fleet.recycle, b)
        assert deletes == [a.sandbox_id, b.sandbox_id]
        assert not suspends and fakes.processes.start_calls == 0


async def _snapshot_pool(fleet, call):
    seed = await call(fleet.acquire, TASK)
    snapshot = seed.snapshot_async if isinstance(fleet, AsyncSandboxFleet) else seed.snapshot
    await call(snapshot, "recycle-base")
    await call(fleet.release, seed)
    return SnapshotPoolKey("recycle-base")


async def test_fl11_cold_snapshot_and_fork_skip_commands(fleet_api, fake_stack):
    _, fakes = fake_stack
    fakes.environments.environment_store = True
    async with fleet_api(recycle_reset="reset", recycle_verify="check") as (fleet, call):
        key = await _snapshot_pool(fleet, call)
        cold = await call(fleet.acquire, TASK, source_snapshot=key.source_snapshot)
        child, = await call(fleet.fork, key.source_snapshot, 1)
        with fleet.observer.run("none", backend="substrate") as report:
            await call(fleet.recycle, [cold, child])
        assert report.phases["release"][0] == 2 and "recycle" not in report.phases
        assert fakes.processes.start_calls == 0
        assert not fakes.environments.environments
        assert fleet.pool_size(key) == fleet.pool_size(IMG) == 0


@pytest.mark.parametrize("fail_verify", [False, True])
async def test_fl11_fl12_fl13_warm_snapshot_recycle(fleet_api, fake_stack, fail_verify):
    _, fakes = fake_stack
    fakes.environments.environment_store = True
    async with fleet_api(recycle_reset="reset", recycle_verify="check", max_reuses=2) as (fleet, call):
        key = await _snapshot_pool(fleet, call)
        await call(fleet.set_pool_replicas, key, 1)
        first = await call(fleet.acquire, TASK, source_snapshot=key.source_snapshot)
        assert first.claim_source == "warm_pool"
        if fail_verify:
            fakes.processes.next_procs.extend([FakeProc(exit_code=0), FakeProc(exit_code=1)])
        await call(fleet.recycle, first)
        assert [p.command[-1] for p in fakes.processes.procs.values()] == ["reset", "check"]
        assert fleet.pool_size(IMG) == 0
        if not fail_verify:
            assert fleet.pool_size(key) == 1
            again = await call(fleet.acquire, TASK, source_snapshot=key.source_snapshot)
            assert again.sandbox_id == first.sandbox_id
            await call(fleet.recycle, again)
            assert fakes.processes.start_calls == 2
        assert fleet.pool_size(key) == 0
        assert not fakes.environments.environments


async def test_fl11_reused_fork_id_ignores_old_handle(fleet_api, fake_stack, lifecycle_rpc_spy):
    _, fakes = fake_stack
    async with fleet_api(recycle_reset="clean", recycle_verify="check") as (fleet, call):
        old = await call(fleet.acquire, TASK)
        await call(fleet.teardown)
        seed = await call(fleet.acquire, TASK)
        child, = await call(fleet.fork, seed, ids=[old.sandbox_id])
        await call(fleet.recycle, old)
        assert not fakes.processes.start_calls
        assert lifecycle_rpc_spy == ([], [old.sandbox_id])
        assert ("ate-env", child.sandbox_id) in fakes.environments.environments
        await call(fleet.release, child)


@pytest.mark.parametrize("store", [True, False])
@pytest.mark.parametrize("before_reset", [True, False])
async def test_fl11_reap_between_commands_preserves_new_fork(
    fake_stack, lifecycle_rpc_spy, monkeypatch, store, before_reset
):
    client, fakes = fake_stack
    fakes.environments.environment_store = store
    config = FleetConfig(endpoint=client.endpoint, recycle_reset="clean", recycle_verify="check")
    async with (
        AsyncSandboxFleet(config) as fleet,
        AsyncSandboxFleet(FleetConfig(endpoint=client.endpoint, run_id="other")) as other,
    ):
        seed = await other.acquire(TASK)
        old = await fleet.acquire(TASK)
        execute = old.runtime.exec_async

        async def command(cmd, **kwargs):
            if cmd != "clean":
                return await execute(cmd, **kwargs)
            if not before_reset:
                result = await execute(cmd, **kwargs)
            await fleet.teardown()
            child, = await other.fork(seed, ids=[old.sandbox_id])
            assert child.sandbox_id == old.sandbox_id
            return await execute(cmd, **kwargs) if before_reset else result

        monkeypatch.setattr(old.runtime, "exec_async", command)
        await fleet.recycle(old)
        assert fakes.processes.start_calls == int(not before_reset)
        assert lifecycle_rpc_spy == ([], [old.sandbox_id])
        assert ("ate-env", old.sandbox_id) in fakes.environments.environments


@pytest.mark.parametrize("store", [True, False])
async def test_fl11_pending_reap_preserves_new_fork(fake_stack, lifecycle_rpc_spy, monkeypatch, store):
    client, fakes = fake_stack
    fakes.environments.environment_store = store
    config = FleetConfig(endpoint=client.endpoint, recycle_reset="clean", recycle_verify="check")
    async with (
        AsyncSandboxFleet(config) as fleet,
        AsyncSandboxFleet(FleetConfig(endpoint=client.endpoint, run_id="other")) as other,
    ):
        seed = await other.acquire(TASK)
        old = await fleet.acquire(TASK)
        delete = fleet.backend.client.delete
        sent, reply = asyncio.Event(), asyncio.Event()

        async def delayed(*args, **kwargs):
            await delete(*args, **kwargs)
            if not sent.is_set():
                sent.set()
                await asyncio.wait_for(reply.wait(), timeout=5)

        monkeypatch.setattr(fleet.backend.client, "delete", delayed)
        reap = asyncio.create_task(fleet.teardown())
        try:
            await asyncio.wait_for(sent.wait(), timeout=5)
            await other.fork(seed, ids=[old.sandbox_id])
            await fleet.recycle(old)
        finally:
            reply.set()
            await reap
        await fleet.recycle(old)
        assert not fakes.processes.start_calls
        assert lifecycle_rpc_spy == ([], [old.sandbox_id])
        assert ("ate-env", old.sandbox_id) in fakes.environments.environments


@pytest.mark.parametrize("shared", [True, False])
@pytest.mark.parametrize("cancel", [True, False])
async def test_fl12_lost_delete_reply_preserves_new_fork(
    fake_stack, lifecycle_rpc_spy, monkeypatch, shared, cancel
):
    client, fakes = fake_stack
    async with (
        AsyncSandboxFleet(FleetConfig(endpoint=client.endpoint, run_id="first")) as fleet,
        AsyncSandboxFleet(
            FleetConfig(endpoint=client.endpoint, run_id="other"),
            driver=fleet.backend if shared else None,
        ) as other,
    ):
        seed = await other.acquire(TASK)
        old = await fleet.acquire(TASK)
        sid = old.sandbox_id
        fakes.environments.delete_fail.add(sid)
        with pytest.raises(InfrastructureError):
            await fleet.teardown()
        fakes.environments.delete_fail.clear()
        delete = fleet.backend.client.delete
        landed, resume = asyncio.Event(), asyncio.Event()

        async def delayed(*args, **kwargs):
            await delete(*args, **kwargs)
            if not landed.is_set():
                landed.set()
                await asyncio.wait_for(resume.wait(), timeout=5)
                raise TimeoutError("lost delete reply")

        monkeypatch.setattr(fleet.backend.client, "delete", delayed)
        release = asyncio.create_task(fleet.release_all())
        try:
            await asyncio.wait_for(landed.wait(), timeout=5)
            child, = await other.fork(seed, ids=[sid])
        finally:
            if cancel:
                release.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await release
            else:
                resume.set()
                await release
        await asyncio.gather(*list(fleet.backend._background_deletes))
        await fleet.release_all()
        assert lifecycle_rpc_spy == ([], [sid, sid])
        assert ("ate-env", sid) in fakes.environments.environments
        await other.release(child)
        assert ("ate-env", sid) not in fakes.environments.environments


@pytest.mark.parametrize("wait", [True, False])
@pytest.mark.parametrize("identity", ["original", "replacement", "unknown"])
async def test_fl12_warm_cleanup_checks_creation_time(fake_stack, monkeypatch, wait, identity):
    client, fakes = fake_stack
    envs = fakes.environments
    async with AsyncSandboxFleet(FleetConfig(endpoint=client.endpoint)) as fleet:
        driver = fleet.backend

        async def fail_suspend(sid, **kwargs):
            envs.delete_fail.add(sid)
            raise RuntimeError("cannot suspend")

        monkeypatch.setattr(driver.client, "suspend", fail_suspend)
        await driver.warm_pool_async("tmpl", 1, wait=wait)
        await asyncio.gather(*list(driver._background_tasks))
        sid, = envs.delete_fail
        envs.delete_fail.clear()
        key = ("ate-env", sid)
        assert key in envs.environments and envs.deleted_call_ids == [sid]
        if identity == "replacement":
            envs.seed_env(sid)
        elif identity == "unknown":
            envs.environments[key].ClearField("create_time")
            with pytest.raises(InfrastructureError, match=sid):
                await driver.reap_async("other")
            assert envs.deleted_call_ids == [sid] and key in envs.environments
            return

        await driver.reap_async("other")
        assert not driver._owned_actors
        assert (key in envs.environments) == (identity == "replacement")
        assert envs.deleted_call_ids == ([sid] if identity == "replacement" else [sid, sid])


async def test_fl12_cancel_setup_yields_to_background_delete(fake_stack, monkeypatch):
    client, fakes = fake_stack
    entered = asyncio.Event()

    async def setup(task, handle):
        await handle.recycle_async()

    async def suspend(*args, **kwargs):
        entered.set()
        await asyncio.Future()

    config = FleetConfig(endpoint=client.endpoint, task_setup_snapshot=setup, max_running_per_pool=1)
    async with AsyncSandboxFleet(config) as fleet:
        monkeypatch.setattr(fleet.backend.client, "suspend", suspend)
        release = fleet._release_one
        heartbeats = []
        attempts = []

        async def counted(*args, **kwargs):
            # A busy loop would also starve timeout callbacks. Break it
            # deterministically if a second retry runs before the heartbeat.
            attempts.append(len(heartbeats))
            if len(attempts) == 1:
                asyncio.get_running_loop().call_soon(heartbeats.append, True)
            elif len(attempts) > 2:
                assert heartbeats
            return await release(*args, **kwargs)

        monkeypatch.setattr(fleet, "_release_one", counted)
        waiter = asyncio.create_task(fleet.ensure_task_snapshot(TASK, name="setup"))
        await asyncio.wait_for(entered.wait(), timeout=5)
        await fleet.teardown()
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(waiter, timeout=5)
        await fleet._drain_cleanup_tasks(timeout_s=5)
        assert attempts and heartbeats
        assert len(attempts) <= 2 or attempts[2]
        assert not fleet.running_per_pool()
        assert not fakes.environments.environments


async def test_fl11_recycle_runs_reset_then_verify(fleet_api, fake_stack, lifecycle_rpc_spy):
    _, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    async with fleet_api(
        recycle_reset="reset", recycle_verify=["check", "--clean"], recycle_timeout_s=2.5
    ) as (fleet, call):
        handle = await call(fleet.acquire, TASK)
        await call(fleet.recycle, handle)
        await call(fleet.recycle, handle)
        reset, verify = fakes.processes.procs.values()
        assert reset.command[-1] == "reset"
        assert verify.command == ["check", "--clean"]
        assert reset.timeout_seconds == verify.timeout_seconds == 2.5
        assert fakes.processes.last_env == (handle.sandbox_id, "ate-env")
        assert suspends == [handle.sandbox_id] and not deletes
        assert (await call(fleet.acquire, TASK)).sandbox_id == handle.sandbox_id


@pytest.mark.parametrize("option", ["recycle_reset", "recycle_verify"])
async def test_fl11_recycle_runs_one_command(fleet_api, fake_stack, option):
    _, fakes = fake_stack
    async with fleet_api(**{option: "clean"}) as (fleet, call):
        handle = await call(fleet.acquire, TASK)
        if isinstance(fleet, AsyncSandboxFleet):
            await handle.recycle_async()
        else:
            await call(handle.recycle)
        (proc,) = fakes.processes.procs.values()
        assert proc.command[-1] == "clean" and proc.timeout_seconds == 120
        assert (await call(fleet.acquire, TASK)).sandbox_id == handle.sandbox_id


@pytest.mark.parametrize("code,action", [(0, "recycle"), (1, "release")])
async def test_fl11_recycle_does_not_record_an_episode_command(fleet_api, fake_stack, spans, code, action):
    _, fakes = fake_stack
    fakes.processes.next_procs.append(FakeProc(exit_code=code))
    async with fleet_api(recycle_reset="reset", tracing={"enable_tracing": True}) as (fleet, call):
        handle = await call(fleet.acquire, TASK)
        await call(fleet.recycle, handle)
        finished = spans.get_finished_spans()
        assert not any(span.attributes.get("ate_env.first_command") for span in finished)
        assert [sp.name for sp in finished if sp.name in {"ate_env_fleet.release", "ate_env_fleet.recycle"}] == [
            f"ate_env_fleet.{action}"
        ]


@pytest.mark.parametrize("reset", [None, "clean"])
async def test_fl11_phase_includes_reset_and_close(fleet_api, monkeypatch, reset):
    async with fleet_api(recycle_reset=reset) as (fleet, call):
        handle = await call(fleet.acquire, TASK)
        observed = []
        now = 0.0
        monkeypatch.setattr(observability, "time", SimpleNamespace(monotonic=lambda: now))

        def record(name, duration, *, status, **kwargs):
            observed.append((name, duration, status))

        def run(*args, **kwargs):
            nonlocal now
            now += 5
            return SimpleNamespace(ok=True)

        def close():
            nonlocal now
            now += 1
            raise RuntimeError("close failed")

        monkeypatch.setattr(fleet.observer, "record_phase", record)
        if isinstance(fleet, AsyncSandboxFleet):
            monkeypatch.setattr(handle.runtime, "exec_async", AsyncMock(side_effect=run))
            monkeypatch.setattr(handle.runtime, "close_async", AsyncMock(side_effect=close))
        else:
            monkeypatch.setattr(handle.runtime, "exec", run)
            monkeypatch.setattr(handle.runtime, "close", close)
        with pytest.raises(RuntimeError, match="close failed"):
            await call(fleet.recycle, handle)
        assert observed == [("recycle", 6 if reset else 1, "error")]


async def test_fl11_recycle_phase_survives_loss_during_suspend(fake_stack, phase_recorder, monkeypatch):
    client, _ = fake_stack
    async with AsyncSandboxFleet(FleetConfig(endpoint=client.endpoint, recycle_reset="reset")) as fleet:
        handle = await fleet.acquire(TASK)
        phases = phase_recorder(fleet.observer)
        suspend = fleet.backend.client.suspend

        async def lose_during_suspend(*args, **kwargs):
            handle._sandbox_lost = True
            return await suspend(*args, **kwargs)

        monkeypatch.setattr(fleet.backend.client, "suspend", lose_during_suspend)
        await fleet.recycle(handle)
        assert handle._sandbox_lost
        assert phases == ["recycle"]


async def test_fl12_failed_reset_renames_trace(fake_stack, spans, tmp_path, monkeypatch):
    client, fakes = fake_stack
    monkeypatch.setenv("ENV_BENCH_MODE", "trace")
    monkeypatch.setenv("ENV_BENCH_TRACE_PATH", str(tmp_path / "trace.jsonl"))
    names = []
    on_end = TraceFileSpanProcessor.on_end

    def record(processor, span):
        names.append(span.name)
        on_end(processor, span)

    monkeypatch.setattr(TraceFileSpanProcessor, "on_end", record)
    cfg = FleetConfig(endpoint=client.endpoint, recycle_reset="reset", tracing={"enable_tracing": True})
    async with AsyncSandboxFleet(cfg) as fleet:
        handle = await fleet.acquire(TASK)
        fakes.processes.next_procs.append(FakeProc(exit_code=1))
        await fleet.recycle(handle)
        for recorded in (names, [span.name for span in spans.get_finished_spans()]):
            assert "ate_env_fleet.release" in recorded
            assert "ate_env_fleet.recycle" not in recorded


@pytest.mark.parametrize("stage", ["reset", "verify"])
@pytest.mark.parametrize("failure", ["exit", "timeout", "start"])
async def test_fl12_recycle_deletes_on_failed_verify(
    fleet_api, fake_stack, lifecycle_rpc_spy, phase_recorder, stage, failure, caplog
):
    _, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    options = {"recycle_reset": "reset", "recycle_verify": "verify"}
    if failure == "start":
        fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "guest unreachable", "")
        if stage == "verify":
            del options["recycle_reset"]
    else:
        if stage == "verify":
            fakes.processes.next_procs.append(FakeProc())
        fakes.processes.next_procs.append(
            FakeProc(timed_out=True) if failure == "timeout" else FakeProc(exit_code=1)
        )
    async with fleet_api(**options) as (fleet, call):
        handle = await call(fleet.acquire, TASK)
        phases = phase_recorder(fleet.observer)
        await call(fleet.recycle, handle)
        if failure != "start":
            assert ("timed_out" if failure == "timeout" else "exit_code=1") in caplog.text
        assert "release" in phases and "recycle" not in phases
        assert fakes.processes.start_calls == (2 if stage == "verify" and failure != "start" else 1)
        assert not suspends and deletes == [handle.sandbox_id]
        assert (await call(fleet.acquire, TASK)).sandbox_id != handle.sandbox_id


async def test_fl12_cancelled_reset_cannot_return_to_pool(fake_stack, lifecycle_rpc_spy):
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    started = asyncio.Event()
    fakes.processes.output_script = [{"end": {"cancel": True}}]
    fakes.processes.on_hold = lambda _: started.set()
    async with AsyncSandboxFleet(FleetConfig(endpoint=client.endpoint, recycle_reset="reset")) as fleet:
        handle = await fleet.acquire(TASK)
        pending = asyncio.create_task(fleet.recycle(handle))
        await asyncio.wait_for(started.wait(), timeout=5)
        await handle.recycle_async()  # Another caller cannot start a second reset.
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        await fleet.recycle(handle)
        assert fakes.processes.start_calls == 1
        assert not suspends and deletes == [handle.sandbox_id]


@pytest.mark.parametrize("error", [concurrent.futures.CancelledError, KeyboardInterrupt])
def test_fl12_sync_interruption_propagates(monkeypatch, error):
    with SandboxFleet(FleetConfig(backend="mock", recycle_reset="reset")) as fleet:
        handle = fleet.acquire(TASK)
        handle.runtime.set_response("reset", error())
        release = Mock(wraps=fleet.backend.release)
        monkeypatch.setattr(fleet.backend, "release", release)
        with pytest.raises(error):
            fleet.recycle(handle)
        release.assert_not_called()
        fleet.recycle(handle)
        release.assert_called_once_with(handle.sandbox_id, recycle=False)
        assert handle.runtime.executed_commands == ["reset"]


async def test_fl12_cancel_during_suspend_discards_on_retry(fake_stack, lifecycle_rpc_spy, monkeypatch):
    client, fakes = fake_stack
    _, deletes = lifecycle_rpc_spy
    async with AsyncSandboxFleet(FleetConfig(endpoint=client.endpoint, recycle_reset="reset")) as fleet:
        handle = await fleet.acquire(TASK)
        suspend = AsyncMock(side_effect=asyncio.CancelledError)
        monkeypatch.setattr(fleet.backend.client, "suspend", suspend)
        with pytest.raises(asyncio.CancelledError):
            await fleet.recycle(handle)
        assert not deletes
        await fleet.recycle(handle)
        suspend.assert_awaited_once()
        assert deletes == [handle.sandbox_id]
        assert fakes.processes.start_calls == 1


@pytest.mark.parametrize("step", ["recycle_reset", "recycle_verify"])
async def test_fl12_teardown_during_recycle_command(fake_stack, lifecycle_rpc_spy, monkeypatch, step):
    # AC-15.2 starts before the guest command, even if the reap is cancelled.
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    options = {"recycle_verify": "check"}
    if step == "recycle_reset":
        options["recycle_reset"] = "clean"
    async with AsyncSandboxFleet(FleetConfig(endpoint=client.endpoint, **options)) as fleet:
        handle = await fleet.acquire(TASK)
        execute = handle.runtime.exec_async

        async def command(*args, **kwargs):
            result = await execute(*args, **kwargs)
            if step == "recycle_verify":
                await fleet.backend.reap_async("another-run")
            else:
                with monkeypatch.context() as patch:
                    deleting = asyncio.Event()

                    async def blocked(*args, **kwargs):
                        deleting.set()
                        await asyncio.Future()

                    patch.setattr(fleet.backend.client, "delete", blocked)
                    teardown = asyncio.create_task(fleet.teardown())
                    await asyncio.wait_for(deleting.wait(), timeout=5)
                    teardown.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await teardown
            return result

        monkeypatch.setattr(handle.runtime, "exec_async", command)
        await fleet.recycle(handle)
        assert fakes.processes.start_calls == 1
        assert deletes == [handle.sandbox_id] and not suspends
        assert (await fleet.acquire(TASK)).sandbox_id != handle.sandbox_id


async def test_fl12_release_all_retries_failed_teardown(fleet_api, fake_stack, lifecycle_rpc_spy):
    # FL-118: the driver drops its tracking entry even when the reap failed.
    _, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    async with fleet_api(recycle_reset="reset", max_running_per_pool=1) as (fleet, call):
        handle = await call(fleet.acquire, TASK)
        fakes.environments.delete_fail.add(handle.sandbox_id)
        with pytest.raises(InfrastructureError):
            await call(fleet.teardown)
        fakes.environments.delete_fail.clear()
        assert ("ate-env", handle.sandbox_id) in fakes.environments.environments
        assert await call(fleet.release_all) == 1
        assert not suspends and deletes == [handle.sandbox_id, handle.sandbox_id]
        assert ("ate-env", handle.sandbox_id) not in fakes.environments.environments
        assert fleet.running_per_pool() == {}


def test_fl12_failed_delete_retries_without_running_reset_again(monkeypatch):
    with SandboxFleet(FleetConfig(backend="mock", recycle_reset="reset")) as fleet:
        handle = fleet.acquire(TASK)
        handle.runtime.custom_responses["reset"] = RuntimeError("unavailable")
        release = fleet.backend.release
        attempts = []

        def fail_once(sandbox_id, recycle=False):
            attempts.append(recycle)
            if len(attempts) == 1:
                raise RuntimeError("delete failed")
            release(sandbox_id, recycle=recycle)

        monkeypatch.setattr(fleet.backend, "release", fail_once)
        with pytest.raises(RuntimeError, match="delete failed"):
            handle.recycle()
        handle.runtime.custom_responses.clear()
        handle.recycle()
        assert attempts == [False, False]
        assert handle.runtime.executed_commands == ["reset"]


@pytest.mark.parametrize("limit", [1, 3])
async def test_fl13_max_reuses_retires_the_sandbox(fleet_api, fake_stack, lifecycle_rpc_spy, limit):
    _, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    async with fleet_api(recycle_reset="clean", max_reuses=limit) as (fleet, call):
        await call(fleet.warm_image, IMG, 1)
        first = await call(fleet.acquire, TASK)
        assert first.claim_source == "warm_pool"
        for i in range(limit):
            handle = first if i == 0 else await call(fleet.acquire, TASK)
            assert handle.sandbox_id == first.sandbox_id
            await call(fleet.recycle, handle)
            await call(fleet.recycle, handle)
        assert suspends == [first.sandbox_id] * limit  # Includes the initial warm.
        assert deletes == [first.sandbox_id]
        assert fakes.processes.start_calls == limit - 1
        assert (await call(fleet.acquire, TASK)).sandbox_id != first.sandbox_id


async def test_fl13_retried_claim_keeps_recycle_count(fake_stack, lifecycle_rpc_spy, monkeypatch):
    # AC-15.10: teardown deletes the actor being claimed. The retry gets a
    # different actor that has already been recycled once.
    client, _ = fake_stack
    _, deletes = lifecycle_rpc_spy
    async with AsyncSandboxFleet(FleetConfig(endpoint=client.endpoint, max_reuses=2)) as fleet:
        await fleet.warm_image(IMG, 1)
        driver = fleet.backend
        get = driver.client.get
        waiting, resume = asyncio.Event(), asyncio.Event()

        async def paused_get(*args, **kwargs):
            waiting.set()
            await resume.wait()
            return await get(*args, **kwargs)

        monkeypatch.setattr(driver.client, "get", paused_get)
        pending = asyncio.create_task(fleet.acquire(TASK))
        await asyncio.wait_for(waiting.wait(), timeout=5)
        await fleet.teardown()
        refill = await fleet.acquire(TASK)
        await fleet.recycle(refill)
        resume.set()
        claimed = await asyncio.wait_for(pending, timeout=5)
        assert claimed.sandbox_id == refill.sandbox_id
        assert claimed._recycle_count == driver._owned_actors[refill.sandbox_id].recycle_count == 1
        await fleet.recycle(claimed)
        assert refill.sandbox_id in deletes


@pytest.mark.parametrize("reset", [None, "reset"])
async def test_fl13_interrupted_release_cannot_touch_a_new_claim(
    fake_stack, lifecycle_rpc_spy, monkeypatch, reset
):
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    fleet = SandboxFleet(FleetConfig(
        endpoint=client.endpoint, recycle_reset=reset, max_reuses=2, max_running_per_pool=2
    ))
    driver = fleet.backend
    resume = threading.Event()
    try:
        old = await asyncio.to_thread(fleet.acquire, TASK)
        suspended = threading.Event()
        suspend = driver.client.suspend
        runner = driver._get_loop_runner()
        pending = []

        async def pause(*args, **kwargs):
            await suspend(*args, **kwargs)
            suspended.set()
            await asyncio.to_thread(resume.wait, 5)

        def interrupt_wait(coro):
            # The sync caller stops waiting. LoopRunner still owns the coroutine.
            pending.append(runner.submit(coro))
            assert suspended.wait(5)
            raise KeyboardInterrupt

        with monkeypatch.context() as patch:
            patch.setattr(driver.client, "suspend", pause)
            patch.setattr(driver, "_sync", interrupt_wait)
            with pytest.raises(KeyboardInterrupt):
                await asyncio.to_thread(fleet.recycle, old)
        # FL-118: retry before the background suspend returns. Keep the slot.
        assert await asyncio.to_thread(fleet.release_all) == 0
        assert not old._released and fleet.running_per_pool() == {"default": 1}
        resume.set()
        await asyncio.wait_for(asyncio.wrap_future(pending[0]), timeout=5)
        new = await asyncio.to_thread(fleet.acquire, TASK)
        assert old.sandbox_id == new.sandbox_id
        await asyncio.to_thread(fleet.recycle, old)
        assert old._released and fleet.running_per_pool() == {"default": 1}
        assert not deletes and suspends == [old.sandbox_id]
        assert fakes.processes.start_calls == int(reset is not None)
        assert await asyncio.to_thread(new.is_alive)
        assert (await asyncio.to_thread(fleet.acquire, TASK)).sandbox_id != new.sandbox_id
    finally:
        resume.set()
        await asyncio.to_thread(fleet.close)


async def test_fl13_retry_racing_with_release_dispatch(fake_stack, monkeypatch):
    # FL-118, FL-9: the earlier release reaches the driver after the retry
    # checks ownership, but before it can pop the actor.
    client, _ = fake_stack
    fleet = SandboxFleet(FleetConfig(
        endpoint=client.endpoint, max_running_per_pool=1, recycle_reset="reset"
    ))
    driver = fleet.backend
    blocked, resume = threading.Event(), threading.Event()
    try:
        handle = await asyncio.to_thread(fleet.acquire, TASK)
        sync = driver._sync
        suspend = driver.client.suspend
        runner = driver._get_loop_runner()
        ready, pending = threading.Event(), []

        async def hold(*args, **kwargs):
            blocked.set()
            await asyncio.to_thread(resume.wait, 5)
            await suspend(*args, **kwargs)

        async def delayed(coro):
            await asyncio.to_thread(ready.wait, 5)
            return await coro

        def interrupt_then_dispatch(coro):
            if not pending:
                pending.append(runner.submit(delayed(coro)))
                raise KeyboardInterrupt
            ready.set()
            assert blocked.wait(5)
            return sync(coro)

        with monkeypatch.context() as patch:
            patch.setattr(driver.client, "suspend", hold)
            patch.setattr(driver, "_sync", interrupt_then_dispatch)
            with pytest.raises(KeyboardInterrupt):
                await asyncio.to_thread(fleet.recycle, handle)
            assert await asyncio.to_thread(fleet.release_all) == 0
            assert not handle._released and fleet.running_per_pool() == {"default": 1}
            resume.set()
            await asyncio.wait_for(asyncio.wrap_future(pending[0]), timeout=5)
        assert await asyncio.to_thread(fleet.release_all) == 0
        assert handle._released and not fleet.running_per_pool()
        assert (await asyncio.to_thread(fleet.acquire, TASK)).sandbox_id == handle.sandbox_id
    finally:
        resume.set()
        await asyncio.to_thread(fleet.close)


async def test_fl13_release_check_allows_exit_hook(fake_stack, monkeypatch):
    # FL-6: a signal during the first check can re-enter the driver's
    # _get_loop_runner from teardown. Probe the lock without sending a signal.
    client, _ = fake_stack
    fleet = SandboxFleet(FleetConfig(endpoint=client.endpoint))
    try:
        handle = await asyncio.to_thread(fleet.acquire, TASK)
        driver = fleet.backend
        check = driver._check_release_claim
        checked = []

        def probe(claim):
            if not checked:
                assert driver._lock.acquire(blocking=False)
                driver._lock.release()
                checked.append(True)
            check(claim)

        monkeypatch.setattr(driver, "_check_release_claim", probe)
        await asyncio.to_thread(fleet.recycle, handle)
        assert checked
    finally:
        await asyncio.to_thread(fleet.close)


async def test_fl13_failed_retry_remains_reapable(fleet_api, fake_stack):
    # AC-15.5: both teardown and its follow-up delete lose contact.
    _, fakes = fake_stack
    async with fleet_api(recycle_reset="reset") as (fleet, call):
        handle = await call(fleet.acquire, TASK)
        sid = handle.sandbox_id
        fakes.environments.delete_fail.add(sid)
        with pytest.raises(InfrastructureError):
            await call(fleet.teardown)
        await call(fleet.recycle, handle)
        assert not fakes.processes.start_calls
        assert ("ate-env", sid) in fakes.environments.environments
        fakes.environments.delete_fail.clear()
        reap = fleet.backend.reap_async if isinstance(fleet, AsyncSandboxFleet) else fleet.backend.reap
        await call(reap, "another-run")
        assert ("ate-env", sid) not in fakes.environments.environments


@pytest.mark.parametrize("failed", [True, False])
async def test_fl13_late_reap_observes_restored_owner(fake_stack, monkeypatch, failed):
    # AC-15.5: release defers to the in-flight reap. The next reap
    # must still find the actor if the first delete failed.
    client, fakes = fake_stack
    config = FleetConfig(endpoint=client.endpoint, recycle_verify="verify")
    async with AsyncSandboxFleet(config) as fleet:
        handle = await fleet.acquire(TASK)
        driver = fleet.backend
        entered, finish = asyncio.Event(), asyncio.Event()
        original = driver.client.delete

        async def blocked(*args, **kwargs):
            if not entered.is_set():
                entered.set()
                await finish.wait()
            await original(*args, **kwargs)

        monkeypatch.setattr(driver.client, "delete", blocked)
        fakes.environments.delete_fail.add(handle.sandbox_id)
        reap = asyncio.create_task(fleet.teardown())
        try:
            await asyncio.wait_for(entered.wait(), timeout=5)
            await fleet.recycle(handle)
            assert not driver._background_deletes and not handle._released
            assert not fakes.processes.start_calls
            assert handle.sandbox_id in driver._owned_actors
        finally:
            if not failed:
                fakes.environments.delete_fail.clear()
            finish.set()
            if failed:
                with pytest.raises(InfrastructureError):
                    await reap
            else:
                await reap
            fakes.environments.delete_fail.clear()
        assert (handle.sandbox_id in driver._owned_actors) is failed
        assert await driver.reap_async("another-run") == int(failed)
        assert ("ate-env", handle.sandbox_id) not in fakes.environments.environments


async def test_fl13_interrupted_retry_after_failed_reap(fake_stack, monkeypatch):
    # FL-118: after teardown drops the owner, a pending delete still holds a slot.
    client, fakes = fake_stack
    fleet = SandboxFleet(FleetConfig(endpoint=client.endpoint, max_running_per_pool=1))
    driver = fleet.backend
    blocked, resume = threading.Event(), threading.Event()
    try:
        handle = await asyncio.to_thread(fleet.acquire, TASK)
        sid = handle.sandbox_id
        fakes.environments.delete_fail.add(sid)
        with pytest.raises(InfrastructureError):
            await asyncio.to_thread(fleet.teardown)
        fakes.environments.delete_fail.clear()
        delete = driver.client.delete
        runner = driver._get_loop_runner()
        pending = []

        async def hold(*args, **kwargs):
            if not blocked.is_set():
                blocked.set()
                await asyncio.to_thread(resume.wait, 5)
            await delete(*args, **kwargs)

        def interrupt(coro):
            pending.append(runner.submit(coro))
            assert blocked.wait(5)
            raise KeyboardInterrupt

        monkeypatch.setattr(driver.client, "delete", hold)
        with monkeypatch.context() as patch:
            patch.setattr(driver, "_sync", interrupt)
            with pytest.raises(KeyboardInterrupt):
                await asyncio.to_thread(fleet.release_all)
        assert await asyncio.to_thread(fleet.release_all) == 0
        assert fleet.running_per_pool() == {"default": 1}
        assert fakes.environments.deleted_call_ids.count(sid) == 1
        resume.set()
        await asyncio.wait_for(asyncio.wrap_future(pending[0]), timeout=5)
        assert ("ate-env", sid) not in fakes.environments.environments
    finally:
        resume.set()
        await asyncio.to_thread(fleet.close)


async def test_fl13_reuse_limit_is_per_sandbox(fleet_api, lifecycle_rpc_spy):
    _, deletes = lifecycle_rpc_spy
    async with fleet_api(max_reuses=2) as (fleet, call):
        a = await call(fleet.acquire, TASK)
        b = await call(fleet.acquire, TASK)
        await call(fleet.recycle, [a, b])
        assert not deletes
        x = await call(fleet.acquire, TASK)
        y = await call(fleet.acquire, TASK)
        assert {x.sandbox_id, y.sandbox_id} == {a.sandbox_id, b.sandbox_id}
        await call(fleet.recycle, [x, y])
        assert sorted(deletes) == sorted([a.sandbox_id, b.sandbox_id])


@pytest.mark.parametrize("field,bad", [
    ("recycle_reset", ""), ("recycle_verify", "  "), ("recycle_reset", []),
    ("recycle_reset", [""]), ("recycle_verify", ["  "]),
    ("recycle_timeout_s", 1e-7), ("recycle_timeout_s", WARM_MAX_PROBE_TIMEOUT_S + 1),
    ("recycle_verify", ["cmd", 1]), ("recycle_timeout_s", False), ("recycle_timeout_s", 0),
    ("recycle_timeout_s", float("nan")), ("recycle_timeout_s", float("inf")),
    ("max_reuses", True), ("max_reuses", 0), ("max_reuses", 1.5),
])
def test_fl11_fl13_invalid_recycle_settings(field, bad):
    with pytest.raises(ValidationError, match=field) as error:
        FleetConfig(**{field: bad})
    if field in ("recycle_timeout_s", "max_reuses"):
        assert f"got {bad!r}" in str(error.value)
    if field == "recycle_timeout_s":
        assert f"{WARM_MIN_PROBE_TIMEOUT_S:g}" in str(error.value)
        assert str(WARM_MAX_PROBE_TIMEOUT_S) in str(error.value)


@pytest.mark.parametrize("field", ["recycle_timeout_s", "max_reuses"])
def test_fl11_fl13_rejected_recycle_value_repr(field):
    class IntProxy:
        __class__ = int

        def __repr__(self):
            return "proxy(-1)"

        def __lt__(self, other):
            return True

        def __ge__(self, other):
            return False

    class BrokenRepr:
        def __repr__(self):
            raise RuntimeError("cannot format value")

    huge = 10**4500 if field == "recycle_timeout_s" else -(10**4500)
    for bad, expected in (
        (huge, "<large integer>"),
        (IntProxy(), "proxy(-1)"),
        (BrokenRepr(), "<unprintable>"),
        ("x" * 500, "'" + "x" * 76 + "..."),
    ):
        with pytest.raises(ValidationError, match=field) as error:
            FleetConfig(**{field: bad})
        assert str(error.value).endswith(f"got {expected}")


def test_fl11_recycle_commands_survive_config_round_trip():
    argv = ["cleanup", "--force"]
    config = FleetConfig(recycle_reset=argv, recycle_verify="check")
    argv.clear()
    saved = config.to_dict()
    assert saved["recycle_reset"] == ["cleanup", "--force"]
    assert FleetConfig.from_dict(saved) == config
