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

import asyncio
import logging
import random
import time
from datetime import timedelta

import grpc
import pytest

from ate_env_rl.async_fleet import AsyncSandboxFleet
from ate_env_rl.backend.base import BackendDriver
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.backend.substrate import SubstrateBackendDriver
from ate_env_rl.config import FLEET_OWNER_LABEL, FLEET_RUN_ID_LABEL, FleetConfig
from ate_env_rl.errors import (
    START_FAILURE_CRASHED,
    START_FAILURE_NO_CAPACITY,
    CommandStartError,
    InfrastructureError,
    InvalidArgumentError,
    NotFoundError,
    PreflightError,
    RpcError,
    SandboxLostError,
    SandboxProtocolError,
    SandboxStartError,
    SandboxUnavailableError,
)
from ate_env_rl.faults import (
    FAULT_CAT_CREATE_TIMEOUT,
    FAULT_PHASE_BEFORE_EPISODE,
    FAULT_TIER_BEFORE_EPISODE,
    classify_fault,
)
from ate_env_rl.runtime.mock import MockRuntimeHook
from ate_env_rl.types import (
    EgressPolicy,
    EgressRule,
    HttpRule,
    HttpsRule,
    PoolReadiness,
    RawSandboxInstance,
    Task,
    _egress_policy_key,
    _egress_policy_to_pb,
)

POL_IMG = "docker.io/library/python@sha256:" + "c" * 64
POL_IMG2 = "docker.io/library/python@sha256:" + "b" * 64
PYPI = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
GITHUB = EgressPolicy(rules=(EgressRule(http=HttpRule(hostnames=("github.com",))),))


@pytest.mark.asyncio
async def test_async_fleet_setup_and_acquire():
    cfg = FleetConfig(backend="mock", max_concurrent=4)
    fleet = AsyncSandboxFleet(cfg)

    tasks = [
        Task(id=f"task-{i}", image="repo-img-1") for i in range(4)
    ]
    fleet.load_tasks(tasks)

    # Async setup
    await fleet.setup()

    # Async acquire single
    handle = await fleet.acquire(tasks[0])
    assert handle.sandbox_id.startswith("mock-sb-")

    # Command execution
    res = handle.exec("echo hello")
    assert "echo hello" in res.stdout

    await fleet.release(handle)
    await fleet.teardown()
    fleet.close()


@pytest.mark.asyncio
async def test_async_fleet_acquire_batch():
    cfg = FleetConfig(backend="mock", max_concurrent=4)
    fleet = AsyncSandboxFleet(cfg)

    tasks = [
        Task(id=f"task-batch-{i}", image=f"repo-img-{i % 2}") for i in range(4)
    ]
    fleet.load_tasks(tasks)
    await fleet.setup()

    # Async acquire batch concurrently
    handles = await fleet.acquire_batch(tasks)
    assert len(handles) == 4
    for h in handles:
        assert h.sandbox_id.startswith("mock-sb-")
        await fleet.release(h)

    await fleet.teardown()
    fleet.close()


@pytest.mark.asyncio
async def test_async_context_manager():
    cfg = FleetConfig(backend="mock")
    async with AsyncSandboxFleet(cfg) as fleet:
        task = Task(id="task-ctx", image="repo-img-1")
        handle = await fleet.acquire(task)
        assert handle is not None

        # Handle async context manager
        async with handle:
            res = handle.exec("echo in-handle-ctx")
            assert "in-handle-ctx" in res.stdout


@pytest.mark.asyncio
async def test_async_context_manager_awaits_the_backends_close_async():
    # The exit awaits close_async, not the blocking close(): a Substrate
    # backend's close() joins the deletes a cancelled acquire started, which
    # a blocked event loop cannot serve.
    class ClosingBackend(MockBackendDriver):
        def __init__(self):
            super().__init__()
            self.calls: list[str] = []

        def reap(self, run_id):
            self.calls.append("reap")
            return super().reap(run_id)

        def close(self):
            self.calls.append("close")

        async def close_async(self):
            self.calls.append("close_async")

    backend = ClosingBackend()
    async with AsyncSandboxFleet(FleetConfig(backend="mock"), driver=backend) as fleet:
        pass
    assert backend.calls == ["reap", "close_async"]
    fleet.close()  # the sync close, as __del__ calls it, is still the backend's close()
    assert backend.calls == ["reap", "close_async", "close"]


@pytest.mark.asyncio
async def test_async_run_parallel():
    cfg = FleetConfig(backend="mock", max_concurrent=4)
    fleet = AsyncSandboxFleet(cfg)
    tasks = [Task(id=f"t-{i}", image="img-1") for i in range(6)]
    fleet.load_tasks(tasks)
    await fleet.setup()

    async def async_worker(task, handle):
        await asyncio.sleep(0.01)
        return f"done-{task.id}-{handle.sandbox_id[:8]}"

    results = await fleet.run(async_worker, concurrency=3)
    assert len(results) == 6
    for i, r in enumerate(results):
        assert r.startswith(f"done-t-{i}")

    await fleet.teardown()
    fleet.close()


@pytest.mark.asyncio
async def test_handle_exec_and_context_manager_release():
    cfg = FleetConfig(backend="mock")
    fleet = AsyncSandboxFleet(cfg)
    task = Task(id="test-rel", image="img-1")

    # 1. Async context manager defaults to release (not recycle)
    async with await fleet.acquire(task) as handle:
        res = await handle.exec_async("echo async test")
        assert res.ok
        assert res.exit_code == 0
        assert "async test" in res.stdout
        sb_id = handle.sandbox_id
        assert sb_id in fleet.backend.instances

    # Exiting context manager released (deleted) the instance
    assert sb_id not in fleet.backend.instances

    # 2. Sync context manager defaults to release
    sync_handle = fleet._fleet.acquire(task)
    with sync_handle as h:
        res = h.exec("echo sync test")
        assert res.ok
        assert res.exit_code == 0
        assert "sync test" in res.stdout
        sb_id2 = h.sandbox_id
        assert sb_id2 in fleet.backend.instances

    assert sb_id2 not in fleet.backend.instances


@pytest.mark.asyncio
async def test_async_fleet_step_timeout_applies_to_handle():
    cfg = FleetConfig(backend="mock", step_timeout_s=42.0)
    fleet = AsyncSandboxFleet(cfg)
    h = await fleet.acquire(Task(id="t1", image="img-1"))
    assert h.default_timeout_s == 42.0
    await fleet.release(h)
    fleet.close()


@pytest.mark.asyncio
async def test_acquire_batch_releases_acquired_handles_on_partial_failure():
    from ate_env_rl.errors import SandboxStartError

    cfg = FleetConfig(backend="mock")
    fleet = AsyncSandboxFleet(cfg)
    tasks = [Task(id=f"t-{i}", image="img-1") for i in range(3)]
    real_acquire = fleet.acquire

    async def flaky_acquire(task, timeout_s=None):
        if task.id == "t-1":
            raise SandboxStartError("boom")
        return await real_acquire(task, timeout_s=timeout_s)

    fleet.acquire = flaky_acquire  # type: ignore[method-assign]
    with pytest.raises(SandboxStartError):
        await fleet.acquire_batch(tasks)

    # The two sandboxes that were acquired must not leak.
    assert fleet.backend.instances == {}
    fleet.close()


@pytest.mark.asyncio
async def test_acquire_batch_partial_failure_releases_through_the_fleet():
    """The cleanup releases go through fleet.release, so the report and metrics see them."""
    from ate_env_rl.errors import SandboxStartError

    fleet = AsyncSandboxFleet(FleetConfig(backend="mock"))
    tasks = [Task(id=f"t-{i}", image="img-1") for i in range(3)]
    real_acquire, real_release = fleet.acquire, fleet.release
    released: list[str] = []

    async def flaky_acquire(task, timeout_s=None):
        if task.id == "t-1":
            raise SandboxStartError("boom")
        return await real_acquire(task, timeout_s=timeout_s)

    async def recording_release(handle):
        released.append(handle.task.id)
        await real_release(handle)

    fleet.acquire = flaky_acquire  # type: ignore[method-assign]
    fleet.release = recording_release  # type: ignore[method-assign]
    with fleet.observer.run("naive") as report:
        with pytest.raises(SandboxStartError):
            await fleet.acquire_batch(tasks)
    assert sorted(released) == ["t-0", "t-2"]
    assert report.phases["release"][0] == 2
    assert fleet.backend.instances == {}
    fleet.close()


async def test_fl35_async_cold_create_sends_task_policy(fake_stack):
    # FL-35 for FL-20: AsyncSandboxFleet.acquire and acquire_batch send the
    # task's policy on the create, cold-create such a task past a warm
    # sandbox of no policy, and send no policy for a task without one.
    client, fakes = fake_stack
    image = "docker.io/library/python@sha256:" + "f" * 64
    pypi = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
    fleet = AsyncSandboxFleet(FleetConfig(backend="substrate", endpoint=client.endpoint))
    try:
        await fleet.warm_image(image, 1)
        h = await fleet.acquire(Task(id="t-pypi", image=image, egress_policy=pypi))
        req = fakes.environments.last_create_request
        assert req.id == h.sandbox_id
        assert req.egress_policy == _egress_policy_to_pb(pypi)
        assert fleet.pool_size(image) == 1

        batch = await fleet.acquire_batch(
            [Task(id="t-b1", image=image, egress_policy=pypi), Task(id="t-b2", image=image)]
        )
        stored = fakes.environments.egress_policies
        assert ("ate-env", batch[0].sandbox_id) in stored
        assert ("ate-env", batch[1].sandbox_id) not in stored
        # The task without a policy claimed the warm sandbox.
        assert fleet.pool_size(image) == 0
        # A recycle pools a sandbox created with a policy in its policy's pool.
        await fleet.recycle(h)
        assert fleet.pool_size(image) == 0
        assert fleet.pool_size(image, egress_policy=pypi) == 1
        for handle in batch:
            await fleet.release(handle)
    finally:
        await fleet.teardown()
        fleet.close()


async def test_fl35_async_policy_reaches_a_driver_without_acquire_async():
    # FL-35 for FL-20: the to_thread path of a driver without acquire_async
    # passes the policy, and passes no keyword for a task without one.
    pypi = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
    seen = []

    class Recording(MockBackendDriver):
        def acquire(self, template_id, run_id, timeout_s=180.0, rootfs_image=None, **kw):
            seen.append(kw)
            return super().acquire(template_id, run_id, timeout_s, rootfs_image)

    fleet = AsyncSandboxFleet(driver=Recording())
    assert not hasattr(fleet.backend, "acquire_async")
    await fleet.release(await fleet.acquire(Task(id="t-pypi", image="img", egress_policy=pypi)))
    await fleet.release(await fleet.acquire(Task(id="t-none", image="img")))
    assert seen == [{"egress_policy": pypi}, {}]


def _async_fleet(client, **kw) -> AsyncSandboxFleet:
    return AsyncSandboxFleet(FleetConfig(backend="substrate", endpoint=client.endpoint, **kw))


async def test_fl35_async_warm_fill_and_claim_per_policy(fake_stack):
    # FL-35 for FL-22 and FL-23: warm_image sends the policy on each create,
    # and acquire claims only from the pool of its task's policy.
    client, fakes = fake_stack
    fleet = _async_fleet(client)
    try:
        await fleet.warm_image(POL_IMG, 2, egress_policy=PYPI)
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 2
        assert fleet.pool_size(POL_IMG) == 0
        for key, env in fakes.environments.environments.items():
            assert key in fakes.environments.egress_policies, env.id
        none = await fleet.acquire(Task(id="n", image=POL_IMG))
        gh = await fleet.acquire(Task(id="g", image=POL_IMG, egress_policy=GITHUB))
        assert none.claim_source == gh.claim_source == "cold_create"
        batch = await fleet.acquire_batch(
            [Task(id="p1", image=POL_IMG, egress_policy=PYPI),
             Task(id="p2", image=POL_IMG, egress_policy=PYPI)]
        )
        assert [h.claim_source for h in batch] == ["warm_pool", "warm_pool"]
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 0
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl35_async_plan_and_setup_per_policy(fake_stack):
    # FL-35 for FL-24: the async setup warms one pool per image and policy.
    client, _fakes = fake_stack
    fleet = _async_fleet(client, max_concurrent=4, warm_per_task=True)
    try:
        await fleet.setup([
            Task(id="n", image=POL_IMG),
            Task(id="p1", image=POL_IMG, egress_policy=PYPI),
            Task(id="p2", image=POL_IMG, egress_policy=PYPI),
        ])
        plan = await fleet.plan()
        assert {(e.image, e.egress_policy, e.tasks) for e in plan.entries} == {
            (POL_IMG, None, 1), (POL_IMG, PYPI, 2)
        }
        assert fleet.pool_size(POL_IMG) == 1
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 2
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl35_async_pool_calls_per_policy(fake_stack):
    # FL-35 for FL-25: warm_images, set_pool_replicas, unwarm_image,
    # pool_size and acquired_count act on one policy's pool.
    client, _fakes = fake_stack
    fleet = _async_fleet(client)
    try:
        await fleet.warm_images([POL_IMG, POL_IMG2], replicas=1)
        await fleet.warm_images([POL_IMG, POL_IMG2], replicas=1, egress_policy=PYPI)
        await fleet.set_pool_replicas(POL_IMG, 2, egress_policy=PYPI)
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 2
        assert fleet.pool_size(POL_IMG) == 1
        # A shrink of the policy pool leaves the pool without a policy.
        await fleet.set_pool_replicas(POL_IMG, 3)
        await fleet.set_pool_replicas(POL_IMG, 1, egress_policy=PYPI)
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 1
        assert fleet.pool_size(POL_IMG) == 3
        await fleet.set_pool_replicas(POL_IMG, 2, egress_policy=PYPI)
        await fleet.set_pool_replicas(POL_IMG, 0)
        assert fleet.pool_size(POL_IMG) == 0
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 2
        await fleet.unwarm_image(POL_IMG2, egress_policy=PYPI)
        assert fleet.pool_size(POL_IMG2, egress_policy=PYPI) == 0
        assert fleet.pool_size(POL_IMG2) == 1
        await fleet.release(await fleet.acquire(Task(id="p", image=POL_IMG, egress_policy=PYPI)))
        assert fleet.acquired_count(POL_IMG, egress_policy=PYPI) == 1
        assert fleet.acquired_count(POL_IMG) == 0
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl35_async_wait_pools_ready_per_policy():
    # FL-35 for FL-26: the async wait sums each pool capped at its target.
    ready: dict = {}

    class Driver(MockBackendDriver):
        def warm_pool(self, template_id, replicas, wait=True, run_id=None, rootfs_image=None,
                      egress_policy=None):
            pass

        def pool_size(self, template_id, rootfs_image=None, egress_policy=None):
            return ready.get(_egress_policy_key(egress_policy), 0)

    fleet = AsyncSandboxFleet(driver=Driver())
    await fleet.warm_image("img", 1)
    await fleet.warm_image("img", 2, egress_policy=PYPI)
    ready.update({None: 3, _egress_policy_key(PYPI): 1})
    got = await fleet.wait_pools_ready(timeout_s=0.1, poll_s=0.02)
    assert got == {"img": PoolReadiness(ready=2, target=3)} and not got["img"].met
    ready[_egress_policy_key(PYPI)] = 2
    assert (await fleet.wait_pools_ready(timeout_s=5, poll_s=0.02))["img"].met


async def test_fl35_async_recycle_per_policy(fake_stack):
    # FL-35 for FL-27 and FL-28: AsyncSandboxFleet.recycle and
    # SandboxHandle.recycle_async pool in the pool of the sandbox's policy,
    # and delete after set_egress_policy_async.
    client, fakes = fake_stack
    fleet = _async_fleet(client)
    try:
        await fleet.warm_image(POL_IMG, 1, egress_policy=PYPI)
        warm = await fleet.acquire(Task(id="w", image=POL_IMG, egress_policy=PYPI))
        cold = await fleet.acquire(Task(id="c", image=POL_IMG, egress_policy=GITHUB))
        changed = await fleet.acquire(Task(id="x", image=POL_IMG, egress_policy=PYPI))
        await fleet.recycle(warm)
        await cold.recycle_async()
        await changed.set_egress_policy_async(EgressPolicy())
        await changed.recycle_async()
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 1
        assert fleet.pool_size(POL_IMG, egress_policy=GITHUB) == 1
        assert ("ate-env", changed.sandbox_id) not in fakes.environments.environments
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl35_async_refused_policy(fake_stack):
    # FL-35 for FL-29: a refused policy fails the async acquire after one
    # create, and the async warm fill.
    client, fakes = fake_stack
    refused = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("PyPI.org",))),))
    fleet = _async_fleet(client)
    try:
        with pytest.raises(SandboxStartError) as err:
            await fleet.acquire(Task(id="r", image=POL_IMG, egress_policy=refused))
        assert isinstance(err.value.__cause__, InvalidArgumentError)
        assert fakes.environments.call_log.count("create") == 1
        with pytest.raises(SandboxStartError):
            await fleet.warm_image(POL_IMG, 2, egress_policy=refused)
        assert fleet.pool_size(POL_IMG, egress_policy=refused) == 0
        assert fakes.environments.environments == {}
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl35_async_fleet_default(fake_stack):
    # FL-35 for FL-27 and FL-31: with FleetConfig.egress_policy, the async
    # setup, acquire, acquire_batch, pool calls and recycle treat a task
    # without a policy as a task of the fleet's policy.
    client, fakes = fake_stack
    stored = _egress_policy_to_pb(_egress_policy_key(PYPI))
    fleet = _async_fleet(client, egress_policy=PYPI, max_warmpool_replicas=1)
    try:
        await fleet.setup(
            [Task(id="n", image=POL_IMG), Task(id="g", image=POL_IMG, egress_policy=GITHUB)]
        )
        assert (await fleet.plan()).for_image(POL_IMG).tasks == 1
        assert fleet.pool_size(POL_IMG) == 1
        assert fleet.pool_size(POL_IMG, egress_policy=GITHUB) == 1
        ready = await fleet.wait_pools_ready(timeout_s=5, poll_s=0.02)
        assert ready[POL_IMG] == PoolReadiness(ready=2, target=2)
        warm = await fleet.acquire(Task(id="n", image=POL_IMG))
        assert warm.claim_source == "warm_pool"
        [cold] = await fleet.acquire_batch([Task(id="b", image=POL_IMG)])
        assert cold.claim_source == "cold_create"
        assert fakes.environments.last_create_request.egress_policy == stored
        assert fleet.acquired_count(POL_IMG) == 2
        assert fleet.acquired_count(POL_IMG, egress_policy=PYPI) == 2
        await fleet.recycle(warm)
        await cold.recycle_async()
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 2
        await fleet.set_pool_replicas(POL_IMG, 3)
        assert fleet.pool_size(POL_IMG, egress_policy=PYPI) == 3
        await fleet.warm_images([POL_IMG2], replicas=1)
        assert fleet.pool_size(POL_IMG2, egress_policy=PYPI) == 1
        gh = await fleet.acquire(Task(id="g-over", image=POL_IMG2, egress_policy=GITHUB))
        assert gh.claim_source == "cold_create"
        assert fakes.environments.last_create_request.egress_policy == _egress_policy_to_pb(GITHUB)
        deny = await fleet.acquire(
            Task(id="d-over", image=POL_IMG2, egress_policy=EgressPolicy())
        )
        assert deny.claim_source == "cold_create"
        req = fakes.environments.last_create_request
        assert req.HasField("egress_policy") and len(req.egress_policy.rules) == 0
        assert fleet.pool_size(POL_IMG2, egress_policy=PYPI) == 1
        assert fleet.acquired_count(POL_IMG2) == 0
        assert fleet.acquired_count(POL_IMG2, egress_policy=GITHUB) == 1
        assert fleet.acquired_count(POL_IMG2, egress_policy=EgressPolicy()) == 1
        await fleet.release(gh)
        await fleet.release(deny)
        await fleet.unwarm_image(POL_IMG)
        assert fleet.pool_size(POL_IMG) == 0
        assert fleet.pool_size(POL_IMG, egress_policy=GITHUB) == 1
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl74_async_labels_create_and_warm(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    fleet = _async_fleet(
        client,
        run_id="async-run",
        label_environments=True,
        labels={"suite": "async"},
        max_warmpool_replicas=1,
    )
    try:
        assert isinstance(AsyncSandboxFleet.run_id, property)
        assert isinstance(AsyncSandboxFleet.owner, property)
        assert fleet.run_id == "async-run"
        assert fleet.owner is not None and fleet.owner.startswith("owner-")
        # __init__ makes no RPC.
        assert fakes.environments.server_info_calls == 0

        rep = await fleet.preflight_report()
        assert rep.check("labels") is not None and rep.check("labels").status == "ok"
        assert fakes.environments.server_info_calls == 1

        await fleet.setup([Task(id="s1", image=POL_IMG)])
        assert fakes.environments.server_info_calls == 2
        await fleet.warm_images([POL_IMG2], replicas=1, egress_policy=PYPI)
        await fleet.warm_image(POL_IMG, replicas=1, egress_policy=GITHUB)
        await fleet.set_pool_replicas(POL_IMG2, 2)
        h = await fleet.acquire(Task(id="cold", image=POL_IMG, egress_policy=EgressPolicy()))
        # Subsequent warm/cold creates reuse cached server_info check.
        assert fakes.environments.server_info_calls == 2

        want = {
            "suite": "async",
            FLEET_RUN_ID_LABEL: "async-run",
            FLEET_OWNER_LABEL: fleet.owner,
        }
        assert len(fakes.environments.environments) == 6
        for env in fakes.environments.environments.values():
            assert dict(env.labels) == want
        await fleet.release(h)
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl74_async_unsupported_server_fails(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = False

    fleet = _async_fleet(client, label_environments=True)
    try:
        assert fakes.environments.server_info_calls == 0
        rep = await fleet.preflight_report()
        assert rep.check("labels") is not None and rep.check("labels").status == "failed"
        with pytest.raises(PreflightError):
            await fleet.preflight_report(strict=True)
        for coro in (
            fleet.preflight(),
            fleet.setup([Task(id="t1", image=POL_IMG)]),
            fleet.acquire(Task(id="t1", image=POL_IMG)),
            fleet.warm_image(POL_IMG, replicas=1),
            fleet.set_pool_replicas(POL_IMG, 1),
        ):
            with pytest.raises(PreflightError) as err:
                await coro
            assert "--environment-store=configmaps" in str(err.value)
        assert fakes.environments.environments == {}
    finally:
        await fleet.close_async()

    class _DuckAsyncDriver:
        backend_name = "mock"
        def preflight(self): return None
        def ensure_template(self, env): return "tmpl"
        def warm_pool(self, template_id, replicas, wait=True, run_id=None, rootfs_image=None, **kw): return None
        def unwarm_pool(self, template_id, rootfs_image=None, **kw): return None
        def pool_size(self, template_id, rootfs_image=None, **kw): return 0
        def acquire(self, template_id, run_id, timeout_s=180.0, rootfs_image=None, **kw):
            return RawSandboxInstance("drv-1", "http://127.0.0.1:8000", template_id, run_id)
        def release(self, instance_id, recycle=False): return None
        def reap(self, run_id): return 0
        def build_runtime(self, instance, data_plane="ate_env"): return MockRuntimeHook(), None

    class _LegacyAsyncDriver(_DuckAsyncDriver, BackendDriver):
        pass

    for drv in (_LegacyAsyncDriver(), _DuckAsyncDriver()):
        ok_fleet = AsyncSandboxFleet(FleetConfig(label_environments=False), driver=drv)  # type: ignore[arg-type]
        try:
            await ok_fleet.setup([Task(id="t1", image=POL_IMG)])
            await ok_fleet.release(await ok_fleet.acquire(Task(id="t2", image=POL_IMG)))
        finally:
            await ok_fleet.close_async()

        bad_fleet = AsyncSandboxFleet(FleetConfig(label_environments=True), driver=drv)  # type: ignore[arg-type]
        try:
            rep = await bad_fleet.preflight_report()
            assert rep.check("labels") is not None and rep.check("labels").status == "failed"
            with pytest.raises(PreflightError):
                await bad_fleet.preflight_report(strict=True)
            for coro in (
                bad_fleet.preflight(),
                bad_fleet.setup([Task(id="t1", image=POL_IMG)]),
                bad_fleet.acquire(Task(id="t1", image=POL_IMG)),
                bad_fleet.warm_image(POL_IMG, replicas=1),
                bad_fleet.set_pool_replicas(POL_IMG, 1),
            ):
                with pytest.raises(PreflightError):
                    await coro
        finally:
            await bad_fleet.close_async()


async def test_fl74_async_teardown_spares_sibling_owner(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True

    fa = _async_fleet(
        client,
        run_id="async-shared",
        owner="owner-a",
        label_environments=True,
        max_warmpool_replicas=1,
    )
    fb = _async_fleet(
        client,
        run_id="async-shared",
        owner="owner-b",
        label_environments=True,
        max_warmpool_replicas=1,
    )
    try:
        await fa.setup([Task(id="a-warm", image=POL_IMG)])
        await fa.acquire(Task(id="a-cold", image=POL_IMG2))
        await fb.setup([Task(id="b-warm", image=POL_IMG)])
        await fb.acquire(Task(id="b-cold", image=POL_IMG2))

        b_ids = {
            e.id
            for e in fakes.environments.environments.values()
            if e.labels.get(FLEET_OWNER_LABEL) == "owner-b"
        }
        assert len(b_ids) == 2

        rep = await fa.teardown(verify=True)
        assert rep is not None and rep.clean and rep.checked == 2
        assert {e.id for e in fakes.environments.environments.values()} == b_ids
    finally:
        await fb.teardown()
        await fb.close_async()
        await fa.close_async()


async def test_fl58_async_recycle_deletes_after_sandbox_loss_error(
    fake_stack, monkeypatch, lifecycle_rpc_spy, phase_recorder
):
    """FL-58: AsyncSandboxFleet.recycle and recycle_async delete after loss; healthy errors pool."""
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    fleet = _async_fleet(client)
    phases = phase_recorder(fleet.observer)

    try:
        # 1. exec_async -> SandboxUnavailableError while actor is RUNNING, via fleet.recycle.
        h1 = await fleet.acquire(Task(id="a-exec", image=POL_IMG))
        fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "guest unreachable", "")
        with pytest.raises(SandboxUnavailableError):
            await h1.exec_async("echo hi")
        fakes.processes.start_failure = None

        suspends.clear()
        deletes.clear()
        phases.clear()
        await fleet.recycle(h1)
        assert phases == ["release"]
        assert suspends == []
        assert deletes == [h1.sandbox_id]
        assert ("ate-env", h1.sandbox_id) not in fakes.environments.environments
        assert fleet.pool_size(POL_IMG) == 0

        # 2. write_file_async -> SandboxLostError (from crashed SandboxStartError, FL-93) while actor is RUNNING, via h.recycle_async.
        h2 = await fleet.acquire(Task(id="a-write", image=POL_IMG))
        fakes.filesystem.start_failure = (
            grpc.StatusCode.UNAVAILABLE,
            "guest crashed",
            START_FAILURE_CRASHED,
        )
        with pytest.raises(SandboxLostError) as exc_h2:
            await h2.write_file_async("/x", "data")
        assert exc_h2.value.reason == START_FAILURE_CRASHED
        assert isinstance(exc_h2.value.__cause__, SandboxStartError)
        fakes.filesystem.start_failure = None

        suspends.clear()
        deletes.clear()
        await h2.recycle_async()
        assert suspends == []
        assert deletes == [h2.sandbox_id]
        assert ("ate-env", h2.sandbox_id) not in fakes.environments.environments
        assert fleet.pool_size(POL_IMG) == 0

        # 3. read_file_bytes_async -> SandboxStartError via fleet.recycle.
        h3 = await fleet.acquire(Task(id="a-read", image=POL_IMG))
        fakes.filesystem.start_failure = (
            grpc.StatusCode.RESOURCE_EXHAUSTED,
            "no capacity",
            START_FAILURE_NO_CAPACITY,
        )
        with pytest.raises(SandboxStartError):
            await h3.read_file_bytes_async("/x")
        fakes.filesystem.start_failure = None

        suspends.clear()
        deletes.clear()
        phases.clear()
        await fleet.recycle(h3)
        assert phases == ["release"]
        assert suspends == []
        assert deletes == [h3.sandbox_id]
        assert ("ate-env", h3.sandbox_id) not in fakes.environments.environments
        assert fleet.pool_size(POL_IMG) == 0

        # 4. check_egress_async -> SandboxStartError, raw RpcError, and NotFoundError.
        h4 = await fleet.acquire(Task(id="a-egress", image=POL_IMG))
        fakes.environments.egress_start_failure = (
            grpc.StatusCode.UNAVAILABLE,
            "guest crashed",
            START_FAILURE_CRASHED,
        )
        with pytest.raises(SandboxStartError):
            await h4.check_egress_async(["pypi.org"])
        fakes.environments.egress_start_failure = None

        h4_unavail = await fleet.acquire(Task(id="a-egress-unavail", image=POL_IMG))
        fakes.environments.egress_start_failure = (
            grpc.StatusCode.UNAVAILABLE,
            "guest unreachable",
            "",
        )
        with pytest.raises(RpcError):
            await h4_unavail.check_egress_async(["pypi.org"])

        h4_unknown = await fleet.acquire(Task(id="a-egress-unknown", image=POL_IMG))
        fakes.environments.egress_start_failure = (
            grpc.StatusCode.UNKNOWN,
            "unknown transport error",
            "",
        )
        with pytest.raises(RpcError):
            await h4_unknown.check_egress_async(["pypi.org"])
        fakes.environments.egress_start_failure = None

        h4_none = await fleet.acquire(Task(id="a-egress-none", image=POL_IMG))

        async def _fail_none(*a, **kw):
            raise RpcError("no code", None)

        monkeypatch.setattr(h4_none.runtime, "check_egress_async", _fail_none)
        with pytest.raises(RpcError):
            await h4_none.check_egress_async(["pypi.org"])

        h4_gone = await fleet.acquire(Task(id="a-egress-gone", image=POL_IMG))
        fakes.environments.environments.pop(("ate-env", h4_gone.sandbox_id))
        with pytest.raises(NotFoundError):
            await h4_gone.check_egress_async(["pypi.org"])

        h4_reworded = await fleet.acquire(Task(id="a-egress-reworded", image=POL_IMG))

        async def _fail_reworded(*a, **kw):
            raise NotFoundError("env x missing")

        monkeypatch.setattr(h4_reworded.runtime, "check_egress_async", _fail_reworded)
        with pytest.raises(NotFoundError):
            await h4_reworded.check_egress_async(["pypi.org"])

        egress_lost = (h4, h4_unavail, h4_unknown, h4_none, h4_gone, h4_reworded)
        suspends.clear()
        deletes.clear()
        phases.clear()
        await h4.recycle_async()
        await fleet.recycle(h4_unavail)
        await h4_unknown.recycle_async()
        await fleet.recycle(h4_none)
        await h4_gone.recycle_async()
        await fleet.recycle(h4_reworded)
        assert phases == ["release", "release", "release"]
        assert suspends == []
        assert deletes == [h.sandbox_id for h in egress_lost]
        for h in egress_lost:
            assert ("ate-env", h.sandbox_id) not in fakes.environments.environments
        assert fleet.pool_size(POL_IMG) == 0

        # 5. Healthy-sandbox errors, permission denied, deadlines, and cancellations still recycle.
        h_cmd = await fleet.acquire(Task(id="a-cmd", image=POL_IMG))

        async def _fail_cmd(*a, **kw):
            raise CommandStartError("missing binary", sandbox_id=h_cmd.sandbox_id)

        monkeypatch.setattr(h_cmd.runtime, "exec_async", _fail_cmd)
        with pytest.raises(CommandStartError):
            await h_cmd.exec_async(["missing-bin"])

        h_proto = await fleet.acquire(Task(id="a-proto", image=POL_IMG))
        with pytest.raises(SandboxProtocolError):
            await h_proto.write_file_async("", "x")

        h_perm = await fleet.acquire(Task(id="a-perm", image=POL_IMG))
        with pytest.raises(InfrastructureError):
            await h_perm.read_file_bytes_async("../x")

        h_egress_deadline = await fleet.acquire(Task(id="a-egress-deadline", image=POL_IMG))
        fakes.environments.egress_start_failure = (
            grpc.StatusCode.DEADLINE_EXCEEDED,
            "deadline exceeded",
            "",
        )
        with pytest.raises(RpcError):
            await h_egress_deadline.check_egress_async(["pypi.org"])
        fakes.environments.egress_start_failure = None

        h_cancel = await fleet.acquire(Task(id="a-cancel", image=POL_IMG))

        async def _fail_cancel(*a, **kw):
            raise asyncio.CancelledError("cancelled")

        monkeypatch.setattr(h_cancel.runtime, "read_file_bytes_async", _fail_cancel)
        with pytest.raises(asyncio.CancelledError):
            await h_cancel.read_file_bytes_async("/x")

        suspends.clear()
        deletes.clear()
        phases.clear()
        await fleet.recycle(h_cmd)
        await h_proto.recycle_async()
        await fleet.recycle(h_perm)
        await h_egress_deadline.recycle_async()
        await fleet.recycle(h_cancel)
        expected = [
            h_cmd.sandbox_id,
            h_proto.sandbox_id,
            h_perm.sandbox_id,
            h_egress_deadline.sandbox_id,
            h_cancel.sandbox_id,
        ]
        assert phases == ["recycle", "recycle", "recycle"]
        assert suspends == expected
        assert deletes == []
        assert fleet.pool_size(POL_IMG) == len(expected)
        for sid in expected:
            assert ("ate-env", sid) in fakes.environments.environments
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl58_async_read_file_bytes_env_not_found_deletes_and_missing_file_recycles(
    fake_stack, lifecycle_rpc_spy, phase_recorder
):
    """FL-58: read_file_bytes_async maps env NotFoundError to SandboxUnavailableError and deletes on recycle, while missing guest files (including paths containing actor or environment) still raise FileNotFoundError and recycle."""
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    fleet = _async_fleet(client)
    phases = phase_recorder(fleet.observer)

    try:
        h_deleting = await fleet.acquire(Task(id="a-read-deleting", image=POL_IMG))
        h_deleted = await fleet.acquire(Task(id="a-read-deleted", image=POL_IMG))
        h_actor = await fleet.acquire(Task(id="a-read-actor", image=POL_IMG))
        h_prefixed = await fleet.acquire(Task(id="a-read-prefixed", image=POL_IMG))
        h_missing = await fleet.acquire(Task(id="a-read-missing", image=POL_IMG))
        h_missing_handle = await fleet.acquire(Task(id="a-read-missing-h", image=POL_IMG))
        h_actor_path_fake = await fleet.acquire(Task(id="a-read-actor-fake", image=POL_IMG))
        h_env_path_fake = await fleet.acquire(Task(id="a-read-env-fake", image=POL_IMG))
        h_actor_path_guest = await fleet.acquire(Task(id="a-read-actor-guest", image=POL_IMG))
        h_env_path_guest = await fleet.acquire(Task(id="a-read-env-guest", image=POL_IMG))

        fakes.filesystem.start_failure = (
            grpc.StatusCode.NOT_FOUND,
            f"environment ate-env/{h_deleting.sandbox_id} is being deleted",
            "",
        )
        with pytest.raises(SandboxUnavailableError) as deleting_exc:
            await h_deleting.read_file_bytes_async("/a.txt")
        assert deleting_exc.value.sandbox_id == h_deleting.sandbox_id
        assert deleting_exc.value.retryable is True
        assert isinstance(deleting_exc.value.__cause__, NotFoundError)

        fakes.filesystem.start_failure = (
            grpc.StatusCode.NOT_FOUND,
            f'environment "{h_deleted.sandbox_id}" not found',
            "",
        )
        with pytest.raises(SandboxUnavailableError) as deleted_exc:
            await h_deleted.read_file_bytes_async("/a.txt")
        assert deleted_exc.value.sandbox_id == h_deleted.sandbox_id
        assert deleted_exc.value.retryable is True
        assert isinstance(deleted_exc.value.__cause__, NotFoundError)

        fakes.filesystem.start_failure = (
            grpc.StatusCode.NOT_FOUND,
            f"actor ate-env/{h_actor.sandbox_id} not found",
            "",
        )
        with pytest.raises(SandboxUnavailableError) as actor_exc:
            await h_actor.read_file_bytes_async("/a.txt")
        assert actor_exc.value.sandbox_id == h_actor.sandbox_id
        assert actor_exc.value.retryable is True
        assert isinstance(actor_exc.value.__cause__, NotFoundError)

        fakes.filesystem.start_failure = (
            grpc.StatusCode.NOT_FOUND,
            f'not found: actor "{h_prefixed.sandbox_id}" not found',
            "",
        )
        with pytest.raises(SandboxUnavailableError) as prefixed_exc:
            await h_prefixed.read_file_bytes_async("/a.txt")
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
            await h_actor_path_guest.read_file_bytes_async("/src/actor_critic.py")

        fakes.filesystem.start_failure = (
            grpc.StatusCode.NOT_FOUND,
            'file "/app/environment.yml" not found',
            "",
        )
        with pytest.raises(FileNotFoundError):
            await h_env_path_guest.read_file_bytes_async("/app/environment.yml")
        fakes.filesystem.start_failure = None

        # FakeFileSystemService format (open <path>: no such file or directory).
        with pytest.raises(FileNotFoundError):
            await h_missing.read_file_bytes_async("/no-such-file.txt")
        with pytest.raises(FileNotFoundError):
            await h_missing_handle.read_file_bytes_async("/no-such-file.txt")
        with pytest.raises(FileNotFoundError):
            await h_actor_path_fake.read_file_bytes_async("/src/actor_critic.py")
        with pytest.raises(FileNotFoundError):
            await h_env_path_fake.read_file_bytes_async("/app/environment.yml")

        suspends.clear()
        deletes.clear()
        phases.clear()

        await fleet.recycle(h_deleting)
        await h_deleted.recycle_async()
        await fleet.recycle(h_actor)
        await fleet.recycle(h_prefixed)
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
        assert fleet.pool_size(POL_IMG) == 0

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
        await fleet.recycle(h_missing)
        await h_missing_handle.recycle_async()
        await fleet.recycle(h_actor_path_fake)
        await fleet.recycle(h_env_path_fake)
        await fleet.recycle(h_actor_path_guest)
        await fleet.recycle(h_env_path_guest)
        assert phases == ["recycle", "recycle", "recycle", "recycle", "recycle"]
        assert suspends == [h.sandbox_id for h in healthy_missing]
        assert deletes == []
        assert fleet.pool_size(POL_IMG) == len(healthy_missing)
        for h in healthy_missing:
            assert ("ate-env", h.sandbox_id) in fakes.environments.environments
    finally:
        await fleet.teardown()
        await fleet.close_async()


# ---------------------------------------------------------------------------
# FL-49: AsyncSandboxFleet TTL support
# ---------------------------------------------------------------------------


async def test_fl49_async_init_makes_no_rpc_and_checks_server(fake_stack):
    """FL-49: AsyncSandboxFleet init makes no RPCs; preflight_report is read-only; check reuses once."""
    unreach = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint="127.0.0.1:1", time_to_live_s=120.0)
    )
    await unreach.close_async()

    client, fakes = fake_stack
    fakes.environments.environment_store = True
    fakes.environments.server_info_calls = 0
    f_ok = _async_fleet(client, time_to_live_s=120.0, preflight=False, max_warmpool_replicas=1)
    configured_calls: list[float] = []
    real_configure = f_ok.backend.configure_time_to_live

    def _spy_configure(val: float) -> None:
        configured_calls.append(val)
        real_configure(val)

    f_ok.backend.configure_time_to_live = _spy_configure  # type: ignore[method-assign]
    try:
        rep_ok = await f_ok.preflight_report()
        assert any(c.name == "time_to_live" and c.status == "ok" for c in rep_ok.checks)
        assert configured_calls == []
        assert f_ok.backend._ttl_needs_lazy_check is True
        assert f_ok._fleet._ttl_ready is False

        fakes.environments.server_info_calls = 0
        await f_ok.setup([Task(id="t1", image=POL_IMG)])
        assert fakes.environments.last_create_request.time_to_live.ToTimedelta() == timedelta(
            seconds=120
        )
        h = await f_ok.acquire(Task(id="t2", image=POL_IMG2))
        assert fakes.environments.last_create_request.time_to_live.ToTimedelta() == timedelta(
            seconds=120
        )
        await f_ok.warm_image(POL_IMG2, replicas=1, egress_policy=PYPI)
        assert fakes.environments.last_create_request.time_to_live.ToTimedelta() == timedelta(
            seconds=120
        )
        await f_ok.warm_images([POL_IMG], replicas=1, egress_policy=GITHUB)
        assert fakes.environments.last_create_request.time_to_live.ToTimedelta() == timedelta(
            seconds=120
        )
        await f_ok.set_pool_replicas(POL_IMG2, 2, egress_policy=PYPI)
        assert fakes.environments.last_create_request.time_to_live.ToTimedelta() == timedelta(
            seconds=120
        )
        assert fakes.environments.server_info_calls == 1
        await f_ok.release(h)
    finally:
        await f_ok.teardown()
        await f_ok.close_async()


async def test_fl49_async_default_none_skips_ttl_and_preserves_driver_ttl(fake_stack):
    """FL-49 (FL-36, FL-40): unset time_to_live_s skips GetServerInfo/renewal and preserves driver TTL."""
    from .test_fleet_time_to_live import _FakeTtlClient, _ttl_thread_names

    client, fakes = fake_stack
    fakes.environments.server_info_calls = 0
    f_none = _async_fleet(client, preflight=False, max_warmpool_replicas=1)
    try:
        await f_none.setup([Task(id="t1", image=POL_IMG)])
        h = await f_none.acquire(Task(id="t2", image=POL_IMG2))
        assert fakes.environments.server_info_calls == 0
        assert not fakes.environments.last_create_request.HasField("time_to_live")
        assert _ttl_thread_names() == []
        await f_none.release(h)
    finally:
        await f_none.teardown()
        await f_none.close_async()

    # FL-40: FleetConfig(time_to_live_s=None) does not overwrite a preconfigured driver TTL.
    fake_client = _FakeTtlClient(environment_store=True)
    pre_drv = SubstrateBackendDriver(client=fake_client, time_to_live_s=120.0)
    f_inherit = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=None, preflight=False),
        driver=pre_drv,
    )
    try:
        h2 = await f_inherit.acquire(Task(id="t3", image=POL_IMG))
        assert pre_drv.time_to_live_s == 120.0
        assert fake_client.created[0]["time_to_live"] == 120.0
        await f_inherit.release(h2)
    finally:
        await f_inherit.teardown()
        await f_inherit.close_async()


@pytest.mark.parametrize(
    "op",
    [
        "preflight",
        "setup",
        "acquire",
        "warm_image",
        "warm_images",
        "set_pool_replicas",
        "acquire_batch",
        "run",
    ],
)
async def test_fl49_async_store_off_fails_preflight_error(fake_stack, op: str):
    """FL-49: every TTL-enabled entry point fails with PreflightError when store is off."""
    client, fakes = fake_stack
    assert fakes.environments.environment_store is False
    fleet = _async_fleet(client, time_to_live_s=120.0, preflight=False)
    try:
        with pytest.raises(PreflightError) as err:
            if op == "preflight":
                await fleet.preflight()
            elif op == "setup":
                await fleet.setup([Task(id="t1", image=POL_IMG)])
            elif op == "acquire":
                await fleet.acquire(Task(id="t1", image=POL_IMG))
            elif op == "warm_image":
                await fleet.warm_image(POL_IMG, replicas=1)
            elif op == "warm_images":
                await fleet.warm_images([POL_IMG], replicas=1)
            elif op == "set_pool_replicas":
                await fleet.set_pool_replicas(POL_IMG, 1)
            elif op == "acquire_batch":
                await fleet.acquire_batch([Task(id="t1", image=POL_IMG)])
            else:
                fleet.load_tasks([Task(id="t1", image=POL_IMG)])
                await fleet.run(lambda _t, _h: "ok")
        assert "--environment-store=configmaps" in str(err.value)
        assert fakes.environments.environments == {}
    finally:
        await fleet.close_async()


async def test_fl49_async_run_with_preflight_checks_ttl_before_image_preflight(
    monkeypatch: pytest.MonkeyPatch,
):
    """FL-49: AsyncSandboxFleet.run(preflight=True) checks TTL before running image preflight."""
    from .test_fleet_time_to_live import _FakeTtlClient

    client = _FakeTtlClient(environment_store=False)
    driver = SubstrateBackendDriver(client=client)
    preflight_images_calls: list[list[str]] = []

    async def _spy_preflight_images(images, **kwargs):
        preflight_images_calls.append(list(images))
        return None

    monkeypatch.setattr(driver, "preflight_images_async", _spy_preflight_images)
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=True),
        driver=driver,
    )
    try:
        fleet.load_tasks([Task(id="t1", image=POL_IMG)])
        with pytest.raises(PreflightError, match="--environment-store=configmaps"):
            await fleet.run(lambda _t, _h: "ok")
        assert preflight_images_calls == []
        assert client.created == []
    finally:
        await fleet.close_async()


async def test_fl49_async_preflight_report_off_unimplemented_and_skip(fake_stack):
    """FL-49: preflight_report reports failed on store-off/UNIMPLEMENTED and skipped on conn failure."""
    from .test_fleet_time_to_live import _FakeTtlClient

    client, fakes = fake_stack
    assert fakes.environments.environment_store is False
    f_rep_off = _async_fleet(client, time_to_live_s=120.0)
    try:
        rep_off = await f_rep_off.preflight_report()
        assert any(c.name == "time_to_live" and c.status == "failed" for c in rep_off.checks)
    finally:
        await f_rep_off.close_async()

    fake_unimpl = _FakeTtlClient(environment_store=False, unimplemented_server_info=True)
    f_unimpl = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False),
        driver=SubstrateBackendDriver(client=fake_unimpl),
    )
    try:
        with pytest.raises(PreflightError) as err_u1:
            await f_unimpl.preflight()
        assert "--environment-store=configmaps" in str(err_u1.value)
        with pytest.raises(PreflightError) as err_u2:
            await f_unimpl.setup([Task(id="t1", image=POL_IMG)])
        assert "--environment-store=configmaps" in str(err_u2.value)
        rep_u = await f_unimpl.preflight_report()
        assert any(c.name == "time_to_live" and c.status == "failed" for c in rep_u.checks)
        with pytest.raises(PreflightError) as err_u3:
            await f_unimpl.preflight_report(strict=True)
        assert "time_to_live" in str(err_u3.value)
    finally:
        await f_unimpl.close_async()

    fake_conn_fail = _FakeTtlClient(environment_store=True)
    fake_conn_fail.preflight_fail = True
    f_conn = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0),
        driver=SubstrateBackendDriver(client=fake_conn_fail),
    )
    try:
        rep_skip = await f_conn.preflight_report()
        by_name = {c.name: c for c in rep_skip.checks}
        assert by_name["connectivity"].status == "failed"
        assert by_name["time_to_live"].status == "skipped"
    finally:
        await f_conn.close_async()

    # FL-4 parity: TimeoutError from server_info() with no acquire timeout formats without "after 180s".
    fake_timeout = _FakeTtlClient(environment_store=True)

    async def _timeout_server_info():
        raise asyncio.TimeoutError("simulated server_info timeout")

    fake_timeout.server_info = _timeout_server_info  # type: ignore[method-assign]
    f_timeout = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0),
        driver=SubstrateBackendDriver(client=fake_timeout),
    )
    try:
        rep_to = await f_timeout.preflight_report()
        ttl_chk = rep_to.check("time_to_live")
        assert ttl_chk is not None and ttl_chk.status == "failed"
        assert "Timed out checking environment TTL support on " in ttl_chk.detail
        assert "after 180s" not in ttl_chk.detail
    finally:
        await f_timeout.close_async()


async def test_fl49_async_duck_driver_without_ttl_fails():
    """FL-49 (FL-40): duck-typed and BackendDriver drivers without TTL fail cleanly with TTL set."""

    class _DuckSyncDriver:
        backend_name = "mock"

        def preflight(self) -> None:
            pass

        def ensure_template(self, image: str) -> str:
            return "tmpl"

        def warm_pool(self, template_id, replicas, wait=True, run_id=None, rootfs_image=None, **kw):
            return None

        def unwarm_pool(self, template_id, rootfs_image=None, **kw):
            return None

        def pool_size(self, template_id, rootfs_image=None, **kw):
            return 0

        def acquire(self, template_id, run_id, timeout_s=180.0, rootfs_image=None, **kw):
            return RawSandboxInstance("drv-1", "http://127.0.0.1:8000", template_id, run_id)

        def release(self, instance_id, recycle=False):
            return None

        def reap(self, run_id):
            return 0

        def build_runtime(self, instance, data_plane="ate_env"):
            return MockRuntimeHook(), None

    class _DuckAsyncPreflightDriver(_DuckSyncDriver):
        async def preflight_async(self) -> None:
            pass

    class _LegacySubclassDriver(_DuckSyncDriver, BackendDriver):
        pass

    for drv in (_DuckSyncDriver(), _DuckAsyncPreflightDriver(), _LegacySubclassDriver()):
        f_ok = AsyncSandboxFleet(
            FleetConfig(backend="mock", time_to_live_s=None), driver=drv  # type: ignore[arg-type]
        )
        try:
            await f_ok.setup([Task(id="ok1", image=POL_IMG)])
            await f_ok.release(await f_ok.acquire(Task(id="ok2", image=POL_IMG)))
        finally:
            await f_ok.close_async()

        f_bad = AsyncSandboxFleet(
            FleetConfig(backend="mock", time_to_live_s=120.0), driver=drv  # type: ignore[arg-type]
        )
        try:
            rep = await f_bad.preflight_report()
            assert any(c.name == "time_to_live" and c.status == "failed" for c in rep.checks)
            with pytest.raises(PreflightError):
                await f_bad.preflight_report(strict=True)
            for coro in (
                f_bad.preflight(),
                f_bad.setup([Task(id="t1", image=POL_IMG)]),
                f_bad.acquire(Task(id="t1", image=POL_IMG)),
                f_bad.warm_image(POL_IMG, replicas=1),
                f_bad.set_pool_replicas(POL_IMG, 1),
            ):
                with pytest.raises(PreflightError):
                    await coro
            f_bad.load_tasks([Task(id="t-run", image=POL_IMG)])
            with pytest.raises(PreflightError):
                await f_bad.run(lambda _t, _h: "ok")
        finally:
            await f_bad.close_async()

    # Hybrid driver: sync preflight() with async check_server_features_async() works in preflight_report
    # and preflight(), including non-dict Mapping results such as MappingProxyType.
    from types import MappingProxyType

    from ate_env_rl.types import PreflightCheck

    class _HybridDriver(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.shared_calls = 0

        async def check_server_features_async(self, features, *, timeout_s=None):
            self.shared_calls += 1
            return MappingProxyType({f: PreflightCheck(f, "ok") for f in features})

    hybrid = _HybridDriver()
    f_hybrid = AsyncSandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=120.0, label_environments=True),
        driver=hybrid,
    )
    try:
        rep_h = await f_hybrid.preflight_report(strict=True)
        assert rep_h.check("labels").status == "ok"
        assert rep_h.check("time_to_live").status == "ok"
        assert hybrid.shared_calls == 1
        await f_hybrid.preflight()
        assert hybrid.shared_calls == 2
    finally:
        await f_hybrid.close_async()

    # Missing key from check_server_features_async reports only the omitted key as failed.
    class _MissingKeyDriver(MockBackendDriver):
        async def check_server_features_async(self, features, *, timeout_s=None):
            return {"labels": PreflightCheck("labels", "ok")}

    f_missing = AsyncSandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=120.0, label_environments=True),
        driver=_MissingKeyDriver(),
    )
    try:
        rep_m = await f_missing.preflight_report()
        assert rep_m.check("labels").status == "ok"
        assert rep_m.check("time_to_live").status == "failed"
        assert "omitted 'time_to_live'" in rep_m.check("time_to_live").detail
        with pytest.raises(PreflightError, match="omitted 'time_to_live'"):
            await f_missing.preflight()
    finally:
        await f_missing.close_async()


async def test_fl49_async_concurrent_first_acquire_batch_checks_server_once(
    monkeypatch: pytest.MonkeyPatch,
):
    """FL-49: concurrent first acquire_batch deduplicates GetServerInfo to 1 call."""
    from .test_fleet_time_to_live import _FakeTtlClient

    client = _FakeTtlClient(environment_store=True)
    orig_server_info = client.server_info
    entered = asyncio.Event()
    release = asyncio.Event()

    async def _gated_server_info():
        entered.set()
        await release.wait()
        return await orig_server_info()

    monkeypatch.setattr(client, "server_info", _gated_server_info)
    driver = SubstrateBackendDriver(client=client)
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False),
        driver=driver,
    )
    try:
        assert fleet._fleet._ttl_ready is False
        batch_task = asyncio.create_task(
            fleet.acquire_batch([Task(id=f"b-{i}", image=POL_IMG) for i in range(4)])
        )
        await asyncio.wait_for(entered.wait(), timeout=2.0)
        release.set()
        handles = await batch_task
        assert len(handles) == 4
        assert client.server_info_calls == 1
        for h in handles:
            await fleet.release(h)
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl49_async_rechecks_configure_time_to_live_when_ttl_ready():
    """FL-49: async fast path still calls configure_time_to_live even when _ttl_ready is True."""
    from ate_env_rl.fleet import SandboxFleet

    from .test_fleet_time_to_live import _FakeTtlClient

    # Case A: sync_fleet has _ttl_ready=True but configure_time_to_live fails -> acquire raises PreflightError.
    client_a = _FakeTtlClient(environment_store=True)
    driver_a = SubstrateBackendDriver(client=client_a)
    sync_fleet = SandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver_a
    )
    async_fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False),
        sync_fleet=sync_fleet,
    )

    def _boom_configure(_ttl: float) -> None:
        raise PreflightError("configure conflict")

    try:
        sync_fleet._ttl_ready = True
        driver_a.configure_time_to_live = _boom_configure  # type: ignore[method-assign]
        with pytest.raises(PreflightError, match="configure conflict"):
            await async_fleet.acquire(Task(id="t1", image=POL_IMG))
        assert client_a.created == []
    finally:
        await async_fleet.close_async()

    # Case B: shared driver with live actor at 90s rejects a second AsyncSandboxFleet at 120s.
    client_b = _FakeTtlClient(environment_store=True)
    driver_b = SubstrateBackendDriver(client=client_b)
    fleet_90 = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=driver_b
    )
    fleet_120 = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False), driver=driver_b
    )
    try:
        h = await fleet_90.acquire(Task(id="t90", image=POL_IMG))
        with pytest.raises(PreflightError, match="Cannot change time_to_live"):
            await fleet_120.acquire(Task(id="t120", image=POL_IMG))
        await fleet_90.release(h)
    finally:
        await fleet_120.teardown()
        await fleet_90.teardown()
        await driver_b.close_async()


async def test_fl49_async_acquire_timeout_bounds_ttl_check(monkeypatch: pytest.MonkeyPatch):
    """FL-49: stalled GetServerInfo during concurrent async acquires obeys timeout_s without leaks."""
    from .test_fleet_time_to_live import _FakeTtlClient

    client = _FakeTtlClient(environment_store=True)
    server_info_attempts = 0

    async def _stalled_server_info():
        nonlocal server_info_attempts
        server_info_attempts += 1
        await asyncio.Event().wait()

    monkeypatch.setattr(client, "server_info", _stalled_server_info)
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False),
        driver=SubstrateBackendDriver(client=client),
    )
    try:
        results = await asyncio.wait_for(
            asyncio.gather(
                *[
                    fleet.acquire(Task(id=f"t-{i}", image=POL_IMG), timeout_s=0.1)
                    for i in range(5)
                ],
                return_exceptions=True,
            ),
            timeout=5.0,
        )
        assert len(results) == 5
        assert all(
            isinstance(r, SandboxStartError)
            and isinstance(r.__cause__, (TimeoutError, asyncio.TimeoutError))
            and classify_fault(r, FAULT_PHASE_BEFORE_EPISODE)
            == (FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_CREATE_TIMEOUT)
            and "Timed out checking environment TTL support" in str(r)
            for r in results
        )
        assert server_info_attempts == 1
        assert len(fleet._feature_check_inflight) == 0
        assert client.created == []
    finally:
        await fleet.close_async()


async def test_fl49_async_acquire_server_info_deadline_exceeded_maps_to_create_timeout(
    monkeypatch: pytest.MonkeyPatch,
):
    """FL-49 (FL-39): GetServerInfo RpcError(DEADLINE_EXCEEDED) during acquire maps to create_timeout."""
    from .test_fleet_time_to_live import _FakeTtlClient

    for label_envs in (False, True):
        client = _FakeTtlClient(environment_store=True)

        async def _deadline_server_info(*_args, **_kwargs):
            raise RpcError("Deadline Exceeded", code=grpc.StatusCode.DEADLINE_EXCEEDED)

        monkeypatch.setattr(client, "server_info", _deadline_server_info)
        fleet = AsyncSandboxFleet(
            FleetConfig(
                backend="substrate",
                time_to_live_s=120.0,
                label_environments=label_envs,
                preflight=False,
            ),
            driver=SubstrateBackendDriver(client=client),
        )
        try:
            with pytest.raises(SandboxStartError) as err:
                await fleet.acquire(Task(id="t-dl", image=POL_IMG), timeout_s=0.05)
            assert isinstance(err.value.__cause__, RpcError)
            assert err.value.__cause__.code == grpc.StatusCode.DEADLINE_EXCEEDED
            assert classify_fault(err.value, FAULT_PHASE_BEFORE_EPISODE) == (
                FAULT_TIER_BEFORE_EPISODE,
                FAULT_CAT_CREATE_TIMEOUT,
            )
            assert client.created == []

            # preflight() without acquire timeout_s still raises PreflightError.
            with pytest.raises(PreflightError) as pre_err:
                await fleet.preflight()
            assert isinstance(pre_err.value.__cause__, RpcError)
            assert pre_err.value.__cause__.code == grpc.StatusCode.DEADLINE_EXCEEDED
        finally:
            await fleet.close_async()

    # Non-deadline RpcError still raises PreflightError during acquire.
    client_unavail = _FakeTtlClient(environment_store=True)

    async def _unavail_server_info(*_args, **_kwargs):
        raise RpcError("Unavailable", code=grpc.StatusCode.UNAVAILABLE)

    monkeypatch.setattr(client_unavail, "server_info", _unavail_server_info)
    fleet_unavail = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False),
        driver=SubstrateBackendDriver(client=client_unavail),
    )
    try:
        with pytest.raises(PreflightError):
            await fleet_unavail.acquire(Task(id="t-unavail", image=POL_IMG), timeout_s=0.05)
    finally:
        await fleet_unavail.close_async()


async def test_fl49_async_mixed_timeout_and_partial_cancellation_single_flight(
    monkeypatch: pytest.MonkeyPatch,
):
    """FL-49: short timeout or waiter cancel does not poison longer waiters; sole cancel cleans up."""
    from .test_fleet_time_to_live import _FakeTtlClient

    # Case A: waiter 1 times out at 0.05s while waiter 2 (timeout_s=5.0 > acquire_timeout_s=0.1)
    # completes on the same single GetServerInfo RPC after 0.15s.
    client_a = _FakeTtlClient(environment_store=True)
    orig_si_a = client_a.server_info
    entered_a = asyncio.Event()

    async def _slow_si_a():
        entered_a.set()
        await asyncio.sleep(0.15)
        return await orig_si_a()

    monkeypatch.setattr(client_a, "server_info", _slow_si_a)
    fleet_a = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            time_to_live_s=120.0,
            acquire_timeout_s=0.1,
            preflight=False,
        ),
        driver=SubstrateBackendDriver(client=client_a),
    )
    try:
        t1 = asyncio.create_task(
            fleet_a.acquire(Task(id="short", image=POL_IMG), timeout_s=0.05)
        )
        await asyncio.wait_for(entered_a.wait(), timeout=2.0)
        t2 = asyncio.create_task(
            fleet_a.acquire(Task(id="long", image=POL_IMG), timeout_s=5.0)
        )
        r1, r2 = await asyncio.gather(t1, t2, return_exceptions=True)
        assert isinstance(r1, SandboxStartError)
        assert isinstance(r1.__cause__, (TimeoutError, asyncio.TimeoutError))
        assert classify_fault(r1, FAULT_PHASE_BEFORE_EPISODE) == (
            FAULT_TIER_BEFORE_EPISODE,
            FAULT_CAT_CREATE_TIMEOUT,
        )
        assert "Timed out checking environment TTL support after 0.05s" in str(r1)
        assert not isinstance(r2, BaseException)
        assert client_a.server_info_calls == 1
        assert len(fleet_a._feature_check_inflight) == 0
        await fleet_a.release(r2)
    finally:
        await fleet_a.teardown()
        await fleet_a.close_async()

    # Case B: cancelling one waiter lets another waiter finish; cancelling the sole waiter
    # cancels the in-flight RPC and cleans up _feature_check_inflight.
    client_b = _FakeTtlClient(environment_store=True)
    orig_si_b = client_b.server_info
    entered_b = asyncio.Event()
    release_b = asyncio.Event()

    async def _gated_si_b():
        entered_b.set()
        await release_b.wait()
        return await orig_si_b()

    monkeypatch.setattr(client_b, "server_info", _gated_si_b)
    fleet_b = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False),
        driver=SubstrateBackendDriver(client=client_b),
    )
    try:
        w1 = asyncio.create_task(fleet_b.acquire(Task(id="c1", image=POL_IMG)))
        await asyncio.wait_for(entered_b.wait(), timeout=2.0)
        w2 = asyncio.create_task(fleet_b.acquire(Task(id="c2", image=POL_IMG)))
        await asyncio.sleep(0)
        w1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await w1
        release_b.set()
        h2 = await w2
        assert client_b.server_info_calls == 1
        assert len(fleet_b._feature_check_inflight) == 0
        await fleet_b.release(h2)
    finally:
        await fleet_b.teardown()
        await fleet_b.close_async()

    # Sole waiter cancellation cancels underlying server_info task cleanly.
    client_c = _FakeTtlClient(environment_store=True)
    entered_c = asyncio.Event()
    cancelled_c = asyncio.Event()

    async def _cancel_track_si():
        entered_c.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled_c.set()
            raise

    monkeypatch.setattr(client_c, "server_info", _cancel_track_si)
    fleet_c = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=120.0, preflight=False),
        driver=SubstrateBackendDriver(client=client_c),
    )
    try:
        sole = asyncio.create_task(fleet_c.acquire(Task(id="sole", image=POL_IMG)))
        await asyncio.wait_for(entered_c.wait(), timeout=2.0)
        sole.cancel()
        with pytest.raises(asyncio.CancelledError):
            await sole
        await asyncio.wait_for(cancelled_c.wait(), timeout=2.0)
        assert len(fleet_c._feature_check_inflight) == 0
    finally:
        await fleet_c.close_async()

    # Case C: sync-only driver receives caller's actual timeout_s (not acquire_timeout_s)
    # and a longer waiter joining a short-timeout sync check retries with remaining budget.
    import threading

    seen_timeouts: list[float | None] = []
    sync_entered = threading.Event()
    sync_release = threading.Event()

    class _SyncTimeoutDriver(MockBackendDriver):
        def check_time_to_live(self, *, timeout_s: float | None = None) -> None:
            seen_timeouts.append(timeout_s)
            if timeout_s is not None and timeout_s < 0.2:
                sync_entered.set()
                sync_release.wait(timeout=2.0)
                raise PreflightError("custom deadline") from TimeoutError("custom deadline")

    fleet_sync = AsyncSandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=120.0, acquire_timeout_s=180.0),
        driver=_SyncTimeoutDriver(),
    )
    try:
        s1 = asyncio.create_task(
            fleet_sync.acquire(Task(id="s1", image=POL_IMG), timeout_s=0.05)
        )
        await asyncio.to_thread(sync_entered.wait, 2.0)
        assert sync_entered.is_set()
        s2 = asyncio.create_task(
            fleet_sync.acquire(Task(id="s2", image=POL_IMG), timeout_s=2.0)
        )
        # Let s2 attach as a waiter on s1's in-flight check before releasing s1.
        await asyncio.sleep(0)
        sync_release.set()
        res1, res2 = await asyncio.gather(s1, s2, return_exceptions=True)
        assert isinstance(res1, SandboxStartError)
        assert isinstance(res1.__cause__, (TimeoutError, asyncio.TimeoutError))
        assert classify_fault(res1, FAULT_PHASE_BEFORE_EPISODE) == (
            FAULT_TIER_BEFORE_EPISODE,
            FAULT_CAT_CREATE_TIMEOUT,
        )
        assert not isinstance(res2, BaseException)
        assert len(seen_timeouts) == 2
        assert seen_timeouts[0] is not None and seen_timeouts[0] <= 0.05
        assert seen_timeouts[1] is not None and 0 < seen_timeouts[1] <= 2.0
        await fleet_sync.release(res2)
    finally:
        sync_release.set()
        await fleet_sync.teardown()
        await fleet_sync.close_async()

    # Case D: concurrent equal-timeout_s callers on a sync-only driver returning DEADLINE_EXCEEDED
    # share one backend check without cascading into N sequential retries.
    sync_dl_calls = 0
    dl_entered = threading.Event()
    dl_release = threading.Event()

    class _SyncDeadlineDriver(MockBackendDriver):
        def check_time_to_live(self, *, timeout_s: float | None = None) -> None:
            nonlocal sync_dl_calls
            sync_dl_calls += 1
            dl_entered.set()
            dl_release.wait(timeout=2.0)
            raise PreflightError("deadline") from RpcError(
                "Deadline Exceeded", code=grpc.StatusCode.DEADLINE_EXCEEDED
            )

    fleet_dl = AsyncSandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=120.0),
        driver=_SyncDeadlineDriver(),
    )
    try:
        tasks = [
            asyncio.create_task(fleet_dl.acquire(Task(id=f"d-{i}", image=POL_IMG), timeout_s=2.0))
            for i in range(6)
        ]
        await asyncio.to_thread(dl_entered.wait, 2.0)
        assert dl_entered.is_set()
        await asyncio.sleep(0)
        dl_release.set()
        dl_results = await asyncio.gather(*tasks, return_exceptions=True)
        assert sync_dl_calls == 1
        assert all(
            isinstance(r, SandboxStartError)
            and isinstance(r.__cause__, RpcError)
            and r.__cause__.code == grpc.StatusCode.DEADLINE_EXCEEDED
            and classify_fault(r, FAULT_PHASE_BEFORE_EPISODE)
            == (FAULT_TIER_BEFORE_EPISODE, FAULT_CAT_CREATE_TIMEOUT)
            for r in dl_results
        )
    finally:
        dl_release.set()
        await fleet_dl.close_async()

    # Case E: custom sync-only driver raising raw TimeoutError (not wrapped in PreflightError)
    # does not get misclassified as a local wait_for timeout for a longer waiter.
    raw_seen_timeouts: list[float | None] = []
    raw_entered = threading.Event()
    raw_release = threading.Event()

    class _SyncRawTimeoutDriver(MockBackendDriver):
        def check_time_to_live(self, *, timeout_s: float | None = None) -> None:
            raw_seen_timeouts.append(timeout_s)
            if timeout_s is not None and timeout_s < 0.2:
                raw_entered.set()
                raw_release.wait(timeout=2.0)
                raise TimeoutError("raw sync deadline")

    fleet_raw = AsyncSandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=120.0),
        driver=_SyncRawTimeoutDriver(),
    )
    try:
        r_short = asyncio.create_task(
            fleet_raw.acquire(Task(id="raw-1", image=POL_IMG), timeout_s=0.05)
        )
        await asyncio.to_thread(raw_entered.wait, 2.0)
        assert raw_entered.is_set()
        r_long = asyncio.create_task(
            fleet_raw.acquire(Task(id="raw-2", image=POL_IMG), timeout_s=2.0)
        )
        await asyncio.sleep(0)
        raw_release.set()
        res_short, res_long = await asyncio.gather(r_short, r_long, return_exceptions=True)
        assert isinstance(res_short, SandboxStartError)
        assert "raw sync deadline" in str(res_short)
        assert isinstance(res_short.__cause__, TimeoutError)
        assert classify_fault(res_short, FAULT_PHASE_BEFORE_EPISODE) == (
            FAULT_TIER_BEFORE_EPISODE,
            FAULT_CAT_CREATE_TIMEOUT,
        )
        assert not isinstance(res_long, BaseException)
        assert len(raw_seen_timeouts) == 2
        assert raw_seen_timeouts[0] is not None and raw_seen_timeouts[0] <= 0.05
        assert raw_seen_timeouts[1] is not None and 0 < raw_seen_timeouts[1] <= 2.0
        await fleet_raw.release(res_long)
    finally:
        raw_release.set()
        await fleet_raw.teardown()
        await fleet_raw.close_async()


async def test_fl49_async_acquire_expired_remaining_budget_raises_without_backend_acquire():
    """FL-49: remaining budget <= 0 after feature check raises SandboxStartError without backend.acquire."""

    class _SlowCheckAsyncDriver(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.acquire_calls = 0

        async def check_time_to_live_async(self) -> None:
            await asyncio.sleep(0.06)

        async def acquire_async(self, *args, **kwargs):
            self.acquire_calls += 1
            return super().acquire(*args, **kwargs)

    drv = _SlowCheckAsyncDriver()
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=120.0),
        driver=drv,
    )
    try:
        # Check returns right as timeout_s elapses when timeout_s is slightly longer than check
        # or if check runs just past a tiny budget without raising TimeoutError.
        start = time.monotonic()
        with pytest.raises(
            SandboxStartError, match="Timed out checking environment TTL support"
        ) as err_check:
            await fleet.acquire(Task(id="t-check-timeout", image=POL_IMG), timeout_s=0.02)
        assert isinstance(err_check.value.__cause__, (TimeoutError, asyncio.TimeoutError))
        assert classify_fault(err_check.value, FAULT_PHASE_BEFORE_EPISODE) == (
            FAULT_TIER_BEFORE_EPISODE,
            FAULT_CAT_CREATE_TIMEOUT,
        )
        assert time.monotonic() - start < 1.0
        assert drv.acquire_calls == 0
    finally:
        await fleet.close_async()

    class _SlowConfigureDriver(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.acquire_calls = 0

        def configure_time_to_live(self, time_to_live_s: float) -> None:
            time.sleep(0.06)
            super().configure_time_to_live(time_to_live_s)

        async def acquire_async(self, *args, **kwargs):
            self.acquire_calls += 1
            return super().acquire(*args, **kwargs)

    drv2 = _SlowConfigureDriver()
    fleet2 = AsyncSandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=120.0),
        driver=drv2,
    )
    try:
        await fleet2.preflight()
        with pytest.raises(SandboxStartError, match="Timed out acquiring") as err_exp:
            await fleet2.acquire(Task(id="t-expired", image=POL_IMG), timeout_s=0.03)
        assert isinstance(err_exp.value.__cause__, TimeoutError)
        assert classify_fault(err_exp.value, FAULT_PHASE_BEFORE_EPISODE) == (
            FAULT_TIER_BEFORE_EPISODE,
            FAULT_CAT_CREATE_TIMEOUT,
        )
        assert drv2.acquire_calls == 0
    finally:
        await fleet2.close_async()


async def test_fl49_async_owned_renewal_thread_survives_blocked_caller_loop():
    """FL-49: owned renewal LoopRunner thread renews over gRPC while caller loop is blocked."""
    from .test_fleet_time_to_live import (
        _FakeClock,
        _GrpcServerThread,
        _ttl_thread_names,
    )

    clock = _FakeClock(1000.0)
    with _GrpcServerThread(environment_store=True) as srv:
        driver = clock.attach(
            SubstrateBackendDriver(
                api_endpoint=srv.endpoint, clock=clock.now, rng=random.Random(0)
            )
        )
        fleet = AsyncSandboxFleet(
            FleetConfig(backend="substrate", endpoint=srv.endpoint, time_to_live_s=90.0, preflight=False),
            driver=driver,
        )
        try:
            h = await fleet.acquire(Task(id="t1", image=POL_IMG))
            assert len(_ttl_thread_names()) == 1
            clock.advance(35.0)
            # Synchronously block the caller event loop thread while owned thread renews.
            deadline = time.monotonic() + 2.0
            while (
                not any(eid == h.sandbox_id for eid, _ in srv.service.ttl_requests)
                and time.monotonic() < deadline
            ):
                time.sleep(0.01)
            assert any(eid == h.sandbox_id for eid, _ in srv.service.ttl_requests)
            await fleet.release(h)
        finally:
            await fleet.teardown()
            await fleet.close_async()


def test_fl49_async_injected_client_runs_on_caller_loop_and_recovers_closed_loop(caplog):
    """FL-49: injected Client runs on caller loop (no extra thread) and recovers if loop closes."""
    from .test_fleet_time_to_live import (
        _FakeClock,
        _FakeTtlClient,
        _ttl_thread_names,
        _wait_until,
    )

    caplog.set_level(logging.ERROR, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    client = _FakeTtlClient(environment_store=True, clock=clock)
    driver = clock.attach(SubstrateBackendDriver(client=client, clock=clock.now, rng=random.Random(0)))
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False),
        driver=driver,
    )

    loop1 = asyncio.new_event_loop()
    try:
        h1 = loop1.run_until_complete(fleet.acquire(Task(id="t1", image=POL_IMG)))
        assert _ttl_thread_names() == []
        assert driver._ttl._loop is loop1
        clock.advance(30.0)
        loop1.run_until_complete(_wait_until(lambda: len(client.ttl_calls) == 1))
    finally:
        loop1.close()

    loop2 = asyncio.new_event_loop()
    try:
        try:
            h2 = loop2.run_until_complete(fleet.acquire(Task(id="t2", image=POL_IMG)))
            assert driver._ttl._loop is loop2
            assert any(
                r.levelno == logging.ERROR and "event loop closed" in r.message
                for r in caplog.records
            )
            client.ttl_calls.clear()
            clock.advance(30.0)
            loop2.run_until_complete(
                _wait_until(lambda: {c[0] for c in client.ttl_calls} >= {h1.sandbox_id, h2.sandbox_id})
            )
        finally:
            loop2.run_until_complete(fleet.teardown())
            loop2.run_until_complete(fleet.close_async())
    finally:
        loop2.close()


async def test_fl49_async_run_warns_when_planned_renewal_rate_exceeds_threshold(caplog):
    """FL-49: AsyncSandboxFleet setup() and run() warn once when 3*N/T > 25, not when empty/low."""
    caplog.set_level(logging.WARNING, logger="ate_env_rl.fleet")
    fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="mock",
            time_to_live_s=90.0,
            max_concurrent=1000,
            max_warmpool_replicas=0,
        )
    )
    try:
        caplog.clear()
        await fleet.run(lambda _t, _h: "ok")
        assert [r for r in caplog.records if "writes/s" in r.message] == []

        fleet.load_tasks([Task(id="t1", image="repo-img")])
        caplog.clear()
        await fleet.setup()
        assert len([r for r in caplog.records if "writes/s" in r.message]) == 1

        caplog.clear()
        await fleet.run(lambda _t, _h: "ok", concurrency=800)
        assert len([r for r in caplog.records if "writes/s" in r.message]) == 1
    finally:
        await fleet.teardown()
        fleet.close()

    f_nodouble = AsyncSandboxFleet(
        FleetConfig(
            backend="mock",
            time_to_live_s=90.0,
            max_concurrent=500,
            max_warmpool_replicas=500,
            warm_per_task=True,
        )
    )
    try:
        f_nodouble.load_tasks([Task(id=f"t-{i}", image="repo-img") for i in range(500)])
        caplog.clear()
        await f_nodouble.setup()
        await f_nodouble.run(lambda _t, _h: "ok", concurrency=500)
        assert [r for r in caplog.records if "writes/s" in r.message] == []
    finally:
        await f_nodouble.teardown()
        f_nodouble.close()

    f_warm_high = AsyncSandboxFleet(
        FleetConfig(backend="mock", time_to_live_s=90.0, max_concurrent=10)
    )
    try:
        await f_warm_high.warm_image("repo-img", replicas=800)
        f_warm_high.load_tasks([Task(id="t1", image="repo-img")])
        caplog.clear()
        await f_warm_high.run(lambda _t, _h: "ok", concurrency=10)
        assert len([r for r in caplog.records if "writes/s" in r.message]) == 1
    finally:
        await f_warm_high.teardown()
        f_warm_high.close()


async def test_fl49_async_teardown_and_close_cancel_renewal(caplog):
    """FL-49: async teardown removes run/pooled ids silently; close_async & close shut down cleanly."""
    from .test_fleet_time_to_live import (
        _FakeClock,
        _FakeTtlClient,
        _GrpcServerThread,
        _ttl_thread_names,
        _wait_until,
    )

    caplog.set_level(logging.WARNING, logger="ate_env_rl.backend.substrate.ttl")
    clock = _FakeClock(1000.0)
    fake_client = _FakeTtlClient(environment_store=True, clock=clock)
    shared = clock.attach(
        SubstrateBackendDriver(
            client=fake_client, clock=clock.now, rng=random.Random(0), time_to_live_s=90.0
        )
    )
    fleet_a = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=shared
    )
    fleet_b = AsyncSandboxFleet(
        FleetConfig(backend="substrate", time_to_live_s=90.0, preflight=False), driver=shared
    )
    try:
        await fleet_a.acquire(Task(id="a1", image=POL_IMG))
        await fleet_b.warm_image(POL_IMG2, replicas=1)
        hb = await fleet_b.acquire(Task(id="b1", image=POL_IMG))
        assert len(shared._ttl._entries) == 3

        await fleet_a.teardown()
        assert list(shared._ttl._entries) == [hb.sandbox_id]
        assert shared._ttl._task is not None
        assert [r for r in caplog.records if r.name == "ate_env_rl.backend.substrate.ttl"] == []

        fake_client.ttl_calls.clear()
        clock.advance(30.0)
        await _wait_until(lambda: [c[0] for c in fake_client.ttl_calls] == [hb.sandbox_id])

        await fleet_b.teardown()
        assert shared._ttl._entries == {}
        assert shared._ttl._task is None
    finally:
        await shared.close_async()

    with _GrpcServerThread(environment_store=True) as srv:
        f1 = AsyncSandboxFleet(
            FleetConfig(backend="substrate", endpoint=srv.endpoint, time_to_live_s=90.0, preflight=False)
        )
        try:
            await f1.acquire(Task(id="c1", image=POL_IMG))
            order1: list[str] = []
            orig_ttl_close_async = f1.backend._ttl.close_async
            orig_clients_close1 = f1.backend._close_clients

            async def _track_ttl_close_async():
                order1.append("ttl_close")
                await orig_ttl_close_async()

            async def _track_clients_close1(clients):
                order1.append("clients_close")
                await orig_clients_close1(clients)

            f1.backend._ttl.close_async = _track_ttl_close_async  # type: ignore[method-assign]
            f1.backend._close_clients = _track_clients_close1  # type: ignore[method-assign]
        finally:
            await f1.close_async()
        assert order1 == ["ttl_close", "clients_close"]
        assert f1.backend._ttl._entries == {}
        assert f1.backend._ttl._task is None
        assert f1.backend._ttl._client is None
        assert f1.backend._ttl._runner is None
        assert _ttl_thread_names() == []

        f2 = AsyncSandboxFleet(
            FleetConfig(backend="substrate", endpoint=srv.endpoint, time_to_live_s=90.0, preflight=False)
        )
        try:
            await f2.acquire(Task(id="c2", image=POL_IMG))
            order2: list[str] = []
            orig_ttl_close_sync = f2.backend._ttl.close_sync
            orig_clients_close2 = f2.backend._close_clients

            def _track_ttl_close_sync():
                order2.append("ttl_close")
                orig_ttl_close_sync()

            async def _track_clients_close2(clients):
                order2.append("clients_close")
                await orig_clients_close2(clients)

            f2.backend._ttl.close_sync = _track_ttl_close_sync  # type: ignore[method-assign]
            f2.backend._close_clients = _track_clients_close2  # type: ignore[method-assign]
        finally:
            await asyncio.to_thread(f2.close)
        assert order2 == ["ttl_close", "clients_close"]
        assert f2.backend._ttl._entries == {}
        assert f2.backend._ttl._task is None
        assert f2.backend._ttl._client is None
        assert f2.backend._ttl._runner is None
        assert _ttl_thread_names() == []


# ---------------------------------------------------------------------------
# FL-63: AsyncSandboxFleet shared GetServerInfo across TTL and labels
# ---------------------------------------------------------------------------


async def test_fl63_async_shared_server_info_checks_ttl_and_labels(
    monkeypatch: pytest.MonkeyPatch,
):
    """FL-63: AsyncSandboxFleet with both time_to_live_s and label_environments uses one GetServerInfo RPC."""
    from .test_fleet_time_to_live import _FakeTtlClient

    # 1. preflight() issues one GetServerInfo RPC and caches both checks for subsequent ops.
    client = _FakeTtlClient(environment_store=True)
    driver = SubstrateBackendDriver(client=client)
    fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            time_to_live_s=120.0,
            label_environments=True,
            run_id="fl63-async-run",
            owner="fl63-async-owner",
            preflight=False,
        ),
        driver=driver,
    )
    try:
        await fleet.preflight()
        assert client.server_info_calls == 1
        assert driver.time_to_live_s == 120.0
        assert driver._environment_labels is not None
        h = await fleet.acquire(Task(id="t1", image=POL_IMG))
        await fleet.warm_image(POL_IMG2, replicas=1)
        await fleet.set_pool_replicas(POL_IMG2, 2)
        assert client.server_info_calls == 1
        assert client.created[0]["time_to_live"] == 120.0
        assert client.created[0]["labels"][FLEET_RUN_ID_LABEL] == "fl63-async-run"
        assert client.created[0]["labels"][FLEET_OWNER_LABEL] == "fl63-async-owner"
        await fleet.release(h)
    finally:
        await fleet.teardown()
        await fleet.close_async()

    # 2. setup() issues one GetServerInfo RPC.
    client_setup = _FakeTtlClient(environment_store=True)
    fleet_setup = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            time_to_live_s=120.0,
            label_environments=True,
            preflight=False,
            max_warmpool_replicas=1,
        ),
        driver=SubstrateBackendDriver(client=client_setup),
    )
    try:
        await fleet_setup.setup([Task(id="t1", image=POL_IMG)])
        assert client_setup.server_info_calls == 1
    finally:
        await fleet_setup.teardown()
        await fleet_setup.close_async()

    # 3. Lazy concurrent acquire_batch() issues one GetServerInfo RPC and reuses it.
    client_lazy = _FakeTtlClient(environment_store=True)
    orig_server_info = client_lazy.server_info
    entered = asyncio.Event()
    release = asyncio.Event()

    async def _gated_server_info():
        entered.set()
        await release.wait()
        return await orig_server_info()

    monkeypatch.setattr(client_lazy, "server_info", _gated_server_info)
    fleet_lazy = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            time_to_live_s=120.0,
            label_environments=True,
            preflight=False,
        ),
        driver=SubstrateBackendDriver(client=client_lazy),
    )
    try:
        batch_task = asyncio.create_task(
            fleet_lazy.acquire_batch([Task(id=f"b-{i}", image=POL_IMG) for i in range(4)])
        )
        await asyncio.wait_for(entered.wait(), timeout=2.0)
        release.set()
        handles = await batch_task
        assert len(handles) == 4
        assert client_lazy.server_info_calls == 1
        for h in handles:
            await fleet_lazy.release(h)
    finally:
        await fleet_lazy.teardown()
        await fleet_lazy.close_async()

    # 4. preflight_report() evaluates both checks from one GetServerInfo RPC across all feature combos.
    combos = [
        (("labels", "time_to_live"), False, "ok", "ok"),
        (("labels",), False, "ok", "failed"),
        (("time_to_live",), False, "failed", "ok"),
        ((), False, "failed", "failed"),
        ((), True, "failed", "failed"),
    ]
    for features, unimpl, exp_labels, exp_ttl in combos:
        c = _FakeTtlClient(
            environment_store=bool(features),
            unimplemented_server_info=unimpl,
            features_override=features,
        )
        drv = SubstrateBackendDriver(client=c)
        f = AsyncSandboxFleet(
            FleetConfig(
                backend="substrate",
                time_to_live_s=120.0,
                label_environments=True,
                preflight=False,
            ),
            driver=drv,
        )
        try:
            rep = await f.preflight_report()
            assert c.server_info_calls == 1
            lbl_chk = rep.check("labels")
            ttl_chk = rep.check("time_to_live")
            assert lbl_chk is not None and lbl_chk.status == exp_labels
            assert ttl_chk is not None and ttl_chk.status == exp_ttl
            # Read-only: driver state and cached flags remain untouched.
            assert drv.time_to_live_s is None
            assert drv._environment_labels is None
            assert f._fleet._ttl_ready is False
            assert f._fleet._labels_checked is False
            if exp_labels == "ok" and exp_ttl == "ok":
                assert (await f.preflight_report(strict=True)).ok
                assert c.server_info_calls == 2
            else:
                with pytest.raises(PreflightError) as err:
                    await f.preflight_report(strict=True)
                assert c.server_info_calls == 2
                if exp_labels == "failed":
                    assert "labels" in str(err.value)
                if exp_ttl == "failed":
                    assert "time_to_live" in str(err.value)
                before = c.server_info_calls
                with pytest.raises(PreflightError):
                    await f.acquire(Task(id="t-fail", image=POL_IMG))
                assert c.server_info_calls == before + 1
                assert c.created == []
        finally:
            await f.close_async()

    # 5. Connectivity failure skips both checks with 0 GetServerInfo calls.
    c_conn = _FakeTtlClient(environment_store=True)
    c_conn.preflight_fail = True
    f_conn = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            time_to_live_s=120.0,
            label_environments=True,
            preflight=False,
        ),
        driver=SubstrateBackendDriver(client=c_conn),
    )
    try:
        rep_conn = await f_conn.preflight_report()
        assert c_conn.server_info_calls == 0
        assert rep_conn.check("connectivity").status == "failed"
        assert rep_conn.check("labels").status == "skipped"
        assert rep_conn.check("time_to_live").status == "skipped"
    finally:
        await f_conn.close_async()

    # 6. Stalled GetServerInfo when both are enabled reports both features in timeout error.
    c_stall = _FakeTtlClient(environment_store=True)

    async def _stalled_server_info():
        await asyncio.Event().wait()

    monkeypatch.setattr(c_stall, "server_info", _stalled_server_info)
    f_stall = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            time_to_live_s=120.0,
            label_environments=True,
            preflight=False,
        ),
        driver=SubstrateBackendDriver(client=c_stall),
    )
    try:
        with pytest.raises(
            SandboxStartError, match="Timed out checking environment TTL and labels support"
        ) as err_stall:
            await f_stall.acquire(Task(id="t-stall", image=POL_IMG), timeout_s=0.05)
        assert isinstance(err_stall.value.__cause__, (TimeoutError, asyncio.TimeoutError))
        assert classify_fault(err_stall.value, FAULT_PHASE_BEFORE_EPISODE) == (
            FAULT_TIER_BEFORE_EPISODE,
            FAULT_CAT_CREATE_TIMEOUT,
        )
        assert len(f_stall._feature_check_inflight) == 0
        assert c_stall.created == []
    finally:
        await f_stall.close_async()

    # 7. run() with both time_to_live_s and label_environments uses one GetServerInfo RPC
    # and fails before preflight_images_async when either feature is missing.
    c_run_ok = _FakeTtlClient(environment_store=True)
    f_run_ok = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            time_to_live_s=120.0,
            label_environments=True,
            preflight=False,
        ),
        driver=SubstrateBackendDriver(client=c_run_ok),
    )
    try:
        f_run_ok.load_tasks([Task(id="r1", image=POL_IMG)])
        out = await f_run_ok.run(lambda _t, _h: "ok")
        assert out == ["ok"]
        assert c_run_ok.server_info_calls == 1
    finally:
        await f_run_ok.teardown()
        await f_run_ok.close_async()

    c_run_missing = _FakeTtlClient(environment_store=True, features_override=("labels",))
    drv_missing = SubstrateBackendDriver(client=c_run_missing)
    preflight_imgs: list[list[str]] = []

    async def _spy_preflight_images(images, **kwargs):
        preflight_imgs.append(list(images))
        return None

    monkeypatch.setattr(drv_missing, "preflight_images_async", _spy_preflight_images)
    f_run_missing = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            time_to_live_s=120.0,
            label_environments=True,
            preflight=True,
        ),
        driver=drv_missing,
    )
    try:
        f_run_missing.load_tasks([Task(id="r2", image=POL_IMG)])
        with pytest.raises(PreflightError, match="--environment-store=configmaps"):
            await f_run_missing.run(lambda _t, _h: "ok")
        assert c_run_missing.server_info_calls == 1
        assert preflight_imgs == []
        assert c_run_missing.created == []
    finally:
        await f_run_missing.close_async()
