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

import grpc
import pytest

from ate_env_rl.async_fleet import AsyncSandboxFleet
from ate_env_rl.backend.base import BackendDriver
from ate_env_rl.backend.mock import MockBackendDriver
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
    SandboxProtocolError,
    SandboxStartError,
    SandboxUnavailableError,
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

        # 2. write_file_async -> SandboxStartError while actor is RUNNING, via h.recycle_async.
        h2 = await fleet.acquire(Task(id="a-write", image=POL_IMG))
        fakes.filesystem.start_failure = (
            grpc.StatusCode.UNAVAILABLE,
            "guest crashed",
            START_FAILURE_CRASHED,
        )
        with pytest.raises(SandboxStartError):
            await h2.write_file_async("/x", "data")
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
