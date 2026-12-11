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

import pytest

from ate_env_rl.async_fleet import AsyncSandboxFleet
from ate_env_rl.backend.base import BackendDriver
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.config import FLEET_OWNER_LABEL, FLEET_RUN_ID_LABEL, FleetConfig
from ate_env_rl.errors import InvalidArgumentError, PreflightError, SandboxStartError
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
