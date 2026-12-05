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
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.config import FleetConfig
from ate_env_rl.types import (
    EgressPolicy,
    EgressRule,
    HttpsRule,
    Task,
    _egress_policy_to_pb,
)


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
    # sandbox, and send no policy for a task without one.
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
        # A recycle deletes a sandbox created with a policy.
        await fleet.recycle(h)
        assert ("ate-env", h.sandbox_id) not in fakes.environments.environments
        assert fleet.pool_size(image) == 0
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
