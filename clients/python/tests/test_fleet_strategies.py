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

import pytest

from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.config import FleetConfig
from ate_env_rl.fleet import SandboxFleet
from ate_env_rl.types import (
    EgressPolicy,
    EgressRule,
    HttpsRule,
    Task,
    _egress_policy_key,
)


def dummy_process_fn(task: Task, handle) -> str:
    res = handle.exec(f"echo processing {task.id}")
    return res.stdout


@pytest.mark.parametrize("strategy", ["none", "naive", "sliding", "pipelined"])
def test_fleet_strategies(strategy: str):
    tasks = [
        Task(id=f"task-{i}", image=f"image-{i % 2}")
        for i in range(6)
    ]
    cfg = FleetConfig(
        backend="mock",
        strategy=strategy,
        batch_size=2,
        max_warmpool_replicas=2,
    )
    fleet = SandboxFleet(cfg)
    fleet.load_tasks(tasks)

    results = fleet.run(dummy_process_fn, concurrency=2)
    assert len(results) == 6
    for i, r in enumerate(results):
        assert f"task-{i}" in r


def test_user_guide_section_1_synchronous_batch():
    config = FleetConfig(backend="mock")
    tasks = [
        Task(id="task-1", image="docker.io/library/python:3.11"),
        Task(id="task-2", image="docker.io/library/python:3.11"),
    ]
    with SandboxFleet(config) as fleet:
        sandboxes = fleet.acquire(tasks)
        try:
            for task, sb in zip(tasks, sandboxes):
                res = sb.exec("python3 -c 'print(\"hello world\")'")
                assert res.ok
                assert res.exit_code == 0
        finally:
            fleet.release(sandboxes)


async def test_user_guide_section_2_async_rollouts():
    from ate_env_rl.async_fleet import AsyncSandboxFleet

    config = FleetConfig(
        backend="mock",
        batch_size=4,
        max_warmpool_replicas=4,
    )
    tasks = [Task(id=f"t-{i}", image="docker.io/library/python:3.11") for i in range(4)]
    fleet = AsyncSandboxFleet(config)
    await fleet.setup(tasks)

    sandboxes = await fleet.acquire_batch(tasks)
    for sb in sandboxes:
        async with sb:
            await sb.write_file_async("/testbed/calc.py", "def add(a, b): return a + b\n")
            res = await sb.exec_async(["python3", "-c", "import calc; assert calc.add(2, 3) == 5"])
            assert res.ok
    await fleet.teardown()


class _Recording(MockBackendDriver):
    """A mock driver that records each warm and unwarm with its pool."""

    def __init__(self) -> None:
        super().__init__()
        self.events: list[tuple[str, str | None, EgressPolicy | None, int]] = []

    def warm_pool(self, template_id, replicas, wait=True, run_id=None, rootfs_image=None, **kw):
        key = _egress_policy_key(kw.get("egress_policy"))
        self.events.append(("warm", rootfs_image, key, replicas))
        super().warm_pool(template_id, replicas, wait, run_id, rootfs_image, **kw)

    def unwarm_pool(self, template_id, rootfs_image=None, **kw):
        key = _egress_policy_key(kw.get("egress_policy"))
        self.events.append(("unwarm", rootfs_image, key, 0))
        super().unwarm_pool(template_id, rootfs_image, **kw)


PYPI = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))


@pytest.mark.parametrize("strategy", ["sliding", "pipelined"])
def test_fl34_strategies_warm_and_unwarm_each_policy_pool(strategy: str):
    # FL-34: per window, the strategies warm the pool of each image and
    # policy key among the window's tasks, and unwarm those pools after it.
    tasks = [
        Task(id="a1", image="img-a"),
        Task(id="a2", image="img-a", egress_policy=PYPI),
        Task(id="b1", image="img-b", egress_policy=EgressPolicy()),
        Task(id="c1", image="img-c"),
    ]
    driver = _Recording()
    fleet = SandboxFleet(
        FleetConfig(backend="mock", strategy=strategy, batch_size=2, warm_parallelism=1),
        driver=driver,
    )
    fleet.load_tasks(tasks)
    results = fleet.run(dummy_process_fn, concurrency=2)
    assert all(t.id in r for t, r in zip(tasks, results))
    key = _egress_policy_key
    window1 = {("img-a", None), ("img-a", key(PYPI)), ("img-b", key(EgressPolicy()))}
    window2 = {("img-c", None)}
    warmed = [(img, k) for ev, img, k, _r in driver.events if ev == "warm"]
    unwarmed = [(img, k) for ev, img, k, _r in driver.events if ev == "unwarm"]
    assert set(warmed) == window1 | window2 and len(warmed) == 4
    assert set(unwarmed) == window1 | window2 and len(unwarmed) == 4
    if strategy == "sliding":
        # Window 1's pools are unwarmed before window 2's are warmed.
        first_unwarm = next(i for i, e in enumerate(driver.events) if e[0] == "unwarm")
        assert {(e[1], e[2]) for e in driver.events[:first_unwarm]} == window1


def test_fl34_window_pools_share_max_concurrent():
    # FL-34: a window's pools of several policies share max_concurrent as
    # one window's pools of one policy do.
    tasks = [Task(id=f"a{i}", image="img-a") for i in range(4)] + [
        Task(id=f"b{i}", image="img-b", egress_policy=PYPI) for i in range(4)
    ]
    driver = _Recording()
    fleet = SandboxFleet(
        FleetConfig(backend="mock", strategy="sliding", batch_size=2, max_concurrent=4,
                    max_warmpool_replicas=8),
        driver=driver,
    )
    fleet.load_tasks(tasks)
    fleet.run(dummy_process_fn, concurrency=2)
    replicas = {(img, k): r for ev, img, k, r in driver.events if ev == "warm"}
    assert replicas == {("img-a", None): 2, ("img-b", _egress_policy_key(PYPI)): 2}
