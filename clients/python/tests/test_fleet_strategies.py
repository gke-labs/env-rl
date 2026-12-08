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

import threading
import time

import pytest

from ate_env_rl import strategies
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


@pytest.mark.parametrize("strategy", ["sliding", "pipelined"])
def test_fl34_strategies_warm_through_warm_images(monkeypatch, strategy: str):
    # FL-34: the strategies warm each window through the public warm_images,
    # one call for a window of one policy key, so a caller that wraps it
    # (agent-sandbox-rl's window test) still sees every window, with the
    # window's policy when all its tasks share one. A window of several keys
    # makes one call per policy and replica count, sized together.
    tasks = [Task(id=f"a{i}", image="img-a") for i in range(4)] + [
        Task(id=f"b{i}", image="img-b", egress_policy=PYPI) for i in range(4)
    ] + [Task(id="c0", image="img-c"), Task(id="d0", image="img-d")] + [
        Task(id="e0", image="img-e", egress_policy=PYPI),
        Task(id="f0", image="img-f", egress_policy=PYPI),
    ]
    fleet = SandboxFleet(
        FleetConfig(backend="mock", strategy=strategy, batch_size=2, max_concurrent=4,
                    max_warmpool_replicas=8),
        driver=MockBackendDriver(),
    )
    fleet.load_tasks(tasks)
    calls = []
    warm_images = fleet.warm_images

    def _recording(images, **kw):
        calls.append((tuple(images), _egress_policy_key(kw.get("egress_policy")),
                      kw.get("replicas")))
        warm_images(images, **kw)

    monkeypatch.setattr(fleet, "warm_images", _recording)
    fleet.run(dummy_process_fn, concurrency=2)
    # Two images per window (batch_size): img-a and img-b share max_concurrent,
    # and their two calls run in parallel, in either order.
    assert set(calls[:2]) == {(("img-a",), None, 2), (("img-b",), _egress_policy_key(PYPI), 2)}
    assert calls[2:] == [
        (("img-c", "img-d"), None, None),
        (("img-e", "img-f"), _egress_policy_key(PYPI), None),
    ]


class _Concurrency(MockBackendDriver):
    """A mock driver whose warm_pool is slow and records how many run at once.
    A warm_pool of a template in ``fail`` raises after its sleep."""

    def __init__(self, fail: set[str] | None = None) -> None:
        super().__init__()
        self.fail = fail or set()
        self.lock = threading.Lock()
        self.running = 0
        self.peak = 0
        self.warmed: list[str | None] = []

    def warm_pool(self, template_id, replicas, wait=True, run_id=None, rootfs_image=None, **kw):
        with self.lock:
            self.running += 1
            self.peak = max(self.peak, self.running)
        try:
            time.sleep(0.2)
        finally:
            with self.lock:
                self.running -= 1
                self.warmed.append(rootfs_image)
        if rootfs_image in self.fail:
            raise RuntimeError(f"warm of {rootfs_image} failed")
        super().warm_pool(template_id, replicas, wait, run_id, rootfs_image, **kw)


def _policy(i: int) -> EgressPolicy:
    return EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=(f"h{i}.example",))),))


def test_fl34_window_warms_policy_groups_in_parallel():
    # FL-34: a window of several policy keys warms the pools of its keys in
    # parallel (one warm_images call each), not one key after the other.
    tasks = [Task(id=f"t{i}", image=f"img-{i}", egress_policy=_policy(i)) for i in range(5)]
    driver = _Concurrency()
    fleet = SandboxFleet(FleetConfig(backend="mock", warm_parallelism=16), driver=driver)
    fleet.load_tasks(tasks)
    start = time.monotonic()
    strategies._warm_window(fleet, tasks)
    elapsed = time.monotonic() - start
    assert sorted(driver.warmed) == [f"img-{i}" for i in range(5)]
    assert driver.peak == 5
    # One key after the other takes 5 x 0.2 s.
    assert elapsed < 0.8, elapsed


def test_fl34_window_warms_at_most_warm_parallelism_pools():
    # FL-34: the warm calls of a window's keys that run together warm at
    # most warm_parallelism pools at once, as one warm_images call does.
    tasks = [Task(id=f"t{i}", image=f"img-{i}", egress_policy=_policy(i // 2)) for i in range(4)]
    driver = _Concurrency()
    fleet = SandboxFleet(FleetConfig(backend="mock", warm_parallelism=2), driver=driver)
    fleet.load_tasks(tasks)
    strategies._warm_window(fleet, tasks)
    assert sorted(driver.warmed) == [f"img-{i}" for i in range(4)]
    assert driver.peak == 2


def test_fl34_window_warms_every_policy_group_when_one_fails():
    # FL-34: a failed warm of one key does not stop the other keys' warm
    # calls; the window raises the error after every call returned.
    tasks = [Task(id=f"t{i}", image=f"img-{i}", egress_policy=_policy(i)) for i in range(3)]
    driver = _Concurrency(fail={"img-0"})
    fleet = SandboxFleet(FleetConfig(backend="mock", warm_parallelism=1), driver=driver)
    fleet.load_tasks(tasks)
    with pytest.raises(RuntimeError, match="img-0"):
        strategies._warm_window(fleet, tasks)
    assert sorted(driver.warmed) == ["img-0", "img-1", "img-2"]


def _key_builds(monkeypatch) -> list[int]:
    """Counts each policy key the SDK builds (one proto conversion each)."""
    import ate_env_rl.types as types_mod

    builds = [0]
    to_pb = types_mod._egress_policy_to_pb

    def _counting(policy):
        builds[0] += 1
        return to_pb(policy)

    monkeypatch.setattr(types_mod, "_egress_policy_to_pb", _counting)
    return builds


def test_fl34_sliding_run_builds_each_task_key_a_bounded_number_of_times(monkeypatch):
    # FL-34: the per-pool task counts are kept as tasks load, so a window's
    # warm does not build the key of every loaded task again. load_tasks
    # builds one key per policy object, _pool_counts none, and the keys of
    # a sliding run grow with the tasks, not with tasks times windows.
    builds = _key_builds(monkeypatch)

    def _run(images: int) -> int:
        tasks = [Task(id=f"t{i}", image=f"img-{i % images}", egress_policy=PYPI)
                 for i in range(2 * images)]
        fleet = SandboxFleet(
            FleetConfig(backend="mock", strategy="sliding", window_size=2, preflight=False),
            driver=MockBackendDriver(),
        )
        builds[0] = 0
        fleet.load_tasks(tasks)
        assert builds[0] == 1
        fleet._pool_counts()
        assert builds[0] == 1
        builds[0] = 0
        fleet.run(dummy_process_fn)
        return builds[0]

    small, big = _run(20), _run(40)
    assert big <= 2 * small + 10, (small, big)
