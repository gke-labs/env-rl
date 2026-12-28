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

"""FL-115 to FL-119: per-placement-pool running environment limits on SandboxFleet and AsyncSandboxFleet."""

from __future__ import annotations

import asyncio
import threading
import time

import pytest

from ate_env_rl.async_fleet import AsyncSandboxFleet
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.config import FleetConfig, ValidationError
from ate_env_rl.errors import START_FAILURE_NO_CAPACITY, SandboxStartError
from ate_env_rl.faults import (
    FAULT_CAT_NO_CAPACITY,
    FAULT_PHASE_BEFORE_EPISODE,
    FAULT_TIER_BEFORE_EPISODE,
    classify_fault,
)
from ate_env_rl.fleet import SandboxFleet
from ate_env_rl.types import Task

IMG_A = "ghcr.io/org/a@sha256:" + "a" * 64
IMG_B = "ghcr.io/org/b@sha256:" + "b" * 64
IMG_C = "ghcr.io/org/c@sha256:" + "c" * 64


# ---------------------------------------------------------------------------
# FL-115: FleetConfig.max_running_per_pool validation & round-trip
# ---------------------------------------------------------------------------


def test_fl115_config_validation_and_round_trip():
    assert FleetConfig().max_running_per_pool is None

    cfg_int = FleetConfig(backend="mock", max_running_per_pool=3)
    assert cfg_int.max_running_per_pool == 3
    assert FleetConfig.from_dict(cfg_int.to_dict()).max_running_per_pool == 3

    cfg_map = FleetConfig(backend="mock", max_running_per_pool={"d0": 2, "default": 4})
    assert cfg_map.max_running_per_pool == {"d0": 2, "default": 4}
    dumped = cfg_map.to_dict()
    dumped["max_running_per_pool"]["d0"] = 99
    assert cfg_map.max_running_per_pool["d0"] == 2
    assert FleetConfig.from_dict(cfg_map.to_dict()).max_running_per_pool == {"d0": 2, "default": 4}

    # Empty dict is valid (disables cap for all pools).
    assert FleetConfig(backend="mock", max_running_per_pool={}).max_running_per_pool == {}


@pytest.mark.parametrize(
    "bad_value",
    [
        0,
        -1,
        True,
        False,
        1.5,
        "4",
        [1, 2],
        {"": 2},
        {"   ": 2},
        {123: 2},
        {"d0": 0},
        {"d0": -3},
        {"d0": True},
        {"d0": False},
        {"d0": 1.5},
        {"d0": "2"},
    ],
)
def test_fl115_config_rejects_invalid_values(bad_value):
    with pytest.raises(ValidationError, match="max_running_per_pool"):
        FleetConfig(backend="mock", max_running_per_pool=bad_value)


# ---------------------------------------------------------------------------
# FL-116: SandboxFleet per-pool running cap, warm pool exclusion, isolation
# ---------------------------------------------------------------------------


def test_fl116_sync_per_pool_cap_warm_pool_excluded_and_pools_isolated():
    cfg = FleetConfig(
        backend="mock",
        max_concurrent=8,
        max_running_per_pool={"d0": 1, "d1": 2},
        placement={
            IMG_A: {"ate-env/domain": "d0"},
            IMG_B: {"ate-env/domain": "d1"},
        },
        acquire_timeout_s=0.15,
    )
    fleet = SandboxFleet(cfg)
    # Warm-pooled (suspended) environments do not count against running cap.
    fleet.warm_image(IMG_A, replicas=3)
    assert fleet.pool_size(IMG_A) == 3
    assert fleet.running_per_pool() == {}

    h_a1 = fleet.acquire(Task(id="a1", image=IMG_A))
    assert fleet.running_per_pool() == {"ate-env/domain=d0": 1}

    # Pool d1 is independent of d0 and allows 2 concurrent running sandboxes.
    h_b1 = fleet.acquire(Task(id="b1", image=IMG_B))
    h_b2 = fleet.acquire(Task(id="b2", image=IMG_B))
    assert fleet.running_per_pool() == {"ate-env/domain=d0": 1, "ate-env/domain=d1": 2}

    # Unmatched pool (IMG_C -> "default") is uncapped when mapping has no "default".
    h_c1 = fleet.acquire(Task(id="c1", image=IMG_C))
    h_c2 = fleet.acquire(Task(id="c2", image=IMG_C))
    assert "default" not in fleet.running_per_pool()

    # Recycling (suspending back to warm pool) frees the d0 slot immediately.
    fleet.recycle(h_a1)
    assert fleet.running_per_pool().get("ate-env/domain=d0", 0) == 0

    h_a2 = fleet.acquire(Task(id="a2", image=IMG_A))
    assert fleet.running_per_pool()["ate-env/domain=d0"] == 1

    fleet.release([h_a2, h_b1, h_b2, h_c1, h_c2])
    assert fleet.running_per_pool() == {}


def test_fl116_sync_waiter_wakes_on_release_and_recycle():
    cfg = FleetConfig(
        backend="mock",
        max_concurrent=4,
        max_running_per_pool=1,
        acquire_timeout_s=2.0,
    )
    fleet = SandboxFleet(cfg)
    h1 = fleet.acquire(Task(id="t1", image=IMG_A))
    assert fleet.running_per_pool() == {"default": 1}

    order: list[str] = []
    acquired: dict[str, object] = {}
    errors: list[BaseException] = []
    w1_waiting = threading.Event()
    w2_waiting = threading.Event()

    orig_wait = fleet._pool_limiter.acquire_sync

    def _waiter(name: str, started: threading.Event):
        started.set()
        try:
            h = orig_wait("default", 1, 2.0)
            order.append(name)
            acquired[name] = h
        except BaseException as exc:
            errors.append(exc)

    th1 = threading.Thread(target=_waiter, args=("w1", w1_waiting))
    th1.start()
    w1_waiting.wait(timeout=2.0)
    # Wait until w1 is actually queued on the pool limiter before starting w2.
    deadline = time.monotonic() + 2.0
    while len(fleet._pool_limiter._pools["default"].waiters) < 1 and time.monotonic() < deadline:
        time.sleep(0.002)
    assert len(fleet._pool_limiter._pools["default"].waiters) == 1

    th2 = threading.Thread(target=_waiter, args=("w2", w2_waiting))
    th2.start()
    w2_waiting.wait(timeout=2.0)
    while len(fleet._pool_limiter._pools["default"].waiters) < 2 and time.monotonic() < deadline:
        time.sleep(0.002)
    assert len(fleet._pool_limiter._pools["default"].waiters) == 2

    # Recycle (suspend) h1 -> wakes w1 first (FIFO).
    h1.recycle()
    th1.join(timeout=2.0)
    assert not th1.is_alive()
    assert order == ["w1"]
    assert not acquired.get("w2")

    # Release w1's lease -> wakes w2 next.
    fleet._pool_limiter.release(acquired["w1"])  # type: ignore[arg-type]
    th2.join(timeout=2.0)
    assert not th2.is_alive()
    assert not errors
    assert order == ["w1", "w2"]
    fleet._pool_limiter.release(acquired["w2"])  # type: ignore[arg-type]
    assert fleet.running_per_pool() == {}


def test_fl116_opt_in_disabled_skips_selector_resolution():
    driver = MockBackendDriver()
    selector_calls = 0

    def _spy_selector(rootfs_image):
        nonlocal selector_calls
        selector_calls += 1
        return None

    driver.worker_selector_for = _spy_selector  # type: ignore[attr-defined]
    fleet = SandboxFleet(FleetConfig(backend="mock"), driver=driver)
    h = fleet.acquire(Task(id="t1", image=IMG_A))
    assert selector_calls == 0
    fleet.release(h)


# ---------------------------------------------------------------------------
# FL-117: Bounded wait fails fast with retryable no-capacity SandboxStartError
# ---------------------------------------------------------------------------


def test_fl117_sync_full_pool_fails_fast_with_no_capacity_without_backend_call():
    driver = MockBackendDriver()
    backend_acquires = 0
    orig_acquire = driver.acquire

    def _counting_acquire(*args, **kwargs):
        nonlocal backend_acquires
        backend_acquires += 1
        return orig_acquire(*args, **kwargs)

    driver.acquire = _counting_acquire  # type: ignore[method-assign]

    cfg = FleetConfig(
        backend="mock",
        max_running_per_pool=1,
        acquire_timeout_s=0.08,
    )
    fleet = SandboxFleet(cfg, driver=driver)
    h1 = fleet.acquire(Task(id="t1", image=IMG_A))
    assert backend_acquires == 1

    with pytest.raises(SandboxStartError) as exc_info:
        fleet.acquire(Task(id="t2", image=IMG_A))

    err = exc_info.value
    assert err.reason == START_FAILURE_NO_CAPACITY
    assert err.retryable is True
    assert backend_acquires == 1  # never attempted backend acquire on full pool
    assert classify_fault(err, FAULT_PHASE_BEFORE_EPISODE) == (
        FAULT_TIER_BEFORE_EPISODE,
        FAULT_CAT_NO_CAPACITY,
    )
    assert fleet.running_per_pool() == {"default": 1}

    fleet.release(h1)
    assert fleet.running_per_pool() == {}


# ---------------------------------------------------------------------------
# FL-118: Cleanup on acquire failure, runtime failure, failed release, teardown
# ---------------------------------------------------------------------------


def test_fl118_sync_releases_slot_on_backend_or_runtime_error_and_teardown():
    driver = MockBackendDriver()
    fail_next = True
    orig_acquire = driver.acquire

    def _flaky_acquire(*args, **kwargs):
        nonlocal fail_next
        if fail_next:
            fail_next = False
            raise SandboxStartError("boom")
        return orig_acquire(*args, **kwargs)

    driver.acquire = _flaky_acquire  # type: ignore[method-assign]

    cfg = FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=0.2)
    fleet = SandboxFleet(cfg, driver=driver)

    # Backend acquire failure must not leak the pool slot.
    with pytest.raises(SandboxStartError, match="boom"):
        fleet.acquire(Task(id="t1", image=IMG_A))
    assert fleet.running_per_pool() == {}

    # Runtime setup failure must not leak the pool slot.
    orig_build = fleet._build_runtime

    def _bad_build(_raw):
        raise RuntimeError("runtime init failed")

    fleet._build_runtime = _bad_build  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="runtime init failed"):
        fleet.acquire(Task(id="t2", image=IMG_A))
    assert fleet.running_per_pool() == {}
    fleet._build_runtime = orig_build  # type: ignore[method-assign]

    # Failed release keeps the slot until retry succeeds.
    h = fleet.acquire(Task(id="t3", image=IMG_A))
    assert fleet.running_per_pool() == {"default": 1}

    orig_release = driver.release
    fail_release = True

    def _flaky_release(*args, **kwargs):
        nonlocal fail_release
        if fail_release:
            fail_release = False
            raise RuntimeError("release rpc failed")
        return orig_release(*args, **kwargs)

    driver.release = _flaky_release  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="release rpc failed"):
        fleet.release(h)
    assert fleet.running_per_pool() == {"default": 1}

    # Retry succeeds and frees the slot; duplicate release is idempotent.
    fleet.release(h)
    fleet.release(h)
    assert fleet.running_per_pool() == {}

    # Teardown clears held slots.
    _h2 = fleet.acquire(Task(id="t4", image=IMG_A))
    assert fleet.running_per_pool() == {"default": 1}
    fleet.teardown()
    assert fleet.running_per_pool() == {}


def test_fl118_sync_sequence_acquire_rolls_back_on_capacity_timeout():
    cfg = FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=0.05)
    fleet = SandboxFleet(cfg)
    with pytest.raises(SandboxStartError) as exc_info:
        fleet.acquire([Task(id="a", image=IMG_A), Task(id="b", image=IMG_A)])
    assert exc_info.value.reason == START_FAILURE_NO_CAPACITY
    assert fleet._active_handles == {}
    assert fleet.running_per_pool() == {}

    # Subsequent acquire succeeds because partial handle was cleaned up.
    h = fleet.acquire(Task(id="c", image=IMG_A))
    assert fleet.running_per_pool() == {"default": 1}
    fleet.release(h)
    assert fleet.running_per_pool() == {}


def test_fl118_teardown_preserves_in_flight_acquire_reservation():
    driver = MockBackendDriver()
    entered = threading.Event()
    unblock = threading.Event()
    orig_acquire = driver.acquire

    def _gated_acquire(*args, **kwargs):
        entered.set()
        unblock.wait(timeout=2.0)
        return orig_acquire(*args, **kwargs)

    driver.acquire = _gated_acquire  # type: ignore[method-assign]
    fleet = SandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=0.08),
        driver=driver,
    )

    result: list[object] = []

    def _run_a():
        result.append(fleet.acquire(Task(id="a", image=IMG_A), timeout_s=2.0))

    th = threading.Thread(target=_run_a)
    th.start()
    assert entered.wait(timeout=2.0)

    # Teardown while task a is still in flight in backend.acquire must preserve its reservation.
    fleet.teardown()
    assert fleet.running_per_pool() == {"default": 1}

    unblock.set()
    th.join(timeout=2.0)
    assert len(result) == 1
    assert fleet.running_per_pool() == {"default": 1}

    # Cap=1 is still enforced for a second acquire.
    with pytest.raises(SandboxStartError) as exc_info:
        fleet.acquire(Task(id="b", image=IMG_A))
    assert exc_info.value.reason == START_FAILURE_NO_CAPACITY

    fleet.release(result[0])  # type: ignore[arg-type]
    assert fleet.running_per_pool() == {}


def test_fl118_teardown_post_reap_gap_preserves_new_acquire():
    driver = MockBackendDriver()
    reap_deleted = threading.Event()
    reap_finish = threading.Event()
    orig_reap = driver.reap

    def _gated_reap(run_id: str):
        res = orig_reap(run_id)
        reap_deleted.set()
        reap_finish.wait(timeout=2.0)
        return res

    driver.reap = _gated_reap  # type: ignore[method-assign]
    fleet = SandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=0.06),
        driver=driver,
    )
    _old = fleet.acquire(Task(id="old", image=IMG_A))
    assert fleet.running_per_pool() == {"default": 1}

    td_thread = threading.Thread(target=fleet.teardown)
    td_thread.start()
    assert reap_deleted.wait(timeout=2.0)

    # Finish the first teardown (which reaps _old) before testing the post-reap gap.
    reap_finish.set()
    td_thread.join(timeout=2.0)
    assert fleet.running_per_pool() == {}

    reap_deleted.clear()
    reap_finish.clear()
    td_thread2 = threading.Thread(target=fleet.teardown)
    td_thread2.start()
    assert reap_deleted.wait(timeout=2.0)

    h = fleet.acquire(Task(id="h", image=IMG_A))
    assert fleet.running_per_pool() == {"default": 1}

    reap_finish.set()
    td_thread2.join(timeout=2.0)

    # h was registered after teardown's pre-reap snapshot: it stays tracked and counted!
    assert len(fleet._active_handles) == 1
    assert fleet.running_per_pool() == {"default": 1}
    with pytest.raises(SandboxStartError) as exc_info:
        fleet.acquire(Task(id="k", image=IMG_A))
    assert exc_info.value.reason == START_FAILURE_NO_CAPACITY

    fleet.release(h)
    assert fleet.running_per_pool() == {}
    assert driver.instances == {}


# ---------------------------------------------------------------------------
# FL-119: AsyncSandboxFleet parity, cancellation, batch, and run()
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_fl119_async_per_pool_cap_timeout_and_cancellation():
    cfg = FleetConfig(
        backend="mock",
        max_concurrent=4,
        max_running_per_pool={"d0": 1, "d1": 1},
        placement={
            IMG_A: {"ate-env/domain": "d0"},
            IMG_B: {"ate-env/domain": "d1"},
        },
        acquire_timeout_s=0.1,
    )
    fleet = AsyncSandboxFleet(cfg)
    h_a1 = await fleet.acquire(Task(id="a1", image=IMG_A))
    # Different pool succeeds immediately.
    h_b1 = await fleet.acquire(Task(id="b1", image=IMG_B))
    assert fleet.running_per_pool() == {"ate-env/domain=d0": 1, "ate-env/domain=d1": 1}

    # Full pool fails fast with retryable no-capacity SandboxStartError.
    with pytest.raises(SandboxStartError) as exc_info:
        await fleet.acquire(Task(id="a2", image=IMG_A), timeout_s=0.06)
    assert exc_info.value.reason == START_FAILURE_NO_CAPACITY
    assert exc_info.value.retryable is True

    # Cancelled waiter does not leak a slot or block subsequent waiters.
    cancelled_task = asyncio.create_task(
        fleet.acquire(Task(id="a3", image=IMG_A), timeout_s=5.0)
    )
    await asyncio.sleep(0.03)
    cancelled_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancelled_task

    # Next waiter wakes when h_a1 is recycled.
    waiter_task = asyncio.create_task(
        fleet.acquire(Task(id="a4", image=IMG_A), timeout_s=2.0)
    )
    await asyncio.sleep(0.03)
    assert not waiter_task.done()
    await fleet.recycle(h_a1)
    h_a4 = await waiter_task
    assert fleet.running_per_pool()["ate-env/domain=d0"] == 1

    await fleet.teardown()
    assert fleet.running_per_pool() == {}
    # Teardown already reaped h_b1 and h_a4; releasing them again stays safe.
    await h_b1.release_async()
    await h_a4.release_async()
    assert fleet.running_per_pool() == {}


@pytest.mark.asyncio
async def test_fl119_async_run_bounds_in_flight_per_pool():
    cfg = FleetConfig(
        backend="mock",
        max_concurrent=6,
        max_running_per_pool=2,
        placement={
            IMG_A: {"ate-env/domain": "d0"},
            IMG_B: {"ate-env/domain": "d1"},
        },
        acquire_timeout_s=5.0,
    )
    fleet = AsyncSandboxFleet(cfg)
    tasks = [Task(id=f"a-{i}", image=IMG_A) for i in range(5)] + [
        Task(id=f"b-{i}", image=IMG_B) for i in range(5)
    ]
    fleet.load_tasks(tasks)

    in_flight = {"d0": 0, "d1": 0}
    peak = {"d0": 0, "d1": 0}
    reached_cap = {"d0": asyncio.Event(), "d1": asyncio.Event()}

    async def _work(task: Task, _handle) -> str:
        pool = "d0" if task.image == IMG_A else "d1"
        in_flight[pool] += 1
        peak[pool] = max(peak[pool], in_flight[pool])
        if in_flight[pool] == 2:
            reached_cap[pool].set()
        try:
            await asyncio.wait_for(reached_cap[pool].wait(), timeout=2.0)
            return task.id
        finally:
            in_flight[pool] -= 1

    results = await fleet.run(_work, concurrency=6)
    assert len(results) == 10
    assert sorted(results) == sorted(t.id for t in tasks)
    assert peak["d0"] == 2
    assert peak["d1"] == 2
    assert fleet.running_per_pool() == {}


@pytest.mark.asyncio
async def test_fl119_async_acquire_batch_timeout_and_cancellation_cleanup():
    cfg = FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=0.06)
    fleet = AsyncSandboxFleet(cfg)

    # Timeout on second item cleans up first item.
    with pytest.raises(SandboxStartError) as exc_info:
        await fleet.acquire_batch([Task(id="a", image=IMG_A), Task(id="b", image=IMG_A)])
    assert exc_info.value.reason == START_FAILURE_NO_CAPACITY
    assert fleet._fleet._active_handles == {}
    assert fleet.running_per_pool() == {}


    # Cancellation while first handle is active and second is waiting cleans up first handle.
    batch_task = asyncio.create_task(
        fleet.acquire_batch([Task(id="a2", image=IMG_A), Task(id="b2", image=IMG_A)], timeout_s=5.0)
    )
    deadline = time.monotonic() + 2.0
    while len(fleet._fleet._active_handles) < 1 and time.monotonic() < deadline:
        await asyncio.sleep(0.005)
    assert len(fleet._fleet._active_handles) == 1
    batch_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await batch_task
    assert fleet._fleet._active_handles == {}
    assert fleet.running_per_pool() == {}



@pytest.mark.asyncio
async def test_fl119_async_cancelled_cleanup_after_runtime_error_releases_slot():
    driver = MockBackendDriver()
    release_entered = asyncio.Event()
    release_gate = asyncio.Event()

    async def _slow_release_async(sandbox_id: str, *, recycle: bool = False):
        release_entered.set()
        await release_gate.wait()
        driver.release(sandbox_id, recycle=recycle)

    driver.release_async = _slow_release_async  # type: ignore[attr-defined]
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=2.0),
        driver=driver,
    )
    fleet._fleet._build_runtime = lambda _raw: (_ for _ in ()).throw(RuntimeError("bad runtime"))  # type: ignore[method-assign]

    acq = asyncio.create_task(fleet.acquire(Task(id="a", image=IMG_A)))
    await asyncio.wait_for(release_entered.wait(), timeout=2.0)
    acq.cancel()
    with pytest.raises(asyncio.CancelledError):
        await acq

    # Slot remains held until the shielded cleanup finishes deleting the actor.
    assert fleet.running_per_pool() == {"default": 1}
    release_gate.set()
    deadline = time.monotonic() + 2.0
    while (driver.instances or fleet.running_per_pool()) and time.monotonic() < deadline:
        await asyncio.sleep(0.005)
    assert driver.instances == {}
    assert fleet._fleet._active_handles == {}
    assert fleet.running_per_pool() == {}


@pytest.mark.asyncio
async def test_fl119_async_cancelled_to_thread_acquire_releases_orphan_and_holds_slot_until_settled():
    driver = MockBackendDriver()
    entered = threading.Event()
    unblock = threading.Event()
    orig_acquire = driver.acquire

    def _gated_acquire(*args, **kwargs):
        entered.set()
        unblock.wait(timeout=2.0)
        return orig_acquire(*args, **kwargs)

    driver.acquire = _gated_acquire  # type: ignore[method-assign]
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=0.05),
        driver=driver,
    )

    acq = asyncio.create_task(fleet.acquire(Task(id="a", image=IMG_A), timeout_s=2.0))
    deadline = time.monotonic() + 2.0
    while not entered.is_set() and time.monotonic() < deadline:
        await asyncio.sleep(0.005)
    assert entered.is_set()

    acq.cancel()
    with pytest.raises(asyncio.CancelledError):
        await acq

    # While worker thread is still running, the slot stays reserved.
    assert fleet.running_per_pool() == {"default": 1}

    # Unblock worker thread: orphan instance is released and slot returns to 0.
    unblock.set()
    deadline = time.monotonic() + 2.0
    while (driver.instances or fleet.running_per_pool()) and time.monotonic() < deadline:
        await asyncio.sleep(0.005)
    assert driver.instances == {}
    assert fleet._fleet._active_handles == {}
    assert fleet.running_per_pool() == {}



def test_fl116_substrate_driver_worker_selector_integration():
    """Verify SandboxFleet resolves placement pools via SubstrateBackendDriver.worker_selector_for."""
    from ate_env_rl.backend.substrate import SubstrateBackendDriver
    from ate_env_rl.runtime.mock import MockRuntimeHook
    from ate_env_rl.types import RawSandboxInstance

    driver = SubstrateBackendDriver(
        api_endpoint="127.0.0.1:7777",
        worker_selector={"ate-env/workerpool": "gpu"},
        placement={IMG_A: {"ate-env/domain": "d0"}},
    )
    seq = 0

    def _fake_acquire(template_id, run_id, timeout_s=180.0, rootfs_image=None, **kwargs):
        nonlocal seq
        seq += 1
        return RawSandboxInstance(
            instance_id=f"sub-{seq}",
            endpoint="127.0.0.1:7777",
            template_id=template_id,
            run_id=run_id,
            metadata={"claim_source": "direct"},
        )

    driver.acquire = _fake_acquire  # type: ignore[method-assign]
    driver.release = lambda _sid, recycle=False: None  # type: ignore[method-assign]
    driver.build_runtime = lambda raw, data_plane="ate_env": (MockRuntimeHook(), None)  # type: ignore[method-assign]

    cfg = FleetConfig(
        backend="substrate",
        max_running_per_pool={"d0": 1},
        node_selector={"ate-env/workerpool": "gpu"},
        placement={IMG_A: {"ate-env/domain": "d0"}},
        acquire_timeout_s=0.05,
    )
    fleet = SandboxFleet(cfg, driver=driver)
    h1 = fleet.acquire(Task(id="s1", image=IMG_A))
    assert fleet.running_per_pool() == {"ate-env/domain=d0,ate-env/workerpool=gpu": 1}

    with pytest.raises(SandboxStartError) as exc_info:
        fleet.acquire(Task(id="s2", image=IMG_A))
    assert exc_info.value.reason == START_FAILURE_NO_CAPACITY

    fleet.release(h1)
    assert fleet.running_per_pool() == {}
    driver.close()


@pytest.mark.asyncio
async def test_fl119_async_acquire_batch_cancelled_during_timeout_rollback_releases_handle():
    driver = MockBackendDriver()
    release_entered = asyncio.Event()
    release_gate = asyncio.Event()

    async def _gated_release_async(sandbox_id: str, *, recycle: bool = False):
        release_entered.set()
        await release_gate.wait()
        driver.release(sandbox_id, recycle=recycle)

    driver.release_async = _gated_release_async  # type: ignore[attr-defined]
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=0.1),
        driver=driver,
    )

    batch_task = asyncio.create_task(
        fleet.acquire_batch([Task(id="a", image=IMG_A), Task(id="b", image=IMG_A)], timeout_s=0.1)
    )
    await asyncio.wait_for(release_entered.wait(), timeout=2.0)
    batch_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await batch_task

    # Unblock rollback release: shielded cleanup completes and frees actor, handle, and slot.
    release_gate.set()
    deadline = time.monotonic() + 2.0
    while (
        driver.instances or fleet._fleet._active_handles or fleet.running_per_pool()
    ) and time.monotonic() < deadline:
        await asyncio.sleep(0.005)
    assert driver.instances == {}
    assert fleet._fleet._active_handles == {}
    assert fleet.running_per_pool() == {}

    h = await fleet.acquire(Task(id="c", image=IMG_A))
    assert fleet.running_per_pool() == {"default": 1}
    await fleet.release(h)
    assert fleet.running_per_pool() == {}
