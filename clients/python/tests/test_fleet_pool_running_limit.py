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
import enum
import gc
import logging
import math
import threading
import time
import weakref
from unittest.mock import AsyncMock, MagicMock

import grpc
import pytest

from ate_env_rl._pool_limiter import (
    PoolRunningLimiter,
    format_placement_pool,
    resolve_pool_limit,
)
from ate_env_rl.async_fleet import AsyncSandboxFleet
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.config import FleetConfig, ValidationError
from ate_env_rl.errors import START_FAILURE_NO_CAPACITY, RpcError, SandboxStartError
from ate_env_rl.faults import (
    FAULT_CAT_CREATE_TIMEOUT,
    FAULT_CAT_NO_CAPACITY,
    FAULT_PHASE_BEFORE_EPISODE,
    FAULT_TIER_BEFORE_EPISODE,
    classify_fault,
)
from ate_env_rl.fleet import SandboxFleet
from ate_env_rl.types import (
    EgressPolicy,
    EgressRule,
    HttpRule,
    HttpsRule,
    RawSandboxInstance,
    Task,
)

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

    src_map = {"d0": 2, "default": 4}
    cfg_map = FleetConfig(backend="mock", max_running_per_pool=src_map)
    src_map["d0"] = 999
    assert cfg_map.max_running_per_pool == {"d0": 2, "default": 4}
    dumped = cfg_map.to_dict()
    dumped["max_running_per_pool"]["d0"] = 99
    assert cfg_map.max_running_per_pool["d0"] == 2
    assert FleetConfig.from_dict(cfg_map.to_dict()).max_running_per_pool == {"d0": 2, "default": 4}

    # Unsorted comma-separated selector keys are canonicalized.
    cfg_unsorted = FleetConfig(backend="mock", max_running_per_pool={"b=2,a=1": 3})
    assert cfg_unsorted.max_running_per_pool == {"a=1,b=2": 3}

    # Int subclasses (e.g. IntEnum) and str subclasses in mappings normalize to plain int/str.
    class _Cap(enum.IntEnum):
        TWO = 2

    class _KeyStr(str):
        pass

    cfg_enum = FleetConfig(backend="mock", max_running_per_pool=_Cap.TWO)
    assert type(cfg_enum.max_running_per_pool) is int
    assert cfg_enum.max_running_per_pool == 2

    cfg_sub = FleetConfig(backend="mock", max_running_per_pool={_KeyStr("d0"): _Cap.TWO})
    k_sub, v_sub = next(iter(cfg_sub.max_running_per_pool.items()))
    assert type(k_sub) is str and k_sub == "d0"
    assert type(v_sub) is int and v_sub == 2

    # Empty dict is valid (disables cap for all pools).
    assert FleetConfig(backend="mock", max_running_per_pool={}).max_running_per_pool == {}


@pytest.mark.parametrize(
    "bad_value",
    [
        0,
        -1,
        pytest.param(-(10**4500), id="huge-neg-int"),
        True,
        False,
        1.5,
        "4",
        [1, 2],
        {"": 2},
        {"   ": 2},
        {" d0 ": 2},
        {"d0\n": 2},
        {"=1": 2},
        {"=1,b=2": 2},
        {"a=1,a=2": 2},
        {"a=1,": 2},
        {"a=1,b": 2},
        {"a=1=2,b=2": 2},
        {"a= 1,b=2": 2},
        {"a=1,b=2": 1, "b=2,a=1": 5},
        {"a=1,b=2": 1, "a=1, b=2": 9},
        {123: 2},
        {"d0": 0},
        {"d0": -3},
        pytest.param({"d0": -(10**4500)}, id="huge-neg-dict-val"),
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

    def _waiter(name: str, started: threading.Event):
        started.set()
        try:
            h = fleet.acquire(Task(id=name, image=IMG_A), timeout_s=2.0)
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

    # Release w1 -> wakes w2 next.
    fleet.release(acquired["w1"])  # type: ignore[arg-type]
    th2.join(timeout=2.0)
    assert not th2.is_alive()
    assert not errors
    assert order == ["w1", "w2"]
    fleet.release(acquired["w2"])  # type: ignore[arg-type]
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
            # Hold the slot across a yield so an uncapped fleet admits a 3rd+ concurrent task.
            await asyncio.sleep(0.03)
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
        worker_selector={"ate-env/workerpool": "gpu-from-driver"},
        placement={IMG_A: {"ate-env/domain": "d0"}},
    )
    try:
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

        # Give cfg a different selector than driver so only driver.worker_selector_for matches.
        cfg = FleetConfig(
            backend="substrate",
            max_running_per_pool={"d0": 1},
            node_selector={"ate-env/workerpool": "cpu-from-cfg"},
            placement={IMG_A: {"ate-env/domain": "d9"}},
            acquire_timeout_s=0.05,
        )
        fleet = SandboxFleet(cfg, driver=driver)
        h1 = fleet.acquire(Task(id="s1", image=IMG_A))
        assert fleet.running_per_pool() == {"ate-env/domain=d0,ate-env/workerpool=gpu-from-driver": 1}

        with pytest.raises(SandboxStartError) as exc_info:
            fleet.acquire(Task(id="s2", image=IMG_A))
        assert exc_info.value.reason == START_FAILURE_NO_CAPACITY

        fleet.release(h1)
        assert fleet.running_per_pool() == {}
    finally:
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


# ---------------------------------------------------------------------------
# Additional coverage for selector matching, timeouts, cleanup, teardown,
# SubstrateBackendDriver release semantics, and sync/async run()
# ---------------------------------------------------------------------------


def test_fl115_pool_resolution_canonical_sole_value_and_default_exclusion():
    # Exact canonical selector key lookup (and unsorted normalization via FleetConfig).
    sel_multi = {"b": "2", "a": "1"}
    key_multi = format_placement_pool(sel_multi)
    assert key_multi == "a=1,b=2"
    assert resolve_pool_limit({"a=1,b=2": 3}, key_multi, sel_multi) == 3

    # Sole selector value fallback works for non-"default" values.
    assert resolve_pool_limit({"gpu": 2}, "tier=gpu", {"tier": "gpu"}) == 2

    # "default" cap applies to empty selectors only, NOT {"tier": "default"} or domain="default".
    assert resolve_pool_limit({"default": 1}, "default", None) == 1
    assert resolve_pool_limit({"default": 1}, "default", {}) == 1
    assert resolve_pool_limit({"default": 1}, "tier=default", {"tier": "default"}) is None
    assert (
        resolve_pool_limit({"default": 1}, "ate-env/domain=default", {"ate-env/domain": "default"})
        is None
    )

    # Two distinct selectors sharing ate-env/domain=d0 map to distinct canonical buckets.
    cfg = FleetConfig(
        backend="mock",
        max_running_per_pool={"d0": 1},
        placement={
            IMG_A: {"ate-env/domain": "d0"},
            IMG_B: {"ate-env/domain": "d0", "tier": "hot"},
        },
        acquire_timeout_s=0.05,
    )
    fleet = SandboxFleet(cfg)
    h1 = fleet.acquire(Task(id="t1", image=IMG_A))
    h2 = fleet.acquire(Task(id="t2", image=IMG_B))
    assert fleet.running_per_pool() == {
        "ate-env/domain=d0": 1,
        "ate-env/domain=d0,tier=hot": 1,
    }
    fleet.release([h1, h2])
    assert fleet.running_per_pool() == {}


def test_fl116_limiter_dynamic_limit_raise_wakes_waiter_and_evicts_idle_keys():
    limiter = PoolRunningLimiter()
    lease1, waited1 = limiter.acquire_sync("p1", 1, 1.0)
    assert waited1 is False

    got: list[tuple[int, bool]] = []
    started = threading.Event()

    def _waiter():
        started.set()
        got.append(limiter.acquire_sync("p1", 1, 2.0))

    th = threading.Thread(target=_waiter)
    th.start()
    started.wait(timeout=2.0)
    deadline = time.monotonic() + 2.0
    while len(limiter._pools["p1"].waiters) < 1 and time.monotonic() < deadline:
        time.sleep(0.002)
    assert len(limiter._pools["p1"].waiters) == 1

    # Raising limit via a new acquire wakes queued waiter immediately.
    lease2, waited2 = limiter.acquire_sync("p1", 3, 1.0)
    assert waited2 is False
    th.join(timeout=2.0)
    assert not th.is_alive()
    assert len(got) == 1
    assert got[0][1] is True

    limiter.release(lease1)
    limiter.release(lease2)
    limiter.release(got[0][0])
    # Idle pool keys are evicted once running == 0 and waiters is empty.
    assert limiter._pools == {}


def test_fl116_limiter_granted_waiter_cleaned_up_on_exception_and_rlock_reentry():
    limiter = PoolRunningLimiter()
    # Re-entrant RLock allows nested snapshot/release on the same thread (signal safety).
    with limiter._lock:
        lease, _ = limiter.acquire_sync("p1", 1, 1.0)
        limiter.mark_active(lease)
        snap = limiter.snapshot_active_leases()
        assert lease in snap
        limiter.release_active(snap)
        assert limiter.running_counts() == {}

    # Granted-then-BaseException on sync waiter releases the granted lease cleanly.
    l1, _ = limiter.acquire_sync("p2", 1, 1.0)
    orig_wait = None
    from ate_env_rl import _pool_limiter as pl_mod

    orig_wait = pl_mod._SyncWaiter.wait

    def _interrupt_after_grant(self, timeout=None):
        limiter.release(l1)
        raise KeyboardInterrupt("signal during wait")

    pl_mod._SyncWaiter.wait = _interrupt_after_grant  # type: ignore[method-assign]
    try:
        with pytest.raises(KeyboardInterrupt):
            limiter.acquire_sync("p2", 1, 1.0)
    finally:
        pl_mod._SyncWaiter.wait = orig_wait  # type: ignore[method-assign]
    assert limiter.running_counts() == {}
    assert limiter._leases == {}


@pytest.mark.asyncio
async def test_fl119_limiter_granted_async_waiter_released_on_timeout_and_cancel():
    limiter = PoolRunningLimiter()
    l1, _ = await limiter.acquire_async("p1", 1, 1.0)

    # Simulate timeout firing right after grant.
    orig_wait_for = asyncio.wait_for

    async def _timeout_after_grant(fut, timeout=None):
        limiter.release(l1)
        raise asyncio.TimeoutError()

    asyncio.wait_for = _timeout_after_grant  # type: ignore[assignment]
    try:
        with pytest.raises(SandboxStartError) as exc_info:
            await limiter.acquire_async("p1", 1, 0.5)
        assert exc_info.value.reason == START_FAILURE_NO_CAPACITY
        assert isinstance(exc_info.value.__cause__, TimeoutError)
        assert str(exc_info.value.__cause__)
    finally:
        asyncio.wait_for = orig_wait_for  # type: ignore[assignment]
    assert limiter.running_counts() == {}
    assert limiter._leases == {}

    # Simulate cancellation firing right after grant.
    l2, _ = await limiter.acquire_async("p1", 1, 1.0)

    async def _cancel_after_grant(fut, timeout=None):
        limiter.release(l2)
        raise asyncio.CancelledError()

    asyncio.wait_for = _cancel_after_grant  # type: ignore[assignment]
    try:
        with pytest.raises(asyncio.CancelledError):
            await limiter.acquire_async("p1", 1, 0.5)
    finally:
        asyncio.wait_for = orig_wait_for  # type: ignore[assignment]
    assert limiter.running_counts() == {}
    assert limiter._leases == {}


@pytest.mark.asyncio
async def test_fl117_sync_async_timeout_cause_empty_pool_expiry_nan_and_inf():
    # Sync and async full-pool timeouts both chain TimeoutError.
    sync_fleet = SandboxFleet(FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=0.04))
    h1 = sync_fleet.acquire(Task(id="s1", image=IMG_A))
    with pytest.raises(SandboxStartError) as s_exc:
        sync_fleet.acquire(Task(id="s2", image=IMG_A), timeout_s=0.04)
    assert s_exc.value.reason == START_FAILURE_NO_CAPACITY
    assert isinstance(s_exc.value.__cause__, TimeoutError)

    # NaN fails immediately in sync too.
    with pytest.raises(SandboxStartError) as s_nan:
        sync_fleet.acquire(Task(id="s3", image=IMG_A), timeout_s=math.nan)
    assert s_nan.value.reason == START_FAILURE_NO_CAPACITY
    assert isinstance(s_nan.value.__cause__, TimeoutError)

    # Infinite timeout waits without OverflowError in sync and wakes on release.
    inf_got: list[object] = []
    inf_err: list[BaseException] = []

    def _inf_waiter():
        try:
            inf_got.append(sync_fleet.acquire(Task(id="s-inf", image=IMG_A), timeout_s=math.inf))
        except BaseException as exc:
            inf_err.append(exc)

    th = threading.Thread(target=_inf_waiter)
    th.start()
    deadline = time.monotonic() + 2.0
    while len(sync_fleet._pool_limiter._pools["default"].waiters) < 1 and time.monotonic() < deadline:
        time.sleep(0.002)
    sync_fleet.release(h1)
    th.join(timeout=2.0)
    assert not inf_err
    assert len(inf_got) == 1
    sync_fleet.release(inf_got[0])  # type: ignore[arg-type]

    # Empty pool with negative timeout_s raises create_timeout (reason=None), not no-capacity.
    with pytest.raises(SandboxStartError) as s_empty:
        sync_fleet.acquire(Task(id="s-neg", image=IMG_A), timeout_s=-1.0)
    assert s_empty.value.reason is None
    assert classify_fault(s_empty.value, FAULT_PHASE_BEFORE_EPISODE) == (
        FAULT_TIER_BEFORE_EPISODE,
        FAULT_CAT_CREATE_TIMEOUT,
    )
    assert sync_fleet.running_per_pool() == {}

    # Async parity: full-pool timeout chains builtins.TimeoutError with non-empty message,
    # NaN fails immediately, empty -1 is create_timeout.
    async_fleet = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=0.04)
    )
    ah1 = await async_fleet.acquire(Task(id="a1", image=IMG_A))
    with pytest.raises(SandboxStartError) as a_exc:
        await async_fleet.acquire(Task(id="a2", image=IMG_A), timeout_s=0.04)
    assert a_exc.value.reason == START_FAILURE_NO_CAPACITY
    assert isinstance(a_exc.value.__cause__, TimeoutError)
    assert str(a_exc.value.__cause__)

    with pytest.raises(SandboxStartError) as a_nan:
        await async_fleet.acquire(Task(id="a3", image=IMG_A), timeout_s=math.nan)
    assert a_nan.value.reason == START_FAILURE_NO_CAPACITY
    assert isinstance(a_nan.value.__cause__, TimeoutError)

    await async_fleet.release(ah1)
    with pytest.raises(SandboxStartError) as a_empty:
        await async_fleet.acquire(Task(id="a-neg", image=IMG_A), timeout_s=-1.0)
    assert a_empty.value.reason is None
    assert classify_fault(a_empty.value, FAULT_PHASE_BEFORE_EPISODE) == (
        FAULT_TIER_BEFORE_EPISODE,
        FAULT_CAT_CREATE_TIMEOUT,
    )
    assert async_fleet.running_per_pool() == {}


@pytest.mark.asyncio
async def test_fl117_remaining_timeout_deducts_pool_wait_sync_and_async():
    # Sync deduction.
    driver_s = MockBackendDriver()
    seen_sync_to: list[float] = []
    orig_acq_s = driver_s.acquire

    def _spy_s(*args, timeout_s=180.0, **kwargs):
        seen_sync_to.append(timeout_s)
        return orig_acq_s(*args, timeout_s=timeout_s, **kwargs)

    driver_s.acquire = _spy_s  # type: ignore[method-assign]
    fleet_s = SandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=1.0),
        driver=driver_s,
    )
    h1 = fleet_s.acquire(Task(id="s1", image=IMG_A), timeout_s=0.5)
    timer_s = threading.Timer(0.08, lambda: fleet_s.release(h1))
    timer_s.start()
    try:
        h2 = fleet_s.acquire(Task(id="s2", image=IMG_A), timeout_s=0.5)
    finally:
        timer_s.join(timeout=2.0)
    fleet_s.release(h2)
    assert seen_sync_to[1] < 0.45

    # Async deduction (with native acquire_async).
    driver_a = MockBackendDriver()
    seen_async_to: list[float] = []

    async def _spy_a(template_id, run_id, timeout_s=180.0, rootfs_image=None, **kwargs):
        seen_async_to.append(timeout_s)
        return driver_a.acquire(
            template_id, run_id, timeout_s=timeout_s, rootfs_image=rootfs_image, **kwargs
        )

    driver_a.acquire_async = _spy_a  # type: ignore[attr-defined]
    fleet_a = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=1.0),
        driver=driver_a,
    )
    ah1 = await fleet_a.acquire(Task(id="a1", image=IMG_A), timeout_s=0.5)

    async def _rel_later():
        await asyncio.sleep(0.08)
        await fleet_a.release(ah1)

    rel_task = asyncio.create_task(_rel_later())
    ah2 = await fleet_a.acquire(Task(id="a2", image=IMG_A), timeout_s=0.5)
    await rel_task
    await fleet_a.release(ah2)
    assert seen_async_to[1] < 0.45


def test_fl116_sync_run_bounds_in_flight_per_pool():
    cfg = FleetConfig(
        backend="mock",
        max_concurrent=4,
        max_running_per_pool=1,
        acquire_timeout_s=5.0,
    )
    fleet = SandboxFleet(cfg)
    tasks = [Task(id=f"t-{i}", image=IMG_A) for i in range(4)]
    fleet.load_tasks(tasks)
    lock = threading.Lock()
    in_flight = 0
    peak = 0

    def _work(task: Task, _handle) -> str:
        nonlocal in_flight, peak
        with lock:
            in_flight += 1
            peak = max(peak, in_flight)
        try:
            time.sleep(0.02)
            return task.id
        finally:
            with lock:
                in_flight -= 1

    results = fleet.run(_work, concurrency=4)
    assert sorted(results) == sorted(t.id for t in tasks)
    assert peak == 1
    assert fleet.running_per_pool() == {}


@pytest.mark.asyncio
async def test_fl118_post_acquire_errors_clean_up_sandbox_and_slot(monkeypatch, tmp_path):
    # 1. record_trace_event OSError (trace path is a directory).
    monkeypatch.setenv("ENV_BENCH_MODE", "trace")
    monkeypatch.setenv("ENV_BENCH_TRACE_PATH", str(tmp_path))

    driver_s = MockBackendDriver()
    fleet_s = SandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=1.0),
        driver=driver_s,
    )
    with pytest.raises(OSError):
        fleet_s.acquire(Task(id="trace-err-s", image=IMG_A))
    assert driver_s.instances == {}
    assert fleet_s.running_per_pool() == {}

    driver_a = MockBackendDriver()
    fleet_a = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=1.0),
        driver=driver_a,
    )
    with pytest.raises(OSError):
        await fleet_a.acquire(Task(id="trace-err-a", image=IMG_A))
    assert driver_a.instances == {}
    assert fleet_a.running_per_pool() == {}

    monkeypatch.delenv("ENV_BENCH_MODE", raising=False)
    monkeypatch.delenv("ENV_BENCH_TRACE_PATH", raising=False)

    # 2. Mutated invalid task.egress_policy during acquire.
    driver_eg = MockBackendDriver()
    task_eg = Task(id="eg-mut", image=IMG_A)
    orig_eg_acq = driver_eg.acquire

    def _mutate_egress(*args, **kwargs):
        raw = orig_eg_acq(*args, **kwargs)
        task_eg.egress_policy = EgressPolicy(
            rules=(
                EgressRule(
                    http=HttpRule(hostnames=("a.com",)),
                    https=HttpsRule(hostnames=("a.com",)),
                ),
            )
        )
        return raw

    driver_eg.acquire = _mutate_egress  # type: ignore[method-assign]
    fleet_eg = SandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=1.0),
        driver=driver_eg,
    )
    with pytest.raises(ValueError):
        fleet_eg.acquire(task_eg)
    assert driver_eg.instances == {}
    assert fleet_eg.running_per_pool() == {}

    # 3. raw_inst.metadata = None (AttributeError after _build_runtime).
    driver_m = MockBackendDriver()
    orig_m_acq = driver_m.acquire

    def _null_meta(*args, **kwargs):
        raw = orig_m_acq(*args, **kwargs)
        raw.metadata = None  # type: ignore[assignment]
        return raw

    driver_m.acquire = _null_meta  # type: ignore[method-assign]
    fleet_m = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=1.0),
        driver=driver_m,
    )
    with pytest.raises(AttributeError):
        await fleet_m.acquire(Task(id="meta-none", image=IMG_A))
    assert driver_m.instances == {}
    assert fleet_m.running_per_pool() == {}


@pytest.mark.asyncio
async def test_fl118_teardown_handle_id_reuse_and_atomic_snapshot_sync_and_async():
    # Sync: release & drop all caller refs to h1 during reap(), then acquire h2;
    # teardown's strong dict snapshot keeps h1 alive across reap (verified via weakref)
    # and drops it after teardown completes.
    driver_s = MockBackendDriver()
    fleet_s = SandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=2, acquire_timeout_s=1.0),
        driver=driver_s,
    )
    h1_box = [fleet_s.acquire(Task(id="h1", image=IMG_A))]
    h1_ref = weakref.ref(h1_box[0])
    alive_during_reap_s: list[bool] = []
    h2_holder: list[object] = []
    orig_reap_s = driver_s.reap

    def _reap_with_reuse(run_id: str):
        orig_reap_s(run_id)
        fleet_s.release(h1_box.pop())
        gc.collect()
        alive_during_reap_s.append(h1_ref() is not None)
        h2_holder.append(fleet_s.acquire(Task(id="h2", image=IMG_A)))

    driver_s.reap = _reap_with_reuse  # type: ignore[method-assign]
    fleet_s.teardown()
    gc.collect()
    assert alive_during_reap_s == [True]
    assert h1_ref() is None
    h2 = h2_holder[0]
    assert id(h2) in fleet_s._active_handles
    assert fleet_s._active_handles[id(h2)] is h2
    assert fleet_s.running_per_pool() == {"default": 1}
    assert fleet_s.release_all() == 1
    assert fleet_s.running_per_pool() == {}

    # Sync atomic snapshot lock: concurrent teardown() must block while mark_active holds
    # _pool_limiter._lock instead of taking a split snapshot.
    fleet_lk = SandboxFleet(FleetConfig(backend="mock", max_running_per_pool=2, acquire_timeout_s=1.0))
    in_mark = threading.Event()
    release_mark = threading.Event()
    td_entered_reap = threading.Event()
    orig_mark = fleet_lk._pool_limiter.mark_active
    orig_reap_lk = fleet_lk.backend.reap

    def _blocking_mark(lid):
        in_mark.set()
        release_mark.wait(timeout=2.0)
        return orig_mark(lid)

    def _spy_reap_lk(run_id: str):
        td_entered_reap.set()
        return orig_reap_lk(run_id)

    fleet_lk._pool_limiter.mark_active = _blocking_mark  # type: ignore[method-assign]
    fleet_lk.backend.reap = _spy_reap_lk  # type: ignore[method-assign]
    acq_out: list[object] = []
    t_acq = threading.Thread(target=lambda: acq_out.append(fleet_lk.acquire(Task(id="lk1", image=IMG_A))))
    t_acq.start()
    assert in_mark.wait(timeout=2.0)
    t_td = threading.Thread(target=fleet_lk.teardown)
    t_td.start()
    # teardown must wait for _pool_limiter._lock rather than entering reap mid-registration.
    assert not td_entered_reap.wait(timeout=0.05)
    release_mark.set()
    t_acq.join(timeout=2.0)
    t_td.join(timeout=2.0)
    assert td_entered_reap.is_set()
    assert fleet_lk._active_handles == {}
    assert fleet_lk.running_per_pool() == {}

    # Async: same handle-ID reuse & weakref liveness check across reap_async.
    driver_a = MockBackendDriver()
    fleet_a = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=2, acquire_timeout_s=1.0),
        driver=driver_a,
    )
    ah1_box = [await fleet_a.acquire(Task(id="ah1", image=IMG_A))]
    ah1_ref = weakref.ref(ah1_box[0])
    alive_during_reap_a: list[bool] = []
    ah2_holder: list[object] = []

    async def _reap_async_with_reuse(run_id: str):
        driver_a.reap(run_id)
        await fleet_a.release(ah1_box.pop())
        gc.collect()
        alive_during_reap_a.append(ah1_ref() is not None)
        ah2_holder.append(await fleet_a.acquire(Task(id="ah2", image=IMG_A)))

    driver_a.reap_async = _reap_async_with_reuse  # type: ignore[attr-defined]
    await fleet_a.teardown()
    gc.collect()
    assert alive_during_reap_a == [True]
    assert ah1_ref() is None
    ah2 = ah2_holder[0]
    assert id(ah2) in fleet_a._fleet._active_handles
    assert fleet_a._fleet._active_handles[id(ah2)] is ah2
    assert fleet_a.running_per_pool() == {"default": 1}
    assert await fleet_a.release_all() == 1
    assert fleet_a.running_per_pool() == {}


@pytest.mark.asyncio
async def test_fl118_mark_active_interrupt_and_signal_waiter_reentry_and_pre_dispatch_cancel():
    # 1. KeyboardInterrupt inside mark_active leaves zero handles, actors, or slots in both fleets.
    driver_s = MockBackendDriver()
    fleet_s = SandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=1.0),
        driver=driver_s,
    )
    fleet_s._pool_limiter.mark_active = lambda _lid: (_ for _ in ()).throw(KeyboardInterrupt())  # type: ignore[method-assign]
    with pytest.raises(KeyboardInterrupt):
        fleet_s.acquire(Task(id="ki-s", image=IMG_A))
    assert fleet_s._active_handles == {}
    assert driver_s.instances == {}
    assert fleet_s.running_per_pool() == {}

    driver_a = MockBackendDriver()
    fleet_a = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=1.0),
        driver=driver_a,
    )
    fleet_a._fleet._pool_limiter.mark_active = lambda _lid: (_ for _ in ()).throw(KeyboardInterrupt())  # type: ignore[method-assign]
    with pytest.raises(KeyboardInterrupt):
        await fleet_a.acquire(Task(id="ki-a", image=IMG_A))
    assert fleet_a._fleet._active_handles == {}
    assert driver_a.instances == {}
    assert fleet_a.running_per_pool() == {}

    # 2. Signal-style teardown() re-entry while constructing _SyncWaiter cannot attach to an
    #    evicted _PoolState and bypass cap=1.
    from ate_env_rl import _pool_limiter as pl_mod

    fleet_sig = SandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=0.05)
    )
    _old = fleet_sig.acquire(Task(id="old", image=IMG_A))
    orig_waiter_cls = pl_mod._SyncWaiter

    class _ReentrantWaiter(orig_waiter_cls):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            fleet_sig.teardown()

    pl_mod._SyncWaiter = _ReentrantWaiter  # type: ignore[misc]
    try:
        h_new = fleet_sig.acquire(Task(id="new", image=IMG_A))
    finally:
        pl_mod._SyncWaiter = orig_waiter_cls  # type: ignore[misc]
    assert fleet_sig.running_per_pool() == {"default": 1}
    with pytest.raises(SandboxStartError) as cap_exc:
        fleet_sig.acquire(Task(id="over-cap", image=IMG_A), timeout_s=0.04)
    assert cap_exc.value.reason == START_FAILURE_NO_CAPACITY
    fleet_sig.release(h_new)
    assert fleet_sig.running_per_pool() == {}

    # 2b. Signal-style teardown() re-entry inside waiters.append() also stays pinned.
    import collections

    _old2 = fleet_sig.acquire(Task(id="old2", image=IMG_A))

    class _SignalBeforeAppend(collections.deque):
        def __init__(self):
            super().__init__()
            self._fired = False

        def append(self, w):
            if not self._fired:
                self._fired = True
                fleet_sig.teardown()
            super().append(w)

    fleet_sig._pool_limiter._pools["default"].waiters = _SignalBeforeAppend()
    h_new2 = fleet_sig.acquire(Task(id="new2", image=IMG_A))
    assert fleet_sig.running_per_pool() == {"default": 1}
    with pytest.raises(SandboxStartError) as cap_exc2:
        fleet_sig.acquire(Task(id="over-cap2", image=IMG_A), timeout_s=0.04)
    assert cap_exc2.value.reason == START_FAILURE_NO_CAPACITY
    fleet_sig.release(h_new2)
    assert fleet_sig.running_per_pool() == {}

    # 2c. Signal release_active immediately after _pool_state_locked (before pin) and
    #     KeyboardInterrupt during _grant_waiters_locked both leave limiter invariants intact.
    limiter_s = PoolRunningLimiter()
    l_hold, _ = limiter_s.acquire_sync("p", 1, 1.0)
    limiter_s.mark_active(l_hold)
    orig_pool_state = limiter_s._pool_state_locked
    fired_evict = False

    def _evict_after_lookup(pk, lim):
        nonlocal fired_evict
        st = orig_pool_state(pk, lim)
        if not fired_evict:
            fired_evict = True
            limiter_s.release_active()
        return st

    limiter_s._pool_state_locked = _evict_after_lookup  # type: ignore[method-assign]
    l_next, _ = limiter_s.acquire_sync("p", 1, 0.05)
    assert limiter_s.running_counts() == {"p": 1}
    with pytest.raises(SandboxStartError) as cap_exc3:
        limiter_s.acquire_sync("p", 1, 0.02)
    assert cap_exc3.value.reason == START_FAILURE_NO_CAPACITY
    limiter_s.release(l_next)
    assert limiter_s.running_counts() == {}

    limiter_ki = PoolRunningLimiter()
    l_k1, _ = limiter_ki.acquire_sync("p", 1, 1.0)
    orig_grant = limiter_ki._grant_waiters_locked

    def _ki_during_grant(pk, st):
        orig_grant(pk, st)
        raise KeyboardInterrupt("interrupt in grant")

    limiter_ki._grant_waiters_locked = _ki_during_grant  # type: ignore[method-assign]
    with pytest.raises(KeyboardInterrupt):
        limiter_ki.acquire_sync("p", 1, 1.0)
    limiter_ki._grant_waiters_locked = orig_grant  # type: ignore[method-assign]
    limiter_ki.release(l_k1)
    assert limiter_ki.running_counts() == {}
    assert limiter_ki._leases == {}
    assert limiter_ki._pools == {}

    # 3. Warm-cache pre-dispatch cancellation via loop.call_soon reaches _dispatch_acquire
    #    and aborts with zero backend.acquire calls and zero held slots.
    driver_c = MockBackendDriver()
    calls = 0
    orig_acq_c = driver_c.acquire

    def _counting_acq(*args, **kwargs):
        nonlocal calls
        calls += 1
        return orig_acq_c(*args, **kwargs)

    driver_c.acquire = _counting_acq  # type: ignore[method-assign]
    fleet_c = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=1.0),
        driver=driver_c,
    )
    # Warm template cache so acquire reaches _dispatch_acquire on the first tick.
    h_warm = await fleet_c.acquire(Task(id="warm-cache", image=IMG_A))
    await fleet_c.release(h_warm)
    calls = 0
    loop = asyncio.get_running_loop()
    t = asyncio.create_task(fleet_c.acquire(Task(id="cancel-early", image=IMG_A)))
    loop.call_soon(t.cancel)
    with pytest.raises(asyncio.CancelledError):
        await t
    await asyncio.sleep(0)
    assert calls == 0
    assert driver_c.instances == {}
    assert fleet_c.running_per_pool() == {}

    # 4. Sync sequence rollback continues releasing remaining handles on KeyboardInterrupt.
    fleet_rb = SandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=2, acquire_timeout_s=0.05)
    )
    orig_rel_rb = fleet_rb.release
    rel_seen: list[str] = []

    def _ki_on_first_release(h):
        rel_seen.append(h.sandbox_id)
        if len(rel_seen) == 1:
            raise KeyboardInterrupt("interrupt on first rollback handle")
        return orig_rel_rb(h)

    fleet_rb.release = _ki_on_first_release  # type: ignore[method-assign]
    with pytest.raises(KeyboardInterrupt, match="first rollback handle"):
        fleet_rb.acquire([Task(id="r1", image=IMG_A), Task(id="r2", image=IMG_A), Task(id="r3", image=IMG_A)])
    assert len(rel_seen) == 2
    assert len(fleet_rb._active_handles) == 1
    fleet_rb.release = orig_rel_rb  # type: ignore[method-assign]
    assert fleet_rb.release_all() == 1
    assert fleet_rb.running_per_pool() == {}


@pytest.mark.asyncio
async def test_fl118_substrate_driver_failed_delete_recycle_and_cancelled_release():
    from ate_env_rl.backend.substrate import SubstrateBackendDriver
    from ate_env_rl.runtime.mock import MockRuntimeHook

    driver = SubstrateBackendDriver(api_endpoint="127.0.0.1:7777")
    try:
        mock_client = MagicMock()
        mock_client.close = AsyncMock()
        mock_client.delete = AsyncMock(
            side_effect=RpcError("transient", grpc.StatusCode.UNAVAILABLE)
        )
        mock_client.suspend = AsyncMock(
            side_effect=RpcError("suspend failed", grpc.StatusCode.UNAVAILABLE)
        )
        driver._client_for = lambda _sid: mock_client  # type: ignore[method-assign]
        driver._client = mock_client  # type: ignore[assignment]

        seq = 0

        async def _fake_acquire_async(template_id, run_id, timeout_s=180.0, rootfs_image=None, **kwargs):
            nonlocal seq
            seq += 1
            sid = f"sub-env-{seq}"
            raw = RawSandboxInstance(
                instance_id=sid,
                endpoint="127.0.0.1:7777",
                template_id=template_id,
                run_id=run_id,
                metadata={"claim_source": "direct"},
            )
            driver._owned_actors[sid] = raw
            return raw

        driver.acquire_async = _fake_acquire_async  # type: ignore[method-assign]
        driver.build_runtime = lambda raw, data_plane="ate_env": (MockRuntimeHook(), None)  # type: ignore[method-assign]

        fleet = AsyncSandboxFleet(
            FleetConfig(backend="substrate", max_running_per_pool=1, acquire_timeout_s=0.1),
            driver=driver,
        )

        # 1. Failed delete on SubstrateBackendDriver: catches Exception (non-raising trainer
        #    contract), keeps actor in _owned_actors for reap, frees local fleet slot.
        h1 = await fleet.acquire(Task(id="t1", image=IMG_A))
        assert fleet.running_per_pool() == {"default": 1}
        await fleet.release(h1)
        assert "sub-env-1" in driver._owned_actors
        assert fleet.running_per_pool() == {}

        # 2. Failed recycle (suspend + fallback delete both fail): same non-raising contract.
        h2 = await fleet.acquire(Task(id="t2", image=IMG_A))
        await fleet.recycle(h2)
        assert "sub-env-2" in driver._owned_actors
        assert fleet.running_per_pool() == {}

        # 3. Cancelled release_async: BaseException propagates, keeps slot held, retry frees it.
        entered = asyncio.Event()
        gate = asyncio.Event()

        async def _blocking_delete(_sid, **_kw):
            entered.set()
            await gate.wait()

        mock_client.delete = AsyncMock(side_effect=_blocking_delete)
        h3 = await fleet.acquire(Task(id="t3", image=IMG_A))
        rel_task = asyncio.create_task(fleet.release(h3))
        await asyncio.wait_for(entered.wait(), timeout=2.0)
        rel_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await rel_task
        assert fleet.running_per_pool() == {"default": 1}

        gate.set()
        await fleet.release(h3)
        assert fleet.running_per_pool() == {}
    finally:
        await driver.close_async()


@pytest.mark.asyncio
async def test_fl119_async_sync_backend_immediate_release_prestart_cancel_and_close_order(caplog):
    # 1. Sync-only backend raising SandboxStartError frees slot IMMEDIATELY inside except block.
    driver_fail = MockBackendDriver(fail_acquire=True)
    fleet_fail = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=1.0),
        driver=driver_fail,
    )
    with pytest.raises(SandboxStartError):
        await fleet_fail.acquire(Task(id="fail-now", image=IMG_A))
    assert fleet_fail.running_per_pool() == {}

    # 2. Pre-start cancellation of a tracked cleanup task still releases its lease via done callback.
    fleet_pre = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=1.0)
    )
    lease_id, _ = await fleet_pre._fleet._pool_limiter.acquire_async("default", 1, 1.0)
    assert fleet_pre.running_per_pool() == {"default": 1}

    async def _never_runs():
        await asyncio.sleep(10)

    t = fleet_pre._track_cleanup_task(_never_runs(), lease_to_release=lease_id)
    t.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t
    assert fleet_pre.running_per_pool() == {}

    # 3. close_async() drains in-flight cleanup before closing backend.
    driver_ord = MockBackendDriver()
    events: list[str] = []
    entered = threading.Event()
    unblock = threading.Event()
    orig_acq = driver_ord.acquire
    orig_rel = driver_ord.release

    def _gated_acq(*args, **kwargs):
        entered.set()
        unblock.wait(timeout=2.0)
        return orig_acq(*args, **kwargs)

    def _tracking_rel(sid, recycle=False):
        events.append("release")
        return orig_rel(sid, recycle=recycle)

    async def _tracking_close():
        events.append("close")

    driver_ord.acquire = _gated_acq  # type: ignore[method-assign]
    driver_ord.release = _tracking_rel  # type: ignore[method-assign]
    driver_ord.close_async = _tracking_close  # type: ignore[attr-defined]

    fleet_ord = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=1.0),
        driver=driver_ord,
    )
    acq = asyncio.create_task(fleet_ord.acquire(Task(id="ord", image=IMG_A)))
    deadline = time.monotonic() + 2.0
    while not entered.is_set() and time.monotonic() < deadline:
        await asyncio.sleep(0.005)
    assert entered.is_set()
    # Unawaited acq.cancel() before close_async(): drain settles & runs release before close.
    acq.cancel()
    timer_ord = threading.Timer(0.02, unblock.set)
    timer_ord.start()
    try:
        await fleet_ord.close_async()
    finally:
        timer_ord.join(timeout=2.0)
    with pytest.raises(asyncio.CancelledError):
        await acq
    assert events == ["release", "close"]
    assert fleet_ord.running_per_pool() == {}

    # 4. teardown() also drains in-flight cleanup before reap.
    driver_td = MockBackendDriver()
    td_events: list[str] = []
    td_entered = threading.Event()
    td_unblock = threading.Event()
    orig_td_acq = driver_td.acquire
    orig_td_rel = driver_td.release
    orig_td_reap = driver_td.reap

    def _gated_td_acq(*args, **kwargs):
        td_entered.set()
        td_unblock.wait(timeout=2.0)
        return orig_td_acq(*args, **kwargs)

    def _tracking_td_rel(sid, recycle=False):
        td_events.append("release")
        return orig_td_rel(sid, recycle=recycle)

    def _tracking_td_reap(run_id: str):
        td_events.append("reap")
        return orig_td_reap(run_id)

    driver_td.acquire = _gated_td_acq  # type: ignore[method-assign]
    driver_td.release = _tracking_td_rel  # type: ignore[method-assign]
    driver_td.reap = _tracking_td_reap  # type: ignore[method-assign]
    fleet_td = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=1.0),
        driver=driver_td,
    )
    acq_td = asyncio.create_task(fleet_td.acquire(Task(id="td-ord", image=IMG_A)))
    deadline = time.monotonic() + 2.0
    while not td_entered.is_set() and time.monotonic() < deadline:
        await asyncio.sleep(0.005)
    assert td_entered.is_set()
    acq_td.cancel()
    timer_td = threading.Timer(0.02, td_unblock.set)
    timer_td.start()
    try:
        await fleet_td.teardown()
    finally:
        timer_td.join(timeout=2.0)
    with pytest.raises(asyncio.CancelledError):
        await acq_td
    assert td_events == ["release", "reap"]
    assert fleet_td.running_per_pool() == {}

    # 5. Nested child cleanup task is drained and timeout logs a warning.
    fleet_nest = AsyncSandboxFleet(FleetConfig(backend="mock", max_running_per_pool=1))
    nest_events: list[str] = []

    async def _child():
        await asyncio.sleep(0.01)
        nest_events.append("child")

    async def _parent():
        nest_events.append("parent")
        fleet_nest._track_cleanup_task(_child())

    fleet_nest._track_cleanup_task(_parent())
    await fleet_nest._drain_cleanup_tasks(timeout_s=2.0)
    nest_events.append("after_drain")
    assert nest_events == ["parent", "child", "after_drain"]

    stuck_gate = asyncio.Event()
    stuck_task = fleet_nest._track_cleanup_task(stuck_gate.wait())
    with caplog.at_level(logging.WARNING):
        await fleet_nest._drain_cleanup_tasks(timeout_s=0.03)
    assert any("background cleanup task" in rec.message for rec in caplog.records)
    stuck_gate.set()
    await stuck_task

    # 6. Unawaited acquire_batch cancel before close_async() drains rollback before close.
    driver_bc = MockBackendDriver()
    bc_events: list[str] = []
    bc_second_entered = asyncio.Event()
    bc_gate = asyncio.Event()
    bc_closed = False
    bc_count = 0

    async def _bc_acquire_async(template_id, run_id, timeout_s=180.0, rootfs_image=None, **kwargs):
        nonlocal bc_count
        bc_count += 1
        if bc_count == 1:
            return driver_bc.acquire(
                template_id, run_id, timeout_s=timeout_s, rootfs_image=rootfs_image, **kwargs
            )
        bc_second_entered.set()
        await bc_gate.wait()
        return driver_bc.acquire(
            template_id, run_id, timeout_s=timeout_s, rootfs_image=rootfs_image, **kwargs
        )

    async def _bc_release_async(sandbox_id: str, *, recycle: bool = False):
        if bc_closed:
            raise RuntimeError("release called after close")
        bc_events.append("release")
        driver_bc.release(sandbox_id, recycle=recycle)

    async def _bc_close_async():
        nonlocal bc_closed
        bc_closed = True
        bc_events.append("close")

    driver_bc.acquire_async = _bc_acquire_async  # type: ignore[attr-defined]
    driver_bc.release_async = _bc_release_async  # type: ignore[attr-defined]
    driver_bc.close_async = _bc_close_async  # type: ignore[attr-defined]
    fleet_bc = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=2, acquire_timeout_s=5.0),
        driver=driver_bc,
    )
    batch_t = asyncio.create_task(
        fleet_bc.acquire_batch([Task(id="one", image=IMG_A), Task(id="two", image=IMG_A)])
    )
    await asyncio.wait_for(bc_second_entered.wait(), timeout=2.0)
    batch_t.cancel()
    await fleet_bc.close_async()
    with pytest.raises(asyncio.CancelledError):
        await batch_t
    assert bc_events == ["release", "close"]
    assert driver_bc.instances == {}
    assert fleet_bc.running_per_pool() == {}


@pytest.mark.asyncio
async def test_fl119_async_opt_in_native_error_and_batch_generator_safety():
    # 1. Async opt-in disabled skips selector resolution.
    driver_opt = MockBackendDriver()
    calls = 0

    def _spy_sel(_img):
        nonlocal calls
        calls += 1
        return None

    driver_opt.worker_selector_for = _spy_sel  # type: ignore[attr-defined]
    fleet_opt = AsyncSandboxFleet(FleetConfig(backend="mock"), driver=driver_opt)
    h = await fleet_opt.acquire(Task(id="opt", image=IMG_A))
    assert calls == 0
    await fleet_opt.release(h)

    # 2. Native acquire_async outer error releases pool slot immediately.
    driver_nat = MockBackendDriver()

    async def _boom_async(*_args, **_kwargs):
        raise SandboxStartError("native boom")

    driver_nat.acquire_async = _boom_async  # type: ignore[attr-defined]
    fleet_nat = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=1.0),
        driver=driver_nat,
    )
    with pytest.raises(SandboxStartError, match="native boom"):
        await fleet_nat.acquire(Task(id="nat", image=IMG_A))
    assert fleet_nat.running_per_pool() == {}

    # 3. Generator raising on item 2 in acquire_batch never launches item 1 (even after yielding).
    driver_gen = MockBackendDriver()
    gen_calls = 0
    orig_gen_acq = driver_gen.acquire

    def _spy_gen_acq(*args, **kwargs):
        nonlocal gen_calls
        gen_calls += 1
        return orig_gen_acq(*args, **kwargs)

    driver_gen.acquire = _spy_gen_acq  # type: ignore[method-assign]
    fleet_gen = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=2, acquire_timeout_s=1.0),
        driver=driver_gen,
    )

    def _bad_gen():
        yield Task(id="g1", image=IMG_A)
        raise RuntimeError("generator boom")

    with pytest.raises(RuntimeError, match="generator boom"):
        await fleet_gen.acquire_batch(_bad_gen())
    await asyncio.sleep(0.02)
    assert gen_calls == 0
    assert driver_gen.instances == {}
    assert fleet_gen._fleet._active_handles == {}
    assert fleet_gen.running_per_pool() == {}

    # 4. Double-cancel during cancel-branch rollback keeps rollback shielded.
    driver_dc = MockBackendDriver()
    rel_entered = asyncio.Event()
    rel_gate = asyncio.Event()

    async def _gated_rel_dc(sandbox_id: str, *, recycle: bool = False):
        rel_entered.set()
        await rel_gate.wait()
        driver_dc.release(sandbox_id, recycle=recycle)

    driver_dc.release_async = _gated_rel_dc  # type: ignore[attr-defined]
    fleet_dc = AsyncSandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=5.0),
        driver=driver_dc,
    )
    bt = asyncio.create_task(
        fleet_dc.acquire_batch([Task(id="dc-a", image=IMG_A), Task(id="dc-b", image=IMG_A)], timeout_s=5.0)
    )
    deadline = time.monotonic() + 2.0
    while len(fleet_dc._fleet._active_handles) < 1 and time.monotonic() < deadline:
        await asyncio.sleep(0.005)
    assert len(fleet_dc._fleet._active_handles) == 1
    bt.cancel()
    await asyncio.wait_for(rel_entered.wait(), timeout=2.0)
    # Second cancel while cancel-branch rollback is blocked in release_async.
    bt.cancel()
    with pytest.raises(asyncio.CancelledError):
        await bt
    rel_gate.set()
    deadline = time.monotonic() + 2.0
    while (
        driver_dc.instances or fleet_dc._fleet._active_handles or fleet_dc.running_per_pool()
    ) and time.monotonic() < deadline:
        await asyncio.sleep(0.005)
    assert driver_dc.instances == {}
    assert fleet_dc._fleet._active_handles == {}
    assert fleet_dc.running_per_pool() == {}

    # 5. Pre-existing in-flight acquire promoted to active DURING reap() keeps its slot after teardown.
    driver_pr = MockBackendDriver()
    acq_entered = threading.Event()
    acq_unblock = threading.Event()
    orig_pr_acq = driver_pr.acquire

    def _gated_pr_acq(*args, **kwargs):
        acq_entered.set()
        acq_unblock.wait(timeout=2.0)
        return orig_pr_acq(*args, **kwargs)

    driver_pr.acquire = _gated_pr_acq  # type: ignore[method-assign]
    fleet_pr = SandboxFleet(
        FleetConfig(backend="mock", max_running_per_pool=1, acquire_timeout_s=2.0),
        driver=driver_pr,
    )
    promoted: list[object] = []

    def _worker():
        promoted.append(fleet_pr.acquire(Task(id="inflight-promoted", image=IMG_A)))

    th = threading.Thread(target=_worker)
    th.start()
    assert acq_entered.wait(timeout=2.0)

    orig_pr_reap = driver_pr.reap

    def _reap_while_promoting(run_id: str):
        orig_pr_reap(run_id)
        acq_unblock.set()
        th.join(timeout=2.0)

    driver_pr.reap = _reap_while_promoting  # type: ignore[method-assign]
    fleet_pr.teardown()
    assert len(promoted) == 1
    assert fleet_pr.running_per_pool() == {"default": 1}
    fleet_pr.release(promoted[0])  # type: ignore[arg-type]
    assert fleet_pr.running_per_pool() == {}
