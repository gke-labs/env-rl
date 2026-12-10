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

from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace

import pytest

from ate_env_rl import FleetConfig, SandboxFleet, Task
from ate_env_rl.adapters import r2egym as r2egym_adapter
from ate_env_rl.async_fleet import AsyncSandboxFleet
from ate_env_rl.backend.base import BackendDriver
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.backend.substrate import SubstrateBackendDriver
from ate_env_rl.lookahead import LookaheadWarmer, WarmReport
from ate_env_rl.types import (
    EgressPolicy,
    EgressRule,
    HttpRule,
    HttpsRule,
    Ports,
    _egress_policy_key,
)

T = "default-template"


class _PoolDriver(MockBackendDriver):
    """Substrate-like pools: warm_pool tops up, a claim takes a replica for good.
    Pools are keyed by image and egress policy key, as on Substrate (FL-22)."""

    def __init__(self, fail_images: tuple[str, ...] = ()):
        super().__init__()
        self.pools: dict[tuple, int] = {}
        self.fail_images = set(fail_images)
        self.calls: list[tuple[str, str | None, int]] = []
        self._mu = threading.Lock()

    @staticmethod
    def _pool(template_id, rootfs_image, egress_policy):
        return (template_id, rootfs_image, _egress_policy_key(egress_policy))

    def warm_pool(self, template_id, replicas, wait=True, run_id=None, rootfs_image=None,
                  egress_policy=None):
        if rootfs_image in self.fail_images:
            raise RuntimeError(f"cannot warm {rootfs_image}")
        with self._mu:
            key = self._pool(template_id, rootfs_image, egress_policy)
            self.pools[key] = max(self.pools.get(key, 0), replicas)
            self.calls.append(("warm", rootfs_image, replicas))

    def unwarm_pool(self, template_id, rootfs_image=None, egress_policy=None):
        with self._mu:
            self.pools.pop(self._pool(template_id, rootfs_image, egress_policy), None)
            self.calls.append(("unwarm", rootfs_image, 0))

    def pool_size(self, template_id, rootfs_image=None, egress_policy=None):
        with self._mu:
            return self.pools.get(self._pool(template_id, rootfs_image, egress_policy), 0)

    def resize_pool(self, template_id, replicas, wait=True, rootfs_image=None, egress_policy=None):
        if rootfs_image in self.fail_images:
            raise RuntimeError(f"cannot warm {rootfs_image}")
        with self._mu:
            self.pools[self._pool(template_id, rootfs_image, egress_policy)] = replicas
            self.calls.append(("scale", rootfs_image, replicas))

    def acquire(self, template_id, run_id, timeout_s=180.0, rootfs_image=None, egress_policy=None):
        with self._mu:
            key = self._pool(template_id, rootfs_image, egress_policy)
            if self.pools.get(key, 0) > 0:
                self.pools[key] -= 1
        return super().acquire(template_id, run_id, timeout_s, rootfs_image,
                               egress_policy=egress_policy)

    def idle(self, img: str, egress_policy: EgressPolicy | None = None) -> int:
        return self.pools.get(self._pool(T, img, egress_policy), 0)


def _setup(cap=8, **kw):
    driver = _PoolDriver(**kw.pop("driver_kw", {}))
    fleet = SandboxFleet(FleetConfig(backend="mock", max_warmpool_replicas=cap), driver=driver)
    return fleet, driver


def test_add_warms_each_image_for_its_demand_capped():
    fleet, driver = _setup(cap=8)
    warmer = LookaheadWarmer(fleet)
    report = warmer.add(0, {"a": 4, "b": 16})
    assert report.ok and report.changes == {"a": (0, 4), "b": (0, 8)}
    assert (driver.idle("a"), driver.idle("b")) == (4, 8)
    assert warmer.requested == {"a": 4, "b": 8}


def test_lookahead_steps_add_up_and_finish_releases_them():
    fleet, driver = _setup()
    warmer = LookaheadWarmer(fleet)
    warmer.add(0, {"a": 2})
    warmer.add(1, {"a": 3, "b": 1})
    assert warmer.requested == {"a": 5, "b": 1}
    assert driver.idle("a") == 5

    warmer.finish(0)
    assert warmer.requested == {"a": 3, "b": 1}
    assert driver.idle("a") == 3
    warmer.finish(1)
    assert warmer.requested == {}
    assert driver.idle("a") == driver.idle("b") == 0


def test_keep_finished_holds_pools_for_stale_claims():
    fleet, driver = _setup()
    warmer = LookaheadWarmer(fleet, keep_finished=1)
    warmer.add(0, {"a": 2})
    warmer.add(1, {"b": 2})
    warmer.finish(0)                    # kept: max_staleness claims may still arrive
    assert warmer.requested == {"a": 2, "b": 2}
    warmer.add(2, {"c": 2})
    warmer.finish(1)                    # pushes step 0 out
    assert warmer.requested == {"b": 2, "c": 2}
    assert driver.idle("a") == 0


def test_claimed_replicas_are_not_warmed_again():
    fleet, driver = _setup()
    warmer = LookaheadWarmer(fleet)
    warmer.add(0, {"a": 4})
    for i in range(3):                  # step 0 claims three of its four replicas
        fleet.acquire(Task(id=f"t{i}", image="a"))
    assert driver.idle("a") == 1

    warmer.add(1, {"a": 2})             # step 0 has 1 left + step 1 needs 2; not back to 6
    assert driver.idle("a") == 3
    assert warmer.remaining() == {0: {"a": 1}, 1: {"a": 2}}
    warmer.finish(0)                    # drops step 0's 1 leftover, keeps step 1's 2
    assert driver.idle("a") == 2


def test_finishing_a_step_keeps_the_replicas_of_live_steps():
    # Review repro (design doc 4.3): finish() subtracted the finished step's
    # whole request from the idle count, so after its rollouts had claimed
    # most of it, the next live step's replicas were deleted.
    fleet, driver = _setup()
    warmer = LookaheadWarmer(fleet)
    warmer.add(0, {"a": 4})
    for i in range(4):                  # step 0 claims everything
        fleet.acquire(Task(id=f"t{i}", image="a"))
    warmer.add(1, {"a": 3})
    assert driver.idle("a") == 3
    warmer.finish(0)
    assert driver.idle("a") == 3
    assert warmer.remaining() == {1: {"a": 3}}


def test_claims_are_attributed_to_the_oldest_step_first():
    fleet, driver = _setup()
    warmer = LookaheadWarmer(fleet, keep_finished=1)
    warmer.add(0, {"a": 2})
    warmer.add(1, {"a": 2})
    assert driver.idle("a") == 4
    for i in range(3):
        fleet.acquire(Task(id=f"t{i}", image="a"))
    warmer.add(2, {"b": 1})             # observes the 3 claims: step 0 -> 0, step 1 -> 1
    assert warmer.remaining() == {0: {}, 1: {"a": 1}, 2: {"b": 1}}
    warmer.finish(1)                    # kept (keep_finished=1): its 1 leftover stays warm
    assert driver.idle("a") == 1
    warmer.finish(2)                    # step 1 leaves the kept window
    assert driver.idle("a") == 0
    assert driver.idle("b") == 1        # step 2 is kept now


def test_recycled_surplus_is_trimmed_to_the_target():
    fleet, driver = _setup()
    warmer = LookaheadWarmer(fleet)
    warmer.add(0, {"a": 2})
    driver.pools[(T, "a")] = 5          # e.g. sandboxes returned with recycle=True
    warmer.add(1, {"b": 1})
    assert driver.idle("a") == 2        # not counted as claims, trimmed to the target
    assert warmer.remaining()[0] == {"a": 2}


def test_a_failed_warm_is_not_mistaken_for_claims():
    fleet, driver = _setup(driver_kw={"fail_images": ("a",)})
    warmer = LookaheadWarmer(fleet)
    assert set(warmer.add(0, {"a": 3}).errors) == {"a"}
    driver.fail_images.clear()
    warmer.add(1, {"b": 1})             # the retry still warms all 3 for step 0
    assert driver.idle("a") == 3
    assert warmer.remaining()[0] == {"a": 3}


def test_errors_are_reported_and_retried_on_the_next_call():
    fleet, driver = _setup(driver_kw={"fail_images": ("bad",)})
    warmer = LookaheadWarmer(fleet)
    report = warmer.add(0, {"good": 2, "bad": 2})
    assert set(report.errors) == {"bad"}
    assert report.changes == {"good": (0, 2)}
    assert warmer.requested == {"good": 2}

    driver.fail_images.clear()
    report = warmer.add(1, {"good": 1})
    assert report.changes == {"good": (2, 3), "bad": (0, 2)}


def test_fail_fast_raises():
    fleet, _ = _setup(driver_kw={"fail_images": ("bad",)})
    warmer = LookaheadWarmer(fleet, fail_fast=True)
    with pytest.raises(RuntimeError, match="cannot warm bad"):
        warmer.add(0, {"bad": 1})


def test_close_drains_everything_and_refuses_more():
    fleet, driver = _setup()
    warmer = LookaheadWarmer(fleet)
    warmer.add(0, {"a": 2, "b": 3})
    report = warmer.close()
    assert report.changes == {"a": (2, 0), "b": (3, 0)}
    assert driver.idle("a") == driver.idle("b") == 0
    assert warmer.close() == WarmReport()
    with pytest.raises(RuntimeError, match="closed"):
        warmer.add(1, {"a": 1})


@pytest.mark.parametrize("call, match", [
    (lambda w: w.add(0, {"a": 1}), "already added"),
    (lambda w: w.finish(7), "not live"),
    (lambda w: w.add(1, {"a": -1}), "int >= 0"),
])
def test_misuse_is_rejected(call, match):
    fleet, _ = _setup()
    warmer = LookaheadWarmer(fleet)
    warmer.add(0, {"a": 1})
    with pytest.raises(ValueError, match=match):
        call(warmer)


def test_constructor_validation():
    fleet, _ = _setup()
    with pytest.raises(ValueError):
        LookaheadWarmer(fleet, keep_finished=-1)
    with pytest.raises(ValueError):
        LookaheadWarmer(fleet, cap=-1)
    with pytest.raises(ValueError, match="keep_finished"):
        LookaheadWarmer(fleet, keep_finished=True)
    with pytest.raises(ValueError, match="cap"):
        LookaheadWarmer(fleet, cap=False)
    with pytest.raises(TypeError, match="dict"):
        LookaheadWarmer(fleet, egress_policy={"rules": []})
    assert LookaheadWarmer(fleet, cap=3).cap == 3


async def test_async_fleet_and_async_calls():
    driver = _PoolDriver()
    fleet = AsyncSandboxFleet(FleetConfig(backend="mock"), driver)
    warmer = LookaheadWarmer(fleet)
    await warmer.add_async(0, {"a": 2}, wait=True)
    assert driver.idle("a") == 2
    await warmer.finish_async(0)
    assert driver.idle("a") == 0
    await warmer.close_async()


def test_set_pool_replicas_and_pool_size_on_the_fleet():
    fleet, driver = _setup()
    assert fleet.pool_size("a") == 0            # never warmed
    fleet.set_pool_replicas("a", 3)
    assert fleet.pool_size("a") == 3
    fleet.set_pool_replicas("a", 1)
    assert fleet.pool_size("a") == 1


def test_base_driver_pool_size_is_unknown():
    class _Bare(MockBackendDriver):
        pool_size = BackendDriver.pool_size

    assert _Bare().pool_size(T, rootfs_image="a") is None


async def test_substrate_pool_size_counts_idle_paused_actors(fake_stack):
    client, fakes = fake_stack
    driver = SubstrateBackendDriver(client=client, atespace="ate-env")
    img = "docker.io/library/python@sha256:" + "d" * 64
    await driver.resize_pool_async("tmpl", 3, rootfs_image=img)
    assert driver.pool_size("tmpl", rootfs_image=img) == 3
    assert len(fakes.environments.environments) == 3

    claimed = await driver.acquire_async("tmpl", run_id="r", rootfs_image=img)
    assert driver.pool_size("tmpl", rootfs_image=img) == 2

    await driver.resize_pool_async("tmpl", 1, rootfs_image=img)
    assert driver.pool_size("tmpl", rootfs_image=img) == 1
    remaining = {aid for (_ns, aid) in fakes.environments.environments}
    assert claimed.instance_id in remaining and len(remaining) == 2

    await driver.resize_pool_async("tmpl", 0, rootfs_image=img)
    assert driver.pool_size("tmpl", rootfs_image=img) == 0
    assert {aid for (_ns, aid) in fakes.environments.environments} == {claimed.instance_id}


async def test_lookahead_on_a_substrate_fleet(fake_stack):
    client, fakes = fake_stack
    cfg = FleetConfig(backend="substrate", endpoint=client.endpoint, template="tmpl",
                      max_warmpool_replicas=8)
    img = "docker.io/library/python@sha256:" + "e" * 64

    def _drive():
        fleet = SandboxFleet(cfg)
        try:
            warmer = LookaheadWarmer(fleet, keep_finished=1)
            warmer.add(0, {img: 4}, wait=True)
            assert fleet.pool_size(img) == 4
            handles = [fleet.acquire(Task(id=f"t{i}", image=img)) for i in range(4)]
            assert fleet.pool_size(img) == 0
            warmer.add(1, {img: 2})
            fleet.wait_pools_ready(timeout_s=5.0, poll_s=0.01)
            assert fleet.pool_size(img) == 2
            fleet.release(handles)
            warmer.finish(0)                  # kept (keep_finished=1); its demand is all claimed
            assert fleet.pool_size(img) == 2
            warmer.finish(1)                  # step 1 is kept now: its 2 stay for stale claims
            assert fleet.pool_size(img) == 2
            warmer.close()
            assert fleet.pool_size(img) == 0
        finally:
            fleet.close()
        assert fakes.environments.environments == {}

    await asyncio.to_thread(_drive)


def test_cold_acquires_beyond_the_cap_count_as_claims():
    # Review of #161: with cap < demand most rollouts are served by cold
    # creates, which an idle-count drop cannot see; the step's demand stayed
    # and the warmer kept warming replicas nobody would claim.
    fleet, driver = _setup(cap=4)
    warmer = LookaheadWarmer(fleet)
    warmer.add(0, {"a": 10})
    assert driver.idle("a") == 4
    for i in range(10):                 # 4 warm claims + 6 cold creates
        fleet.acquire(Task(id=f"t{i}", image="a"))
    assert driver.idle("a") == 0
    warmer.add(1, {"b": 1})             # observes all 10 acquires
    assert warmer.remaining() == {0: {}, 1: {"b": 1}}
    assert driver.idle("a") == 0        # was re-warmed to 4 before


def test_a_kept_step_retains_only_what_was_not_acquired():
    fleet, driver = _setup(cap=4)
    warmer = LookaheadWarmer(fleet, keep_finished=1)
    warmer.add(0, {"a": 10})
    for i in range(9):
        fleet.acquire(Task(id=f"t{i}", image="a"))
    warmer.finish(0)                    # kept for one stale claim, not for 6
    assert warmer.remaining() == {0: {"a": 1}}
    assert driver.idle("a") == 1


def test_acquires_before_an_images_first_step_are_not_its_claims():
    fleet, driver = _setup()
    for i in range(3):
        fleet.acquire(Task(id=f"early{i}", image="a"))
    warmer = LookaheadWarmer(fleet)
    warmer.add(0, {"a": 2})
    warmer.add(1, {"b": 1})
    assert warmer.remaining()[0] == {"a": 2}
    assert driver.idle("a") == 2


async def test_async_acquires_are_counted():
    driver = _PoolDriver()
    fleet = AsyncSandboxFleet(FleetConfig(backend="mock", max_warmpool_replicas=2), driver)
    warmer = LookaheadWarmer(fleet)
    await warmer.add_async(0, {"a": 5})
    for i in range(5):
        await fleet.acquire(Task(id=f"t{i}", image="a"))
    assert fleet.acquired_count("a") == 5
    await warmer.add_async(1, {"b": 1})
    assert warmer.remaining()[0] == {}
    assert driver.idle("a") == 0



def test_fl33_lookahead_warmer_sizes_one_policy():
    """FL-33: a warmer with egress_policy=P sizes only P's pools and takes off
    its demand only the acquires of P's pool; without one it sizes the pools
    of tasks without a policy."""
    fleet, driver = _setup()
    pypi = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
    same_pypi = EgressPolicy(
        rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",), ports=Ports(numbers=(443,)))),)
    )
    deny = EgressPolicy()
    p_warmer = LookaheadWarmer(fleet, egress_policy=pypi)
    plain = LookaheadWarmer(fleet)

    fleet.acquire(Task(id="early", image="a"))  # before any step: no warmer's claim
    p_warmer.add(0, {"a": 4})
    plain.add(0, {"a": 2})
    assert (driver.idle("a", pypi), driver.idle("a"), driver.idle("a", deny)) == (4, 2, 0)

    # Acquires of other pools are not P's claims.
    fleet.acquire(Task(id="n0", image="a"))
    fleet.acquire(Task(id="d0", image="a", egress_policy=deny))
    for i in range(3):                   # same key as P, spelled with the port default
        fleet.acquire(Task(id=f"p{i}", image="a", egress_policy=same_pypi))
    assert driver.idle("a", pypi) == 1 and driver.idle("a") == 1

    p_warmer.add(1, {"a": 1})
    assert p_warmer.remaining() == {0: {"a": 1}, 1: {"a": 1}}
    assert driver.idle("a", pypi) == 2

    # Recycled surplus in P's pool is trimmed by reading P's pool.
    driver.pools[(T, "a", _egress_policy_key(pypi))] += 2
    p_warmer.add(2, {})
    assert driver.idle("a", pypi) == 2
    plain.add(1, {"a": 2})
    assert plain.remaining() == {0: {"a": 1}, 1: {"a": 2}}
    assert driver.idle("a") == 3 and driver.idle("a", pypi) == 2

    p_warmer.close()
    assert driver.idle("a", pypi) == 0 and driver.idle("a") == 3

    two = EgressRule(http=HttpRule(hostnames=("a.org",)), https=HttpsRule(hostnames=("a.org",)))
    with pytest.raises(ValueError, match="one protocol"):
        LookaheadWarmer(fleet, egress_policy=EgressPolicy(rules=(two,)))
    plain.close()
    assert driver.idle("a") == 0


async def test_fl33_async_lookahead_warmer_sizes_one_policy():
    """FL-33 on an AsyncSandboxFleet: the warmer sizes and counts only P's pool."""
    driver = _PoolDriver()
    fleet = AsyncSandboxFleet(FleetConfig(backend="mock"), driver)
    pypi = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
    warmer = LookaheadWarmer(fleet, egress_policy=pypi)
    await fleet.acquire(Task(id="early", image="a"))
    await warmer.add_async(0, {"a": 3}, wait=True)
    assert (driver.idle("a", pypi), driver.idle("a")) == (3, 0)
    await fleet.acquire(Task(id="n0", image="a"))
    await fleet.acquire(Task(id="n1", image="a"))
    await fleet.acquire(Task(id="p0", image="a", egress_policy=pypi))
    await warmer.add_async(1, {"a": 1})
    assert warmer.remaining() == {0: {"a": 2}, 1: {"a": 1}}
    await warmer.close_async()
    assert driver.idle("a", pypi) == 0


def test_fl33_lookahead_warmer_follows_fleet_default(monkeypatch):
    """FL-33 + FL-31: LookaheadWarmer(fleet) sizes and counts FleetConfig.egress_policy
    when set, leaving the None key empty; with a deny-all default, one warmer covers
    both rollouts and fresh_eval_env grades."""
    pypi = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
    same_pypi = EgressPolicy(
        rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",), ports=Ports(numbers=(443,)))),)
    )
    deny = EgressPolicy()

    driver = _PoolDriver()
    fleet = SandboxFleet(FleetConfig(backend="mock", egress_policy=pypi), driver=driver)
    warmer = LookaheadWarmer(fleet)

    # Acquires before the first step seed the baseline of P's pool.
    fleet.acquire(Task(id="early", image="a"))
    warmer.add(0, {"a": 3})
    assert (driver.idle("a", pypi), driver.idle("a")) == (3, 0)

    # Acquires of another policy do not claim from P's pool or count against the warmer.
    fleet.acquire(Task(id="d0", image="a", egress_policy=deny))
    assert driver.idle("a", pypi) == 3

    # Tasks without a policy and tasks with P (port default explicit) share P's pool.
    fleet.acquire(Task(id="t0", image="a"))
    fleet.acquire(Task(id="t1", image="a", egress_policy=same_pypi))
    assert (driver.idle("a", pypi), driver.idle("a")) == (1, 0)

    warmer.add(1, {"a": 1})
    assert warmer.remaining() == {0: {"a": 1}, 1: {"a": 1}}
    assert (driver.idle("a", pypi), driver.idle("a")) == (2, 0)

    # Recycled surplus in P's pool is trimmed by reading P's pool.
    driver.pools[(T, "a", _egress_policy_key(pypi))] += 2
    warmer.add(2, {})
    assert (driver.idle("a", pypi), driver.idle("a")) == (2, 0)

    warmer.close()
    assert (driver.idle("a", pypi), driver.idle("a")) == (0, 0)

    # Deny-all fleet default: LookaheadWarmer(fleet) and fresh_eval_env share one pool.
    deny_driver = _PoolDriver()
    deny_fleet = SandboxFleet(FleetConfig(backend="mock", egress_policy=deny), driver=deny_driver)
    single_warmer = LookaheadWarmer(deny_fleet)
    single_warmer.add(0, {"a": 2})  # 1 rollout + 1 grade
    assert (deny_driver.idle("a", deny), deny_driver.idle("a")) == (2, 0)
    assert deny_fleet.pool_size("a") == 2
    assert deny_fleet.pool_size("a", egress_policy=deny) == 2

    rollout = deny_fleet.acquire(Task(id="r0", image="a", metadata={"ds": {"instance_id": "i"}}))
    assert deny_driver.idle("a", deny) == 1

    monkeypatch.setattr(r2egym_adapter, "_build_classes", lambda: (None, None))
    monkeypatch.setattr(
        r2egym_adapter, "make_fleet_repo_env", lambda _h, **_kw: SimpleNamespace(close=lambda: None)
    )
    with r2egym_adapter.fresh_eval_env(deny_fleet, rollout) as (eval_handle, _env):
        assert eval_handle.task.egress_policy == deny
        assert deny_driver.idle("a", deny) == 0
    deny_fleet.release(rollout)

    single_warmer.add(1, {"b": 1})
    assert single_warmer.remaining() == {0: {}, 1: {"b": 1}}
    assert (deny_driver.idle("a", deny), deny_driver.idle("b", deny)) == (0, 1)
    single_warmer.close()
    assert (deny_driver.idle("a", deny), deny_driver.idle("b", deny)) == (0, 0)
