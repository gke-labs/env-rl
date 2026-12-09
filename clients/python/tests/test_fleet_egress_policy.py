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

"""Per-task egress policies in the Python fleet (docs/plans/fleet-sdk/egress-policy.md)."""

from __future__ import annotations

import asyncio
import json
import time
from datetime import timedelta

import pytest

from ate_env_rl import (
    EgressEnforcement,
    EgressHostCheck,
    EgressPolicyUpdate,
    FleetConfig,
    SandboxFleet,
    SandboxHandle,
)
from ate_env_rl._gen.ateenv.v1alpha import env_pb2
from ate_env_rl.async_fleet import AsyncSandboxFleet
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.client import Client
from ate_env_rl.config import ValidationError
from ate_env_rl.errors import InvalidArgumentError, NotFoundError, SandboxStartError
from ate_env_rl.runtime.mock import MockRuntimeHook
from ate_env_rl.runtime.substrate_env_client import SubstrateEnvClientRuntime
from ate_env_rl.types import (
    EgressPolicy,
    EgressRule,
    HttpRule,
    HttpsRule,
    PoolReadiness,
    Ports,
    Task,
    TlsPassthroughRule,
    _egress_policy_key,
    _egress_policy_to_pb,
)

IMG = "docker.io/library/python@sha256:" + "e" * 64
PYPI = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
PYPI_STORED = EgressPolicy(
    rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",), ports=Ports(numbers=(443,)))),)
)
GITHUB = EgressPolicy(rules=(EgressRule(http=HttpRule(hostnames=("github.com",))),))
GITHUB_STORED = EgressPolicy(
    rules=(EgressRule(http=HttpRule(hostnames=("github.com",), ports=Ports(numbers=(80,)))),)
)
REFUSED = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("PyPI.org",))),))


def _https(*hosts: str, ports: tuple[int, ...] | None = None) -> EgressRule:
    return EgressRule(
        https=HttpsRule(hostnames=hosts, ports=None if ports is None else Ports(numbers=ports))
    )


def _http(*hosts: str, ports: tuple[int, ...] | None = None) -> EgressRule:
    return EgressRule(
        http=HttpRule(hostnames=hosts, ports=None if ports is None else Ports(numbers=ports))
    )


def _handle(env_id: str, runtime) -> SandboxHandle:
    return SandboxHandle(
        sandbox_id=env_id,
        endpoint="",
        task=Task(id="t", image="img"),
        run_id="r1",
        backend=None,
        runtime=runtime,
    )


async def test_fl20_cold_create_sends_task_egress_policy(fake_stack):
    # FL-20: the create of a task with a policy carries it. The image's warm
    # pool without a policy holds a sandbox, which the task does not claim
    # (FL-23), and a recycle puts its sandbox in the pool of its policy
    # (FL-27).
    client, fakes = fake_stack
    cfg = FleetConfig(backend="substrate", endpoint=client.endpoint)

    def _run() -> None:
        fleet = SandboxFleet(cfg)
        try:
            fleet.warm_image(IMG, 1)
            assert fleet.pool_size(IMG) == 1
            sb = fleet.acquire(Task(id="t-pypi", image=IMG, egress_policy=PYPI))
            req = fakes.environments.last_create_request
            assert req.id == sb.sandbox_id
            assert req.egress_policy == _egress_policy_to_pb(PYPI)
            assert ("ate-env", sb.sandbox_id) in fakes.environments.egress_policies
            assert fleet.pool_size(IMG) == 1
            fleet.recycle(sb)
            assert ("ate-env", sb.sandbox_id) in fakes.environments.environments
            assert fleet.pool_size(IMG) == 1
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 1
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl20_deny_all_task_sends_empty_policy(fake_stack):
    # EgressPolicy() is a policy (deny-all), sent present and empty.
    client, fakes = fake_stack
    cfg = FleetConfig(backend="substrate", endpoint=client.endpoint)

    def _run() -> None:
        fleet = SandboxFleet(cfg)
        try:
            fleet.warm_image(IMG, 1)
            sb = fleet.acquire(Task(id="t-deny", image=IMG, egress_policy=EgressPolicy()))
            req = fakes.environments.last_create_request
            assert req.id == sb.sandbox_id
            assert req.HasField("egress_policy") and len(req.egress_policy.rules) == 0
            assert fleet.pool_size(IMG) == 1
            fleet.release(sb)
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl20_task_without_policy_sends_no_egress_policy(fake_stack):
    client, fakes = fake_stack
    cfg = FleetConfig(backend="substrate", endpoint=client.endpoint)

    def _run() -> None:
        fleet = SandboxFleet(cfg)
        try:
            sb = fleet.acquire(Task(id="t-none", image=IMG))
            req = fakes.environments.last_create_request
            assert req.id == sb.sandbox_id
            assert not req.HasField("egress_policy")
            assert ("ate-env", sb.sandbox_id) not in fakes.environments.egress_policies
            fleet.release(sb)
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


def test_fl20_task_without_policy_works_on_a_driver_without_the_keyword():
    # The fleet passes egress_policy only for a task with a policy, so a
    # custom driver that predates the keyword keeps working.
    class OldDriver(MockBackendDriver):
        def acquire(self, template_id, run_id, timeout_s=180.0, rootfs_image=None):
            return super().acquire(template_id, run_id, timeout_s, rootfs_image)

    fleet = SandboxFleet(driver=OldDriver())
    fleet.release(fleet.acquire(Task(id="t-none", image="img")))


def test_fl21_policy_key_ignores_order_and_port_defaults():
    a = EgressPolicy(
        rules=(
            _https("pypi.org", "files.pythonhosted.org"),
            _http("deb.debian.org", ports=(8080, 80)),
            EgressRule(
                tls_passthrough=TlsPassthroughRule(
                    hostnames=("b.example", "a.example"), ports=Ports(numbers=(8443, 443))
                )
            ),
        )
    )
    b = EgressPolicy(
        rules=(
            EgressRule(
                tls_passthrough=TlsPassthroughRule(
                    hostnames=("a.example", "b.example"), ports=Ports(numbers=(443, 8443))
                )
            ),
            _http("deb.debian.org", ports=(80, 8080)),
            _https("files.pythonhosted.org", "pypi.org", ports=(443,)),
        )
    )
    assert _egress_policy_key(a) == _egress_policy_key(b)
    assert hash(_egress_policy_key(a)) == hash(_egress_policy_key(b))
    assert _egress_policy_key(EgressPolicy(rules=(_http("x.example"),))) == _egress_policy_key(
        EgressPolicy(rules=(_http("x.example", ports=(80,)),))
    )
    assert _egress_policy_key(None) is None


def test_fl21_policy_key_tells_policies_apart():
    base = EgressPolicy(rules=(_https("pypi.org"),))
    others = [
        EgressPolicy(rules=(_https("github.com"),)),
        EgressPolicy(rules=(_https("pypi.org", ports=(8443,)),)),
        EgressPolicy(rules=(_http("pypi.org", ports=(443,)),)),
        EgressPolicy(
            rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",), ports=Ports(all=True))),)
        ),
        EgressPolicy(
            rules=(
                EgressRule(
                    tls_passthrough=TlsPassthroughRule(
                        hostnames=("pypi.org",), ports=Ports(numbers=(443,))
                    )
                ),
            )
        ),
    ]
    keys = {_egress_policy_key(p) for p in [base, *others]}
    assert len(keys) == 1 + len(others)
    assert _egress_policy_key(EgressPolicy()) == EgressPolicy()
    assert _egress_policy_key(EgressPolicy()) != _egress_policy_key(None)


def test_fl21_policy_key_refuses_a_rule_with_two_protocols():
    bad = EgressPolicy(
        rules=(
            EgressRule(
                http=HttpRule(hostnames=("a.example",)), https=HttpsRule(hostnames=("a.example",))
            ),
        )
    )
    with pytest.raises(ValueError, match="one protocol"):
        _egress_policy_key(bad)
    # The acquire builds the key, so it raises before any create.
    driver = MockBackendDriver()
    fleet = SandboxFleet(driver=driver)
    with pytest.raises(ValueError, match="one protocol"):
        fleet.acquire(Task(id="t-bad", image="img", egress_policy=bad))
    assert driver.instances == {}


async def test_fl30_handle_sets_and_gets_egress_policy(fake_stack):
    """FL-30: SandboxHandle.set_egress_policy stores the policy of the
    handle's environment and returns it with the port defaults, and
    get_egress_policy returns the stored policy. Both raise the client's
    errors."""
    client, fakes = fake_stack
    await client.create("dev1")
    await client.create("other")
    h = _handle("dev1", SubstrateEnvClientRuntime("dev1", endpoint=client.endpoint))
    try:
        with pytest.raises(NotFoundError):
            await asyncio.to_thread(h.get_egress_policy)

        assert (await asyncio.to_thread(h.set_egress_policy, PYPI)).policy == PYPI_STORED
        assert await asyncio.to_thread(h.get_egress_policy) == PYPI_STORED
        assert await client.get_egress_policy("dev1") == PYPI_STORED
        assert ("ate-env", "other") not in fakes.environments.egress_policies

        assert (await asyncio.to_thread(h.set_egress_policy, EgressPolicy())).policy == EgressPolicy()
        assert await asyncio.to_thread(h.get_egress_policy) == EgressPolicy()

        with pytest.raises(InvalidArgumentError):
            await asyncio.to_thread(h.set_egress_policy, REFUSED)
        assert await client.get_egress_policy("dev1") == EgressPolicy()

        await client.set_egress_policy("dev1", GITHUB)
        assert await asyncio.to_thread(h.get_egress_policy) == GITHUB_STORED
    finally:
        await asyncio.to_thread(h.runtime.close)


async def test_fl30_handle_async_egress_policy(fake_stack):
    """FL-30: set_egress_policy_async and get_egress_policy_async behave as
    the sync forms."""
    client, fakes = fake_stack
    await client.create("dev1")
    await client.create("other")
    h = _handle("dev1", SubstrateEnvClientRuntime("dev1", client=client))

    with pytest.raises(NotFoundError):
        await h.get_egress_policy_async()
    assert (await h.set_egress_policy_async(GITHUB)).policy == GITHUB_STORED
    assert await h.get_egress_policy_async() == GITHUB_STORED
    assert fakes.environments.egress_policies[("ate-env", "dev1")] == env_pb2.EgressPolicy(
        rules=[
            env_pb2.EgressRule(
                http=env_pb2.HttpRule(hostnames=["github.com"], ports=env_pb2.Ports(numbers=[80]))
            )
        ]
    )
    assert ("ate-env", "other") not in fakes.environments.egress_policies
    with pytest.raises(InvalidArgumentError):
        await h.set_egress_policy_async(REFUSED)
    assert await h.get_egress_policy_async() == GITHUB_STORED

    await client.set_egress_policy("dev1", PYPI)
    assert await h.get_egress_policy_async() == PYPI_STORED


async def test_fl30_runtime_without_egress_raises():
    """FL-30: on a runtime without egress support (the mock runtime) the
    four handle methods raise NotImplementedError."""
    h = SandboxFleet(FleetConfig(backend="mock")).acquire(Task(id="t", image="img"))
    with pytest.raises(NotImplementedError):
        h.set_egress_policy(PYPI)
    with pytest.raises(NotImplementedError):
        h.get_egress_policy()
    with pytest.raises(NotImplementedError):
        await h.set_egress_policy_async(PYPI)
    with pytest.raises(NotImplementedError):
        await h.get_egress_policy_async()
    h.release()


async def test_eg46_handle_wait_and_check_egress(fake_stack):
    """EG-46 on SandboxHandle, sync: set_egress_policy forwards wait and
    timeout and returns the EgressPolicyUpdate, and check_egress forwards
    the hostnames and timeout and returns the EgressHostChecks. Both raise
    the client's errors. On a runtime
    without egress support check_egress raises NotImplementedError."""
    client, fakes = fake_stack
    server = fakes.environments
    await client.create("dev1")
    h = _handle("dev1", SubstrateEnvClientRuntime("dev1", endpoint=client.endpoint))
    try:
        await asyncio.to_thread(h.set_egress_policy, PYPI)
        update = await asyncio.to_thread(lambda: h.set_egress_policy(EgressPolicy(), wait=True, timeout=30))
        assert update == EgressPolicyUpdate(
            policy=EgressPolicy(),
            enforcement=EgressEnforcement(probed_hostnames=("pypi.org",), waited=timedelta(seconds=7)),
        )
        server.egress_answers["pypi.org"] = "nxdomain"
        checks = await asyncio.to_thread(lambda: h.check_egress(["pypi.org", "github.com"], timeout=20))
        assert checks == [
            EgressHostCheck(hostname="pypi.org", result="nxdomain"),
            EgressHostCheck(hostname="github.com", result="addresses", ips=("192.0.2.1",)),
        ]
        assert server.egress_waits == [False, True]
        assert server.egress_checks == [["pypi.org", "github.com"]]
        none_set, set_30, check_20 = server.egress_deadlines
        assert none_set is None and 25 < set_30 < 31 and 15 < check_20 < 21
        with pytest.raises(InvalidArgumentError):
            await asyncio.to_thread(h.check_egress, ["*.example.com"])
    finally:
        await asyncio.to_thread(h.runtime.close)

    mock = SandboxFleet(FleetConfig(backend="mock")).acquire(Task(id="t", image="img"))
    with pytest.raises(NotImplementedError):
        mock.check_egress(["pypi.org"])
    with pytest.raises(NotImplementedError):
        await mock.check_egress_async(["pypi.org"])
    mock.release()


class _SyncOnlyEgressRuntime(MockRuntimeHook):
    """A runtime that implements only the sync egress methods."""

    def __init__(self):
        super().__init__()
        self.calls: list[tuple] = []

    def set_egress_policy(self, policy, *, wait=False, timeout=None):
        self.calls.append(("set", policy, wait, timeout))
        return EgressPolicyUpdate(policy=policy)

    def check_egress(self, hostnames, *, timeout=None):
        self.calls.append(("check", list(hostnames), timeout))
        return [EgressHostCheck(hostname=h, result="nxdomain") for h in hostnames]


async def test_eg46_sync_only_runtime_async_forwards_wait_and_timeout():
    """EG-46 on SandboxHandle: on a runtime that implements only the sync
    egress methods, the _async forms of the base runtime forward wait and
    timeout to them."""
    runtime = _SyncOnlyEgressRuntime()
    h = _handle("dev1", runtime)
    assert await h.set_egress_policy_async(PYPI, wait=True, timeout=30) == EgressPolicyUpdate(
        policy=PYPI
    )
    assert await h.check_egress_async(["pypi.org"], timeout=20) == [
        EgressHostCheck(hostname="pypi.org", result="nxdomain")
    ]
    assert runtime.calls == [("set", PYPI, True, 30), ("check", ["pypi.org"], 20)]


async def test_eg46_handle_async_wait_and_check_egress(fake_stack):
    """EG-46 on SandboxHandle, async: the _async forms behave as the sync
    forms."""
    client, fakes = fake_stack
    server = fakes.environments
    await client.create("dev1")
    h = _handle("dev1", SubstrateEnvClientRuntime("dev1", client=client))

    assert await h.set_egress_policy_async(GITHUB) == EgressPolicyUpdate(policy=GITHUB_STORED)
    update = await h.set_egress_policy_async(PYPI, wait=True, timeout=30)
    assert update == EgressPolicyUpdate(
        policy=PYPI_STORED,
        enforcement=EgressEnforcement(probed_hostnames=("github.com",), waited=timedelta(seconds=7)),
    )
    assert await h.check_egress_async(["pypi.org"], timeout=20) == [
        EgressHostCheck(hostname="pypi.org", result="addresses", ips=("192.0.2.1",))
    ]
    assert server.egress_waits == [False, True]
    none_set, set_30, check_20 = server.egress_deadlines
    assert none_set is None and 25 < set_30 < 31 and 15 < check_20 < 21


IMG2 = "docker.io/library/python@sha256:" + "d" * 64
MAPPED = "docker.io/library/python:3.11"


def _fleet(client, **kw) -> SandboxFleet:
    return SandboxFleet(FleetConfig(backend="substrate", endpoint=client.endpoint, **kw))


async def test_fl22_warm_fill_creates_with_policy(fake_stack):
    # FL-22: each warm create sends the pool's policy, and pool_size of that
    # policy counts the sandboxes. The pool without a policy stays empty.
    client, fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client)
        try:
            fleet.warm_image(IMG, 2, egress_policy=PYPI)
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 2
            assert fleet.pool_size(IMG) == 0
            warm = [k for k in fakes.environments.environments if k[1].startswith("warm-")]
            assert len(warm) == 2
            for key in warm:
                assert fakes.environments.egress_policies[key] == _egress_policy_to_pb(
                    PYPI_STORED
                )
            # A policy equal up to port defaults and order is the same pool.
            assert fleet.pool_size(IMG, egress_policy=PYPI_STORED) == 2
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl23_acquire_claims_only_from_the_pool_of_its_policy(fake_stack):
    # FL-23: a task claims only from the pool of its policy key; a task of
    # another policy, or of none, cold-creates past it.
    client, fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client)
        try:
            fleet.warm_image(IMG, 1, egress_policy=PYPI)
            fleet.warm_image(IMG, 1)
            other = fleet.acquire(Task(id="t-gh", image=IMG, egress_policy=GITHUB))
            assert other.claim_source == "cold_create"
            deny = fleet.acquire(Task(id="t-deny", image=IMG, egress_policy=EgressPolicy()))
            assert deny.claim_source == "cold_create"
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 1
            assert fleet.pool_size(IMG) == 1
            none = fleet.acquire(Task(id="t-none", image=IMG))
            assert none.claim_source == "warm_pool"
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 1
            pypi = fleet.acquire(Task(id="t-pypi", image=IMG, egress_policy=PYPI_STORED))
            assert pypi.claim_source == "warm_pool"
            assert fakes.environments.egress_policies[("ate-env", pypi.sandbox_id)] == (
                _egress_policy_to_pb(PYPI_STORED)
            )
            assert ("ate-env", none.sandbox_id) not in fakes.environments.egress_policies
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 0
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


def test_fl23_mock_claims_only_from_the_pool_of_its_policy():
    # FL-23 on the mock driver: a policy task claims warm only from the pool
    # of its key, not from the pool without a policy.
    fleet = SandboxFleet(driver=MockBackendDriver())
    try:
        fleet.warm_image(IMG, 2)
        assert fleet.acquire(Task(id="p1", image=IMG, egress_policy=PYPI)).claim_source == "mock"
        fleet.warm_image(IMG, 1, egress_policy=PYPI)
        assert (fleet.acquire(Task(id="p2", image=IMG, egress_policy=PYPI)).claim_source
                == "warm_pool")
        assert fleet.acquire(Task(id="n", image=IMG)).claim_source == "warm_pool"
    finally:
        fleet.teardown()


async def test_fl23_claim_makes_no_egress_policy_call(fake_stack, monkeypatch):
    # FL-23: a warm claim of a policy pool sets and reads no egress policy.
    client, _fakes = fake_stack
    calls = []

    async def _spy(self, *args, **kwargs):
        calls.append(args)
        raise AssertionError("egress policy call on claim")

    monkeypatch.setattr(Client, "set_egress_policy", _spy)
    monkeypatch.setattr(Client, "get_egress_policy", _spy)

    def _run() -> None:
        fleet = _fleet(client)
        try:
            fleet.warm_image(IMG, 1, egress_policy=PYPI)
            sb = fleet.acquire(Task(id="t-pypi", image=IMG, egress_policy=PYPI))
            assert sb.claim_source == "warm_pool"
            fleet.release(sb)
        finally:
            fleet.close()

    await asyncio.to_thread(_run)
    assert calls == []


def test_fl24_plan_has_one_entry_per_image_and_policy():
    # FL-24: one entry per image and policy key; tasks without a policy share
    # one, and equal policies in another shape share theirs.
    fleet = SandboxFleet(FleetConfig(backend="mock", max_concurrent=8))
    fleet.load_tasks([
        Task(id="a1", image="img-a"),
        Task(id="a2", image="img-a"),
        Task(id="a3", image="img-a", egress_policy=PYPI),
        Task(id="a4", image="img-a", egress_policy=PYPI_STORED),
        Task(id="a5", image="img-a", egress_policy=GITHUB),
        Task(id="b1", image="img-b", egress_policy=PYPI),
    ])
    plan = fleet.plan()
    got = {(e.image, e.egress_policy, e.tasks) for e in plan.entries}
    assert got == {
        ("img-a", None, 2),
        ("img-a", PYPI, 2),
        ("img-a", GITHUB, 1),
        ("img-b", PYPI, 1),
    }
    assert plan.for_image("img-a").tasks == 2
    assert plan.for_image("img-a", egress_policy=PYPI_STORED).tasks == 2
    assert plan.for_image("img-b") is None
    assert plan.for_image("img-a", egress_policy=EgressPolicy()) is None
    assert sum(e.replicas for e in plan.entries) <= 8


def test_fl24_plan_reads_each_task_at_load():
    # FL-24: the entries count each task as load_tasks read it. A change to
    # a loaded task leaves them as they were until the next load_tasks.
    fleet = SandboxFleet(FleetConfig(backend="mock", max_concurrent=2))
    fleet.load_tasks([Task(id=f"t{i}", image=f"img-{i % 2}") for i in range(8)])
    for task in fleet.tasks:
        task.egress_policy = PYPI
    stale = {(e.image, e.egress_policy, e.tasks) for e in fleet.plan().entries}
    assert stale == {("img-0", None, 4), ("img-1", None, 4)}
    fleet.load_tasks(fleet.tasks)
    fresh = {(e.image, e.egress_policy, e.tasks) for e in fleet.plan().entries}
    assert fresh == {("img-0", PYPI, 4), ("img-1", PYPI, 4)}


async def test_fl24_setup_warms_each_policy_pool(fake_stack):
    # FL-24: setup() warms each entry's pool with its policy.
    client, _fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client, max_concurrent=4, warm_per_task=True)
        try:
            fleet.setup([
                Task(id="n1", image=IMG),
                Task(id="p1", image=IMG, egress_policy=PYPI),
                Task(id="p2", image=IMG, egress_policy=PYPI),
                Task(id="d1", image=IMG2, egress_policy=EgressPolicy()),
            ])
            assert fleet.pool_size(IMG) == 1
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 2
            assert fleet.pool_size(IMG2, egress_policy=EgressPolicy()) == 1
            assert fleet.pool_size(IMG2) == 0
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl25_pool_calls_act_on_one_policy_pool(fake_stack):
    # FL-25: warm_images, set_pool_replicas, unwarm_image and pool_size with
    # egress_policy act on that pool only; without it, on the no-policy pool.
    client, _fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client)
        try:
            fleet.warm_images([IMG, IMG2], replicas=1)
            fleet.warm_images([IMG, IMG2], replicas=2, egress_policy=PYPI)
            assert [fleet.pool_size(i) for i in (IMG, IMG2)] == [1, 1]
            assert [fleet.pool_size(i, egress_policy=PYPI) for i in (IMG, IMG2)] == [2, 2]
            fleet.set_pool_replicas(IMG, 3, egress_policy=PYPI)
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 3
            assert fleet.pool_size(IMG) == 1
            # A shrink of the policy pool leaves the pool without a policy.
            fleet.set_pool_replicas(IMG, 3)
            fleet.set_pool_replicas(IMG, 1, egress_policy=PYPI)
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 1
            assert fleet.pool_size(IMG) == 3
            fleet.set_pool_replicas(IMG, 3, egress_policy=PYPI)
            fleet.set_pool_replicas(IMG, 0)
            assert fleet.pool_size(IMG) == 0
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 3
            fleet.unwarm_image(IMG2, egress_policy=PYPI)
            assert fleet.pool_size(IMG2, egress_policy=PYPI) == 0
            assert fleet.pool_size(IMG2) == 1
            fleet.unwarm_image(IMG2)
            assert fleet.pool_size(IMG2) == 0
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 3
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl25_unwarm_of_a_mapped_image_keeps_other_policy_pools(fake_stack):
    # FL-25: an image mapped through image_templates has no rootfs image;
    # unwarm_image of one policy, or of none, leaves the other pool.
    client, _fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client, image_templates={MAPPED: "fixed-tmpl"})
        try:
            fleet.warm_image(MAPPED, 1)
            fleet.warm_image(MAPPED, 2, egress_policy=PYPI)
            fleet.warm_image(MAPPED, 1, egress_policy=GITHUB)
            fleet.unwarm_image(MAPPED)
            assert fleet.pool_size(MAPPED) == 0
            assert fleet.pool_size(MAPPED, egress_policy=PYPI) == 2
            assert fleet.pool_size(MAPPED, egress_policy=GITHUB) == 1
            fleet.unwarm_image(MAPPED, egress_policy=PYPI)
            assert fleet.pool_size(MAPPED, egress_policy=PYPI) == 0
            assert fleet.pool_size(MAPPED, egress_policy=GITHUB) == 1
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


def test_fl25_acquired_count_counts_per_policy():
    fleet = SandboxFleet(FleetConfig(backend="mock"))
    for t in (
        Task(id="n", image="img"),
        Task(id="p1", image="img", egress_policy=PYPI),
        Task(id="p2", image="img", egress_policy=PYPI_STORED),
        Task(id="d", image="img", egress_policy=EgressPolicy()),
    ):
        fleet.release(fleet.acquire(t))
    assert fleet.acquired_count("img") == 1
    assert fleet.acquired_count("img", egress_policy=PYPI) == 2
    assert fleet.acquired_count("img", egress_policy=EgressPolicy()) == 1
    assert fleet.acquired_count("img", egress_policy=GITHUB) == 0


class _PoolDriver(MockBackendDriver):
    """A mock whose pool_size reads per-pool counts that a test sets."""

    def __init__(self) -> None:
        super().__init__()
        self.ready: dict = {}

    def warm_pool(self, template_id, replicas, wait=True, run_id=None, rootfs_image=None,
                  egress_policy=None):
        pass

    def pool_size(self, template_id, rootfs_image=None, egress_policy=None):
        return self.ready.get(_egress_policy_key(egress_policy), 0)


def test_fl26_wait_pools_ready_waits_for_each_policy_pool():
    # FL-26: the wait returns early only when each pool holds its target.
    driver = _PoolDriver()
    fleet = SandboxFleet(driver=driver)
    fleet.warm_image("img", 2)
    fleet.warm_image("img", 1, egress_policy=PYPI)
    driver.ready = {None: 5}
    start = time.monotonic()
    got = fleet.wait_pools_ready(timeout_s=0.3, poll_s=0.05)
    assert time.monotonic() - start >= 0.3
    assert got["img"] == PoolReadiness(ready=2, target=3)
    driver.ready = {None: 2, _egress_policy_key(PYPI): 1}
    start = time.monotonic()
    got = fleet.wait_pools_ready(timeout_s=5, poll_s=0.05)
    assert time.monotonic() - start < 1
    assert got["img"] == PoolReadiness(ready=3, target=3) and got["img"].met


def test_fl26_short_policy_pool_is_not_met():
    # FL-26: the entry sums each pool's ready count capped at its target, so
    # a surplus in one pool does not hide a short one.
    driver = _PoolDriver()
    fleet = SandboxFleet(driver=driver)
    fleet.warm_image("img", 1)
    fleet.warm_image("img", 2, egress_policy=PYPI)
    driver.ready = {None: 4, _egress_policy_key(PYPI): 1}
    got = fleet.wait_pools_ready(timeout_s=0)
    assert got == {"img": PoolReadiness(ready=2, target=3)}
    assert not got["img"].met
    driver.ready = {None: None, _egress_policy_key(PYPI): 2}
    assert fleet.wait_pools_ready(timeout_s=0)["img"].ready is None


async def test_fl27_recycle_returns_to_the_pool_of_its_policy(fake_stack):
    # FL-27: SandboxFleet.recycle pools a warm-claimed and a cold-created
    # sandbox in the pool of the policy it was created with.
    client, _fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client)
        try:
            fleet.warm_image(IMG, 1, egress_policy=PYPI)
            warm = fleet.acquire(Task(id="w", image=IMG, egress_policy=PYPI))
            cold = fleet.acquire(Task(id="c", image=IMG, egress_policy=GITHUB))
            none = fleet.acquire(Task(id="n", image=IMG))
            assert warm.claim_source == "warm_pool" and cold.claim_source == "cold_create"
            fleet.recycle([warm, cold, none])
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 1
            assert fleet.pool_size(IMG, egress_policy=GITHUB) == 1
            assert fleet.pool_size(IMG) == 1
            again = fleet.acquire(Task(id="c2", image=IMG, egress_policy=GITHUB))
            assert again.sandbox_id == cold.sandbox_id
            fleet.release(again)
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl27_handle_recycle_returns_to_the_pool_of_its_policy(fake_stack):
    client, _fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client)
        try:
            fleet.warm_image(IMG, 1, egress_policy=PYPI)
            warm = fleet.acquire(Task(id="w", image=IMG, egress_policy=PYPI))
            cold = fleet.acquire(Task(id="c", image=IMG, egress_policy=EgressPolicy()))
            warm.recycle()
            cold.recycle()
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 1
            assert fleet.pool_size(IMG, egress_policy=EgressPolicy()) == 1
            assert fleet.pool_size(IMG) == 0
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl27_recycle_pools_by_the_key_of_the_create(fake_stack):
    # FL-27: the pool of a recycle is the key of the policy at create, also
    # when the caller changes a hostnames list of its policy object after.
    client, fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client)
        try:
            hosts = ["pypi.org", "github.com"]
            both = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=hosts)),))
            h = fleet.acquire(Task(id="a", image=IMG, egress_policy=both))
            hosts.remove("github.com")
            fleet.recycle(h)
            stored = fakes.environments.egress_policies[("ate-env", h.sandbox_id)]
            assert sorted(stored.rules[0].https.hostnames) == ["github.com", "pypi.org"]
            both_now = EgressPolicy(rules=(_https("pypi.org", "github.com"),))
            assert fleet.pool_size(IMG, egress_policy=both_now) == 1
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 0
            again = fleet.acquire(Task(id="p", image=IMG, egress_policy=PYPI))
            assert again.claim_source == "cold_create"
            assert again.sandbox_id != h.sandbox_id
            fleet.release(again)
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


@pytest.mark.parametrize("claim", ["cold_create", "warm_pool"])
async def test_fl27_recycle_pools_by_the_key_before_the_rpc(fake_stack, monkeypatch, claim):
    # FL-27: a hostnames list that the caller changes while the create or
    # the claim RPC runs does not change the pool of the recycle: the pool
    # is the key of the policy that the RPC sent.
    client, fakes = fake_stack
    hosts = ["pypi.org", "github.com"]
    both = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=hosts)),))
    method = "create" if claim == "cold_create" else "get"
    rpc = getattr(Client, method)
    changing = [False]

    async def _changes_the_list(self, *args, **kwargs):
        result = await rpc(self, *args, **kwargs)
        if changing[0] and "github.com" in hosts:
            hosts.remove("github.com")
        return result

    monkeypatch.setattr(Client, method, _changes_the_list)

    def _run() -> None:
        fleet = _fleet(client)
        try:
            if claim == "warm_pool":
                fleet.warm_image(IMG, 1, egress_policy=both)
            changing[0] = True
            h = fleet.acquire(Task(id="a", image=IMG, egress_policy=both))
            changing[0] = False
            assert h.claim_source == claim
            assert hosts == ["pypi.org"]
            fleet.recycle(h)
            stored = fakes.environments.egress_policies[("ate-env", h.sandbox_id)]
            assert sorted(stored.rules[0].https.hostnames) == ["github.com", "pypi.org"]
            both_now = EgressPolicy(rules=(_https("pypi.org", "github.com"),))
            assert fleet.pool_size(IMG, egress_policy=both_now) == 1
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 0
            again = fleet.acquire(Task(id="p", image=IMG, egress_policy=PYPI))
            assert again.claim_source == "cold_create"
            fleet.release(again)
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


def _recorded_phases(observer) -> list[str]:
    """The names of the phases ``observer`` records from now on."""
    names: list[str] = []
    record = observer.record_phase

    def _record(name, dur, **kw):
        names.append(name)
        record(name, dur, **kw)

    observer.record_phase = _record
    return names


async def test_fl28_recycle_deletes_a_sandbox_whose_policy_changed(fake_stack):
    # FL-28: SandboxFleet.recycle and SandboxHandle.recycle delete a sandbox
    # whose policy the handle changed, with or without a policy at create.
    client, fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client)
        try:
            a = fleet.acquire(Task(id="a", image=IMG, egress_policy=PYPI))
            b = fleet.acquire(Task(id="b", image=IMG))
            a.set_egress_policy(EgressPolicy())
            b.set_egress_policy(GITHUB)
            phases = _recorded_phases(fleet._obs)
            fleet.recycle(a)
            # The fleet records the delete as a release, not a recycle.
            assert "release" in phases and "recycle" not in phases
            b.recycle()
            for h in (a, b):
                assert ("ate-env", h.sandbox_id) not in fakes.environments.environments
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 0
            assert fleet.pool_size(IMG, egress_policy=EgressPolicy()) == 0
            assert fleet.pool_size(IMG) == 0
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl28_recycle_deletes_after_a_failed_set(fake_stack):
    # FL-28: a set that raised still counts.
    client, fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client)
        try:
            h = fleet.acquire(Task(id="a", image=IMG, egress_policy=PYPI))
            with pytest.raises(InvalidArgumentError):
                h.set_egress_policy(REFUSED)
            fleet.recycle(h)
            assert ("ate-env", h.sandbox_id) not in fakes.environments.environments
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 0
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl28_async_recycle_deletes_after_policy_change(fake_stack):
    # FL-28: AsyncSandboxFleet.recycle and SandboxHandle.recycle_async after
    # set_egress_policy_async delete, also after a set that raised.
    client, fakes = fake_stack
    fleet = AsyncSandboxFleet(FleetConfig(backend="substrate", endpoint=client.endpoint))
    try:
        a = await fleet.acquire(Task(id="a", image=IMG, egress_policy=PYPI))
        b = await fleet.acquire(Task(id="b", image=IMG, egress_policy=PYPI))
        await a.set_egress_policy_async(GITHUB)
        with pytest.raises(InvalidArgumentError):
            await b.set_egress_policy_async(REFUSED)
        phases = _recorded_phases(fleet.observer)
        await fleet.recycle(a)
        # The fleet records the delete as a release, not a recycle.
        assert "release" in phases and "recycle" not in phases
        await b.recycle_async()
        for h in (a, b):
            assert ("ate-env", h.sandbox_id) not in fakes.environments.environments
        assert fleet.pool_size(IMG, egress_policy=PYPI) == 0
        assert fleet.pool_size(IMG, egress_policy=GITHUB) == 0
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl29_refused_policy_fails_the_acquire(fake_stack):
    # FL-29: an InvalidArgumentError on a create with a policy raises
    # SandboxStartError after one create call and hands out nothing.
    client, fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client)
        try:
            before = fakes.environments.call_log.count("create")
            with pytest.raises(SandboxStartError) as err:
                fleet.acquire(Task(id="r", image=IMG, egress_policy=REFUSED))
            assert isinstance(err.value.__cause__, InvalidArgumentError)
            assert fakes.environments.call_log.count("create") - before == 1
            assert fakes.environments.environments == {}
            assert fleet._active_handles == {}
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl29_refused_policy_fails_the_warm_fill(fake_stack):
    client, fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client)
        try:
            before = fakes.environments.call_log.count("create")
            with pytest.raises(SandboxStartError) as err:
                fleet.warm_image(IMG, 20, egress_policy=REFUSED)
            assert isinstance(err.value.__cause__, InvalidArgumentError)
            # The creates that had not started when the server refused the
            # first do not start; up to 16 run at once.
            assert fakes.environments.call_log.count("create") - before <= 16
            assert fleet.pool_size(IMG, egress_policy=REFUSED) == 0
            assert fakes.environments.environments == {}
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl27_recycle_returns_to_the_pool_of_the_fleet_default(fake_stack):
    # FL-27: SandboxFleet.recycle and SandboxHandle.recycle pool a sandbox
    # created with the fleet's default policy in that policy's pool, for a
    # warm-claimed and a cold-created one.
    client, _fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client, egress_policy=PYPI)
        try:
            fleet.warm_image(IMG, 1)
            warm = fleet.acquire(Task(id="w", image=IMG))
            cold = fleet.acquire(Task(id="c", image=IMG))
            assert warm.claim_source == "warm_pool" and cold.claim_source == "cold_create"
            fleet.recycle(warm)
            cold.recycle()
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 2
            again = fleet.acquire(Task(id="p", image=IMG, egress_policy=PYPI_STORED))
            assert again.claim_source == "warm_pool"
            fleet.release(again)
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl31_fleet_default_applies_to_tasks_without_policy(fake_stack):
    # FL-31: with FleetConfig.egress_policy, a task without a policy is
    # created with the fleet's policy and claims from its pool, and the warm
    # and pool calls without egress_policy act on that pool.
    client, fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client, egress_policy=PYPI)
        try:
            fleet.warm_image(IMG, 2)
            warm = [k for k in fakes.environments.environments if k[1].startswith("warm-")]
            assert len(warm) == 2
            for key in warm:
                assert fakes.environments.egress_policies[key] == _egress_policy_to_pb(
                    PYPI_STORED
                )
            assert fleet.pool_size(IMG) == 2
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 2
            claimed = fleet.acquire(Task(id="w", image=IMG))
            assert claimed.claim_source == "warm_pool"
            fleet.set_pool_replicas(IMG, 0)
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 0
            cold = fleet.acquire(Task(id="c", image=IMG))
            assert cold.claim_source == "cold_create"
            assert fakes.environments.last_create_request.egress_policy == _egress_policy_to_pb(
                PYPI_STORED
            )
            assert fleet.acquired_count(IMG) == 2
            assert fleet.acquired_count(IMG, egress_policy=PYPI) == 2
            fleet.warm_images([IMG], replicas=1)
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 1
            fleet.unwarm_image(IMG)
            assert fleet.pool_size(IMG, egress_policy=PYPI) == 0
            fleet.release([claimed, cold])
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


def test_fl31_explicit_none_is_the_fleet_default():
    # FL-31: an explicit egress_policy=None (as LookaheadWarmer passes) is the
    # fleet's policy on set_pool_replicas, unwarm_image, pool_size and
    # acquired_count, and an acquire of a task without a policy counts there.
    seen = []

    class Recording(MockBackendDriver):
        def resize_pool(self, template_id, replicas, wait=True, rootfs_image=None, **kw):
            seen.append(("resize", _egress_policy_key(kw.get("egress_policy"))))
            return super().resize_pool(template_id, replicas, wait=wait, rootfs_image=rootfs_image,
                                       **kw)

        def unwarm_pool(self, template_id, rootfs_image=None, **kw):
            seen.append(("unwarm", _egress_policy_key(kw.get("egress_policy"))))
            return super().unwarm_pool(template_id, rootfs_image=rootfs_image, **kw)

        def pool_size(self, template_id, rootfs_image=None, **kw):
            seen.append(("size", _egress_policy_key(kw.get("egress_policy"))))
            return super().pool_size(template_id, rootfs_image=rootfs_image, **kw)

    fleet = SandboxFleet(FleetConfig(backend="mock", egress_policy=PYPI), driver=Recording())
    fleet.release(fleet.acquire(Task(id="t", image="img")))
    fleet.set_pool_replicas("img", 2, egress_policy=None)
    fleet.pool_size("img", egress_policy=None)
    fleet.unwarm_image("img", egress_policy=None)
    assert seen == [("resize", PYPI_STORED), ("size", PYPI_STORED), ("unwarm", PYPI_STORED)]
    assert fleet.acquired_count("img", egress_policy=None) == 1
    assert fleet.acquired_count("img", egress_policy=PYPI) == 1


def test_fl31_plan_and_windows_use_the_fleet_default(monkeypatch):
    # FL-31: plan() counts a task without a policy in the pool of the fleet's
    # policy, with the tasks whose own policy equals it, and for_image
    # without egress_policy returns that entry. A strategy's window warms
    # and drains that one pool.
    fleet = SandboxFleet(
        FleetConfig(backend="mock", strategy="sliding", batch_size=2, egress_policy=PYPI),
        driver=MockBackendDriver(),
    )
    fleet.load_tasks([
        Task(id="a0", image="img-a"),
        Task(id="a1", image="img-a", egress_policy=PYPI_STORED),
        Task(id="g0", image="img-g", egress_policy=GITHUB),
    ])
    plan = fleet.plan()
    got = {(e.image, _egress_policy_key(e.egress_policy), e.tasks) for e in plan.entries}
    assert got == {("img-a", PYPI_STORED, 2), ("img-g", GITHUB_STORED, 1)}
    assert plan.for_image("img-a").tasks == 2
    assert plan.for_image("img-a", egress_policy=PYPI).tasks == 2
    assert plan.for_image("img-g") is None
    fleet.add_tasks([Task(id="a2", image="img-a")])
    assert fleet.plan().for_image("img-a").tasks == 3
    assert all(e.egress_policy is not None for e in fleet.plan().entries)
    warmed, drained = [], []
    warm_images, unwarm_image = fleet.warm_images, fleet.unwarm_image

    def _warm(images, **kw):
        warmed.append((tuple(images), _egress_policy_key(kw.get("egress_policy"))))
        warm_images(images, **kw)

    def _unwarm(image, **kw):
        drained.append((image, _egress_policy_key(kw.get("egress_policy"))))
        unwarm_image(image, **kw)

    monkeypatch.setattr(fleet, "warm_images", _warm)
    monkeypatch.setattr(fleet, "unwarm_image", _unwarm)
    fleet.run(lambda task, handle: None, concurrency=2)
    assert warmed == [(("img-a",), PYPI_STORED), (("img-g",), GITHUB_STORED)]
    assert drained == [("img-a", PYPI_STORED), ("img-g", GITHUB_STORED)]


def test_fl31_fleet_config_checks_the_policy():
    # FL-31: FleetConfig keeps the canonical form of its policy, so a later
    # change to the caller's list does not reach the fleet, and refuses a
    # value that is not an EgressPolicy or a rule with two protocols.
    assert FleetConfig().egress_policy is None
    hosts = ["pypi.org"]
    cfg = FleetConfig(egress_policy=EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=hosts)),)))
    hosts.append("github.com")
    assert cfg.egress_policy == PYPI_STORED
    assert FleetConfig.from_dict(cfg.to_dict()).egress_policy == PYPI_STORED
    with pytest.raises(ValidationError, match="egress_policy"):
        FleetConfig(egress_policy=["pypi.org"])
    with pytest.raises(ValidationError, match="egress_policy"):
        FleetConfig(egress_policy={"rules": [{"https": {"hosts": ["pypi.org"]}}]})
    with pytest.raises(ValidationError, match="egress_policy"):
        FleetConfig(egress_policy=EgressPolicy(rules=["x"]))
    with pytest.raises(ValidationError, match="egress_policy"):
        FleetConfig(egress_policy=EgressPolicy(rules=None))
    two = EgressRule(http=HttpRule(hostnames=("a.example",)), https=HttpsRule(hostnames=("a.example",)))
    with pytest.raises(ValidationError, match="egress_policy"):
        FleetConfig(egress_policy=EgressPolicy(rules=(two,)))


def test_fl31_fleet_config_policy_round_trips_through_json():
    # FL-31: to_dict() writes the policy as the protobuf JSON of an
    # EgressPolicy (the format of --default-egress-policy-file), and a dict
    # in that format, camelCase names included, reads back to the policy. A
    # deny-all policy stays apart from no policy.
    both = EgressPolicy(rules=(
        _http("github.com"),
        EgressRule(tls_passthrough=TlsPassthroughRule(hostnames=("*.example.com",),
                                                      ports=Ports(numbers=(8443,)))),
    ))
    cfg = FleetConfig(egress_policy=both)
    data = json.loads(json.dumps(cfg.to_dict()))
    assert data["egress_policy"] == {"rules": [
        {"http": {"hostnames": ["github.com"], "ports": {"numbers": [80]}}},
        {"tls_passthrough": {"hostnames": ["*.example.com"], "ports": {"numbers": [8443]}}},
    ]}
    assert FleetConfig.from_dict(data) == cfg
    camel = {"rules": [{"tlsPassthrough": {"hostnames": ["*.example.com"], "ports": {"numbers": [8443]}}},
                       {"http": {"hostnames": ["github.com"]}}]}
    assert FleetConfig(egress_policy=camel) == cfg
    deny = FleetConfig(egress_policy=EgressPolicy())
    assert deny.to_dict()["egress_policy"] == {}
    assert FleetConfig.from_dict(deny.to_dict()).egress_policy == EgressPolicy()
    assert FleetConfig().to_dict()["egress_policy"] is None


async def test_fl31_task_policy_overrides_fleet_default(fake_stack):
    # FL-31: a task's own policy, deny-all included, takes precedence over
    # the fleet's: its create sends that policy, past a warm sandbox of the
    # fleet's policy, and counts in that policy's pool.
    client, fakes = fake_stack

    def _run() -> None:
        fleet = _fleet(client, egress_policy=PYPI)
        try:
            fleet.warm_image(IMG, 1)
            gh = fleet.acquire(Task(id="g", image=IMG, egress_policy=GITHUB))
            assert gh.claim_source == "cold_create"
            assert fakes.environments.last_create_request.egress_policy == _egress_policy_to_pb(GITHUB)
            deny = fleet.acquire(Task(id="d", image=IMG, egress_policy=EgressPolicy()))
            assert deny.claim_source == "cold_create"
            req = fakes.environments.last_create_request
            assert req.HasField("egress_policy") and len(req.egress_policy.rules) == 0
            assert fleet.pool_size(IMG) == 1
            assert fleet.acquired_count(IMG) == 0
            assert fleet.acquired_count(IMG, egress_policy=GITHUB) == 1
            assert fleet.acquired_count(IMG, egress_policy=EgressPolicy()) == 1
            fleet.release([gh, deny])
        finally:
            fleet.close()

    await asyncio.to_thread(_run)
