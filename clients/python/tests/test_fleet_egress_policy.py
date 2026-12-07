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
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.errors import InvalidArgumentError, NotFoundError
from ate_env_rl.runtime.mock import MockRuntimeHook
from ate_env_rl.runtime.substrate_env_client import SubstrateEnvClientRuntime
from ate_env_rl.types import (
    EgressPolicy,
    EgressRule,
    HttpRule,
    HttpsRule,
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
    # FL-20: the create of a task with a policy carries it. The task is
    # cold-created even when the image's warm pool holds a sandbox, since the
    # pool's sandboxes were created without a policy, and a recycle deletes
    # its sandbox instead of pooling it.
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
            assert ("ate-env", sb.sandbox_id) not in fakes.environments.environments
            assert fleet.pool_size(IMG) == 1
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
