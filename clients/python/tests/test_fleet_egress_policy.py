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

"""Per-task egress policies in SandboxFleet: FL-20 and FL-21 of docs/plans/fleet-sdk."""

from __future__ import annotations

import asyncio

import pytest

from ate_env_rl import FleetConfig, SandboxFleet
from ate_env_rl.backend.mock import MockBackendDriver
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


def _https(*hosts: str, ports: tuple[int, ...] | None = None) -> EgressRule:
    return EgressRule(
        https=HttpsRule(hostnames=hosts, ports=None if ports is None else Ports(numbers=ports))
    )


def _http(*hosts: str, ports: tuple[int, ...] | None = None) -> EgressRule:
    return EgressRule(
        http=HttpRule(hostnames=hosts, ports=None if ports is None else Ports(numbers=ports))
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
