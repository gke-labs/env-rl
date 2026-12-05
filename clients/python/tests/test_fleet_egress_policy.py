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

import pytest

from ate_env_rl import (
    EgressPolicy,
    EgressRule,
    FleetConfig,
    HttpRule,
    HttpsRule,
    Ports,
    SandboxFleet,
    SandboxHandle,
    Task,
)
from ate_env_rl._gen.ateenv.v1alpha import env_pb2
from ate_env_rl.errors import InvalidArgumentError, NotFoundError
from ate_env_rl.runtime.substrate_env_client import SubstrateEnvClientRuntime

PYPI = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
PYPI_STORED = EgressPolicy(
    rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",), ports=Ports(numbers=(443,)))),)
)
GITHUB = EgressPolicy(rules=(EgressRule(http=HttpRule(hostnames=("github.com",))),))
GITHUB_STORED = EgressPolicy(
    rules=(EgressRule(http=HttpRule(hostnames=("github.com",), ports=Ports(numbers=(80,)))),)
)
REFUSED = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("PyPI.org",))),))


def _handle(env_id: str, runtime) -> SandboxHandle:
    return SandboxHandle(
        sandbox_id=env_id,
        endpoint="",
        task=Task(id="t", image="img"),
        run_id="r1",
        backend=None,
        runtime=runtime,
    )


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

        assert await asyncio.to_thread(h.set_egress_policy, PYPI) == PYPI_STORED
        assert await asyncio.to_thread(h.get_egress_policy) == PYPI_STORED
        assert await client.get_egress_policy("dev1") == PYPI_STORED
        assert ("ate-env", "other") not in fakes.environments.egress_policies

        assert await asyncio.to_thread(h.set_egress_policy, EgressPolicy()) == EgressPolicy()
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
    assert await h.set_egress_policy_async(GITHUB) == GITHUB_STORED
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
