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

"""The async class against the fake ate-env-api.

``AsyncSandbox`` awaits the same coroutines that ``Sandbox`` runs on its
background loop (test_sandbox.py covers them); these tests cover what differs:
the methods are awaited in both forms, on the loop of the caller, and a
cancellation cleans up.
"""

from __future__ import annotations

import asyncio
import datetime
import warnings

import grpc
import pytest
from ate_env_rl import EgressPolicy, EnvironmentStatus
from e2b import (
    ALL_TRAFFIC,
    AsyncSandboxPaginator,
    InvalidArgumentException,
    NotFoundException,
    SandboxException,
    SandboxNotFoundException,
    SandboxQuery,
    SandboxState,
    TimeoutException,
)

from ate_env_e2b import AsyncSandbox, TimeoutNotEnforcedWarning, _core

from .conftest import Ate

REFUSED = r"is not supported on ate-env; see integrations/e2b/README\.md"


@pytest.mark.asyncio
async def test_the_lifecycle_in_both_forms(ate: Ate):
    sandbox = await AsyncSandbox.create(sandbox_url=ate.url, envs={"A": "1"})
    env_id = sandbox.sandbox_id
    assert ate.state.creates == [(env_id, "ate-env", "e2b-base", "")]
    assert ate.state.inits[env_id] == [{"envVars": {"A": "1"}}]
    assert await sandbox.is_running() is True
    assert (await sandbox.get_info()).state is SandboxState.RUNNING

    assert await sandbox.pause() is True
    assert await sandbox.beta_pause() is False
    assert await AsyncSandbox.pause(env_id, sandbox_url=ate.url) is False
    assert await sandbox.is_running() is False
    assert (await AsyncSandbox.get_info(env_id, sandbox_url=ate.url)).state is SandboxState.PAUSED

    other = await AsyncSandbox.connect(env_id, sandbox_url=ate.url)
    assert other is not sandbox and isinstance(other, AsyncSandbox)
    assert ate.state.status(env_id) is EnvironmentStatus.RUNNING
    assert await sandbox.connect() is sandbox

    assert await AsyncSandbox.kill(env_id, sandbox_url=ate.url) is True
    assert await sandbox.kill() is False
    with pytest.raises(SandboxNotFoundException):
        await sandbox.get_info()
    # The SDK's own async data plane, through the same proxy headers.
    with pytest.raises(NotFoundException, match="was not found"):
        await sandbox.commands.run("true")


@pytest.mark.asyncio
async def test_the_async_with_block_deletes_the_environment(ate: Ate):
    async with await AsyncSandbox.create(sandbox_url=ate.url) as sandbox:
        assert sandbox.sandbox_id in ate.state.envs
    assert ate.state.envs == {}


@pytest.mark.asyncio
async def test_refusals_and_the_timeout_warning(ate: Ate):
    ate.state.features = ["rootfs_image", "egress_policy", "egress_policy_wait"]
    _core._features.clear()
    with pytest.raises(SandboxException, match=rf"create\(lifecycle=\.\.\.\) {REFUSED}"):
        await AsyncSandbox.create(sandbox_url=ate.url, lifecycle={})
    with pytest.raises(SandboxException, match=rf"Sandbox.download_url {REFUSED}"):
        await AsyncSandbox.download_url("e2b-0123456789ab", "/tmp/a")
    assert ate.state.creates == []
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        sandbox = await AsyncSandbox.create(sandbox_url=ate.url, timeout=60)
        await sandbox.connect(timeout=60)
        await sandbox.set_timeout(60)
    assert [w.category for w in caught] == [TimeoutNotEnforcedWarning] * 3
    assert {w.filename for w in caught} == {__file__}
    with pytest.raises(SandboxException, match=rf"connect\(on_resume='reboot'\) {REFUSED}"):
        await sandbox.connect(on_resume="reboot")


@pytest.mark.asyncio
async def test_e2b38_to_e2b44_the_network_of_an_async_create(ate: Ate, monkeypatch):
    """E2B-38 to E2B-44 with AsyncSandbox: the mapping of test_network.py."""
    await AsyncSandbox.create(sandbox_url=ate.url)
    await AsyncSandbox.create(sandbox_url=ate.url, allow_internet_access=False)
    await AsyncSandbox.create(
        sandbox_url=ate.url,
        network={"allow_out": ["A.example"], "deny_out": lambda ctx: [ctx.all_traffic]},
    )
    default, deny_all, hosts = ate.state.egress_policies
    assert default is None and deny_all == EgressPolicy()
    assert [r.http.hostnames if r.http else r.tls_passthrough.hostnames for r in hosts.rules] == [
        ("a.example",),
        ("a.example",),
    ]
    with pytest.raises(SandboxException, match="allow_out without deny_out"):
        await AsyncSandbox.create(sandbox_url=ate.url, network={"allow_out": ["a.example"]})
    with pytest.raises(SandboxException, match="'default_egress_policy'"):
        await AsyncSandbox.create(sandbox_url=ate.url, allow_internet_access=True)
    monkeypatch.setenv("SUBSTRATE_ENV_E2B_INTERNET_ACCESS", "allow-all")
    await AsyncSandbox.create(sandbox_url=ate.url, allow_internet_access=True)
    assert ate.state.egress_policies[-1].rules[0].http.hostnames == ("*",)
    ate.state.features = ["rootfs_image"]
    _core._features.clear()
    with pytest.raises(SandboxException, match="does not list the feature 'egress_policy'"):
        await AsyncSandbox.create(sandbox_url=ate.url, allow_internet_access=False)
    assert len(ate.state.creates) == 4


@pytest.mark.asyncio
async def test_e2b46_to_e2b50_update_network_of_an_async_sandbox(ate: Ate, monkeypatch):
    """E2B-46 to E2B-48 and E2B-50 with AsyncSandbox: the mapping of test_network.py."""
    sandbox = await AsyncSandbox.create(sandbox_url=ate.url)
    assert await sandbox.update_network({"allow_internet_access": False}) is None
    network = {"deny_out": [ALL_TRAFFIC], "allow_out": ["A.example"]}
    assert await AsyncSandbox.update_network(sandbox.sandbox_id, network) is None
    (_, _, deny_all, wait, _), (env_id, _, hosts, _, _) = ate.state.policy_sets
    assert (deny_all, wait, env_id) == (EgressPolicy(), True, sandbox.sandbox_id)
    assert [r.http.hostnames if r.http else r.tls_passthrough.hostnames for r in hosts.rules] == [
        ("a.example",),
        ("a.example",),
    ]
    with pytest.raises(SandboxException, match="allow_out without deny_out"):
        await sandbox.update_network({"allow_out": ["a.example"]})
    with pytest.raises(SandboxException, match="SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all"):
        await sandbox.update_network({})
    # The class form reads the setting at the call, the instance form at its create.
    monkeypatch.setenv("SUBSTRATE_ENV_E2B_INTERNET_ACCESS", "allow-all")
    await AsyncSandbox.update_network(sandbox.sandbox_id, {"allow_internet_access": True})
    assert ate.state.policy_sets[-1][2].rules[0].http.hostnames == ("*",)
    ate.state.policy_set_error = (grpc.StatusCode.DEADLINE_EXCEEDED, "the egress policy is written, but")
    with pytest.raises(TimeoutException, match="is written"):
        await sandbox.update_network({"allow_internet_access": False})
    ate.state.policy_set_error = None
    with pytest.raises(SandboxNotFoundException):
        await AsyncSandbox.update_network("e2b-gone", {"allow_internet_access": False})
    ate.state.features = ["egress_policy"]
    _core._features.clear()
    with pytest.raises(SandboxException, match="'egress_policy_wait'"):
        await sandbox.update_network({"allow_internet_access": False})
    assert len(ate.state.policy_sets) == 5


@pytest.mark.asyncio
async def test_a_failed_create_and_a_cancelled_create_delete_the_environment(ate: Ate):
    ate.state.image_user = (1000, "node")
    with pytest.raises(SandboxException, match=r"runs as user 1000 \(node\), not as root"):
        await AsyncSandbox.create(sandbox_url=ate.url)
    assert len(ate.state.creates) == 1 and ate.state.envs == {}

    ate.state.image_user = (0, "root")
    ate.state.delays["CreateEnvironment"] = 1.0
    task = asyncio.ensure_future(AsyncSandbox.create(sandbox_url=ate.url))
    await asyncio.sleep(0.3)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    # The task ended only after the create had ended and the delete was sent.
    assert len(ate.state.creates) == 2 and ate.state.envs == {}
    assert ate.state.deletes[-1] == ate.state.creates[-1][0]


@pytest.mark.asyncio
async def test_an_option_the_sdk_refuses_raises_in_each_form(ate: Ate):
    sandbox = await AsyncSandbox.create(sandbox_url=ate.url)
    opts = {"http_version": "3"}
    for call in (
        lambda: AsyncSandbox.create(sandbox_url=ate.url, **opts),
        lambda: sandbox.get_info(**opts),
        lambda: sandbox.connect(**opts),
        lambda: sandbox.pause(**opts),
        lambda: sandbox.kill(**opts),
        lambda: AsyncSandbox.kill(sandbox.sandbox_id, sandbox_url=ate.url, **opts),
    ):
        with pytest.raises(InvalidArgumentException, match="http_version"):
            await call()
    assert len(ate.state.creates) == 1 and ate.state.deletes == []
    assert await sandbox.kill() is True


@pytest.mark.asyncio
async def test_a_slow_init_ends_at_the_request_timeout_as_a_timeout(ate: Ate, monkeypatch):
    monkeypatch.setattr(_core, "HEALTH_TIMEOUT_S", 0.2)
    ate.state.delays["/init"] = 3
    loop = asyncio.get_running_loop()
    start = loop.time()
    with pytest.raises(TimeoutException, match=r"the create of .* within 1s \(request_timeout"):
        await AsyncSandbox.create(sandbox_url=ate.url, envs={"A": "1"}, request_timeout=1)
    assert 0.9 < loop.time() - start < 2.5
    assert ate.state.envs == {}


@pytest.mark.asyncio
async def test_request_timeout_bounds_a_call(ate: Ate):
    sandbox = await AsyncSandbox.create(sandbox_url=ate.url)
    ate.state.delays["GetEnvironment"] = 3
    loop = asyncio.get_running_loop()
    start = loop.time()
    with pytest.raises(TimeoutException, match=r"within 0.3s \(request_timeout"):
        await sandbox.is_running(request_timeout=0.3)
    assert loop.time() - start < 1.5


def test_each_event_loop_gets_its_own_client(ate: Ate):
    async def lifecycle() -> bool:
        sandbox = await AsyncSandbox.create(sandbox_url=ate.url)
        return await sandbox.is_running() and await sandbox.kill()

    # A gRPC channel belongs to the loop that made it: a second asyncio.run
    # would fail on the channel of the first.
    assert asyncio.run(lifecycle()) is True
    assert asyncio.run(lifecycle()) is True
    assert ate.state.envs == {}


@pytest.mark.asyncio
async def test_group_m_metadata_and_list_for_async_sandbox(ate: Ate):
    """E2B-66, E2B-67, E2B-70 to E2B-75, E2B-78, and E2B-79 with AsyncSandbox."""
    # create(metadata=...) + get_info stripping internal prefix + class form.
    s1 = await AsyncSandbox.create(sandbox_url=ate.url, metadata={"run": "r1", "stage": "eval"})
    s2 = await AsyncSandbox.create(sandbox_url=ate.url, metadata={"run": "r1", "stage": "train"})
    ate.state.envs[s1.sandbox_id]["labels"]["ate-env.dev/e2b-timeout"] = "600"
    assert (await s1.get_info()).metadata == {"run": "r1", "stage": "eval"}
    assert (await AsyncSandbox.get_info(s1.sandbox_id, sandbox_url=ate.url)).metadata == {
        "run": "r1",
        "stage": "eval",
    }
    await s2.pause()

    # AsyncSandbox.list is a synchronous classmethod making no RPC until next_items().
    pag = AsyncSandbox.list(
        query=SandboxQuery(metadata={"run": "r1"}, state=[SandboxState.PAUSED]),
        limit=1,
        request_timeout=5,
    )
    assert isinstance(pag, AsyncSandboxPaginator)
    assert pag.has_next is True and pag.next_token is None and ate.state.list_requests == []

    seen = []
    for _ in range(10):
        if not pag.has_next:
            break
        seen.extend(await pag.next_items())
    else:
        pytest.fail("paginator exceeded max pages")
    assert [info.sandbox_id for info in seen] == [s2.sandbox_id]
    assert seen[0].metadata == {"run": "r1", "stage": "train"}
    assert seen[0].state is SandboxState.PAUSED
    with pytest.raises(Exception, match="No more items to fetch"):
        await pag.next_items()

    # Failed next_items preserves has_next / next_token and mutable attributes re-validate.
    p_err = AsyncSandbox.list(limit=1)
    first = await p_err.next_items()
    assert len(first) == 1 and p_err.has_next is True
    saved_tok = p_err.next_token
    ate.state.fail_next_list = (grpc.StatusCode.DEADLINE_EXCEEDED, "boom")
    with pytest.raises(TimeoutException):
        await p_err.next_items(request_timeout=2)
    assert p_err.has_next is True and p_err.next_token == saved_tok
    p_err.order = "asc"
    with pytest.raises(SandboxException, match=r"list\(order='asc'\)"):
        await p_err.next_items()


@pytest.mark.asyncio
async def test_group_t_timeout_for_async_sandbox(ate: Ate, monkeypatch):
    """E2B-51 to E2B-63 with AsyncSandbox: create, set_timeout, pause, restore, connect, get_info."""
    # E2B-51 & E2B-61 (epoch fallback): create() without timeout skips GetServerInfo and sets no deadline.
    s0 = await AsyncSandbox.create(sandbox_url=ate.url)
    assert ate.state.server_info_calls == 0
    ate.state.envs[s0.sandbox_id]["create_time"] = None
    info0 = await s0.get_info()
    assert info0.started_at == datetime.datetime.fromtimestamp(0, datetime.UTC)
    assert info0.end_at == datetime.datetime.max.replace(tzinfo=datetime.UTC)

    # E2B-52 (late expiry hint in AsyncSandbox).
    now_t = [100.0]
    with monkeypatch.context() as mp:
        mp.setattr(_core, "_monotonic", lambda: now_t[0])
        ate.state.on_proxy = lambda _m, path, eid: (
            (now_t.__setitem__(0, now_t[0] + 12.0), ate.state.envs.pop(eid, None))
            if path == "/health"
            else None
        )
        with pytest.raises(SandboxNotFoundException, match=r"timeout of 10 s counts from the create"):
            await AsyncSandbox.create(sandbox_url=ate.url, timeout=10)
    ate.state.on_proxy = None

    # E2B-52, E2B-61: create(timeout=T) sends time_to_live and get_info reports both times.
    s1 = await AsyncSandbox.create(sandbox_url=ate.url, timeout=600)
    info1 = await s1.get_info()
    assert info1.end_at == info1.started_at + datetime.timedelta(seconds=600)

    # E2B-53: set_timeout in instance and class form.
    assert await s1.set_timeout(120) is None
    assert await AsyncSandbox.set_timeout(s1.sandbox_id, 240, sandbox_url=ate.url) is None

    # E2B-54, E2B-58: pause removes deadline then suspends; already paused also removes; connect restores T.
    assert await s1.pause() is True
    assert ate.state.envs[s1.sandbox_id]["expire_time"] is None
    assert await s1.set_timeout(90) is None
    assert await s1.pause() is False
    assert ate.state.envs[s1.sandbox_id]["expire_time"] is None
    await s1.connect()
    assert ate.state.ttl_sets[-1] == (s1.sandbox_id, "ate-env", 600.0)

    # E2B-55: failed suspend restores remaining time.
    ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "async suspend boom"))
    with pytest.raises(SandboxException, match="async suspend boom"):
        await s1.pause()
    assert ate.state.envs[s1.sandbox_id]["expire_time"] is not None

    # E2B-56, E2B-57, E2B-59, E2B-60: paused connect(timeout=T2), running extend-only, class connect().
    assert await s1.pause() is True
    await s1.set_timeout(30)
    await s1.connect(timeout=180)
    assert ate.state.envs[s1.sandbox_id]["expire_time"] is not None
    ttl_before = len(ate.state.ttl_sets)
    await s1.connect(timeout=60)  # running: shorter does not shorten
    assert len(ate.state.ttl_sets) == ttl_before
    other = await AsyncSandbox.connect(s1.sandbox_id, sandbox_url=ate.url)
    assert ate.state.ttl_sets[-1] == (other.sandbox_id, "ate-env", 300.0)

    # E2B-62: invalid timeout refused before RPC.
    with pytest.raises(InvalidArgumentException):
        await AsyncSandbox.create(sandbox_url=ate.url, timeout=0)
    with pytest.raises(InvalidArgumentException):
        await s1.set_timeout(None)
