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

"""Harbor network modes as egress policies, on the create and after start (HB-31 to HB-45)."""

from __future__ import annotations

import asyncio
import time

import grpc
import pytest
from ate_env_rl import (
    EgressPolicy,
    EgressRule,
    HttpRule,
    Ports,
    RpcError,
    TlsPassthroughRule,
)
from harbor.models.task.config import EnvironmentConfig, NetworkMode, NetworkPolicy
from harbor.models.trial.config import AgentConfig, TaskConfig, TrialConfig
from harbor.models.trial.config import EnvironmentConfig as TrialEnvironmentConfig
from harbor.trial.trial import Trial

from ate_env_harbor import AteEnvEnvironment

DENY_ALL = EgressPolicy()


def allowlist(*hosts: str) -> NetworkPolicy:
    return NetworkPolicy(network_mode=NetworkMode.ALLOWLIST, allowed_hosts=list(hosts))


def web_rules(*chunks: tuple[str, ...]) -> EgressPolicy:
    """tls_passthrough on 443, then http on 80, one rule per chunk each."""
    return EgressPolicy(
        rules=tuple(
            EgressRule(tls_passthrough=TlsPassthroughRule(hostnames=c, ports=Ports(numbers=(443,))))
            for c in chunks
        )
        + tuple(EgressRule(http=HttpRule(hostnames=c, ports=Ports(numbers=(80,)))) for c in chunks)
    )


NO_NETWORK = NetworkPolicy(network_mode=NetworkMode.NO_NETWORK)
PUBLIC = NetworkPolicy(network_mode=NetworkMode.PUBLIC)
ALLOW_ALL = web_rules(("*",))
# A server with egress policies and without a default one (before #102).
NO_DEFAULT = ["rootfs_image", "pty", "egress_policy"]
# A server with a default policy, the wait and CheckEnvironmentEgress (#114).
WAIT = ["rootfs_image", "pty", "egress_policy", "default_egress_policy", "egress_policy_wait"]


def trial_config(fake, task_dir, tmp_path) -> TrialConfig:
    """Harbor's trial of the task with oracle on this provider and the fake."""
    return TrialConfig(
        task=TaskConfig(path=task_dir),
        trials_dir=tmp_path / "trials",
        agent=AgentConfig(name="oracle"),
        environment=TrialEnvironmentConfig(
            import_path="ate_env_harbor:AteEnvEnvironment",
            kwargs={"api_url": fake.addr, "build": "none"},
        ),
    )


def test_capabilities_declare_create_time_network_modes(fake, make_env):
    """HB-31: hostnames, exact and wildcard; no IP or CIDR entries; static."""
    caps = make_env().capabilities
    assert caps.disable_internet and caps.network_allowlist
    assert caps.network_allowlist_hostnames and caps.network_allowlist_wildcard_hostnames
    assert not caps.network_allowlist_ipv4_addresses and not caps.network_allowlist_ipv6_addresses
    assert not caps.network_allowlist_ipv4_cidrs and not caps.network_allowlist_ipv6_cidrs
    assert not caps.dynamic_network_policy


@pytest.mark.parametrize(
    "entry, label",
    [
        ("192.0.2.1", "IPv4 addresses"),
        ("2001:db8::1", "IPv6 addresses"),
        ("192.0.2.0/24", "IPv4 CIDR ranges"),
        ("2001:db8::/32", "IPv6 CIDR ranges"),
    ],
)
def test_allowlist_with_an_ip_or_cidr_entry_is_refused_before_start(fake, make_env, entry, label):
    """HB-31: Harbor's own check refuses the entry type when it constructs the environment."""
    with pytest.raises(ValueError, match=f"allowlist' with {label} is not supported"):
        make_env(network_policy=allowlist("example.com", entry))
    assert fake.state.creates == []


async def test_no_network_creates_with_a_deny_all_policy(fake, make_env):
    """HB-32: each create of start, the class template's and the fallback's, denies all egress."""
    fake.state.missing_templates = {"harbor-c1-m512"}
    env = make_env(network_policy=NO_NETWORK)
    await env.start(force_build=False)
    try:
        assert [c["template"] for c in fake.state.creates] == ["harbor-c1-m512", "default-template"]
        assert [c["egress_policy"] for c in fake.state.creates] == [DENY_ALL, DENY_ALL]
    finally:
        await env.stop(delete=True)


async def test_allowlist_maps_to_tls_passthrough_on_443_and_http_on_80(fake, make_env):
    """HB-33: exact and wildcard hostnames, on each create of start."""
    fake.state.missing_templates = {"harbor-c1-m512"}
    env = make_env(network_policy=allowlist("pypi.org", "*.pythonhosted.org", "deb.debian.org"))
    await env.start(force_build=False)
    try:
        want = web_rules(("pypi.org", "*.pythonhosted.org", "deb.debian.org"))
        assert [c["egress_policy"] for c in fake.state.creates] == [want, want]
    finally:
        await env.stop(delete=True)


async def test_allowlist_drops_repeats_and_splits_more_than_256_hostnames(fake, make_env):
    """HB-33: repeats go, the order stays, a rule holds at most 256 hostnames."""
    hosts = [f"h{i}.example.com" for i in range(300)]
    env = make_env(network_policy=allowlist(*hosts[:3], hosts[1], *hosts[3:], hosts[0]))
    await env.start(force_build=False)
    try:
        [create] = fake.state.creates
        assert create["egress_policy"] == web_rules(tuple(hosts[:256]), tuple(hosts[256:]))
    finally:
        await env.stop(delete=True)


async def test_allowlist_with_no_hosts_denies_all(fake, make_env):
    """HB-33: an allowlist with no hostnames maps to no rules (deny-all)."""
    env = make_env(network_policy=allowlist())
    await env.start(force_build=False)
    try:
        assert [c["egress_policy"] for c in fake.state.creates] == [DENY_ALL]
    finally:
        await env.stop(delete=True)


LONG_NAME = ".".join(["a" * 63] * 4)  # 255 characters, labels of 63


@pytest.mark.parametrize(
    "host",
    ["foo.123", "*.foo.123", LONG_NAME, f"*.{LONG_NAME}"],
)
async def test_allowlist_hostname_env_rl_refuses_fails_before_the_create(
    fake, make_env, stubs, tmp_path, host
):
    """HB-34: Harbor accepts these names and env-rl does not; nothing is built or created."""
    env_dir = tmp_path / "dockerfile-task" / "environment"
    env_dir.mkdir(parents=True)
    (env_dir / "Dockerfile").write_text("FROM alpine:3.20\n")
    env = make_env(
        config=EnvironmentConfig(workdir=str(make_env.work)),
        environment_dir=env_dir,
        build="local",
        registry="reg.example/harbor",
        docker_bin=stubs.docker,
        network_policy=allowlist("example.com", host),
    )
    with pytest.raises(ValueError, match=f"allowed_hosts entry '{host.replace('*', '[*]')}'"):
        await env.start(force_build=False)
    assert stubs.calls() == []
    assert fake.state.creates == []


@pytest.mark.parametrize(
    "kwargs",
    [{"network_policy": NO_NETWORK}, {"network_policy": PUBLIC, "public_policy": "allow-all"}],
    ids=["no-network", "public-allow-all"],
)
async def test_network_policy_needs_the_egress_policy_feature(fake, make_env, kwargs):
    """HB-35: a server without egress_policy fails start before the create, naming it."""
    fake.state.features = ["rootfs_image", "pty"]
    with pytest.raises(RuntimeError, match="lists the feature 'egress_policy'"):
        await make_env(**kwargs).start(force_build=False)
    assert fake.state.creates == []


async def test_network_policy_on_a_server_before_get_server_info_names_the_feature(fake, make_env):
    """HB-35: a server that predates GetServerInfo lists no feature."""
    fake.state.features = None
    with pytest.raises(RuntimeError, match="'egress_policy'.* lists none"):
        await make_env(network_policy=allowlist("example.com")).start(force_build=False)
    assert fake.state.creates == []


async def test_egress_policy_feature_is_read_once_per_shared_client(fake, make_env):
    """HB-35: concurrent and later starts on one client read server_info once (HB-7)."""
    envs = [make_env(network_policy=NO_NETWORK) for _ in range(3)]
    await asyncio.gather(*(e.start(force_build=False) for e in envs))
    later = make_env(network_policy=allowlist("example.com"))
    await later.start(force_build=False)
    try:
        assert fake.state.server_info_calls == 1
        assert len(fake.state.creates) == 4
    finally:
        await asyncio.gather(*(e.stop(delete=True) for e in [*envs, later]))


async def test_failed_feature_read_is_retried_by_the_next_start(fake, make_env):
    """HB-35: a failed server_info read fails start and is not kept for later starts."""
    fake.state.server_info_failures = 1
    with pytest.raises(RpcError, match="restarting"):
        await make_env(network_policy=NO_NETWORK).start(force_build=False)
    assert fake.state.creates == []
    env = make_env(network_policy=NO_NETWORK)
    await env.start(force_build=False)
    try:
        assert fake.state.server_info_calls == 2
        assert [c["egress_policy"] for c in fake.state.creates] == [DENY_ALL]
    finally:
        await env.stop(delete=True)


async def test_cancelled_start_does_not_cancel_the_shared_feature_read(fake, make_env):
    """HB-35: one start cancelled during the read leaves the others' read running."""
    envs = [make_env(network_policy=NO_NETWORK) for _ in range(2)]
    first = asyncio.ensure_future(envs[0].start(force_build=False))
    second = asyncio.ensure_future(envs[1].start(force_build=False))
    await asyncio.sleep(0)  # both wait on the one read
    first.cancel()
    await asyncio.gather(first, second, return_exceptions=True)
    try:
        assert first.cancelled() and second.exception() is None
        assert fake.state.server_info_calls == 1
        assert [c["id"] for c in fake.state.creates] == [envs[1].env_id]
    finally:
        await envs[1].stop(delete=True)


async def test_public_uses_the_server_default_policy(fake, make_env):
    """HB-37: each create of start sets no policy on a server that lists default_egress_policy."""
    fake.state.missing_templates = {"harbor-c1-m512"}
    env = make_env(network_policy=PUBLIC)
    await env.start(force_build=False)
    try:
        assert [c["template"] for c in fake.state.creates] == ["harbor-c1-m512", "default-template"]
        assert [c["egress_policy"] for c in fake.state.creates] == [None, None]
        assert fake.state.server_info_calls == 1
    finally:
        await env.stop(delete=True)


@pytest.mark.parametrize("features", [NO_DEFAULT, None], ids=["no-default", "no-server-info"])
async def test_public_without_a_server_default_fails_and_names_the_settings(
    fake, make_env, stubs, tmp_path, features
):
    """HB-38: start fails before the image build and the create, naming both ways out."""
    fake.state.features = features
    env_dir = tmp_path / "dockerfile-task" / "environment"
    env_dir.mkdir(parents=True)
    (env_dir / "Dockerfile").write_text("FROM alpine:3.20\n")
    env = make_env(
        config=EnvironmentConfig(workdir=str(make_env.work)),
        environment_dir=env_dir,
        build="local",
        registry="reg.example/harbor",
        docker_bin=stubs.docker,
        network_policy=PUBLIC,
    )
    with pytest.raises(RuntimeError) as err:
        await env.start(force_build=False)
    assert "'default_egress_policy'" in str(err.value)
    assert "--default-egress-policy-file" in str(err.value)
    assert 'public_policy="allow-all"' in str(err.value)
    assert stubs.calls() == []
    assert fake.state.creates == []


async def test_public_separate_verifier_without_a_server_default_fails_at_its_start(
    fake, make_env, task_dir, tmp_path
):
    """HB-38: a public verifier environment of an allowlist task fails at its own start.

    Harbor starts it after the agent ran, so the agent's environment exists.
    """
    fake.state.features = NO_DEFAULT
    toml = task_dir / "task.toml"
    text = toml.read_text().replace(
        "[environment]\n", '[environment]\nnetwork_mode = "allowlist"\nallowed_hosts = ["pypi.org"]\n'
    )
    image = text.split("docker_image = ", 1)[1].split("\n", 1)[0]
    toml.write_text(text + f"\n[verifier.environment]\ndocker_image = {image}\n")
    trial = await Trial.create(trial_config(fake, task_dir, tmp_path))
    plan = trial._network_plan()
    assert plan.verifier_env_baseline == PUBLIC
    agent = make_env(session_id="echo__AbCdEf__env", network_policy=trial.agent_environment.network_policy)
    verifier = make_env(
        session_id="echo__AbCdEf__verifier__trial", network_policy=plan.verifier_env_baseline
    )
    await agent.start(force_build=False)
    try:
        with pytest.raises(RuntimeError, match="'default_egress_policy'"):
            await verifier.start(force_build=False)
        assert [c["id"] for c in fake.state.creates] == [agent.env_id]
    finally:
        await agent.stop(delete=True)


@pytest.mark.parametrize(
    "features", [NO_DEFAULT, [*NO_DEFAULT, "default_egress_policy"]], ids=["no-default", "default"]
)
async def test_public_policy_allow_all_writes_wildcard_rules(fake, make_env, features):
    """HB-39: tls_passthrough on 443 and http on 80 over *, on each create, default or not.

    The kwarg leaves the other modes alone.
    """
    fake.state.features = features
    fake.state.missing_templates = {"harbor-c1-m512"}
    env = make_env(network_policy=PUBLIC, public_policy="allow-all")
    other = make_env(network_policy=NO_NETWORK, public_policy="allow-all")
    await env.start(force_build=False)
    await other.start(force_build=False)
    try:
        policies = [(c["id"], c["egress_policy"]) for c in fake.state.creates]
        assert policies == [
            (env.env_id, ALLOW_ALL),
            (env.env_id, ALLOW_ALL),
            (other.env_id, DENY_ALL),
            (other.env_id, DENY_ALL),
        ]
    finally:
        await env.stop(delete=True)
        await other.stop(delete=True)


@pytest.mark.parametrize("value", ["", "allow_all", "deny-all", True])
def test_preflight_refuses_other_public_policy_values(fake, monkeypatch, value):
    """HB-39: on Harbor 0.26, preflight gets the job kwargs and refuses the value.

    Harbor 0.25 passes no kwargs, and the constructor refuses it then.
    """
    monkeypatch.delenv("SUBSTRATE_ENV_API", raising=False)
    with pytest.raises(ValueError, match="public_policy must be 'allow-all' or unset"):
        AteEnvEnvironment.preflight({"public_policy": value})
    AteEnvEnvironment.preflight({"public_policy": "allow-all"})
    AteEnvEnvironment.preflight({})
    AteEnvEnvironment.preflight()
    assert fake.state.server_info_calls == 0


@pytest.mark.parametrize("value", ["", "allow_all", "Allow-All", "deny-all", "*", True])
def test_public_policy_refuses_other_values(fake, make_env, value):
    """HB-39: another value is a ValueError when the environment is constructed."""
    with pytest.raises(ValueError, match="public_policy must be 'allow-all' or unset"):
        make_env(network_policy=PUBLIC, public_policy=value)
    assert fake.state.creates == []
    assert fake.state.server_info_calls == 0


async def test_separate_verifier_environment_is_created_with_its_own_policy(
    fake, make_env, task_dir, tmp_path
):
    """HB-36: each environment of the trial gets the baseline Harbor passes to it.

    Harbor constructs a separate verifier environment with
    ``network_policy=plan.verifier_env_baseline``, from the verifier
    environment's own ``network_mode``; the trial's plan gives it here.
    """
    toml = task_dir / "task.toml"
    text = toml.read_text().replace(
        "[environment]\n", '[environment]\nnetwork_mode = "allowlist"\nallowed_hosts = ["pypi.org"]\n'
    )
    image = text.split("docker_image = ", 1)[1].split("\n", 1)[0]
    toml.write_text(
        text + f'\n[verifier.environment]\ndocker_image = {image}\nnetwork_mode = "no-network"\n'
    )
    trial = await Trial.create(trial_config(fake, task_dir, tmp_path))
    plan = trial._network_plan()
    assert trial.agent_environment.network_policy == allowlist("pypi.org")
    assert plan.verifier_env_baseline == NO_NETWORK
    agent = make_env(session_id="echo__AbCdEf__env", network_policy=trial.agent_environment.network_policy)
    verifier = make_env(
        session_id="echo__AbCdEf__verifier__trial", network_policy=plan.verifier_env_baseline
    )
    await agent.start(force_build=False)
    await verifier.start(force_build=False)
    try:
        policies = {c["id"]: c["egress_policy"] for c in fake.state.creates}
        assert policies == {agent.env_id: web_rules(("pypi.org",)), verifier.env_id: DENY_ALL}
    finally:
        await agent.stop(delete=True)
        await verifier.stop(delete=True)


@pytest.mark.parametrize(
    "section, override",
    [
        # A verifier phase broader than the environment's baseline.
        ("[verifier]", 'network_mode = "public"'),
        # An agent phase that differs from the environment's baseline.
        ("[agent]", 'network_mode = "allowlist"\nallowed_hosts = ["pypi.org"]'),
    ],
)
async def test_phase_change_without_dynamic_policy_is_refused_at_trial_construction(
    fake, task_dir, tmp_path, section, override
):
    """HB-40: Harbor refuses the task when it constructs the trial; nothing is created."""
    toml = task_dir / "task.toml"
    text = toml.read_text().replace("[environment]\n", '[environment]\nnetwork_mode = "no-network"\n')
    toml.write_text(text.replace(f"{section}\n", f"{section}\n{override}\n"))
    with pytest.raises(ValueError, match="cannot change network policy after start"):
        await Trial.create(trial_config(fake, task_dir, tmp_path))
    assert fake.state.creates == []
    assert fake.state.server_info_calls == 0


def sets(fake) -> list[tuple[EgressPolicy, bool]]:
    """The policy and wait_for_enforcement of each SetEnvironmentEgressPolicy call."""
    return [(c["policy"], c["wait"]) for c in fake.state.egress_calls if c["rpc"] == "set"]


def checks(fake) -> list[list[str]]:
    """The hostnames of each CheckEnvironmentEgress call."""
    return [c["hostnames"] for c in fake.state.egress_calls if c["rpc"] == "check"]


async def test_dynamic_network_policy_is_opt_in_and_needs_egress_policy_wait(
    fake, make_env, task_dir, tmp_path
):
    """HB-41: the kwarg declares the capability; start then needs egress_policy_wait.

    Harbor constructs the trial of a task whose agent phase differs from its
    baseline once the capability is declared (HB-40 refuses it without).
    """
    assert not make_env().capabilities.dynamic_network_policy
    assert make_env(dynamic_network_policy=True).capabilities.dynamic_network_policy
    with pytest.raises(ValueError, match="dynamic_network_policy must be true or false"):
        make_env(dynamic_network_policy="yes")

    toml = task_dir / "task.toml"
    text = toml.read_text().replace("[environment]\n", '[environment]\nnetwork_mode = "no-network"\n')
    toml.write_text(text.replace("[agent]\n", '[agent]\nnetwork_mode = "allowlist"\nallowed_hosts = ["pypi.org"]\n'))
    config = trial_config(fake, task_dir, tmp_path)
    config.environment.kwargs["dynamic_network_policy"] = True
    trial = await Trial.create(config)
    assert trial.agent_environment.capabilities.dynamic_network_policy
    assert fake.state.creates == []

    for env in (make_env(network_policy=NO_NETWORK, dynamic_network_policy=True),
                make_env(network_policy=PUBLIC, dynamic_network_policy=True)):
        with pytest.raises(RuntimeError) as err:
            await env.start(force_build=False)
        assert "dynamic_network_policy=true needs" in str(err.value)
        assert "lists the feature 'egress_policy_wait'" in str(err.value)
    assert fake.state.creates == []
    plain = make_env(network_policy=NO_NETWORK)
    await plain.start(force_build=False)
    await plain.stop(delete=True)


async def test_set_network_policy_writes_and_waits_for_enforcement(fake, make_env):
    """HB-42: each switch writes the mapped policy with wait=True and returns after the wait."""
    fake.state.features = WAIT
    fake.state.egress_wait_delay = 0.3
    env = make_env(network_policy=NO_NETWORK, dynamic_network_policy=True)
    await env.start(force_build=False)
    try:
        started = time.monotonic()
        await env.set_network_policy(allowlist("pypi.org", "*.pythonhosted.org"))
        assert time.monotonic() - started >= 0.3
        assert env.network_policy == allowlist("pypi.org", "*.pythonhosted.org")
        await env.set_network_policy(NO_NETWORK)
        assert sets(fake) == [(web_rules(("pypi.org", "*.pythonhosted.org")), True), (DENY_ALL, True)]
        assert fake.state.egress_policies[env.env_id] == DENY_ALL
    finally:
        await env.stop(delete=True)


async def test_switch_back_to_public_restores_the_server_default_rules(fake, make_env):
    """HB-43: public writes the default rules read after the create, or * with allow-all."""
    fake.state.features = WAIT
    default = web_rules(("pypi.org", "deb.debian.org"))
    fake.state.default_egress_policy = default
    env = make_env(network_policy=PUBLIC, dynamic_network_policy=True)
    allow_all = make_env(network_policy=NO_NETWORK, dynamic_network_policy=True, public_policy="allow-all")
    await env.start(force_build=False)
    await allow_all.start(force_build=False)
    try:
        assert [c["egress_policy"] for c in fake.state.creates] == [None, DENY_ALL]
        await env.set_network_policy(NO_NETWORK)
        await env.set_network_policy(PUBLIC)
        await allow_all.set_network_policy(PUBLIC)
        await allow_all.set_network_policy(NO_NETWORK)
        assert sets(fake) == [(DENY_ALL, True), (default, True), (ALLOW_ALL, True), (DENY_ALL, True)]
    finally:
        await env.stop(delete=True)
        await allow_all.stop(delete=True)


async def test_public_phase_from_non_public_baseline_requires_public_policy(fake, make_env):
    """HB-43: start fails before the create, and so does a direct switch, naming the kwarg."""
    fake.state.features = WAIT
    for baseline in (NO_NETWORK, allowlist("pypi.org")):
        env = make_env(network_policy=baseline, phase_network_policies=[PUBLIC], dynamic_network_policy=True)
        with pytest.raises(ValueError, match='needs public_policy="allow-all"'):
            await env.start(force_build=False)
    assert fake.state.creates == []

    ok = make_env(
        network_policy=NO_NETWORK,
        phase_network_policies=[PUBLIC],
        dynamic_network_policy=True,
        public_policy="allow-all",
    )
    direct = make_env(network_policy=NO_NETWORK, dynamic_network_policy=True)
    await ok.start(force_build=False)
    await direct.start(force_build=False)
    try:
        with pytest.raises(ValueError, match='needs public_policy="allow-all"'):
            await direct.set_network_policy(PUBLIC)
        assert direct.network_policy == NO_NETWORK
        assert sets(fake) == []
    finally:
        await ok.stop(delete=True)
        await direct.stop(delete=True)


async def test_set_network_policy_waits_for_added_hosts_to_resolve(fake, make_env):
    """HB-44: check_egress on the added exact hostnames, 256 per call, until each resolves.

    Wildcards and hostnames the old policy had are not checked; nxdomain and
    error are checked again; addresses and no_records end the wait.
    """
    fake.state.features = WAIT
    many = [f"h{i}.example.com" for i in range(300)]
    fake.state.egress_answers = {
        "deb.debian.org": ["nxdomain", "error", "addresses"],
        "empty.example.com": ["no_records"],
    }
    env = make_env(network_policy=allowlist("pypi.org"), dynamic_network_policy=True)
    await env.start(force_build=False)
    try:
        await env.set_network_policy(
            allowlist("pypi.org", "*.example.org", "deb.debian.org", "empty.example.com", *many)
        )
        added = ["deb.debian.org", "empty.example.com", *many]
        assert [c["rpc"] for c in fake.state.egress_calls][:2] == ["set", "check"]
        assert checks(fake) == [added[:256], added[256:], ["deb.debian.org"], ["deb.debian.org"]]
        fake.state.egress_calls.clear()
        await env.set_network_policy(NO_NETWORK)
        assert checks(fake) == []
    finally:
        await env.stop(delete=True)


@pytest.mark.parametrize("phase", ["write", "check", "check-pending"])
async def test_set_network_policy_fails_at_the_deadline(fake, make_env, phase):
    """HB-45: one deadline over the write and the check, sent as the gRPC deadline.

    The error carries the server's message or names the added hostnames and
    their answers; it is not a TimeoutError, which Harbor's agent phase would
    read as the agent's timeout. The new policy stays written, and Harbor
    keeps the old one as the environment's.
    """
    fake.state.features = WAIT
    if phase == "write":
        fake.state.egress_wait_delay = 10
    elif phase == "check-pending":
        fake.state.egress_check_delay = 10  # the check itself reaches the deadline
    else:
        fake.state.egress_answers = {"a.example.com": ["nxdomain"], "b.example.com": ["error"]}
    with pytest.raises(ValueError, match="network_policy_timeout_sec must be positive"):
        make_env(network_policy_timeout_sec=0)
    env = make_env(network_policy=NO_NETWORK, dynamic_network_policy=True, network_policy_timeout_sec=2)
    await env.start(force_build=False)
    try:
        target = allowlist("a.example.com", "b.example.com", "c.example.com")
        started = time.monotonic()
        with pytest.raises(RuntimeError) as err:
            await env.set_network_policy(target)
        assert time.monotonic() - started < 3
        assert not isinstance(err.value, TimeoutError)
        assert "network_policy_timeout_sec=2" in str(err.value)
        if phase == "write":
            assert "removed hostnames still resolve: old.example.com" in str(err.value)
            assert checks(fake) == []
        elif phase == "check-pending":
            for host in ("a.example.com", "b.example.com", "c.example.com"):
                assert f"{host} (pending)" in str(err.value)
        else:
            assert "a.example.com (nxdomain)" in str(err.value)
            assert "b.example.com (error: timeout)" in str(err.value)
            assert "c.example.com" not in str(err.value)
        deadlines = [c["deadline"] for c in fake.state.egress_calls]
        assert 1.5 < deadlines[0] < 2.1  # the gRPC deadline, give or take its rounding
        # The checks share the write's deadline: each gets what is left of it.
        assert all(later < deadlines[0] + 0.1 for later in deadlines[1:])
        if phase == "check":
            assert deadlines[-1] < 1
        assert env.network_policy == NO_NETWORK
        # A retry checks the added hostnames again: Harbor recorded no change.
        fake.state.egress_wait_delay = fake.state.egress_check_delay = 0
        fake.state.egress_answers = {}
        fake.state.egress_calls.clear()
        await env.set_network_policy(target)
        assert checks(fake) == [["a.example.com", "b.example.com", "c.example.com"]]
    finally:
        await env.stop(delete=True)


@pytest.mark.parametrize("phase", ["write", "check"])
async def test_set_network_policy_passes_other_rpc_errors_to_the_caller(fake, make_env, phase):
    """HB-45: an error other than DEADLINE_EXCEEDED, on the write or the check, goes to the caller.

    Harbor keeps the old policy as the environment's. A write that fails
    stores nothing. A check that fails is not retried.
    """
    fake.state.features = WAIT
    if phase == "write":
        fake.state.egress_set_errors = [grpc.StatusCode.UNAVAILABLE]
    else:
        fake.state.egress_check_errors = [grpc.StatusCode.UNAVAILABLE]
    env = make_env(network_policy=NO_NETWORK, dynamic_network_policy=True)
    await env.start(force_build=False)
    try:
        with pytest.raises(RpcError) as err:
            await env.set_network_policy(allowlist("pypi.org"))
        assert err.value.code == grpc.StatusCode.UNAVAILABLE
        assert env.network_policy == NO_NETWORK
        if phase == "write":
            assert fake.state.egress_policies[env.env_id] == DENY_ALL
            assert checks(fake) == []
        else:
            assert fake.state.egress_policies[env.env_id] == web_rules(("pypi.org",))
            assert checks(fake) == [["pypi.org"]]
    finally:
        await env.stop(delete=True)


@pytest.mark.parametrize("failure", ["write", "check", "deadline", "no-enforcement"])
async def test_failed_change_refuses_exec_and_uploads_until_a_change_succeeds(
    fake, make_env, tmp_path, failure
):
    """HB-45: after a failed change, exec and the uploads raise with the change's error.

    Harbor records the error of the change back to the baseline, then runs
    the verifier without a change because the verifier phase is the
    baseline. A switch to the policy Harbor recorded makes no call and keeps
    the refusal. A later change that succeeds ends it. Downloads still work.
    A server that answers without enforcement did not wait, and fails the
    change.
    """
    fake.state.features = WAIT
    if failure == "write":
        fake.state.egress_set_errors = [grpc.StatusCode.UNAVAILABLE]
    elif failure == "check":
        fake.state.egress_check_errors = [grpc.StatusCode.UNAVAILABLE]
    elif failure == "deadline":
        fake.state.egress_wait_delay = 10
    else:
        fake.state.egress_ignore_wait = True
    work = make_env.work
    src = tmp_path / "src"
    src.mkdir()
    (src / "a.txt").write_text("a")
    env = make_env(network_policy=NO_NETWORK, dynamic_network_policy=True, network_policy_timeout_sec=2)
    await env.start(force_build=False)
    try:
        assert (await env.exec("echo before > before.txt")).return_code == 0
        with pytest.raises((RpcError, RuntimeError)) as change:
            await env.set_network_policy(allowlist("pypi.org"))
        if failure == "no-enforcement":
            assert "did not wait for its enforcement" in str(change.value)
        calls = [
            lambda: env.exec("echo after > after.txt"),
            lambda: env.upload_file(src / "a.txt", str(work / "up.txt")),
            lambda: env.upload_dir(src, str(work / "updir")),
        ]
        for call in calls:
            with pytest.raises(RuntimeError, match="its last network policy change failed") as err:
                await call()
            assert str(change.value) in str(err.value)
        assert not (work / "after.txt").exists() and not (work / "up.txt").exists()
        await env.download_file(str(work / "before.txt"), tmp_path / "back.txt")
        assert (tmp_path / "back.txt").read_text() == "before\n"
        # Harbor's switch back to the recorded policy calls nothing.
        fake.state.egress_wait_delay = 0
        fake.state.egress_ignore_wait = False
        fake.state.egress_calls.clear()
        await env.set_network_policy(NO_NETWORK)
        assert fake.state.egress_calls == []
        with pytest.raises(RuntimeError, match="its last network policy change failed"):
            await env.exec("true")
        await env.set_network_policy(allowlist("pypi.org"))
        assert env.network_policy == allowlist("pypi.org")
        assert (await env.exec("echo after > after.txt")).return_code == 0
        await env.upload_file(src / "a.txt", str(work / "up.txt"))
        assert (work / "up.txt").read_text() == "a"
    finally:
        await env.stop(delete=True)
