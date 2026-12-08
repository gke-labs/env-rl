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

"""allow_internet_access and network of create, and update_network, as an egress policy.

E2B-38 to E2B-44 and E2B-46 to E2B-48 and E2B-50.

Group N of docs/plans/e2b-runtime-support/acceptance-criteria.md. The async
class runs the same mapping: test_sandbox_async.py covers it.
"""

from __future__ import annotations

import grpc
import pytest
from ate_env_rl import (
    EgressPolicy,
    EgressRule,
    EnvironmentStatus,
    HttpRule,
    Ports,
    TlsPassthroughRule,
)
from e2b import (
    ALL_TRAFFIC,
    InvalidArgumentException,
    SandboxException,
    SandboxNotFoundException,
    TimeoutException,
)

from ate_env_e2b import Sandbox, _core

from .conftest import TOKEN, Ate
from .fakes import FakeAteEnv, serve

DOC = r"integrations/e2b/README\.md"
DENY_ALL = EgressPolicy()


def web(*hosts: str) -> EgressPolicy:
    return EgressPolicy(
        rules=(
            EgressRule(http=HttpRule(hostnames=hosts, ports=Ports(numbers=(80,)))),
            EgressRule(tls_passthrough=TlsPassthroughRule(hostnames=hosts, ports=Ports(numbers=(443,)))),
        )
    )


ALLOW_ALL = web("*")


def _create(ate: Ate, **kwargs) -> Sandbox:
    return Sandbox.create(sandbox_url=ate.url, **kwargs)


def test_e2b38_no_internet_creates_with_a_policy_without_rules(ate: Ate):
    _create(ate, allow_internet_access=False)
    _create(ate, network={"deny_out": [ALL_TRAFFIC]})
    _create(ate, network={"deny_out": lambda ctx: [ctx.all_traffic]})
    _create(ate, allow_internet_access=False, network={"deny_out": ["0.0.0.0/0"]})
    assert ate.state.egress_policies == [DENY_ALL] * 4
    assert len(ate.state.creates) == 4


def test_e2b39_default_sends_no_egress_policy(ate: Ate):
    # The policy does not depend on the server: no GetServerInfo, on a server
    # with the egress features, with a default, and from before GetServerInfo.
    for features in (["egress_policy"], ["egress_policy", "default_egress_policy"], None):
        ate.state.features = features
        _create(ate)
        _create(ate, allow_internet_access=None, network=None)
    assert ate.state.egress_policies == [None] * 6
    assert ate.state.server_info_calls == 0


def test_e2b40_internet_access_needs_a_server_default(ate: Ate):
    ate.state.features = ["egress_policy"]
    with pytest.raises(SandboxException) as refused:
        _create(ate, allow_internet_access=True)
    message = str(refused.value)
    assert "'default_egress_policy'" in message
    assert "SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all" in message
    assert "integrations/e2b/README.md" in message
    assert ate.state.creates == [] and ate.state.requests == []

    ate.state.features = ["egress_policy", "default_egress_policy"]
    _core._features.clear()  # as a new process: the features are read once
    _create(ate, allow_internet_access=True)
    assert ate.state.egress_policies == [None]


def test_e2b40_a_server_from_before_server_info_has_no_default(ate: Ate):
    ate.state.features = None  # GetServerInfo answers UNIMPLEMENTED
    with pytest.raises(SandboxException, match="'default_egress_policy'.*lists none"):
        _create(ate, allow_internet_access=True)
    assert ate.state.creates == []


def test_e2b41_allow_all_setting(ate: Ate, monkeypatch):
    monkeypatch.setenv("SUBSTRATE_ENV_E2B_INTERNET_ACCESS", "allow-all")
    _create(ate)
    _create(ate, allow_internet_access=True)
    assert ate.state.egress_policies == [ALLOW_ALL, ALLOW_ALL]
    # The setting changes nothing for a shape that maps on its own.
    _create(ate, allow_internet_access=False)
    assert ate.state.egress_policies[-1] == DENY_ALL

    # A server default wins over the setting.
    ate.state.features = ["egress_policy", "default_egress_policy"]
    _core._features.clear()  # as a new process: the features are read once
    _create(ate)
    _create(ate, allow_internet_access=True)
    assert ate.state.egress_policies[-2:] == [None, None]

    for value in ("allow_all", "ALLOW-ALL", "deny-all", "true"):
        monkeypatch.setenv("SUBSTRATE_ENV_E2B_INTERNET_ACCESS", value)
        with pytest.raises(InvalidArgumentException, match="SUBSTRATE_ENV_E2B_INTERNET_ACCESS"):
            _create(ate)
    assert len(ate.state.creates) == 5


def test_e2b41_the_features_are_read_once_per_process_and_endpoint(ate: Ate, monkeypatch):
    monkeypatch.setenv("SUBSTRATE_ENV_E2B_INTERNET_ACCESS", "allow-all")
    for _ in range(3):
        _create(ate)
    _create(ate, allow_internet_access=False)
    assert ate.state.server_info_calls == 1
    # Another endpoint gets its own read, and its own answer.
    with serve(FakeAteEnv(require_token=TOKEN, features=["default_egress_policy"])) as (
        target,
        url,
        other,
    ):
        monkeypatch.setenv("SUBSTRATE_ENV_API", target)
        Sandbox.create(sandbox_url=url)
        assert (other.server_info_calls, other.egress_policies) == (1, [None])
    assert ate.state.server_info_calls == 1


def test_e2b41_a_failed_read_of_the_features_creates_nothing_and_is_not_kept(ate: Ate):
    ate.state.server_info_failures = 1
    with pytest.raises(SandboxException, match="restarting"):
        _create(ate, allow_internet_access=False)
    assert ate.state.creates == []
    _create(ate, allow_internet_access=False)
    assert ate.state.server_info_calls == 2 and ate.state.egress_policies == [DENY_ALL]


def test_e2b42_allow_out_hostnames_map_to_http_and_tls_rules(ate: Ate):
    _create(ate, network={"deny_out": [ALL_TRAFFIC], "allow_out": ["PyPI.org", "*.example.com"]})
    _create(
        ate,
        network={
            "allow_out": lambda ctx: iter(["b.example", "A.example", "a.example", "b.example", "*"]),
            "deny_out": lambda ctx: [ctx.all_traffic],
        },
    )
    _create(ate, allow_internet_access=False, network={"allow_out": ["files.pythonhosted.org"]})
    assert ate.state.egress_policies == [
        web("pypi.org", "*.example.com"),
        web("b.example", "a.example", "*"),
        web("files.pythonhosted.org"),
    ]
    # 256 distinct hostnames fit in one rule.
    hosts = [f"h{i}.example" for i in range(256)]
    _create(ate, network={"deny_out": [ALL_TRAFFIC], "allow_out": hosts + ["H0.example"]})
    assert ate.state.egress_policies[-1] == web(*hosts)


@pytest.mark.parametrize(
    ("kwargs", "named"),
    [
        ({"network": {"deny_out": [ALL_TRAFFIC], "allow_out": ["10.0.0.1"]}}, "'10.0.0.1' is an IP address"),
        ({"network": {"deny_out": [ALL_TRAFFIC], "allow_out": ["10.0.0.0/8"]}}, "'10.0.0.0/8' is an IP address or a CIDR block"),
        ({"network": {"deny_out": [ALL_TRAFFIC], "allow_out": ["::1"]}}, "'::1' is an IP address"),
        ({"network": {"deny_out": [ALL_TRAFFIC], "allow_out": ["https://a.example"]}}, "'https://a.example'"),
        ({"network": {"deny_out": [ALL_TRAFFIC], "allow_out": ["A.Example:443"]}}, "'A.Example:443' is not a hostname"),
        ({"network": {"deny_out": [ALL_TRAFFIC], "allow_out": ["\u212a.example"]}}, "is not a hostname"),
        ({"network": {"deny_out": [ALL_TRAFFIC], "allow_out": ["a.example."]}}, "'a.example.'"),
        ({"network": {"deny_out": [ALL_TRAFFIC], "allow_out": ["a.*.example"]}}, "'a.\\*.example'"),
        ({"network": {"deny_out": [ALL_TRAFFIC], "allow_out": [""]}}, "''"),
        (
            {"network": {"deny_out": [ALL_TRAFFIC], "allow_out": [f"h{i}.example" for i in range(257)]}},
            "257 distinct hostnames",
        ),
        ({"network": {"deny_out": ["10.0.0.0/8"]}}, "'10.0.0.0/8'"),
        ({"network": {"deny_out": [ALL_TRAFFIC, "10.0.0.0/8"], "allow_out": ["a.example"]}}, "'10.0.0.0/8'"),
        ({"network": {"deny_out": ["::/0"]}}, "'::/0'"),
        ({"network": {"allow_out": ["a.example"]}}, "allow_out without deny_out"),
        ({"network": {"allow_out": ["a.example"], "deny_out": []}}, "allow_out without deny_out"),
        ({"allow_internet_access": True, "network": {"deny_out": [ALL_TRAFFIC]}}, "allow_internet_access=True"),
        ({"allow_internet_access": True, "network": {}}, "allow_internet_access=True"),
        ({"allow_internet_access": False, "network": {}}, "neither denies all traffic"),
        ({"network": {}}, "neither denies all traffic"),
        ({"network": {"deny_out": []}}, "neither denies all traffic"),
        ({"network": {"allow_out": []}}, "neither denies all traffic"),
        ({"network": {"deny_out": [ALL_TRAFFIC], "rules": {}}}, "'rules'"),
        ({"network": {"deny_out": [ALL_TRAFFIC], "egress_proxy": {}}}, "'egress_proxy'"),
        ({"network": {"deny_out": [ALL_TRAFFIC], "dns_servers": ["8.8.8.8"]}}, "'dns_servers'"),
        ({"network": {"allow_public_traffic": False}}, "'allow_public_traffic'"),
        ({"network": {"mask_request_host": "x"}}, "'mask_request_host'"),
        ({"network": {"https_ports": [8443]}}, "'https_ports'"),
        ({"network": {"deny_out": ALL_TRAFFIC}}, "deny_out must be a list of strings; got a str"),
        ({"network": {"deny_out": [ALL_TRAFFIC], "allow_out": [7]}}, "allow_out entry 7 must be a string"),
        ({"network": [("deny_out", [ALL_TRAFFIC])]}, "network must be a dict; got a list"),
    ],
)
def test_e2b43_network_shapes_without_a_policy_are_refused(ate: Ate, kwargs, named):
    with pytest.raises(SandboxException, match=rf"{named}.*see {DOC}"):
        _create(ate, **kwargs)
    assert ate.state.creates == [] and ate.state.requests == []
    assert ate.state.server_info_calls == 0


def test_e2b43_allow_internet_access_is_a_bool_or_none(ate: Ate):
    for value in (0, 1, "no"):
        with pytest.raises(SandboxException, match=rf"allow_internet_access={value!r}.*see {DOC}"):
            _create(ate, allow_internet_access=value)
    assert ate.state.creates == []


@pytest.mark.parametrize(
    "kwargs",
    [
        {"allow_internet_access": False},
        {"network": {"deny_out": [ALL_TRAFFIC], "allow_out": ["a.example"]}},
        {"allow_internet_access": True},  # with SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all
        {},  # the same
    ],
)
@pytest.mark.parametrize("features", [["rootfs_image", "pty"], None])
def test_e2b44_policy_needs_the_egress_policy_feature(ate: Ate, monkeypatch, kwargs, features):
    monkeypatch.setenv("SUBSTRATE_ENV_E2B_INTERNET_ACCESS", "allow-all")
    ate.state.features = features
    with pytest.raises(SandboxException, match=rf"does not list the feature 'egress_policy'.*see {DOC}"):
        _create(ate, **kwargs)
    assert ate.state.creates == [] and ate.state.requests == []


# update_network: the explicit allow-all shapes (E2B-47, E2B-50).
ALLOW_ALL_UPDATES = [
    {},
    {"allow_out": []},
    {"deny_out": []},
    {"allow_out": [], "deny_out": []},
    {"allow_internet_access": True},
    {"allow_internet_access": True, "allow_out": []},
    {"allow_internet_access": True, "deny_out": []},
    {"allow_internet_access": True, "allow_out": [], "deny_out": []},
    {"allow_out": lambda ctx: [], "deny_out": lambda ctx: []},
    {"allow_internet_access": None},
    {"allow_internet_access": None, "allow_out": [], "deny_out": []},
]


def _policy_sets(ate: Ate) -> list[tuple]:
    """(id, policy, wait) of each SetEnvironmentEgressPolicy request."""
    return [(env_id, policy, wait) for env_id, _, policy, wait, _ in ate.state.policy_sets]


def test_e2b46_update_network_sets_the_policy_and_waits(ate: Ate):
    sandbox = _create(ate)
    env_id = sandbox.sandbox_id
    hosts = {"deny_out": [ALL_TRAFFIC], "allow_out": ["A.example", "b.example", "a.example"]}
    # The instance form and the class form, with the shapes of E2B-38 and E2B-42.
    assert sandbox.update_network({"allow_internet_access": False}) is None
    assert sandbox.update_network({"deny_out": lambda ctx: [ctx.all_traffic]}) is None
    assert sandbox.update_network(hosts) is None
    assert Sandbox.update_network(env_id, {"allow_internet_access": False, "allow_out": ["c.example"]}) is None
    assert Sandbox.update_network(env_id, network={"deny_out": ["0.0.0.0/0"]}, sandbox_url=ate.url) is None
    assert _policy_sets(ate) == [
        (env_id, DENY_ALL, True),
        (env_id, DENY_ALL, True),
        (env_id, web("a.example", "b.example"), True),
        (env_id, web("c.example"), True),
        (env_id, DENY_ALL, True),
    ]
    assert {atespace for _, atespace, *_ in ate.state.policy_sets} == {"ate-env"}
    # The deadline of the RPC is the call's request_timeout, 60 s by default.
    assert 55 < ate.state.policy_sets[0][4] < 61
    sandbox.update_network({"allow_internet_access": False}, request_timeout=7)
    assert 5 < ate.state.policy_sets[-1][4] < 8


def test_e2b46_update_network_sends_the_atespace_of_the_settings(ate: Ate, monkeypatch):
    monkeypatch.setenv("SUBSTRATE_ENV_ATESPACE", "team-a")
    sandbox = _create(ate)
    sandbox.update_network({"allow_internet_access": False})
    Sandbox.update_network(sandbox.sandbox_id, {"allow_internet_access": False})
    assert [atespace for _, atespace, *_ in ate.state.policy_sets] == ["team-a", "team-a"]


def test_e2b46_update_network_calls_each_selector_once(ate: Ate):
    """As E2B does: the callable form of a selector runs once per call."""
    sandbox = _create(ate)
    calls: list[str] = []

    def deny_out(ctx):
        calls.append("deny_out")
        return [ctx.all_traffic]

    def allow_out(ctx):
        calls.append("allow_out")
        return ["a.example"]

    sandbox.update_network({"deny_out": deny_out, "allow_out": allow_out})
    assert sorted(calls) == ["allow_out", "deny_out"]
    assert _policy_sets(ate) == [(sandbox.sandbox_id, web("a.example"), True)]


def test_e2b46_an_explicit_star_needs_no_setting(ate: Ate):
    """A "*" in allow_out is the program's choice: it maps as E2B-42, also over a server default."""
    ate.state.features = ["egress_policy", "egress_policy_wait", "default_egress_policy"]
    sandbox = _create(ate, allow_internet_access=False)
    sandbox.update_network({"deny_out": [ALL_TRAFFIC], "allow_out": ["*"]})
    Sandbox.update_network(sandbox.sandbox_id, {"allow_internet_access": False, "allow_out": ["*"]})
    assert _policy_sets(ate) == [(sandbox.sandbox_id, ALLOW_ALL, True)] * 2


def test_e2b46_update_network_does_not_wake_a_paused_sandbox(ate: Ate):
    sandbox = _create(ate)
    sandbox.pause()
    requests = len(ate.state.requests)
    sandbox.update_network({"allow_internet_access": False})
    Sandbox.update_network(sandbox.sandbox_id, {"allow_internet_access": False})
    assert ate.state.status(sandbox.sandbox_id) is EnvironmentStatus.SUSPENDED
    assert len(ate.state.requests) == requests  # no envd call, which would wake it
    assert len(ate.state.policy_sets) == 2


@pytest.mark.parametrize(
    ("network", "named"),
    [
        ({"allow_out": ["a.example"]}, "allow_out without deny_out"),
        ({"allow_out": ["a.example"], "deny_out": []}, "allow_out without deny_out"),
        ({"deny_out": ["10.0.0.0/8"]}, "'10.0.0.0/8' other than all traffic"),
        ({"deny_out": [ALL_TRAFFIC], "allow_out": ["10.0.0.1"]}, "'10.0.0.1' is an IP address"),
        ({"deny_out": [ALL_TRAFFIC], "allow_out": ["a.example."]}, "'a.example.'"),
        (
            {"deny_out": [ALL_TRAFFIC], "allow_out": [f"h{i}.example" for i in range(257)]},
            "257 distinct hostnames",
        ),
        ({"allow_internet_access": True, "deny_out": [ALL_TRAFFIC]}, "allow_internet_access=True"),
        ({"allow_internet_access": True, "allow_out": ["a.example"]}, "allow_internet_access=True"),
        ({"allow_internet_access": False, "allow_out": []}, "neither denies all traffic"),
        ({"allow_internet_access": False, "deny_out": []}, "neither denies all traffic"),
        ({"allow_internet_access": 0}, "allow_internet_access=0"),
        ({"rules": {}}, "'rules'"),
        ({"deny_out": [ALL_TRAFFIC], "egress_proxy": {}}, "'egress_proxy'"),
        ({"deny_out": [ALL_TRAFFIC], "dns_servers": ["8.8.8.8"]}, "'dns_servers'"),
        ({"deny_out": ALL_TRAFFIC}, "deny_out must be a list of strings"),
        ([("deny_out", [ALL_TRAFFIC])], "network must be a dict; got a list"),
        (None, "network must be a dict; got a NoneType"),
    ],
)
@pytest.mark.parametrize("allow_all", [False, True])
def test_e2b47_update_network_refusals(ate: Ate, monkeypatch, network, named, allow_all):
    """The shapes of E2B-43 change nothing, also under the allow-all setting."""
    sandbox = _create(ate)
    if allow_all:
        monkeypatch.setenv("SUBSTRATE_ENV_E2B_INTERNET_ACCESS", "allow-all")
    calls = ate.state.server_info_calls
    with pytest.raises(SandboxException, match=rf"update_network\(.*{named}.*see {DOC}"):
        sandbox.update_network(network)
    with pytest.raises(SandboxException, match=rf"update_network\(.*{named}.*see {DOC}"):
        Sandbox.update_network(sandbox.sandbox_id, network)
    assert ate.state.policy_sets == []
    assert ate.state.server_info_calls == calls


@pytest.mark.parametrize("network", ALLOW_ALL_UPDATES)
def test_e2b47_update_network_refuses_allow_all_without_the_setting(ate: Ate, network):
    sandbox = _create(ate)
    with pytest.raises(SandboxException, match=rf"SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all.*see {DOC}"):
        sandbox.update_network(network)
    assert ate.state.policy_sets == []


@pytest.mark.parametrize("network", ALLOW_ALL_UPDATES)
def test_e2b47_update_network_refuses_allow_all_over_a_server_default(ate: Ate, monkeypatch, network):
    monkeypatch.setenv("SUBSTRATE_ENV_E2B_INTERNET_ACCESS", "allow-all")
    ate.state.features = ["egress_policy", "egress_policy_wait", "default_egress_policy"]
    sandbox = _create(ate, allow_internet_access=False)
    with pytest.raises(SandboxException, match=rf"'default_egress_policy': no call restores.*see {DOC}"):
        sandbox.update_network(network)
    assert ate.state.policy_sets == []


@pytest.mark.parametrize("features", [["rootfs_image", "egress_policy"], None])
def test_e2b47_update_network_needs_the_egress_policy_wait_feature(ate: Ate, monkeypatch, features):
    monkeypatch.setenv("SUBSTRATE_ENV_E2B_INTERNET_ACCESS", "allow-all")
    sandbox = _create(ate, allow_internet_access=False)
    ate.state.features = features
    _core._features.clear()  # as a new process: the features are read once
    for network in (
        {"allow_internet_access": False},
        {"deny_out": [ALL_TRAFFIC], "allow_out": ["a.example"]},
        {},
    ):
        with pytest.raises(SandboxException, match=rf"the feature 'egress_policy_wait'.*see {DOC}"):
            sandbox.update_network(network)
    assert ate.state.policy_sets == []


def test_e2b48_update_network_errors(ate: Ate):
    sandbox = _create(ate)
    written = (
        'the egress policy of environment "x" is written, but its enforcement was not confirmed '
        "after 59s: a.example still resolves"
    )
    ate.state.policy_set_error = (grpc.StatusCode.DEADLINE_EXCEEDED, written)
    with pytest.raises(TimeoutException, match="is written.*a.example still resolves") as timed_out:
        sandbox.update_network({"allow_internet_access": False})
    assert "may or may not be written" not in str(timed_out.value)
    ate.state.policy_set_error = (grpc.StatusCode.FAILED_PRECONDITION, "its guest predates NetworkService")
    with pytest.raises(SandboxException, match="its guest predates NetworkService") as failed:
        sandbox.update_network({"allow_internet_access": False})
    assert type(failed.value) is SandboxException
    ate.state.policy_set_error = (grpc.StatusCode.INVALID_ARGUMENT, "the policy has a bad hostname")
    with pytest.raises(InvalidArgumentException, match="the policy has a bad hostname"):
        sandbox.update_network({"allow_internet_access": False})
    ate.state.policy_set_error = None
    with pytest.raises(SandboxNotFoundException, match="e2b-gone not found"):
        Sandbox.update_network("e2b-gone", {"allow_internet_access": False})
    sandbox.kill()
    with pytest.raises(SandboxNotFoundException, match=f"{sandbox.sandbox_id} not found"):
        sandbox.update_network({"allow_internet_access": False})


def test_e2b48_a_deadline_of_the_client_does_not_say_that_the_policy_is_written(ate: Ate):
    sandbox = _create(ate)
    ate.state.delays["SetEnvironmentEgressPolicy"] = 2
    with pytest.raises(TimeoutException, match="within 0.5s.*may or may not be written") as timed_out:
        sandbox.update_network({"allow_internet_access": False}, request_timeout=0.5)
    assert "is written" not in str(timed_out.value)


@pytest.mark.parametrize("network", ALLOW_ALL_UPDATES)
def test_e2b50_update_network_allow_all_setting(ate: Ate, monkeypatch, network):
    monkeypatch.setenv("SUBSTRATE_ENV_E2B_INTERNET_ACCESS", "allow-all")
    sandbox = _create(ate, allow_internet_access=False)
    sandbox.update_network(network)
    Sandbox.update_network(sandbox.sandbox_id, network)
    assert _policy_sets(ate) == [(sandbox.sandbox_id, ALLOW_ALL, True)] * 2
