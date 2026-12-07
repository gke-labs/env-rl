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

from dataclasses import FrozenInstanceError, fields
from datetime import datetime, timedelta, timezone

import pytest

from ate_env_rl import (
    EgressEnforcement,
    EgressHostCheck,
    EgressPolicy,
    EgressPolicyUpdate,
    EgressRule,
    EnvironmentStatus,
    HttpRule,
    HttpsRule,
    Ports,
    ProcessOutput,
    ProcessState,
    SandboxProtocolError,
    Signal,
    TlsPassthroughRule,
)
from ate_env_rl._gen.ateenv.v1alpha import env_pb2, guest_pb2
from ate_env_rl.types import (
    _egress_host_check_from_pb,
    _egress_policy_from_pb,
    _egress_policy_to_pb,
    _egress_policy_update_from_pb,
    _environment_info_from_pb,
    _process_info_from_pb,
    _process_output_from_pb,
)


def test_process_state_values_match_proto():
    for member in ProcessState:
        assert guest_pb2.ProcessState.Value(f"PROCESS_STATE_{member.name}") == member
    assert len(ProcessState) == len(guest_pb2.ProcessState.keys())


def test_signal_values_match_proto():
    for member in Signal:
        assert guest_pb2.Signal.Value(f"SIGNAL_{member.name}") == member
    # Every proto signal except UNSPECIFIED has a Python member.
    assert {f"SIGNAL_{m.name}" for m in Signal} == set(guest_pb2.Signal.keys()) - {
        "SIGNAL_UNSPECIFIED"
    }


def test_environment_info_without_template():
    pb = env_pb2.Environment(
        id="dev1", atespace="team-a", status=env_pb2.ENVIRONMENT_STATUS_SUSPENDED
    )
    info = _environment_info_from_pb(pb)
    assert info.id == "dev1"
    assert info.atespace == "team-a"
    assert info.template is None
    assert info.status == EnvironmentStatus.SUSPENDED


def test_environment_info_with_template():
    pb = env_pb2.Environment(
        id="dev1",
        atespace="default",
        template=env_pb2.Template(name="big-env", atespace="ns1"),
        status=env_pb2.ENVIRONMENT_STATUS_RUNNING,
    )
    info = _environment_info_from_pb(pb)
    assert info.template is not None
    assert (info.template.name, info.template.atespace) == ("big-env", "ns1")


def test_process_info_running():
    pb = guest_pb2.Process(
        process_id="p1", command=["sleep", "1"], pid=42, state=guest_pb2.PROCESS_STATE_RUNNING
    )
    info = _process_info_from_pb(pb)
    assert info.process_id == "p1"
    assert info.command == ("sleep", "1")
    assert info.pid == 42
    assert info.state == ProcessState.RUNNING and info.running
    assert info.started_at is None
    assert info.finished_at is None


def test_process_info_exited():
    pb = guest_pb2.Process(process_id="p1", state=guest_pb2.PROCESS_STATE_EXITED, exit_code=143)
    info = _process_info_from_pb(pb)
    assert not info.running
    assert info.exit_code == 143


def test_process_output_variants():
    assert _process_output_from_pb(guest_pb2.ProcessOutput(stdout=b"a")) == ProcessOutput(stdout=b"a")
    assert _process_output_from_pb(guest_pb2.ProcessOutput(stderr=b"b")) == ProcessOutput(stderr=b"b")
    out = _process_output_from_pb(
        guest_pb2.ProcessOutput(
            exit=guest_pb2.Process(process_id="p", state=guest_pb2.PROCESS_STATE_EXITED, exit_code=9)
        )
    )
    assert out.stdout is None and out.stderr is None
    assert out.exit is not None and out.exit.exit_code == 9
    with pytest.raises(ValueError):
        _process_output_from_pb(guest_pb2.ProcessOutput())


def test_process_info_timestamps_are_utc():
    started = datetime(2026, 8, 25, 12, 0, 0, tzinfo=timezone.utc)
    finished = datetime(2026, 8, 25, 12, 0, 5, 500_000, tzinfo=timezone.utc)
    pb = guest_pb2.Process(process_id="p1", state=guest_pb2.PROCESS_STATE_EXITED, exit_code=0)
    pb.started_at.FromDatetime(started)
    pb.finished_at.FromDatetime(finished)
    info = _process_info_from_pb(pb)
    assert info.started_at == started
    assert info.finished_at == finished
    assert info.started_at.tzinfo == timezone.utc
    assert info.finished_at.tzinfo == timezone.utc


def test_eg16_egress_types_mirror_the_proto_fields():
    """EG-16: each public egress type has exactly the fields of its proto
    message (AllPorts becomes the bool Ports.all). EG-46: so does
    EgressEnforcement."""
    for cls, message in [
        (EgressPolicy, env_pb2.EgressPolicy),
        (EgressEnforcement, env_pb2.EgressEnforcement),
        (EgressRule, env_pb2.EgressRule),
        (HttpRule, env_pb2.HttpRule),
        (HttpsRule, env_pb2.HttpsRule),
        (TlsPassthroughRule, env_pb2.TlsPassthroughRule),
        (Ports, env_pb2.Ports),
    ]:
        assert {f.name for f in fields(cls)} == set(message.DESCRIPTOR.fields_by_name), cls


def test_eg16_egress_policy_round_trip_every_field():
    """EG-16: every field converts to the proto and back unchanged."""
    policy = EgressPolicy(
        rules=(
            EgressRule(http=HttpRule(hostnames=("example.com",))),
            EgressRule(http=HttpRule(hostnames=("a.example", "*.b.example"), ports=Ports(numbers=(80, 8080)))),
            EgressRule(https=HttpsRule(hostnames=("pypi.org",))),
            EgressRule(https=HttpsRule(hostnames=("*",), ports=Ports(all=True))),
            EgressRule(
                tls_passthrough=TlsPassthroughRule(
                    hostnames=("files.pythonhosted.org",), ports=Ports(numbers=(443,))
                )
            ),
            EgressRule(tls_passthrough=TlsPassthroughRule(hostnames=("git.example",), ports=Ports(all=True))),
        )
    )
    pb = _egress_policy_to_pb(policy)
    assert pb == env_pb2.EgressPolicy(
        rules=[
            env_pb2.EgressRule(http=env_pb2.HttpRule(hostnames=["example.com"])),
            env_pb2.EgressRule(
                http=env_pb2.HttpRule(
                    hostnames=["a.example", "*.b.example"], ports=env_pb2.Ports(numbers=[80, 8080])
                )
            ),
            env_pb2.EgressRule(https=env_pb2.HttpsRule(hostnames=["pypi.org"])),
            env_pb2.EgressRule(
                https=env_pb2.HttpsRule(hostnames=["*"], ports=env_pb2.Ports(all=env_pb2.AllPorts()))
            ),
            env_pb2.EgressRule(
                tls_passthrough=env_pb2.TlsPassthroughRule(
                    hostnames=["files.pythonhosted.org"], ports=env_pb2.Ports(numbers=[443])
                )
            ),
            env_pb2.EgressRule(
                tls_passthrough=env_pb2.TlsPassthroughRule(
                    hostnames=["git.example"], ports=env_pb2.Ports(all=env_pb2.AllPorts())
                )
            ),
        ]
    )
    assert not pb.rules[0].http.HasField("ports")
    assert _egress_policy_from_pb(pb) == policy
    assert _egress_policy_from_pb(env_pb2.EgressPolicy.FromString(pb.SerializeToString())) == policy


def test_eg16_egress_policy_edge_shapes():
    """EG-16: an empty policy stays a set, empty message; a rule with no
    protocol and Ports with both fields reach the server as they are, for it
    to refuse; a rule with two protocols cannot be sent."""
    assert _egress_policy_to_pb(EgressPolicy()) == env_pb2.EgressPolicy()
    assert _egress_policy_from_pb(env_pb2.EgressPolicy()) == EgressPolicy()

    odd = EgressPolicy(
        rules=(EgressRule(), EgressRule(https=HttpsRule(hostnames=("x.example",), ports=Ports(all=True, numbers=(1,))))),
    )
    pb = _egress_policy_to_pb(odd)
    assert pb.rules[0].WhichOneof("protocol") is None
    assert pb.rules[1].https.ports.HasField("all")
    assert list(pb.rules[1].https.ports.numbers) == [1]
    assert _egress_policy_from_pb(pb) == odd

    with pytest.raises(ValueError, match="one protocol"):
        _egress_policy_to_pb(
            EgressPolicy(rules=(EgressRule(http=HttpRule(hostnames=("a",)), https=HttpsRule(hostnames=("a",))),))
        )


def test_eg46_egress_host_check_covers_every_result():
    """EG-46: each member of the EgressHostCheck.result oneof converts to a
    public result, and a result the client does not know fails loudly."""
    oneof = env_pb2.EgressHostCheck.DESCRIPTOR.oneofs_by_name["result"]
    assert {f.name for f in oneof.fields} == {"addresses", "nxdomain", "no_records", "error"}
    pb = env_pb2.EgressHostCheck(hostname="a.example", addresses=env_pb2.EgressHostAddresses(ips=["192.0.2.1", "2001:db8::1"]))
    assert _egress_host_check_from_pb(pb) == EgressHostCheck(
        hostname="a.example", result="addresses", ips=("192.0.2.1", "2001:db8::1")
    )
    pb = env_pb2.EgressHostCheck(hostname="b.example", error="SERVFAIL")
    assert _egress_host_check_from_pb(pb) == EgressHostCheck(hostname="b.example", result="error", error="SERVFAIL")
    for kind in ("nxdomain", "no_records"):
        pb = env_pb2.EgressHostCheck(hostname="c.example")
        getattr(pb, kind).SetInParent()
        assert _egress_host_check_from_pb(pb) == EgressHostCheck(hostname="c.example", result=kind)
    with pytest.raises(SandboxProtocolError):
        _egress_host_check_from_pb(env_pb2.EgressHostCheck(hostname="d.example"))


def test_eg46_egress_enforcement_from_pb():
    """EG-46: a SetEnvironmentEgressPolicyResponse becomes an
    EgressPolicyUpdate. enforcement is None when the response has none, and
    else carries the probed hostnames in order and the wait, to the
    microsecond. An empty enforcement is kept: the call waited for nothing."""
    pb = env_pb2.SetEnvironmentEgressPolicyResponse(egress_policy=env_pb2.EgressPolicy())
    assert _egress_policy_update_from_pb(pb) == EgressPolicyUpdate(policy=EgressPolicy())
    pb.enforcement.SetInParent()
    assert _egress_policy_update_from_pb(pb).enforcement == EgressEnforcement()
    pb.enforcement.probed_hostnames.extend(["b.example", "a.example"])
    pb.enforcement.waited.FromTimedelta(timedelta(seconds=15, microseconds=250))
    assert _egress_policy_update_from_pb(pb) == EgressPolicyUpdate(
        policy=EgressPolicy(),
        enforcement=EgressEnforcement(
            probed_hostnames=("b.example", "a.example"),
            waited=timedelta(seconds=15, microseconds=250),
        ),
    )
    update = _egress_policy_update_from_pb(pb)
    with pytest.raises(FrozenInstanceError):
        update.policy = EgressPolicy()  # type: ignore[misc]
    with pytest.raises(FrozenInstanceError):
        update.enforcement.waited = timedelta(0)  # type: ignore[misc]
