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

import math
from dataclasses import FrozenInstanceError
from datetime import datetime, timedelta, timezone
from fractions import Fraction

import grpc.aio
import pytest

from ate_env_rl import (
    Client,
    EgressEnforcement,
    EgressHostCheck,
    EgressPolicy,
    EgressPolicyUpdate,
    EgressRule,
    EnvironmentStatus,
    FailedPreconditionError,
    GoldenSnapshotState,
    HttpsRule,
    InvalidArgumentError,
    NotFoundError,
    PortCapability,
    Ports,
    PullCheckResult,
    PullCheckStatus,
    RpcError,
    ServerInfo,
    SuspendMode,
)
from ate_env_rl._gen.ateenv.v1alpha import env_pb2, env_pb2_grpc, guest_pb2_grpc
from ate_env_rl.client import (
    _MAX_GRPC_RECV_BYTES,
    _MAX_TIMEOUT_S,
    _auth_interceptors,
    _grpc_timeout,
    _normalize_target,
)

from .fakes import (
    FakeEnvironmentService,
    FakeFileSystemService,
    FakeProc,
    FakeProcessService,
)


def test_normalize_target():
    assert _normalize_target("localhost:7777") == "localhost:7777"
    assert _normalize_target("http://localhost:7777") == "localhost:7777"
    assert _normalize_target("https://api.example.com:443/") == "api.example.com:443"


def test_enum_values_match_proto():
    for member in EnvironmentStatus:
        assert env_pb2.EnvironmentStatus.Value(f"ENVIRONMENT_STATUS_{member.name}") == member
    for member in SuspendMode:
        assert env_pb2.SuspendMode.Value(f"SUSPEND_MODE_{member.name}") == member
    for member in PullCheckStatus:
        assert env_pb2.PullCheckStatus.Value(f"PULL_CHECK_STATUS_{member.name}") == member
    assert {
        name.removeprefix("PULL_CHECK_STATUS_") for name in env_pb2.PullCheckStatus.keys()
    } == {member.name for member in PullCheckStatus}


async def test_create_uses_server_defaults(fake_stack):
    client, fakes = fake_stack
    env = await client.create("dev1")
    assert env.id == "dev1"
    assert env.atespace == "ate-env"
    stored = fakes.environments.environments[("ate-env", "dev1")]
    assert stored.template.name == "default-template"
    assert stored.template.atespace == "ate-env"


async def test_create_omits_template_when_not_given(fake_stack):
    client, fakes = fake_stack
    await client.create("dev1")
    assert not fakes.environments.last_create_request.HasField("template")


async def test_create_with_image_reports_derived_template(fake_stack):
    client, fakes = fake_stack
    image = "docker.io/library/python@sha256:" + "0123456789abcdef" * 4
    env = await client.create("dev3", rootfs_image=image)
    assert fakes.environments.last_create_request.rootfs_image == image
    info = await env.info()
    assert info.template is not None
    assert info.template.name == "default-template-0123456789ab"


async def test_create_with_image_and_base_template(fake_stack):
    client, fakes = fake_stack
    image = "docker.io/library/python@sha256:" + "0123456789abcdef" * 4
    env = await client.create("dev4", template_name="py-base", rootfs_image=image)
    info = await env.info()
    assert info.template.name == "py-base-0123456789ab"


async def test_create_omits_image_when_not_given(fake_stack):
    client, fakes = fake_stack
    await client.create("dev5")
    assert fakes.environments.last_create_request.rootfs_image == ""


async def test_create_duplicate_maps_to_rpc_error_with_code(fake_stack):
    client, _ = fake_stack
    await client.create("dev1")
    with pytest.raises(RpcError, match="already exists") as exc_info:
        await client.create("dev1")
    assert exc_info.value.code == grpc.StatusCode.ALREADY_EXISTS


async def test_create_empty_id_rejected(fake_stack):
    client, _ = fake_stack
    with pytest.raises(InvalidArgumentError, match="id is required"):
        await client.create("")


async def test_create_with_template(fake_stack):
    client, _ = fake_stack
    env = await client.create(
        "dev2", atespace="team-a", template_name="big-env", template_atespace="ns1"
    )
    info = await env.info()
    assert info.atespace == "team-a"
    assert info.template is not None
    assert info.template.name == "big-env"
    assert info.template.atespace == "ns1"


async def test_lifecycle_roundtrip(fake_stack):
    client, _ = fake_stack
    await client.create("dev1")

    info = await client.get("dev1")
    assert info.status == EnvironmentStatus.RUNNING

    await client.suspend("dev1")
    info = await client.get("dev1")
    assert info.status == EnvironmentStatus.SUSPENDED

    await client.delete("dev1")
    with pytest.raises(NotFoundError):
        await client.get("dev1")


async def test_suspend_mode(fake_stack):
    client, fakes = fake_stack
    await client.create("dev1")

    # The default carries no mode on the wire, so an ate-env-api that predates
    # the field serves it as the durable suspend it always did.
    await client.suspend("dev1")
    assert fakes.environments.last_suspend_request.mode == env_pb2.SUSPEND_MODE_UNSPECIFIED
    await client.suspend("dev1", mode=SuspendMode.DURABLE)
    assert fakes.environments.last_suspend_request.mode == env_pb2.SUSPEND_MODE_UNSPECIFIED
    assert (await client.get("dev1")).status == EnvironmentStatus.SUSPENDED

    # The mode applies to a running environment: a suspended one is left as
    # it is, whatever the request asks for.
    await client.suspend("dev1", mode=SuspendMode.LOCAL)
    assert fakes.environments.last_suspend_request.mode == env_pb2.SUSPEND_MODE_LOCAL
    assert (await client.get("dev1")).status == EnvironmentStatus.SUSPENDED

    await client.create("dev2")
    await client.env("dev2").suspend(mode=SuspendMode.LOCAL)
    assert fakes.environments.last_suspend_request.mode == env_pb2.SUSPEND_MODE_LOCAL
    assert (await client.get("dev2")).status == EnvironmentStatus.PAUSED
    # A durable suspend of a paused environment does not wait for the upload.
    await client.suspend("dev2")
    assert (await client.get("dev2")).status == EnvironmentStatus.PAUSED

    with pytest.raises(ValueError):
        await client.suspend("dev1", mode=7)


async def test_get_missing_raises_not_found(fake_stack):
    client, _ = fake_stack
    with pytest.raises(NotFoundError, match='environment "nope" not found'):
        await client.get("nope")
    with pytest.raises(NotFoundError):
        await client.suspend("nope")
    with pytest.raises(NotFoundError):
        await client.delete("nope")
    with pytest.raises(NotFoundError):
        await client.fork("nope", 1)


async def test_fork(fake_stack):
    """AE-12: Client.fork and Env.fork send the request and return the copies."""
    client, fakes = fake_stack
    src = await client.create("src", atespace="team-a", worker_selector={"pool": "a"})

    copies = await client.fork("src", 2, atespace="team-a", id_prefix="b", worker_selector={"pool": "b"})
    req = fakes.environments.last_fork_request
    assert (req.id, req.atespace, req.count, req.id_prefix) == ("src", "team-a", 2, "b")
    assert dict(req.worker_selector) == {"pool": "b"}
    assert [(c.id, c.atespace) for c in copies] == [("b-0", "team-a"), ("b-1", "team-a")]
    assert (await copies[0].info()).worker_selector == {"pool": "b"}
    assert (await src.info()).status == EnvironmentStatus.SUSPENDED

    more = await src.fork(1, id_prefix="c")
    req = fakes.environments.last_fork_request
    assert not req.worker_selector and not req.ids
    assert [c.id for c in more] == ["c-0"]
    assert (await more[0].info()).worker_selector == {"pool": "a"}

    named = await client.fork("src", 0, atespace="team-a", ids=["x", "y"])
    assert [c.id for c in named] == ["x", "y"]

    with pytest.raises(InvalidArgumentError):
        await src.fork(65)
    with pytest.raises(RpcError) as exc_info:
        await client.fork("src", 1, atespace="team-a", ids=["x"])
    assert exc_info.value.code == grpc.StatusCode.ALREADY_EXISTS


async def test_server_info(fake_stack):
    client, _ = fake_stack
    info = await client.server_info()
    assert info == ServerInfo(
        server="sandboxenv-rl",
        version="v0.0.0-fake",
        substrate_version="unknown",
        features=(
            "rootfs_image",
            "pty",
            "suspend_mode",
            "image_status",
            "placement_domains",
            "warm_image",
            "egress_policy",
        ),
    )
    assert "pty" in info.features


async def test_server_info_unimplemented_on_an_older_server():
    # A server that predates GetServerInfo: the generated base servicer answers
    # UNIMPLEMENTED for each RPC.
    server = grpc.aio.server()
    env_pb2_grpc.add_EnvironmentServiceServicer_to_server(
        env_pb2_grpc.EnvironmentServiceServicer(), server
    )
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    client = Client(f"127.0.0.1:{port}")
    try:
        with pytest.raises(RpcError) as excinfo:
            await client.server_info()
        assert excinfo.value.code == grpc.StatusCode.UNIMPLEMENTED
    finally:
        await client.close()
        await server.stop(None)


async def test_ca73_mint_port_capability(fake_stack):
    """CA-73: Client.mint_port_capability and Env.mint_port_capability send the
    id, the atespace (default ate-env), the port and the ttl as given (unset
    when not given), return the capability and its expiry, and map the
    server's INVALID_ARGUMENT for a fractional or sub-60 s ttl."""
    client, fakes = fake_stack
    before = datetime.now(timezone.utc).replace(microsecond=0)
    got = await client.mint_port_capability("env1", 8000)
    assert isinstance(got, PortCapability)
    assert got.capability.startswith("v2.")
    assert before + timedelta(hours=1) <= got.expire_time <= datetime.now(timezone.utc) + timedelta(hours=1)
    await client.mint_port_capability("env1", 8001, atespace="team-a", ttl=120)
    await client.mint_port_capability("env1", 8002, ttl=timedelta(minutes=2))
    await client.env("env2", atespace="team-b").mint_port_capability(8003, ttl=600)
    await client.env("env3").mint_port_capability(8004)
    for ttl in (90.5, 59, timedelta(seconds=60, microseconds=1)):
        with pytest.raises(InvalidArgumentError):
            await client.mint_port_capability("env1", 8000, ttl=ttl)

    assert [(r.id, r.atespace, r.port) for r in fakes.environments.mint_requests] == [
        ("env1", "ate-env", 8000),
        ("env1", "team-a", 8001),
        ("env1", "ate-env", 8002),
        ("env2", "team-b", 8003),
        ("env3", "ate-env", 8004),
        ("env1", "ate-env", 8000),
        ("env1", "ate-env", 8000),
        ("env1", "ate-env", 8000),
    ]
    ttls = [
        (r.time_to_live.seconds, r.time_to_live.nanos) if r.HasField("time_to_live") else None
        for r in fakes.environments.mint_requests
    ]
    assert ttls == [
        None,
        (120, 0),
        (120, 0),
        (600, 0),
        None,
        (90, 500_000_000),
        (59, 0),
        (60, 1_000),
    ]

async def test_ca73_mint_port_capability_span(fake_stack, spans):
    """CA-73/CA-77: the mint_port_capability span names the environment and
    atespace and carries no capability or MAC on success or error."""
    from ate_env_rl import TracerConfig
    from ate_env_rl.telemetry import tracing

    client, _ = fake_stack
    client.tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))
    await client.mint_port_capability("env1", 8000)
    await client.env("env2", atespace="team-b").mint_port_capability(8003, ttl=600)
    with pytest.raises(InvalidArgumentError):
        await client.mint_port_capability("env1", 8000, ttl=59)

    minted = [s for s in spans.get_finished_spans() if s.name == "ate_env_client.mint_port_capability"]
    assert len(minted) == 3
    assert dict(minted[0].attributes)["ate.actor.name"] == "env1"
    assert dict(minted[0].attributes)["ate.atespace"] == "ate-env"
    assert dict(minted[1].attributes)["ate.actor.name"] == "env2"
    assert dict(minted[1].attributes)["ate.atespace"] == "team-b"
    for span in minted:
        values = [str(v) for v in span.attributes.values()]
        values += [str(v) for e in span.events for v in e.attributes.values()]
        values.append(span.status.description or "")
        assert not any(v.startswith("v2.") or f"{port:064x}" in v for v in values for port in (8000, 8003))


async def test_env_factory_makes_no_rpc(fake_stack):
    client, fakes = fake_stack
    env = client.env("ghost", atespace="team-a")
    assert env.id == "ghost"
    assert env.atespace == "team-a"
    assert fakes.environments.environments == {}


async def test_env_handle_lifecycle_uses_its_atespace(fake_stack):
    client, fakes = fake_stack
    await client.create("dev1", atespace="team-a")
    env = client.env("dev1", atespace="team-a")

    info = await env.info()
    assert (info.atespace, info.id) == ("team-a", "dev1")

    await env.suspend()
    stored = fakes.environments.environments[("team-a", "dev1")]
    assert stored.status == env_pb2.ENVIRONMENT_STATUS_SUSPENDED

    await env.delete()
    assert ("team-a", "dev1") not in fakes.environments.environments


async def test_unreachable_server_maps_to_rpc_error():
    client = Client("127.0.0.1:1")
    try:
        with pytest.raises(RpcError) as exc_info:
            await client.get("dev1")
        assert exc_info.value.code == grpc.StatusCode.UNAVAILABLE
    finally:
        await client.close()


async def test_close_shuts_down_owned_channel():
    client = Client("127.0.0.1:1")
    await client.close()
    assert client._channel.get_state() == grpc.ChannelConnectivity.SHUTDOWN


async def test_external_channel_not_closed():
    channel = grpc.aio.insecure_channel("127.0.0.1:1")
    client = Client(channel=channel)
    await client.close()
    assert channel.get_state() != grpc.ChannelConnectivity.SHUTDOWN
    await channel.close()


async def test_auth_interceptor_sends_bearer_on_all_call_shapes():
    def auth_headers(ctx: grpc.aio.ServicerContext) -> bytes:
        vals = [v for k, v in (ctx.invocation_metadata() or ()) if k == "authorization"]
        return "|".join(vals).encode() if vals else b"<none>"

    async def uu(req, ctx):
        return auth_headers(ctx)

    async def us(req, ctx):
        yield auth_headers(ctx)

    async def su(req_iter, ctx):
        async for _ in req_iter:
            pass
        return auth_headers(ctx)

    async def ss(req_iter, ctx):
        async for _ in req_iter:
            pass
        yield auth_headers(ctx)

    def ident(x):
        return x

    server = grpc.aio.server()
    server.add_generic_rpc_handlers(
        (
            grpc.method_handlers_generic_handler(
                "t",
                {
                    "UU": grpc.unary_unary_rpc_method_handler(uu, ident, ident),
                    "US": grpc.unary_stream_rpc_method_handler(us, ident, ident),
                    "SU": grpc.stream_unary_rpc_method_handler(su, ident, ident),
                    "SS": grpc.stream_stream_rpc_method_handler(ss, ident, ident),
                },
            ),
        )
    )
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    ch = grpc.aio.insecure_channel(f"127.0.0.1:{port}", interceptors=_auth_interceptors("TOK"))

    async def gen():
        yield b""

    try:
        assert await ch.unary_unary("/t/UU", ident, ident)(b"") == b"Bearer TOK"
        assert [x async for x in ch.unary_stream("/t/US", ident, ident)(b"")] == [b"Bearer TOK"]
        assert await ch.stream_unary("/t/SU", ident, ident)(gen()) == b"Bearer TOK"
        assert [x async for x in ch.stream_stream("/t/SS", ident, ident)(gen())] == [b"Bearer TOK"]
    finally:
        await ch.close()
        await server.stop(None)


@pytest.mark.parametrize("external_channel", [False, True], ids=["owned", "external"])
async def test_auth_token_sent_once_across_unary_and_streaming_env_rpcs(external_channel):
    seen_auth: list[tuple[str, list[str]]] = []

    class RequireBearerInterceptor(grpc.aio.ServerInterceptor):
        async def intercept_service(self, continuation, handler_call_details):
            vals = [
                v
                for k, v in (handler_call_details.invocation_metadata or ())
                if k == "authorization"
            ]
            seen_auth.append((handler_call_details.method, vals))
            if vals != ["Bearer s3cr3t"]:
                async def unauth_unary(req, ctx):
                    await ctx.abort(grpc.StatusCode.UNAUTHENTICATED, "missing or invalid bearer")
                return grpc.unary_unary_rpc_method_handler(unauth_unary)
            return await continuation(handler_call_details)

    server = grpc.aio.server(interceptors=[RequireBearerInterceptor()])
    fakes_env = FakeEnvironmentService()
    fakes_proc = FakeProcessService()
    fakes_fs = FakeFileSystemService()
    env_pb2_grpc.add_EnvironmentServiceServicer_to_server(fakes_env, server)
    guest_pb2_grpc.add_ProcessServiceServicer_to_server(fakes_proc, server)
    guest_pb2_grpc.add_FileSystemServiceServicer_to_server(fakes_fs, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()

    # A caller-owned channel has no auth interceptors: the client must still
    # send the token on its own unary RPCs and on the Env RPCs.
    channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}") if external_channel else None
    client = Client(f"127.0.0.1:{port}", channel=channel, auth_token="s3cr3t")
    try:
        env = await client.create("dev1")
        await env.info()
        await env.write_file("/workspace/hello.txt", b"hello world")
        assert await env.read_file_bytes("/workspace/hello.txt") == b"hello world"
        fakes_proc.next_procs.append(
            FakeProc(chunks=[("stdout", b"ok\n")], exit_code=0, echo_stdin=True)
        )
        res = await env.shell("cat", stdin=b"in")
        assert res.exit_code == 0
        assert res.stdout == "ok\nin"
        await client.suspend("dev1")
        await client.delete("dev1")
    finally:
        await client.close()
        if channel is not None:
            await channel.close()
        await server.stop(None)

    methods = {m for m, _ in seen_auth}
    assert "/ateenv.v1alpha.EnvironmentService/CreateEnvironment" in methods
    assert "/ateenv.v1alpha.EnvironmentService/GetEnvironment" in methods
    assert "/ateenv.v1alpha.EnvironmentService/SuspendEnvironment" in methods
    assert "/ateenv.v1alpha.EnvironmentService/DeleteEnvironment" in methods
    assert "/ateenv.v1alpha.FileSystemService/WriteFile" in methods
    assert "/ateenv.v1alpha.FileSystemService/ReadFile" in methods
    assert "/ateenv.v1alpha.ProcessService/StartProcess" in methods
    assert "/ateenv.v1alpha.ProcessService/WriteProcessInput" in methods
    assert "/ateenv.v1alpha.ProcessService/StreamProcessOutput" in methods
    for method, vals in seen_auth:
        assert vals == ["Bearer s3cr3t"], f"unexpected authorization headers on {method}: {vals}"


@pytest.mark.parametrize("external_channel", [False, True], ids=["owned", "external"])
@pytest.mark.parametrize(
    ("env_token", "auth_token", "want"),
    [
        ("from-env", None, ["Bearer from-env"]),
        ("  from-env\n", None, ["Bearer from-env"]),
        (" \n", None, []),
        ("from-env", "explicit", ["Bearer explicit"]),
        ("from-env", "", []),
        (None, None, []),
    ],
    ids=[
        "env-used",
        "padded-env-stripped",
        "whitespace-env-sends-none",
        "explicit-wins",
        "empty-opts-out",
        "unset-sends-none",
    ],
)
async def test_auth_token_falls_back_to_substrate_env_auth_token(
    monkeypatch, external_channel, env_token, auth_token, want
):
    if env_token is None:
        monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
    else:
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", env_token)
    seen_auth: list[list[str]] = []

    class RecordAuthInterceptor(grpc.aio.ServerInterceptor):
        async def intercept_service(self, continuation, handler_call_details):
            seen_auth.append([
                v
                for k, v in (handler_call_details.invocation_metadata or ())
                if k == "authorization"
            ])
            return await continuation(handler_call_details)

    server = grpc.aio.server(interceptors=[RecordAuthInterceptor()])
    env_pb2_grpc.add_EnvironmentServiceServicer_to_server(FakeEnvironmentService(), server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}") if external_channel else None
    client = Client(f"127.0.0.1:{port}", channel=channel, auth_token=auth_token)
    try:
        await client.create("dev1")
    finally:
        await client.close()
        if channel is not None:
            await channel.close()
        await server.stop(None)

    assert seen_auth == [want]


async def test_create_passes_worker_selector(fake_stack):
    client, fakes = fake_stack
    await client.create("dev1", worker_selector={"ate-env/domain": "d0", "tier": "hot"})
    sent = fakes.environments.last_create_request.worker_selector
    assert dict(sent) == {"ate-env/domain": "d0", "tier": "hot"}
    info = await client.get("dev1")
    assert info.worker_selector == {"ate-env/domain": "d0", "tier": "hot"}


async def test_create_omits_worker_selector_when_not_given(fake_stack):
    client, fakes = fake_stack
    await client.create("dev1")
    assert len(fakes.environments.last_create_request.worker_selector) == 0
    assert (await client.get("dev1")).worker_selector == {}


async def test_environment_info_stays_hashable(fake_stack):
    client, _ = fake_stack
    await client.create("dev1", worker_selector={"ate-env/domain": "d0"})
    info = await client.get("dev1")
    assert hash(info) == hash(await client.get("dev1"))
    assert len({info, await client.get("dev1")}) == 1


async def test_get_reports_node(fake_stack):
    client, fakes = fake_stack
    await client.create("dev1")
    assert (await client.get("dev1")).node == ""
    fakes.environments.environments[("ate-env", "dev1")].node = "gke-pool-a-7"
    assert (await client.get("dev1")).node == "gke-pool-a-7"


IMAGE = "docker.io/library/python@sha256:" + "0123456789abcdef" * 4


async def test_image_status_reports_a_missing_template_without_creating_it(fake_stack):
    client, fakes = fake_stack
    status = await client.image_status(IMAGE)
    assert status.rootfs_image == IMAGE
    assert status.template.name == "default-template-0123456789ab"
    assert status.template.atespace == "ate-env"
    assert status.template_exists is False
    assert status.golden is GoldenSnapshotState.NONE
    assert fakes.environments.image_templates == {}


async def test_image_status_ensure_derives_the_template_and_reports_the_bake(fake_stack):
    client, fakes = fake_stack
    status = await client.image_status(IMAGE, ensure=True, template_name="layered")
    assert status.template.name == "layered-0123456789ab"
    assert status.template_exists is True
    assert status.golden is GoldenSnapshotState.PENDING
    key = ("ate-env", "layered-0123456789ab")
    fakes.environments.image_templates[key].golden = env_pb2.GOLDEN_SNAPSHOT_STATE_READY
    fakes.environments.image_templates[key].golden_tag = "golden-7"
    status = await client.image_status(IMAGE, template_name="layered")
    assert status.golden is GoldenSnapshotState.READY
    assert status.golden_tag == "golden-7"
    fakes.environments.image_templates[key].golden = env_pb2.GOLDEN_SNAPSHOT_STATE_FAILED
    fakes.environments.image_templates[key].golden_error = "GoldenActorCrashed: boom"
    status = await client.image_status(IMAGE, template_name="layered")
    assert status.golden is GoldenSnapshotState.FAILED
    assert status.golden_error == "GoldenActorCrashed: boom"


async def test_image_status_rejects_an_unpinned_image(fake_stack):
    client, _ = fake_stack
    with pytest.raises(InvalidArgumentError):
        await client.image_status("docker.io/library/python:3.11")


async def test_eg16_egress_policy(fake_stack):
    """EG-16: as EG-15 for Go. create sends egress_policy, and
    set_egress_policy and get_egress_policy (on the Client and on an Env)
    take and return the public EgressPolicy, as stored, and the server's
    errors."""
    client, fakes = fake_stack

    def https(*hosts):
        return EgressRule(https=HttpsRule(hostnames=hosts))

    policy = EgressPolicy(rules=(https("pypi.org"),))
    env = await client.create("dev1", egress_policy=policy)
    assert fakes.environments.last_create_request.egress_policy == env_pb2.EgressPolicy(
        rules=[env_pb2.EgressRule(https=env_pb2.HttpsRule(hostnames=["pypi.org"]))]
    )
    created = await client.get_egress_policy("dev1")
    assert created == EgressPolicy(
        rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",), ports=Ports(numbers=(443,)))),)
    )
    with pytest.raises(InvalidArgumentError):
        await env.set_egress_policy(EgressPolicy(rules=(https("PyPI.org"),)))
    with pytest.raises(InvalidArgumentError):
        await client.set_egress_policy("dev1", None)

    update = await env.set_egress_policy(EgressPolicy(rules=(https("github.com"),)))
    assert update.enforcement is None
    stored = update.policy
    assert isinstance(stored, EgressPolicy)
    assert stored.rules[0].https.hostnames == ("github.com",)
    assert stored.rules[0].https.ports == Ports(numbers=(443,))
    assert await env.egress_policy() == stored
    assert await client.get_egress_policy("dev1") == stored

    with pytest.raises(NotFoundError):
        await client.set_egress_policy("absent", EgressPolicy())
    await client.create("plain")
    assert await client.get_egress_policy("plain") == EgressPolicy()
    with pytest.raises(NotFoundError):
        await client.get_egress_policy("absent")


async def test_eg46_check_egress(fake_stack):
    """EG-46, the check part: as EG-45 for Go. check_egress (on the Client
    and on an Env) returns the results of CheckEnvironmentEgress as public
    EgressHostChecks, in request order, and the server's errors."""
    client, fakes = fake_stack
    env = await client.create("dev1")
    fakes.environments.egress_answers.update(
        {"blocked.example.com": "nxdomain", "empty.example.com": "no_records", "slow.example.com": "error"}
    )
    hosts = ["pypi.org", "blocked.example.com", "empty.example.com", "slow.example.com"]
    want = [
        EgressHostCheck(hostname="pypi.org", result="addresses", ips=("192.0.2.1",)),
        EgressHostCheck(hostname="blocked.example.com", result="nxdomain"),
        EgressHostCheck(hostname="empty.example.com", result="no_records"),
        EgressHostCheck(hostname="slow.example.com", result="error", error="timeout"),
    ]
    assert await client.check_egress("dev1", hosts) == want
    assert await env.check_egress(tuple(hosts)) == want
    assert fakes.environments.egress_checks == [hosts, hosts]

    assert await env.check_egress([]) == []
    assert len(fakes.environments.egress_checks) == 2
    with pytest.raises(InvalidArgumentError):
        await env.check_egress(["*.example.com"])
    for one_name in ("pypi.org", b"pypi.org", bytearray(b"pypi.org")):
        with pytest.raises(TypeError, match="sequence of names"):
            await env.check_egress(one_name)
    with pytest.raises(NotFoundError):
        await client.check_egress("absent", ["pypi.org"])
    fakes.environments.egress_guest_old = True
    with pytest.raises(FailedPreconditionError):
        await env.check_egress(["pypi.org"])


async def test_eg46_set_egress_policy_wait(fake_stack):
    """EG-46, the wait part: as EG-44 for Go. set_egress_policy (on the
    Client and on an Env) sends wait_for_enforcement only with wait=True and
    returns the response's enforcement in an EgressPolicyUpdate, None without
    the wait. It does not call GetServerInfo itself."""
    client, fakes = fake_stack
    server = fakes.environments

    def https(*hosts):
        return EgressRule(https=HttpsRule(hostnames=hosts))

    def stored(*hosts):
        return EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=hosts, ports=Ports(numbers=(443,)))),))

    env = await client.create("dev1")
    first = await env.set_egress_policy(EgressPolicy(rules=(https("pypi.org", "github.com"),)))
    assert first == EgressPolicyUpdate(policy=stored("pypi.org", "github.com"))

    update = await env.set_egress_policy(EgressPolicy(rules=(https("github.com"),)), wait=True)
    assert update == EgressPolicyUpdate(
        policy=stored("github.com"),
        enforcement=EgressEnforcement(probed_hostnames=("pypi.org",), waited=timedelta(seconds=7)),
    )
    update = await client.set_egress_policy("dev1", EgressPolicy(), wait=True)
    assert update == EgressPolicyUpdate(
        policy=EgressPolicy(),
        enforcement=EgressEnforcement(probed_hostnames=("github.com",), waited=timedelta(seconds=7)),
    )
    assert await client.set_egress_policy("dev1", EgressPolicy()) == EgressPolicyUpdate(policy=EgressPolicy())
    assert server.egress_waits == [False, True, True, False]
    assert server.server_info_calls == 0


async def test_eg46_timeout_is_the_grpc_deadline(fake_stack):
    """EG-46, timeout=: set_egress_policy and check_egress (on the Client
    and on an Env) send timeout as the gRPC deadline and send none without
    it. A wait longer than the deadline is RpcError DEADLINE_EXCEEDED with
    the server's message, which names the hostnames that still resolve."""
    client, fakes = fake_stack
    server = fakes.environments
    env = await client.create("dev1")

    await client.set_egress_policy("dev1", EgressPolicy())
    await env.set_egress_policy(EgressPolicy(), wait=True, timeout=30)
    await client.check_egress("dev1", ["pypi.org"])
    await env.check_egress(["pypi.org"], timeout=20)
    await client.check_egress("dev1", [], timeout=10)
    none_set, set_30, none_check, check_20, check_10 = server.egress_deadlines
    assert none_set is None and none_check is None
    assert 25 < set_30 < 31
    assert 15 < check_20 < 21
    assert 5 < check_10 < 11

    pypi = EgressPolicy(rules=(EgressRule(https=HttpsRule(hostnames=("pypi.org",))),))
    await env.set_egress_policy(pypi)
    server.egress_wait_delay = 5
    with pytest.raises(RpcError) as excinfo:
        await env.set_egress_policy(EgressPolicy(), wait=True, timeout=1.5)
    assert excinfo.value.code == grpc.StatusCode.DEADLINE_EXCEEDED
    assert "still resolving: pypi.org" in str(excinfo.value)


async def test_eg46_timeout_takes_seconds_or_timedelta(fake_stack):
    """EG-46, timeout= values: a timedelta is sent as its seconds. A value of
    another type is TypeError. A negative, NaN or infinite one, a number too
    large for a float, or one above 100 years is ValueError. Both errors name
    timeout and are raised before any RPC."""
    client, fakes = fake_stack
    server = fakes.environments
    env = await client.create("dev1")

    await env.set_egress_policy(EgressPolicy(), timeout=timedelta(seconds=30))
    await env.check_egress(["pypi.org"], timeout=timedelta(seconds=20))
    set_30, check_20 = server.egress_deadlines
    assert 25 < set_30 < 31 and 15 < check_20 < 21

    bad_values = [
        ("5", TypeError),
        (True, TypeError),
        (-1, ValueError),
        (float("nan"), ValueError),
        (float("inf"), ValueError),
        (float("-inf"), ValueError),
        (10**400, ValueError),
        (_MAX_TIMEOUT_S + 1, ValueError),
        (1e12, ValueError),
        (1e308, ValueError),
        (timedelta.max, ValueError),
        (timedelta(seconds=-1), ValueError),
    ]
    for bad, error in bad_values:
        with pytest.raises(error, match="timeout"):
            await env.set_egress_policy(EgressPolicy(), wait=True, timeout=bad)
        with pytest.raises(error, match="timeout"):
            await client.check_egress("dev1", ["pypi.org"], timeout=bad)
    assert len(server.egress_deadlines) == 2
    assert server.egress_waits == [False]


def test_eg46_grpc_timeout_accepted_values():
    """EG-46: None sets no deadline. A number of seconds or a timedelta from
    zero to 100 years (3,153,600,000 s), both ends included, comes back as
    float seconds."""
    assert _MAX_TIMEOUT_S == 3_153_600_000
    assert _grpc_timeout(None) is None
    accepted = [
        (0, 0.0),
        (1.5, 1.5),
        (30, 30.0),
        (Fraction(1, 4), 0.25),
        (timedelta(0), 0.0),
        (timedelta(seconds=2), 2.0),
        (timedelta(milliseconds=1500), 1.5),
        (3_153_600_000, 3_153_600_000.0),
        (3_153_600_000.0, 3_153_600_000.0),
        (math.nextafter(3_153_600_000.0, 0.0), 3_153_599_999.9999995),
        (timedelta(days=36500), 3_153_600_000.0),
    ]
    for value, seconds in accepted:
        got = _grpc_timeout(value)
        assert isinstance(got, float) and got == seconds, value


@pytest.mark.parametrize(
    "bad",
    [
        float("inf"),
        float("-inf"),
        float("nan"),
        10**400,
        -(10**400),
        Fraction(10**400),
        10**5000,
        -(10**5000),
        -1,
        -0.5,
        Fraction(-1, 10**400),
        Fraction(-1, 10**5000),
        timedelta(seconds=-1),
    ],
    ids=[
        "inf",
        "-inf",
        "nan",
        "10**400",
        "-10**400",
        "Fraction(10**400)",
        "10**5000",
        "-10**5000",
        "-1",
        "-0.5",
        "Fraction(-1, 10**400)",
        "Fraction(-1, 10**5000)",
        "-1s",
    ],
)
def test_eg46_grpc_timeout_rejected_values(bad):
    """EG-46: a negative, NaN or infinite timeout, or a number too large for a
    float, is ValueError with the message of the other timeout errors. A
    negative number that a float rounds to -0.0 is refused too. The message
    is short: it does not print a number of hundreds of digits (10**400), or
    one above the 4300-digit limit of int to str (10**5000)."""
    message = "^ate_env_rl: timeout must be a finite number of seconds, zero or more, not .{1,60}$"
    with pytest.raises(ValueError, match=message):
        _grpc_timeout(bad)


@pytest.mark.parametrize(
    "bad",
    [
        3_153_600_001,
        math.nextafter(3_153_600_000.0, math.inf),
        1e12,
        1e308,
        10**300,
        Fraction(10**5000 + 1, 10**4990),
        timedelta(days=36500, microseconds=1),
        timedelta.max,
    ],
    ids=[
        "100y+1s",
        "next float above 100y",
        "1e12",
        "1e308",
        "10**300",
        "Fraction of 5000 digits",
        "100y+1us",
        "timedelta.max",
    ],
)
def test_eg46_grpc_timeout_rejects_above_100_years(bad):
    """EG-46: a finite timeout above 100 years (3,153,600,000 s), as a number
    or a timedelta, is ValueError. The message names the bound and prints the
    value as float seconds, so it stays short for a number of many digits."""
    with pytest.raises(ValueError) as excinfo:
        _grpc_timeout(bad)
    message = str(excinfo.value)
    assert message.startswith(
        "ate_env_rl: timeout must be at most 3153600000 seconds (100 years), not "
    )
    assert len(message) < 120


async def test_eg46_timeout_of_100_years_reaches_the_server(fake_stack):
    """EG-46: a call with the largest accepted timeout, 100 years, reaches the
    server with a deadline that has not expired. grpc fails a call with
    DEADLINE_EXCEEDED, and does not send it, when the deadline is after 11
    April 2262, so this test also holds the bound below that limit."""
    client, fakes = fake_stack
    server = fakes.environments
    env = await client.create("dev1")

    await client.check_egress("dev1", ["pypi.org"], timeout=_MAX_TIMEOUT_S)
    await env.set_egress_policy(EgressPolicy(), wait=True, timeout=timedelta(days=36500))
    await env.probe(timeout=3_153_600_000.0)
    assert len(server.egress_deadlines) == 2 and server.probe_calls == 1
    for remaining in (*server.egress_deadlines, *server.probe_deadlines):
        assert remaining > 3600


async def test_eg46_timeout_above_100_years_sends_no_rpc(fake_stack):
    """EG-46: every Client call that takes timeout refuses one above 100 years
    with ValueError and sends nothing."""
    client, fakes = fake_stack
    server = fakes.environments
    env = await client.create("dev1")
    info_calls = server.server_info_calls

    for bad in (_MAX_TIMEOUT_S + 1, 1e12, 1e308, timedelta.max):
        calls = [
            lambda: client.list_environments(timeout=bad),
            lambda: client.delete("dev1", timeout=bad),
            lambda: client.set_egress_policy("dev1", EgressPolicy(), wait=True, timeout=bad),
            lambda: client.check_egress("dev1", ["pypi.org"], timeout=bad),
            lambda: client.probe("dev1", timeout=bad),
            lambda: client.server_info(timeout=bad),
            lambda: env.set_egress_policy(EgressPolicy(), timeout=bad),
            lambda: env.check_egress(["pypi.org"], timeout=bad),
            lambda: env.probe(timeout=bad),
            lambda: env.is_alive(timeout=bad),
        ]
        for call in calls:
            with pytest.raises(ValueError, match="timeout must be at most 3153600000 seconds"):
                await call()
    assert server.egress_deadlines == [] and server.egress_waits == []
    assert server.probe_calls == 0 and server.server_info_calls == info_calls
    assert server.list_timeouts == [] and server.deleted_call_ids == []
    assert ("ate-env", "dev1") in server.environments


async def test_eg16_empty_egress_policy_is_sent(fake_stack):
    """An empty policy (deny all) is sent as a set field, not dropped: a
    server tells it from no policy."""
    client, fakes = fake_stack
    await client.create("deny", egress_policy=EgressPolicy())
    assert fakes.environments.last_create_request.HasField("egress_policy")
    await client.create("unset")
    assert not fakes.environments.last_create_request.HasField("egress_policy")
    stored = await client.set_egress_policy("deny", EgressPolicy())
    assert stored == EgressPolicyUpdate(policy=EgressPolicy())


async def test_dns_target_enables_round_robin_by_default(monkeypatch):
    """Exact lowercase dns:/// targets automatically add grpc.lb_policy_name=round_robin
    unless the caller sets grpc.lb_policy_name or grpc.service_config."""
    calls: list[tuple[str, str, object]] = []
    orig_insecure = grpc.aio.insecure_channel

    def fake_insecure(target, options=None, interceptors=None):
        calls.append(("insecure", target, options))
        return orig_insecure("127.0.0.1:1")

    def fake_secure(target, credentials, options=None, interceptors=None):
        calls.append(("secure", target, options))
        return orig_insecure("127.0.0.1:1")

    monkeypatch.setattr(grpc.aio, "insecure_channel", fake_insecure)
    monkeypatch.setattr(grpc.aio, "secure_channel", fake_secure)

    recv_default = ("grpc.max_receive_message_length", _MAX_GRPC_RECV_BYTES)

    c1 = Client("dns:///ate-env-api-headless.ate-env.svc.cluster.local:7777")
    await c1.close()
    assert calls[-1] == (
        "insecure",
        "dns:///ate-env-api-headless.ate-env.svc.cluster.local:7777",
        [recv_default, ("grpc.lb_policy_name", "round_robin")],
    )

    c2 = Client(
        "dns:///ate-env-api-headless.ate-env.svc.cluster.local:7777",
        credentials=grpc.ssl_channel_credentials(),
        channel_options=[("grpc.max_receive_message_length", 1024)],
    )
    await c2.close()
    assert calls[-1] == (
        "secure",
        "dns:///ate-env-api-headless.ate-env.svc.cluster.local:7777",
        [
            ("grpc.max_receive_message_length", 1024),
            ("grpc.lb_policy_name", "round_robin"),
        ],
    )

    # https://dns:/// strips https:// before the prefix check and gets TLS + round_robin.
    c_https = Client("https://dns:///ate-env-api-headless.ate-env.svc.cluster.local:7777")
    await c_https.close()
    assert calls[-1] == (
        "secure",
        "dns:///ate-env-api-headless.ate-env.svc.cluster.local:7777",
        [recv_default, ("grpc.lb_policy_name", "round_robin")],
    )

    # Explicit caller lb_policy_name is respected and not overridden.
    c3 = Client(
        "dns:///ate-env-api-headless.ate-env.svc.cluster.local:7777",
        channel_options=[("grpc.lb_policy_name", "pick_first")],
    )
    await c3.close()
    assert calls[-1] == (
        "insecure",
        "dns:///ate-env-api-headless.ate-env.svc.cluster.local:7777",
        [recv_default, ("grpc.lb_policy_name", "pick_first")],
    )

    # Explicit caller grpc.service_config suppresses automatic grpc.lb_policy_name.
    svc_cfg = '{"loadBalancingConfig":[{"pick_first":{}}]}'
    c_sc = Client(
        "dns:///ate-env-api-headless.ate-env.svc.cluster.local:7777",
        channel_options=[("grpc.service_config", svc_cfg)],
    )
    await c_sc.close()
    assert calls[-1] == (
        "insecure",
        "dns:///ate-env-api-headless.ate-env.svc.cluster.local:7777",
        [recv_default, ("grpc.service_config", svc_cfg)],
    )

    # Non-dns:/// targets, dns: without slashes, and uppercase DNS:/// keep pick_first.
    for endpoint, expected_target in [
        ("ate-env-api.ate-env.svc.cluster.local:7777", "ate-env-api.ate-env.svc.cluster.local:7777"),
        ("dns:ate-env-api.ate-env.svc.cluster.local:7777", "dns:ate-env-api.ate-env.svc.cluster.local:7777"),
        ("DNS:///ate-env-api-headless.ate-env.svc.cluster.local:7777", "DNS:///ate-env-api-headless.ate-env.svc.cluster.local:7777"),
    ]:
        c = Client(endpoint)
        await c.close()
        assert calls[-1] == ("insecure", expected_target, [recv_default])


async def test_round_robin_spreads_calls_across_servers():
    """Verify real gRPC round_robin spreads RPCs across endpoints while pick_first pins to one."""
    servers = []
    counts = [0, 0]

    class _CountingEnvService(FakeEnvironmentService):
        def __init__(self, idx: int):
            super().__init__()
            self._idx = idx

        async def GetServerInfo(self, request, context):
            counts[self._idx] += 1
            return await super().GetServerInfo(request, context)

    ports = []
    for idx in range(2):
        srv = grpc.aio.server()
        env_pb2_grpc.add_EnvironmentServiceServicer_to_server(_CountingEnvService(idx), srv)
        ports.append(srv.add_insecure_port("127.0.0.1:0"))
        await srv.start()
        servers.append(srv)

    target = f"ipv4:127.0.0.1:{ports[0]},127.0.0.1:{ports[1]}"
    try:
        # Default pick_first pins all calls to a single backend.
        c_pf = Client(target)
        try:
            for _ in range(10):
                await c_pf.server_info()
        finally:
            await c_pf.close()
        assert sorted(counts) == [0, 10]

        # round_robin spreads calls across both backends.
        counts[0] = counts[1] = 0
        c_rr = Client(target, channel_options=[("grpc.lb_policy_name", "round_robin")])
        try:
            for _ in range(20):
                await c_rr.server_info()
        finally:
            await c_rr.close()
        assert counts[0] > 0 and counts[1] > 0
        assert sum(counts) == 20
    finally:
        for srv in servers:
            await srv.stop(None)


async def test_ae37_check_image_pull_result(fake_stack):
    client, fakes = fake_stack
    img = "us-central1-docker.pkg.dev/proj/repo/img@sha256:" + "0123456789abcdef" * 4

    # Default OK response plus request field forwarding (float probe_timeout).
    res = await client.check_image_pull(
        img,
        template_name="custom",
        template_atespace="t-space",
        atespace="run-space",
        worker_selector={"ate-env/domain": "d0"},
        probe_timeout=45.5,
    )
    assert isinstance(res, PullCheckResult)
    assert res.status is PullCheckStatus.OK
    assert res.node == "node-1"
    assert res.detail == ""
    assert res.duration == pytest.approx(0.05)
    assert res.undeleted_actor == ""
    assert res.undeleted_template == ""
    assert hash(res) == hash(
        PullCheckResult(
            status=PullCheckStatus.OK,
            node="node-1",
            duration=res.duration,
        )
    )
    with pytest.raises(FrozenInstanceError):
        res.node = "mutated"  # type: ignore[misc]

    req = fakes.environments.pull_requests[-1]
    assert req.rootfs_image == img
    assert req.template.name == "custom"
    assert req.template.atespace == "t-space"
    assert req.atespace == "run-space"
    assert dict(req.worker_selector) == {"ate-env/domain": "d0"}
    assert req.probe_timeout.ToTimedelta() == timedelta(seconds=45.5)

    # Failure statuses (DENIED, NOT_FOUND, ERROR), timedelta probe_timeout, and leftover fields.
    for pb_status, want_status in (
        (env_pb2.PULL_CHECK_STATUS_DENIED, PullCheckStatus.DENIED),
        (env_pb2.PULL_CHECK_STATUS_NOT_FOUND, PullCheckStatus.NOT_FOUND),
        (env_pb2.PULL_CHECK_STATUS_ERROR, PullCheckStatus.ERROR),
    ):
        pb_resp = env_pb2.CheckImagePullResponse(
            status=pb_status,
            detail=f"detail for {want_status.name}",
            node="node-x",
            undeleted_actor="pull-probe-0123456789abcdef",
            undeleted_template="pull-probe-0123456789abcdef",
        )
        pb_resp.duration.FromTimedelta(timedelta(milliseconds=1250))
        fakes.environments.pull_responses[img] = pb_resp
        got = await client.check_image_pull(img, probe_timeout=timedelta(seconds=30))
        assert got.status is want_status
        assert got.detail == f"detail for {want_status.name}"
        assert got.node == "node-x"
        assert got.duration == pytest.approx(1.25)
        assert got.undeleted_actor == "pull-probe-0123456789abcdef"
        assert got.undeleted_template == "pull-probe-0123456789abcdef"
        assert fakes.environments.pull_requests[-1].probe_timeout.ToTimedelta() == timedelta(seconds=30)

    # Non-positive probe_timeout values are sent on the wire so the server rejects them (matching Go).
    for non_positive, want_delta in (
        (0, timedelta(0)),
        (-1, timedelta(seconds=-1)),
        (timedelta(0), timedelta(0)),
        (timedelta(seconds=-1), timedelta(seconds=-1)),
    ):
        await client.check_image_pull(img, probe_timeout=non_positive)
        assert fakes.environments.pull_requests[-1].probe_timeout.ToTimedelta() == want_delta

    # Invalid probe_timeout values are rejected locally before any RPC.
    before = len(fakes.environments.pull_requests)
    for bad, exc_type in (
        (True, TypeError),
        (False, TypeError),
        ("10", TypeError),
        (float("inf"), ValueError),
        (float("-inf"), ValueError),
        (float("nan"), ValueError),
        (1e20, ValueError),
        (-1e20, ValueError),
        (1e308, ValueError),
        (10**400, ValueError),
        (-(10**400), ValueError),
        (1e-9, ValueError),
        (-1e-9, ValueError),
        (Fraction(1, 10**400), ValueError),
        (Fraction(-1, 10**400), ValueError),
    ):
        with pytest.raises(exc_type, match="probe_timeout"):
            await client.check_image_pull(img, probe_timeout=bad)  # type: ignore[arg-type]
    assert len(fakes.environments.pull_requests) == before

    # gRPC error mapping (InvalidArgument, FailedPrecondition).
    fakes.environments.pull_fail = (grpc.StatusCode.INVALID_ARGUMENT, "bad image")
    with pytest.raises(InvalidArgumentError, match="bad image"):
        await client.check_image_pull(img)
    fakes.environments.pull_fail = (grpc.StatusCode.FAILED_PRECONDITION, "no active worker")
    with pytest.raises(FailedPreconditionError, match="no active worker"):
        await client.check_image_pull(img)
    fakes.environments.pull_fail = None


async def test_ae37_check_image_pull_timeout(fake_stack):
    client, fakes = fake_stack
    img = "docker.io/library/python@sha256:" + "0123456789abcdef" * 4

    # Invalid timeout types/values fail before any RPC.
    for bad, exc_type in (
        (-1.0, ValueError),
        (timedelta(seconds=-1), ValueError),
        (float("nan"), ValueError),
        (True, TypeError),
        ("10", TypeError),
    ):
        with pytest.raises(exc_type):
            await client.check_image_pull(img, timeout=bad)  # type: ignore[arg-type]
    assert fakes.environments.pull_requests == []

    # Valid float and timedelta timeouts are passed as gRPC call deadlines.
    await client.check_image_pull(img, timeout=15.0)
    assert fakes.environments.pull_deadlines[-1] is not None
    assert 10 < fakes.environments.pull_deadlines[-1] < 16

    await client.check_image_pull(img, timeout=timedelta(seconds=20))
    assert fakes.environments.pull_deadlines[-1] is not None
    assert 15 < fakes.environments.pull_deadlines[-1] < 21

    # None leaves no deadline on the call.
    await client.check_image_pull(img, timeout=None)
    assert fakes.environments.pull_deadlines[-1] is None


async def test_ae37_check_image_pull_unimplemented(fake_stack):
    client, fakes = fake_stack
    img = "docker.io/library/python@sha256:" + "0123456789abcdef" * 4

    # Simulated older server via fake hook.
    fakes.environments.pull_unimplemented = True
    with pytest.raises(RpcError) as exc_info:
        await client.check_image_pull(img)
    assert exc_info.value.code == grpc.StatusCode.UNIMPLEMENTED

    # Bare generated servicer without CheckImagePull implemented.
    server = grpc.aio.server()
    env_pb2_grpc.add_EnvironmentServiceServicer_to_server(
        env_pb2_grpc.EnvironmentServiceServicer(), server
    )
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    old_client = Client(f"127.0.0.1:{port}")
    try:
        with pytest.raises(RpcError) as bare_exc:
            await old_client.check_image_pull(img)
        assert bare_exc.value.code == grpc.StatusCode.UNIMPLEMENTED
    finally:
        await old_client.close()
        await server.stop(None)
