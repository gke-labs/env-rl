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

import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path

import grpc
import pytest

from ate_env_rl import (
    EgressPolicy,
    FailedPreconditionError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    ProcessExitedError,
    ProcessLostError,
    RpcError,
    SandboxStartError,
    follow,
)
from ate_env_rl._gen.ateenv.v1alpha import env_pb2, env_pb2_grpc
from ate_env_rl.client import Client
from ate_env_rl.errors import map_rpc_error
from ate_env_rl.runtime.substrate_env_client import guest_infra_error
from ate_env_rl.telemetry import tracing


def repo_root() -> Path:
    d = Path(__file__).resolve().parent
    while True:
        if (d / "proto" / "testdata" / "client-parity").exists():
            return d
        if d.parent == d:
            raise RuntimeError("repo root not found")
        d = d.parent


def load_vector(name: str):
    with open(repo_root() / "proto" / "testdata" / "client-parity" / name) as f:
        return json.load(f)


@pytest.mark.parametrize("vector", load_vector("image_ref.json"))
def test_image_ref_attr(vector):
    # Python client image_ref_attr returns None instead of empty string for empty inputs
    assert tracing.image_ref_attr(vector["ref"]) == vector["want"]


@pytest.mark.parametrize("vector", load_vector("executable.json"))
def test_executable_attr(vector):
    # "argv" is a command given as words, "line" one for a shell.
    command = vector["argv"] if "argv" in vector else vector["line"]
    assert tracing.executable_attr(command) == vector["want"]


@pytest.mark.parametrize("vector", load_vector("semconv_mode.json"))
def test_rpc_semconv_mode(vector):
    assert tracing._rpc_semconv_mode(vector["value"]) == vector["want"]


@pytest.mark.parametrize("vector", load_vector("rpc_attrs.json"))
def test_rpc_attrs(vector, monkeypatch):
    mode = vector["mode"]
    monkeypatch.setenv("OTEL_SEMCONV_STABILITY_OPT_IN", mode)
    # The python client uses _RPC_SEMCONV_MODE internally which is set at import
    # we need to reload it or parse it
    if mode == "rpc/old":
        monkeypatch.setattr(tracing, "_RPC_SEMCONV_MODE", tracing._SEMCONV_OLD)
    elif mode == "rpc/dup":
        monkeypatch.setattr(tracing, "_RPC_SEMCONV_MODE", tracing._SEMCONV_DUP)
    else:
        monkeypatch.setattr(tracing, "_RPC_SEMCONV_MODE", tracing._SEMCONV_NEW)

    # An empty target in the vector is no target (None in Python).
    got = tracing.rpc_attrs(vector["service"], vector["method"], vector["target"] or None)
    assert got == vector["want"]


class _FakeRpcError(grpc.RpcError):
    def __init__(self, code, details, trailing=None):
        self._code, self._details, self._trailing = code, details, trailing

    def code(self):
        return self._code

    def details(self):
        return self._details

    def trailing_metadata(self):
        return self._trailing


@pytest.mark.parametrize("vector", load_vector("error_mapping.json"))
async def test_error_mapping(vector, fake_stack):
    code_enum = [c for c in grpc.StatusCode if c.value[0] == vector["code"]][0]
    trailing = (
        (("ate-env-start-failure", vector["trailer"]),) if vector["trailer"] else ()
    )
    err = _FakeRpcError(code_enum, vector["message"], trailing)

    want = vector["want"]
    kind = want["kind"]
    if kind == "process_lost":
        # A process NOT_FOUND during an output follow (RS-22): Process.wait()
        # gets the status from the guest. Go: TestErrorMappingParity.
        client, fakes = fake_stack
        fakes.processes.output_script = [
            {"end": {"code": vector["code"], "message": vector["message"]}}
        ]
        with pytest.raises(ProcessLostError) as exc_info:
            await client.env("dev1").process("p1").wait()
        mapped = exc_info.value
        assert isinstance(mapped, NotFoundError)
        assert mapped.status == f"grpc {code_enum.name}"
        assert guest_infra_error(mapped, "dev1").retryable == want["retryable"]
        return

    mapped = map_rpc_error(err)
    expected_class = {
        "not_found": NotFoundError,
        "invalid_argument": InvalidArgumentError,
        "permission_denied": PermissionDeniedError,
        "failed_precondition": FailedPreconditionError,
        "process_exited": ProcessExitedError,
        "start_error": SandboxStartError,
        "rpc": RpcError,
    }[kind]

    assert isinstance(mapped, expected_class)

    if kind == "start_error":
        assert mapped.reason == want.get("reason")
        assert mapped.status == f"grpc {code_enum.name}"
        assert code_enum.value[0] == want["code"]

    # retryable is the runtime's call: exec_async turns each guest error into
    # an InfrastructureError, as the Go client's Retryable classifies it.
    assert guest_infra_error(mapped, "dev1").retryable == want["retryable"]


def _error_code(err: BaseException) -> int:
    """The gRPC status code number an SDK error carries."""
    if isinstance(err, RpcError):
        return err.code.value[0]
    if isinstance(err, (SandboxStartError, ProcessLostError)):
        return grpc.StatusCode[err.status.removeprefix("grpc ")].value[0]
    if isinstance(err, NotFoundError):
        return grpc.StatusCode.NOT_FOUND.value[0]
    if isinstance(err, InvalidArgumentError):
        return grpc.StatusCode.INVALID_ARGUMENT.value[0]
    raise AssertionError(f"no code for {err!r}")


@pytest.mark.parametrize("v", load_vector("output_resume.json"), ids=lambda v: v["name"])
async def test_parity_output_resume(v, fake_stack, monkeypatch):
    """RS-29: Env.shell() against each scripted vector of output_resume.json
    opens StreamProcessOutput at the listed offsets and returns the output
    and exit code, or raises an error of the listed kind. The Go client reads
    the same file (TestParityOutputResume)."""
    monkeypatch.setattr(follow, "_BACKOFF_S", (0.001, 0.005))
    client, fakes = fake_stack
    fakes.processes.output_script = [dict(a) for a in v["attempts"]]
    task = asyncio.ensure_future(client.env("dev1").shell("x"))

    def on_hold(end):
        if end.get("cancel"):
            task.cancel()
        if end.get("close"):
            asyncio.ensure_future(client.close())

    fakes.processes.on_hold = on_hold
    want = v["want"]
    w = want.get("error")
    try:
        result = await task
        err = None
    except BaseException as e:  # asyncio.CancelledError is the kind "cancelled"
        result, err = None, e
    assert fakes.processes.output_offsets() == want["offsets"]
    if w is None:
        assert err is None, err
        assert (result.stdout, result.stderr, result.exit_code) == (
            want["stdout"],
            want["stderr"],
            want["exit_code"],
        )
        return
    assert err is not None, f"shell() = {result}, want a {w['kind']} error"
    kind = w["kind"]
    if kind == "cancelled":
        # Python's cancel is asyncio.CancelledError, which has no code.
        assert isinstance(err, asyncio.CancelledError)
        return
    ok = {
        "start_error": isinstance(err, SandboxStartError),
        "client_closed": isinstance(err, RpcError),
        "not_found": isinstance(err, NotFoundError) and not isinstance(err, ProcessLostError),
        "process_lost": isinstance(err, ProcessLostError)
        and err.received == w.get("received"),
        "invalid_argument": isinstance(err, InvalidArgumentError),
        "rpc": isinstance(err, RpcError),
    }[kind]
    assert ok, f"shell() raised {err!r}, not of kind {kind}"
    assert _error_code(err) == w["code"]
    assert guest_infra_error(err, "dev1").retryable == w["retryable"]


def test_metric_families(monkeypatch):
    pytest.importorskip("prometheus_client")
    from ate_env_rl.telemetry import metrics

    # Build the collectors without enable_client_metrics(), which is a
    # one-way, process-global switch, in histogram maps of this test's own,
    # as test_telemetry_metrics.py does, so the module's maps are untouched.
    monkeypatch.setattr(metrics, "_HISTOGRAMS", {})
    monkeypatch.setattr(metrics, "_SUBPHASE_HISTOGRAMS", {})
    monkeypatch.setattr(metrics, "_EXTREMES", {})
    monkeypatch.setattr(metrics, "_EXTREME_VALUES", {})
    collectors = []
    # The families both clients record (the Go client: AC-G10 of
    # docs/plans/go-client-parity), each with its max and min gauges.
    for op in ("exec", "suspend"):
        collectors.append(metrics._histogram(op))
        name, doc = metrics.CLIENT_FAMILIES[op]
        metrics._observe_extremes(name, doc, ["status"], {"status": "ok"}, 0.0)
    for phase in ("ready_to_first_command", "ttfi", "grade", "read_file", "write_file"):
        collectors.append(metrics._subphase_histogram(phase))
        name, doc = metrics.SUBPHASE_FAMILIES[phase]
        metrics._observe_extremes(
            name, doc, ["status", "source"], {"status": "ok", "source": "direct"}, 0.0
        )
    for mx, mn in metrics._EXTREMES.values():
        collectors += [mx, mn]
    kinds = {"histogram": "Histogram", "gauge": "Gauge"}

    vectors = load_vector("metric_families.json")
    assert sorted(v["name"] for v in vectors) == sorted(c._name for c in collectors)
    for v in vectors:
        found = [c for c in collectors if c._name == v["name"]]
        assert found, f"metric family {v['name']} not found in client metrics"
        c = found[0]
        assert type(c).__name__ == kinds[v["type"]]
        assert c._documentation == v["help"]
        assert list(c._labelnames) == v["labels"]
        if v["type"] == "histogram":
            assert list(c._kwargs.get("buckets", [])) == v["buckets"]


def test_rpc_coverage():
    vectors = load_vector("rpc_coverage.json")

    services = env_pb2.DESCRIPTOR.services_by_name
    env_service = services["EnvironmentService"]

    for method in env_service.methods:
        assert method.name in vectors, f"RPC {method.name} not found in coverage vector"
        mapping = vectors[method.name]
        # "image_status(ensure=True)": the method, and the call that sends the RPC.
        python_method_name = mapping["python"].split("(")[0]
        assert hasattr(Client, python_method_name), (
            f"Python Client missing method {python_method_name} for RPC {method.name}"
        )


SHARED_SPAN_OPERATIONS = {
    "create_environment",
    "get_environment",
    "list_environments",
    "set_environment_time_to_live",
    "set_environment_egress_policy",
    "get_environment_egress_policy",
    "check_environment_egress",
    "probe_environment",
    "suspend_environment",
    "delete_environment",
    "fork_environment",
    "create_snapshot",
    "get_snapshot",
    "list_snapshots",
    "delete_snapshot",
    "set_snapshot_time_to_live",
    "get_server_info",
    "get_image_status",
    "ensure_image_template",
    "list_placement_domains",
    "warm_image",
    "check_image_pull",
    "mint_port_capability",
    "start_process",
    "exec",
    "read_file",
    "write_file",
}


def test_spans_coverage():
    ops = {v["operation"] for v in load_vector("spans.json")}
    missing = SHARED_SPAN_OPERATIONS - ops
    assert not missing, f"spans.json missing shared operations: {sorted(missing)}"


@pytest.mark.parametrize(
    "v",
    load_vector("spans.json"),
    ids=lambda v: v.get("name", v["operation"]),
)
async def test_spans_parity(v, spans, fake_stack):
    """17.1 and 17.2: span names and ate.* / ate_env.* attributes from spans.json.

    The Go suite reads the same file (TestSpansParity). python_only entries
    add to the expected attributes here; go_only entries apply to Go only.
    """
    from ate_env_rl import CommandTimeoutError, TracerConfig
    from ate_env_rl._gen.ateenv.v1alpha import guest_pb2
    from ate_env_rl.errors import RpcError
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.loop_runner import LoopRunner
    from ate_env_rl.runtime.substrate_env_client import SubstrateEnvClientRuntime
    from ate_env_rl.types import Task

    from .fakes import FakeProc

    client, fakes = fake_stack
    client.tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))
    fakes.environments.template_selectors[("t-space", "layered")] = {}
    fakes.environments.template_selectors[("x-space", "layered")] = {}
    fakes.filesystem.files["notes.txt"] = b"hello world"

    op = v["operation"]
    inputs = v.get("inputs", {})

    id_val = inputs.get("id")
    atespace = inputs.get("atespace")
    template = inputs.get("template")
    template_atespace = inputs.get("template_atespace")
    rootfs = inputs.get("rootfs_image", "")
    path = inputs.get("path", "")
    content = inputs.get("content", "")
    command = inputs.get("command", [])
    timeout_ms = inputs.get("timeout_ms")
    source_env_id = inputs.get("source_environment_id")
    source_snapshot = inputs.get("source_snapshot")
    atespace_kw = {"atespace": atespace} if atespace is not None else {}

    if op == "create_snapshot":
        await client.create(source_env_id, **atespace_kw)
    elif op in ("get_snapshot", "delete_snapshot", "set_snapshot_time_to_live"):
        await client.create("traced", **atespace_kw)
        await client.create_snapshot(id_val, "traced", **atespace_kw)
    elif source_snapshot:
        await client.create("traced", **atespace_kw)
        await client.create_snapshot(source_snapshot, "traced", **atespace_kw)
    elif id_val and op != "create_environment":
        create_kwargs: dict = {"id": id_val}
        if atespace is not None:
            create_kwargs["atespace"] = atespace
        if template is not None:
            create_kwargs["template_name"] = template
        if template_atespace is not None:
            create_kwargs["template_atespace"] = template_atespace
        try:
            await client.create(**create_kwargs)
        except RpcError as e:
            if e.code != grpc.StatusCode.ALREADY_EXISTS:
                raise

    spans.clear()

    env = client.env(id_val, **atespace_kw) if id_val else None
    if op == "create_environment":
        kwargs: dict = {"id": id_val}
        if atespace is not None:
            kwargs["atespace"] = atespace
        if template is not None:
            kwargs["template_name"] = template
        if template_atespace is not None:
            kwargs["template_atespace"] = template_atespace
        if rootfs:
            kwargs["rootfs_image"] = rootfs
        await client.create(**kwargs)
    elif op == "get_environment":
        await client.get(id_val, **atespace_kw)
    elif op == "list_environments":
        await client.list_environments(**atespace_kw)
    elif op == "set_environment_time_to_live":
        fake_stack[1].environments.time_to_live = True
        await client.set_time_to_live(id_val, 60, **atespace_kw)
    elif op == "set_environment_egress_policy":
        await client.set_egress_policy(id_val, EgressPolicy(), **atespace_kw)
    elif op == "get_environment_egress_policy":
        # An existing environment with no stored policy returns an empty deny-all policy.
        await client.get_egress_policy(id_val, **atespace_kw)
    elif op == "check_environment_egress":
        # No hostnames: the server answers without a guest.
        await client.check_egress(id_val, [], **atespace_kw)
    elif op == "probe_environment":
        await client.probe(id_val, **atespace_kw)
    elif op == "suspend_environment":
        await client.suspend(id_val, **atespace_kw)
    elif op == "delete_environment":
        await client.delete(id_val, **atespace_kw)
    elif op == "fork_environment":
        await client.fork(id_val, 1, source_snapshot=source_snapshot, **atespace_kw)
    elif op == "create_snapshot":
        await client.create_snapshot(id_val, source_env_id, **atespace_kw)
    elif op == "get_snapshot":
        await client.get_snapshot(id_val, **atespace_kw)
    elif op == "list_snapshots":
        await client.list_snapshots(**atespace_kw)
    elif op == "delete_snapshot":
        await client.delete_snapshot(id_val, **atespace_kw)
    elif op == "set_snapshot_time_to_live":
        fakes.environments.environment_store = True
        await client.set_snapshot_time_to_live(id_val, 60, **atespace_kw)
    elif op == "get_server_info":
        await client.server_info()
    elif op in ("get_image_status", "ensure_image_template"):
        kwargs = {"ensure": op == "ensure_image_template"}
        if template is not None:
            kwargs["template_name"] = template
        if template_atespace is not None:
            kwargs["template_atespace"] = template_atespace
        if atespace is not None:
            kwargs["atespace"] = atespace
        await client.image_status(rootfs, **kwargs)
    elif op == "list_placement_domains":
        kwargs = {}
        if template is not None:
            kwargs["template_name"] = template
        if template_atespace is not None:
            kwargs["template_atespace"] = template_atespace
        if atespace is not None:
            kwargs["atespace"] = atespace
        await client.list_placement_domains(**kwargs)
    elif op == "warm_image":
        kwargs = {}
        if template is not None:
            kwargs["template_name"] = template
        if atespace is not None:
            kwargs["atespace"] = atespace
        if template_atespace is not None:
            kwargs["template_atespace"] = template_atespace
        await client.warm_image(rootfs, nodes=1, **kwargs)
    elif op == "check_image_pull":
        kwargs = {}
        if template is not None:
            kwargs["template_name"] = template
        if atespace is not None:
            kwargs["atespace"] = atespace
        if template_atespace is not None:
            kwargs["template_atespace"] = template_atespace
        await client.check_image_pull(rootfs, **kwargs)
    elif op == "mint_port_capability":
        await client.mint_port_capability(id_val, inputs["port"], **atespace_kw)
    elif op == "start_process":
        await env.start_process(command)
    elif op == "exec":
        # output_breaks fails that many StreamProcessOutput calls with
        # UNAVAILABLE before they reach the process (RS-42).
        fakes.processes.output_breaks = inputs.get("output_breaks", 0)
        if timeout_ms is not None:
            fakes.processes.next_procs.append(
                FakeProc(signal=guest_pb2.SIGNAL_KILL, timed_out=True)
            )
        runtime = SubstrateEnvClientRuntime(
            env_id=id_val,
            atespace=atespace or "ate-env",
            env=env,
            loop_runner=LoopRunner(),
        )
        h = SandboxHandle(
            sandbox_id=id_val,
            endpoint="",
            task=Task(id="mock", image="mock"),
            run_id="r1",
            backend=None,
            runtime=runtime,
        )
        h.tracer = client.tracer
        if timeout_ms is not None:
            with pytest.raises(CommandTimeoutError):
                await h.exec_async(command, timeout_s=timeout_ms / 1000.0)
        else:
            await h.exec_async(command)
    elif op == "read_file":
        [chunk async for chunk in env.read_file(path)]
    elif op == "write_file":
        await env.write_file(path, content.encode("utf-8"))

    ended: dict[str, list] = {}
    for finished in spans.get_finished_spans():
        ended.setdefault(finished.name, []).append(finished)

    expected_name = "ate_env_client." + v["expected_span"]
    assert expected_name in ended, (
        f"span {expected_name} not found in {list(ended.keys())}"
    )
    span = ended[expected_name][-1]
    got_attrs = dict(span.attributes)

    want = dict(v.get("expected_attributes", {}))
    py_only = v.get("python_only")
    if py_only:
        want.update(py_only.get("attributes", {}))

    for k, wv in want.items():
        if not (k.startswith("ate.") or k.startswith("ate_env.")):
            continue
        assert k in got_attrs, f"op {op}: missing {k}, got {got_attrs}"
        gv = got_attrs[k]
        assert type(gv) is type(wv) and gv == wv, (
            f"op {op}: {k} = {gv!r} ({type(gv).__name__}), want {wv!r} ({type(wv).__name__})"
        )

    for k, gv in got_attrs.items():
        if not (k.startswith("ate.") or k.startswith("ate_env.")):
            continue
        assert k in want, f"op {op}: unexpected {k}={gv}"


class _ScriptedMint(env_pb2_grpc.EnvironmentServiceServicer):
    """Answers MintPortCapability with the reply of one vector of
    mint_port_capability.json and keeps the requests it got."""

    def __init__(self, reply: dict):
        self.reply = reply
        self.requests: list[env_pb2.MintPortCapabilityRequest] = []

    async def MintPortCapability(self, request, context):
        self.requests.append(request)
        if "code" in self.reply:
            code = [c for c in grpc.StatusCode if c.value[0] == self.reply["code"]][0]
            await context.abort(code, self.reply["message"])
        resp = env_pb2.MintPortCapabilityResponse(capability=self.reply["capability"])
        resp.expire_time.FromSeconds(self.reply["expire_time"])
        return resp


@pytest.mark.parametrize("via", ["client", "env"])
@pytest.mark.parametrize(
    "v", load_vector("mint_port_capability.json"), ids=lambda v: v["name"]
)
async def test_ca73_mint_port_capability_parity(v, via):
    """CA-73: Client.mint_port_capability and Env.mint_port_capability against
    a fake server scripted by mint_port_capability.json send the id, the
    atespace (default ate-env), the port and the ttl as given (unset when not
    given), return the capability and its expiry, and map the server's errors.
    The Go suite reads the same file (TestCA73MintPortCapability)."""
    servicer = _ScriptedMint(v["reply"])
    server = grpc.aio.server()
    env_pb2_grpc.add_EnvironmentServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    client = Client(f"127.0.0.1:{port}")
    inputs = v["inputs"]
    atespace_kw = {"atespace": inputs["atespace"]} if "atespace" in inputs else {}
    ttl_kw = {"ttl": inputs["ttl"]} if "ttl" in inputs else {}
    if via == "client":
        call = client.mint_port_capability(inputs["id"], inputs["port"], **atespace_kw, **ttl_kw)
    else:
        call = client.env(inputs["id"], **atespace_kw).mint_port_capability(
            inputs["port"], **ttl_kw
        )
    want = v["want"]
    try:
        if "error" not in want:
            got = await call
            assert got.capability == want["capability"]
            assert got.expire_time == datetime.fromtimestamp(
                want["expire_time"], tz=timezone.utc
            )
        else:
            expected = {
                "invalid_argument": InvalidArgumentError,
                "permission_denied": PermissionDeniedError,
                "failed_precondition": FailedPreconditionError,
                "rpc": RpcError,
            }[want["error"]]
            with pytest.raises(expected) as exc_info:
                await call
            if want["error"] == "rpc":
                assert exc_info.value.code.value[0] == want["code"]
    finally:
        await client.close()
        await server.stop(None)

    assert len(servicer.requests) == 1
    got_req = servicer.requests[0]
    want_req = v["want_request"]
    assert (got_req.id, got_req.atespace, got_req.port) == (
        want_req["id"],
        want_req["atespace"],
        want_req["port"],
    )
    if "ttl" in want_req:
        assert got_req.HasField("time_to_live")
        assert (got_req.time_to_live.seconds, got_req.time_to_live.nanos) == (
            want_req["ttl"]["seconds"],
            want_req["ttl"]["nanos"],
        )
    else:
        assert not got_req.HasField("time_to_live")
