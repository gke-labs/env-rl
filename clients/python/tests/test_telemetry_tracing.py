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

"""Tracing: the no-op path, span names, nesting, and W3C context on the wire.

Tests that need OpenTelemetry skip cleanly in a venv without the tracing extra.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import textwrap
from datetime import timedelta

import grpc
import grpc.aio
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from ate_env_rl import AsyncSandboxFleet, Client, FleetConfig, SandboxFleet, Task
from ate_env_rl._gen.ateenv.v1alpha import env_pb2_grpc, guest_pb2_grpc
from ate_env_rl.config import TracerConfig, ValidationError
from ate_env_rl.loop_runner import LoopRunner
from ate_env_rl.telemetry import tracing

from .fakes import (
    FakeEnvironmentService,
    FakeFileSystemService,
    FakeProc,
    FakeProcessService,
)

DIGEST = "sha256:" + "ab" * 32
IMAGE = f"registry.example/swe/repo-a@{DIGEST}"


# --- no-op path (runs with and without the extra) ------------------------ #


def test_import_does_not_load_opentelemetry():
    code = textwrap.dedent(
        """
        import sys
        import ate_env_rl, ate_env_rl.telemetry, ate_env_rl.telemetry.tracing
        loaded = sorted(m for m in sys.modules if m.split(".")[0] == "opentelemetry")
        assert not loaded, loaded
        print("ok")
        """
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "ok"


def test_tracer_config_defaults_and_validation():
    cfg = TracerConfig()
    assert cfg.enable_tracing is False
    assert cfg.trace_service_name == "ate-env-client"
    with pytest.raises(ValidationError, match="enable_traces"):
        TracerConfig(enable_traces=True)
    with pytest.raises(ValidationError):
        TracerConfig(trace_service_name="")
    fleet_cfg = FleetConfig.from_dict({"backend": "mock", "tracing": {"enable_tracing": True}})
    assert fleet_cfg.tracing == TracerConfig(enable_tracing=True)
    assert FleetConfig.from_dict(fleet_cfg.to_dict()) == fleet_cfg
    with pytest.raises(ValidationError, match="bogus"):
        FleetConfig(tracing={"bogus": 1})


async def test_disabled_tracing_is_a_noop():
    assert tracing.create_tracer_manager(TracerConfig()) == (None, None)
    assert tracing.tracer_from_config(TracerConfig()) is None
    client = Client("127.0.0.1:1")
    assert client.tracer is None
    await client.close()
    assert tracing.inject_metadata([("a", "b")]) == [("a", "b")]
    tracing.mark_error(None, "ignored")


def test_tracer_config_is_exported_and_to_dict_is_json_serializable():
    import ate_env_rl

    assert ate_env_rl.TracerConfig is TracerConfig
    cfg = FleetConfig(backend="mock", tracing=TracerConfig(enable_tracing=True))
    data = json.loads(json.dumps(cfg.to_dict()))
    assert data["tracing"] == {"enable_tracing": True, "trace_service_name": "ate-env-client"}
    assert FleetConfig.from_dict(data) == cfg


async def test_missing_extra_logs_one_error(monkeypatch, caplog):
    monkeypatch.setattr(tracing, "_OTEL", False)
    monkeypatch.setattr(tracing, "_MISSING_LOGGED", False)
    caplog.set_level(logging.WARNING)
    cfg = TracerConfig(enable_tracing=True)
    for _ in range(3):
        client = Client("127.0.0.1:1", tracer_config=cfg)
        assert client.tracer is None
        await client.close()
    fleet = SandboxFleet(FleetConfig(backend="mock", tracing=cfg))
    fleet.load_tasks([Task(id="t", image="img")])
    assert fleet.run(lambda task, handle: handle.exec("echo hi").stdout)
    errors = [r for r in caplog.records if "tracing" in r.getMessage().lower()]
    assert len(errors) == 1, [r.getMessage() for r in errors]
    assert errors[0].levelno == logging.ERROR
    assert "ate-env-rl[tracing]" in errors[0].getMessage()
    assert tracing.OPENTELEMETRY_AVAILABLE is False


# --- OpenTelemetry fixtures ---------------------------------------------- #


def _by_name(finished):
    out: dict[str, list] = {}
    for s in finished:
        out.setdefault(s.name, []).append(s)
    return out


def _parent_name(span, finished):
    if span.parent is None:
        return None
    for s in finished:
        if s.context.span_id == span.parent.span_id:
            return s.name
    return "<missing>"


def _ancestors(span, finished):
    names = []
    by_id = {s.context.span_id: s for s in finished}
    cur = span
    while cur.parent is not None and cur.parent.span_id in by_id:
        cur = by_id[cur.parent.span_id]
        names.append(cur.name)
    return names


def format_span_tree(finished) -> str:
    """Render finished spans as an indented tree (one line per distinct path)."""
    by_id = {s.context.span_id: s for s in finished}
    children: dict[int | None, list] = {}
    for s in finished:
        pid = s.parent.span_id if s.parent is not None and s.parent.span_id in by_id else None
        children.setdefault(pid, []).append(s)
    lines: list[str] = []

    def walk(pid, depth):
        kids = sorted(children.get(pid, []), key=lambda s: s.start_time)
        # Collapse siblings with the same name into one line with a count.
        seen: dict[str, list] = {}
        for k in kids:
            seen.setdefault(k.name, []).append(k)
        for name, group in seen.items():
            count = f" x{len(group)}" if len(group) > 1 else ""
            lines.append(f"{'  ' * depth}{name}{count}")
            walk(group[0].context.span_id, depth + 1)

    walk(None, 0)
    return "\n".join(lines)


# --- tracer manager and decorators --------------------------------------- #


def _run_otel_script(code: str, **env: str) -> subprocess.CompletedProcess:
    """Run code in a fresh interpreter: the global TracerProvider is set once per process."""
    pytest.importorskip("opentelemetry.sdk")
    import os

    full_env = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_")}
    full_env.update(env)
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code)],
        capture_output=True,
        text=True,
        env=full_env,
        timeout=60,
    )


_APP_PROVIDER_AFTER_CLIENT = """
    import asyncio, logging, time
    logging.basicConfig(level=logging.WARNING)
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
    from ate_env_rl import Client, TracerConfig

    async def main():
        # Tracing starts before the application installs its provider.
        client = Client("127.0.0.1:1", tracer_config=TracerConfig(enable_tracing=True))
        installed = type(trace.get_tracer_provider()).__name__
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        trace.set_tracer_provider(provider)
        try:
            await client.get("e1", atespace="a")
        except Exception:
            pass
        await client.close()
        print(installed, [s.name for s in exporter.get_finished_spans()])

    start = time.monotonic()
    asyncio.run(main())
"""


def test_client_never_installs_a_provider_without_otlp_endpoint():
    out = _run_otel_script(_APP_PROVIDER_AFTER_CLIENT)
    assert out.returncode == 0, out.stderr
    # Nothing was installed, and the application's later provider receives
    # the client span.
    assert out.stdout.strip() == "ProxyTracerProvider ['ate_env_client.get_environment']"
    assert "Overriding of current TracerProvider is not allowed" not in out.stderr


# Replaces the OTLP exporter with an in-memory one, so the client's own
# provider can be inspected without a collector.
_FAKE_OTLP_EXPORTER = """
    import opentelemetry.exporter.otlp.proto.grpc.trace_exporter as otlp_mod
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
    otlp_exporter = InMemorySpanExporter()
    otlp_mod.OTLPSpanExporter = lambda *a, **k: otlp_exporter
"""


def test_client_exports_through_its_own_provider_when_endpoint_is_set():
    code = _FAKE_OTLP_EXPORTER + """
    import logging
    logging.basicConfig(level=logging.WARNING)
    from opentelemetry import trace
    from ate_env_rl.config import TracerConfig
    from ate_env_rl.telemetry import tracing

    tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))
    with tracing.start_span(tracer, "ate_env_client.op"):
        pass
    # The client's provider is never made global.
    assert type(trace.get_tracer_provider()).__name__ == "ProxyTracerProvider"
    provider = tracing._PRIVATE_PROVIDER
    assert provider.resource.attributes["service.name"] == "ate-env-client"
    provider.force_flush()
    assert [s.name for s in otlp_exporter.get_finished_spans()] == ["ate_env_client.op"]
    # Another service name shares the provider, with one warning.
    other = tracing.tracer_from_config(
        TracerConfig(enable_tracing=True, trace_service_name="another-service")
    )
    for _ in range(2):
        with tracing.start_span(other, "ate_env_client.op2"):
            pass
    assert tracing._PRIVATE_PROVIDER is provider
    print("ok")
    """
    for var in tracing.OTLP_ENDPOINT_ENV_VARS:
        out = _run_otel_script(code, **{var: "http://127.0.0.1:1"})
        assert out.returncode == 0, out.stderr
        assert out.stdout.strip() == "ok"
        warnings = [ln for ln in out.stderr.splitlines() if "already initialized" in ln]
        assert len(warnings) == 1 and "another-service" in warnings[0], out.stderr


def test_app_provider_after_client_wins_even_with_otlp_endpoint():
    # The README case 1 trap: an endpoint variable is set (for example by the
    # OTel Operator) and the application installs its provider after the
    # client has started tracing. OpenTelemetry must not refuse it.
    code = _FAKE_OTLP_EXPORTER + """
    import logging
    logging.basicConfig(level=logging.WARNING)
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
    from ate_env_rl.config import TracerConfig
    from ate_env_rl.telemetry import tracing

    tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))
    with tracing.start_span(tracer, "ate_env_client.before"):
        pass
    app_exporter = InMemorySpanExporter()
    app = TracerProvider()
    app.add_span_processor(SimpleSpanProcessor(app_exporter))
    trace.set_tracer_provider(app)
    assert trace.get_tracer_provider() is app
    with tracing.start_span(tracer, "ate_env_client.after"):
        pass
    tracing._PRIVATE_PROVIDER.force_flush()
    print([s.name for s in otlp_exporter.get_finished_spans()],
          [s.name for s in app_exporter.get_finished_spans()])
    """
    out = _run_otel_script(code, OTEL_EXPORTER_OTLP_ENDPOINT="http://127.0.0.1:1")
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "['ate_env_client.before'] ['ate_env_client.after']"
    assert "Overriding of current TracerProvider is not allowed" not in out.stderr


def test_client_keeps_an_application_provider_even_with_otlp_endpoint():
    code = """
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import SimpleSpanProcessor
        from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
        from ate_env_rl.config import TracerConfig
        from ate_env_rl.telemetry import tracing

        exporter = InMemorySpanExporter()
        app = TracerProvider()
        app.add_span_processor(SimpleSpanProcessor(exporter))
        trace.set_tracer_provider(app)
        tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))
        with tracing.start_span(tracer, "ate_env_client.op"):
            pass
        assert trace.get_tracer_provider() is app
        assert tracing._PRIVATE_PROVIDER is None
        assert [s.name for s in exporter.get_finished_spans()] == ["ate_env_client.op"]
        print("ok")
    """
    out = _run_otel_script(code, OTEL_EXPORTER_OTLP_ENDPOINT="http://127.0.0.1:1")
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "ok"


def test_no_otlp_endpoint_builds_no_provider():
    code = """
        from ate_env_rl.config import TracerConfig
        from ate_env_rl.telemetry import tracing

        tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))
        with tracing.start_span(tracer, "ate_env_client.op"):
            pass
        assert tracing._PRIVATE_PROVIDER is None
        print("ok")
    """
    out = _run_otel_script(code)
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "ok"


def test_tracer_manager_service_name_never_renames_spans(spans):
    manager, tracer = tracing.create_tracer_manager(
        TracerConfig(enable_tracing=True, trace_service_name="my-svc")
    )
    assert manager.service_name == "my-svc"
    assert manager.instrumentation_scope_name == "my_svc"
    cfg = FleetConfig(
        backend="mock",
        strategy="naive",
        tracing=TracerConfig(enable_tracing=True, trace_service_name="my-svc"),
    )
    fleet = SandboxFleet(cfg)
    fleet.load_tasks([Task(id="t", image="img")])
    fleet.run(lambda task, handle: handle.exec("echo hi").exit_code)
    names = set(_by_name(spans.get_finished_spans()))
    assert "ate_env_client.exec" in names
    assert not any(n.startswith("my-svc") or n.startswith("my_svc") for n in names)


def test_carrier_never_carries_baggage(spans):
    from opentelemetry import baggage, context, trace

    tracer = trace.get_tracer("t")
    token = context.attach(baggage.set_baggage("user", "secret"))
    try:
        with tracer.start_as_current_span("root"):
            md = tracing.inject_metadata([])
    finally:
        context.detach(token)
    keys = {k for k, _ in md}
    assert "traceparent" in keys
    assert "baggage" not in keys


@pytest.mark.parametrize(
    "command, want",
    [
        ("API_KEY=s3cr3t python x.py", "python"),
        ("A=1 B=two /usr/bin/env python", "env"),
        ('TOKEN="a secret" ./run.sh --flag', "run.sh"),
        ("TOKEN='a b' X=y", None),
        (["API_KEY=s3cr3t", "python3", "x.py"], None),
        ('TOKEN="unterminated python', None),
        ("", None),
        ([], None),
        ("./a=b", None),  # not an assignment, but a command word with "=" records nothing
        ("X+=s3cr3t cmd", "cmd"),  # bash appends with NAME+=value
        ("PATH+=:/opt/bin A=1 make", "make"),
        ("./a+=b", None),  # likewise
        ("A=>(s3cr3t x) cmd", None),  # redirection op followed by "(" records nothing
        ("A=<(cat s3cr3t) cmd", None),
        ("2>&1<<<s3cr3t", None),
        ("2>&-2>&-cmd s3cr3t", "cmd"),
    ],
)
def test_executable_attr_skips_env_assignments(command, want):
    got = tracing.executable_attr(command)
    assert got == want
    assert "s3cr3t" not in str(got) and "secret" not in str(got)


def test_check_failure_marks_exec_span_as_error(spans):
    from opentelemetry.trace import StatusCode

    from ate_env_rl import CommandExecutionError, ExecResult

    cfg = FleetConfig(backend="mock", strategy="naive", tracing=TracerConfig(enable_tracing=True))
    fleet = SandboxFleet(cfg)
    fleet.load_tasks([Task(id="t", image="img")])

    def process(task, handle):
        failed = ExecResult(exit_code=3, stdout="out", stderr="err", duration_s=0.0)
        handle.runtime.exec = lambda *a, **kw: failed  # the mock runtime always exits 0
        assert handle.exec("exit 3", check=False).exit_code == 3
        with pytest.raises(CommandExecutionError):
            handle.exec("SECRET=x exit 3")
        return 0

    assert fleet.run(process) == [0]
    execs = sorted(_by_name(spans.get_finished_spans())["ate_env_client.exec"],
                   key=lambda s: s.start_time)
    assert len(execs) == 2
    unchecked, checked = execs
    assert unchecked.status.status_code == StatusCode.UNSET
    assert checked.status.status_code == StatusCode.ERROR
    assert checked.status.description == "command exited with code 3"
    assert not checked.events  # no exception event carrying the command or output
    assert "SECRET" not in str(dict(checked.attributes))


# --- W3C context on the wire (AC-4) -------------------------------------- #


def _identity(b):
    return b


class _MetadataRecorder:
    def __init__(self):
        self.calls: dict[str, dict[str, str]] = {}

    def _record(self, kind, context):
        self.calls[kind] = {k: v for k, v in context.invocation_metadata()}

    def handler(self):
        async def uu(request, context):
            self._record("unary_unary", context)
            return request

        async def us(request, context):
            self._record("unary_stream", context)
            yield request

        async def su(request_iterator, context):
            self._record("stream_unary", context)
            async for _ in request_iterator:
                pass
            return b"ok"

        async def ss(request_iterator, context):
            self._record("stream_stream", context)
            async for item in request_iterator:
                yield item

        kw = {"request_deserializer": _identity, "response_serializer": _identity}
        return grpc.method_handlers_generic_handler(
            "test.Echo",
            {
                "UU": grpc.unary_unary_rpc_method_handler(uu, **kw),
                "US": grpc.unary_stream_rpc_method_handler(us, **kw),
                "SU": grpc.stream_unary_rpc_method_handler(su, **kw),
                "SS": grpc.stream_stream_rpc_method_handler(ss, **kw),
            },
        )


async def _call_all_kinds(channel):
    kw = {"request_serializer": _identity, "response_deserializer": _identity}

    async def reqs():
        yield b"x"

    await channel.unary_unary("/test.Echo/UU", **kw)(b"x")
    async for _ in channel.unary_stream("/test.Echo/US", **kw)(b"x"):
        pass
    await channel.stream_unary("/test.Echo/SU", **kw)(reqs())
    async for _ in channel.stream_stream("/test.Echo/SS", **kw)(reqs()):
        pass


@pytest.fixture
async def recorder_server():
    recorder = _MetadataRecorder()
    server = grpc.aio.server()
    server.add_generic_rpc_handlers((recorder.handler(),))
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        yield recorder, f"127.0.0.1:{port}"
    finally:
        await server.stop(None)


KINDS = {"unary_unary", "unary_stream", "stream_unary", "stream_stream"}


async def test_metadata_carries_traceparent_on_all_call_kinds(spans, recorder_server):
    from opentelemetry import trace

    recorder, endpoint = recorder_server
    client = Client(endpoint, auth_token="tok", tracer_config=TracerConfig(enable_tracing=True))
    try:
        with trace.get_tracer("test").start_as_current_span("caller") as span:
            await _call_all_kinds(client._channel)
            ctx = span.get_span_context()
    finally:
        await client.close()
    assert set(recorder.calls) == KINDS
    want_trace = format(ctx.trace_id, "032x")
    want_span = format(ctx.span_id, "016x")
    for kind, md in recorder.calls.items():
        assert "traceparent" in md, kind
        _version, trace_id, span_id, _flags = md["traceparent"].split("-")
        assert (trace_id, span_id) == (want_trace, want_span), kind
        assert "baggage" not in md, kind
        assert md["authorization"] == "Bearer tok", kind


async def test_metadata_has_no_traceparent_when_disabled(spans, recorder_server):
    from opentelemetry import trace

    recorder, endpoint = recorder_server
    client = Client(endpoint)
    try:
        with trace.get_tracer("test").start_as_current_span("caller"):
            await _call_all_kinds(client._channel)
    finally:
        await client.close()
    assert set(recorder.calls) == KINDS
    for kind, md in recorder.calls.items():
        assert "traceparent" not in md, kind


# --- nesting (AC-3) ------------------------------------------------------ #


async def _start_fake_server():
    server = grpc.aio.server()
    fakes = (FakeEnvironmentService(), FakeProcessService(), FakeFileSystemService())
    env_pb2_grpc.add_EnvironmentServiceServicer_to_server(fakes[0], server)
    guest_pb2_grpc.add_ProcessServiceServicer_to_server(fakes[1], server)
    guest_pb2_grpc.add_FileSystemServiceServicer_to_server(fakes[2], server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    return server, port


@pytest.fixture
def threaded_fake_server():
    """The fake ate-env-api on its own loop thread, for synchronous fleets."""
    runner = LoopRunner(name="fake-ate-env-api")
    server, port = runner.run(_start_fake_server())
    try:
        yield f"127.0.0.1:{port}"
    finally:
        runner.run(server.stop(None))
        runner.stop()


def _substrate_cfg(endpoint, **kw):
    return FleetConfig(
        backend="substrate",
        endpoint=endpoint,
        strategy="none",
        tracing=TracerConfig(enable_tracing=True),
        **kw,
    )


def _process(task, handle):
    handle.write_file("/workspace/a.txt", "hello")
    return handle.exec("echo hi").exit_code


def _assert_one_trace(finished):
    roots = [sp for sp in finished if sp.parent is None]
    assert [r.name for r in roots] == ["ate_env_fleet.run"], [r.name for r in roots]
    assert {sp.context.trace_id for sp in finished} == {roots[0].context.trace_id}


def _assert_substrate_tree(finished, n_tasks):
    names = _by_name(finished)
    _assert_one_trace(finished)
    creates = names["ate_env_client.create_environment"]
    assert len(creates) == n_tasks
    for create in creates:
        assert _ancestors(create, finished) == [
            "ate_env_client.acquire", "ate_env_fleet.acquire", "ate_env_fleet.run"
        ]
    assert len(names["ate_env_client.exec"]) == n_tasks
    for ex in names["ate_env_client.exec"]:
        assert _ancestors(ex, finished) == ["ate_env_fleet.process", "ate_env_fleet.run"]
        attrs = dict(ex.attributes)
        assert attrs["ate_env.command.executable"] == "echo"
        assert attrs["ate_env.exit_code"] == 0
        assert "echo hi" not in str(attrs)
    assert len(names["ate_env_client.delete_environment"]) == n_tasks
    for delete in names["ate_env_client.delete_environment"]:
        assert _ancestors(delete, finished)[:3] == [
            "ate_env_client.release", "ate_env_fleet.release", "ate_env_fleet.run"
        ] or _ancestors(delete, finished)[:3] == [
            "ate_env_client.reap", "ate_env_fleet.teardown", "ate_env_fleet.run"
        ]
    # Each child's parent span id is its parent's span id (checked by _ancestors);
    # spot-check one pair explicitly.
    create = creates[0]
    acquire = next(sp for sp in finished if sp.context.span_id == create.parent.span_id)
    assert acquire.name == "ate_env_client.acquire"
    create_attrs = dict(create.attributes)
    assert create_attrs["ate_env.rootfs_image"] == f"registry.example/swe/repo-a@{DIGEST}"
    assert create_attrs["ate.atespace"] == "ate-env"
    run_attrs = dict(names["ate_env_fleet.run"][0].attributes)
    assert run_attrs == {"strategy": "none", "backend": "substrate"}
    proc_attrs = dict(names["ate_env_fleet.process"][0].attributes)
    assert proc_attrs["backend"] == "substrate" and proc_attrs["strategy"] == "none"


def test_nests_sync_fleet_through_loop_runner(spans, threaded_fake_server):
    """SandboxFleet + SubstrateBackendDriver: client RPCs run on the LoopRunner."""
    tasks = [Task(id=f"t{i}", image=IMAGE) for i in range(3)]
    fleet = SandboxFleet(_substrate_cfg(threaded_fake_server, max_concurrent=3))
    try:
        fleet.load_tasks(tasks)
        results = fleet.run(_process)
        finished = spans.get_finished_spans()
    finally:
        fleet.close()
    assert results == [0, 0, 0]
    print("\n" + format_span_tree(finished))
    _assert_substrate_tree(finished, 3)
    names = _by_name(finished)
    for wf in names["ate_env_client.write_file"]:
        assert _ancestors(wf, finished) == ["ate_env_fleet.process", "ate_env_fleet.run"]
        assert dict(wf.attributes)["ate_env.file.size"] == 5


def test_nests_context_manager_fleet_deletes_every_environment(spans, threaded_fake_server):
    """`with SandboxFleet(...)`: fleet phases parent client spans; each sandbox is deleted once."""
    tasks = [Task(id=f"t{i}", image=IMAGE) for i in range(3)]
    with SandboxFleet(_substrate_cfg(threaded_fake_server, max_concurrent=3)) as fleet:
        fleet.load_tasks(tasks)
        results = fleet.run(_process)
    assert results == [0, 0, 0]
    finished = spans.get_finished_spans()
    print("\n" + format_span_tree(finished))
    names = _by_name(finished)
    # The run is one trace; close() at the end of the with block adds a
    # teardown root that only reaps (nothing is left to delete).
    roots = sorted(sp.name for sp in finished if sp.parent is None)
    assert roots == ["ate_env_fleet.run", "ate_env_fleet.teardown"], roots
    for create in names["ate_env_client.create_environment"]:
        assert _ancestors(create, finished) == [
            "ate_env_client.acquire", "ate_env_fleet.acquire", "ate_env_fleet.run"
        ]
    for ex in names["ate_env_client.exec"]:
        assert _ancestors(ex, finished) == ["ate_env_fleet.process", "ate_env_fleet.run"]
    deletes = names["ate_env_client.delete_environment"]
    assert len(deletes) == 3
    for delete in deletes:
        assert _ancestors(delete, finished) == [
            "ate_env_client.release", "ate_env_fleet.release", "ate_env_fleet.run"
        ]
    for sp in finished:
        if sp.name.startswith("ate_env_client."):
            assert _ancestors(sp, finished)[-1].startswith("ate_env_fleet."), sp.name

async def test_nests_async_fleet(spans):
    server, port = await _start_fake_server()
    try:
        fleet = AsyncSandboxFleet(_substrate_cfg(f"127.0.0.1:{port}"))
        fleet.load_tasks([Task(id=f"t{i}", image=IMAGE) for i in range(2)])

        async def process(task, handle):
            res = await handle.exec_async("echo hi")
            return res.exit_code

        results = await fleet.run(process)
        finished = spans.get_finished_spans()
        await fleet.backend.close_async()
    finally:
        await server.stop(None)
    assert results == [0, 0]
    _assert_substrate_tree(finished, 2)
    assert fleet.report is not None and fleet.report.tasks_ok == 2


def test_nests_mock_fleet_phases(spans):
    """The mock backend makes no RPCs; fleet phases still parent handle spans."""
    cfg = FleetConfig(backend="mock", strategy="naive", tracing=TracerConfig(enable_tracing=True))
    fleet = SandboxFleet(cfg)
    fleet.load_tasks([Task(id=f"t{i}", image=f"img-{i % 2}") for i in range(4)])
    fleet.run(lambda task, handle: handle.exec(["python3", "-c", "print(1)"]).exit_code,
              concurrency=4)
    finished = spans.get_finished_spans()
    _assert_one_trace(finished)
    names = _by_name(finished)
    execs = names["ate_env_client.exec"]
    assert len(execs) == 4
    for ex in execs:
        assert _ancestors(ex, finished) == ["ate_env_fleet.process", "ate_env_fleet.run"]
    assert dict(execs[0].attributes)["ate_env.command.executable"] == "python3"
    for phase in ("preflight", "plan", "warm_pool", "acquire", "release", "teardown"):
        assert _ancestors(names[f"ate_env_fleet.{phase}"][0], finished)[-1] == "ate_env_fleet.run", phase


def test_nests_observability_switch_enables_client_spans(spans, threaded_fake_server):
    """ObservabilityConfig.enable_tracing alone traces the client too, under one service."""
    from ate_env_rl.config import ObservabilityConfig

    cfg = FleetConfig(
        backend="substrate",
        endpoint=threaded_fake_server,
        strategy="none",
        observability=ObservabilityConfig(enable_tracing=True),
    )
    fleet = SandboxFleet(cfg)
    try:
        fleet.load_tasks([Task(id="t0", image=IMAGE)])
        fleet.run(_process)
        finished = spans.get_finished_spans()
    finally:
        fleet.close()
    _assert_substrate_tree(finished, 1)


def test_nests_user_span_parents_the_run(spans):
    from opentelemetry import trace

    fleet = SandboxFleet(FleetConfig(backend="mock", strategy="none",
                                     tracing=TracerConfig(enable_tracing=True)))
    fleet.load_tasks([Task(id="t0", image="img")])
    with trace.get_tracer("trainer").start_as_current_span("trainer.step"):
        fleet.run(lambda task, handle: handle.exec("echo hi").exit_code)
    finished = spans.get_finished_spans()
    run = _by_name(finished)["ate_env_fleet.run"][0]
    assert _parent_name(run, finished) == "trainer.step"


# --- span kind and cancellation ------------------------------------------ #


async def test_client_rpc_spans_are_client_kind_with_rpc_attributes(spans, monkeypatch):
    from opentelemetry.trace import SpanKind

    # The default convention, whatever OTEL_SEMCONV_STABILITY_OPT_IN the test runner has.
    monkeypatch.setattr(tracing, "_RPC_SEMCONV_MODE", tracing._SEMCONV_NEW)
    server, port = await _start_fake_server()
    try:
        client = Client(f"http://127.0.0.1:{port}", tracer_config=TracerConfig(enable_tracing=True))
        env = await client.create(id="e1", atespace="a", template_name="tmpl")
        await client.get(env.id, atespace="a")
        await client.suspend(env.id, atespace="a")
        await client.delete(env.id, atespace="a")
        await client.close()
    finally:
        await server.stop(None)
    by_name = _by_name(spans.get_finished_spans())
    for op, method in [
        ("create_environment", "CreateEnvironment"),
        ("get_environment", "GetEnvironment"),
        ("suspend_environment", "SuspendEnvironment"),
        ("delete_environment", "DeleteEnvironment"),
    ]:
        (span,) = by_name[f"ate_env_client.{op}"]
        assert span.kind == SpanKind.CLIENT, op
        attrs = dict(span.attributes)
        assert attrs["rpc.system.name"] == "grpc", op
        assert attrs["rpc.method"] == f"ateenv.v1alpha.EnvironmentService/{method}", op
        # The pre-otelgrpc-0.72 keys are gone.
        assert "rpc.system" not in attrs and "rpc.service" not in attrs, op
        assert attrs["server.address"] == "127.0.0.1", op
        assert attrs["server.port"] == port, op


def test_rpc_semconv_mode_is_read_from_the_environment_at_import():
    code = (
        "from ate_env_rl.telemetry import tracing; "
        "print(sorted(tracing.rpc_attrs('s.S', 'M', None)))"
    )
    env = {k: v for k, v in os.environ.items() if k != "OTEL_SEMCONV_STABILITY_OPT_IN"}
    out = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=True,
        env={**env, "OTEL_SEMCONV_STABILITY_OPT_IN": "rpc/old"},
    )
    assert out.stdout.strip() == "['rpc.method', 'rpc.service', 'rpc.system']"


async def test_cancelled_exec_async_marks_span_as_error(spans):
    import asyncio

    from opentelemetry.trace import StatusCode

    from ate_env_rl.handle import SandboxHandle

    class HangingRuntime:
        async def exec_async(self, *args, **kwargs):
            await asyncio.Event().wait()

    handle = SandboxHandle(
        sandbox_id="sb-1",
        endpoint="",
        task=Task(id="t", image="img"),
        run_id="r",
        backend=None,
        runtime=HangingRuntime(),
        tracer=tracing.tracer_from_config(TracerConfig(enable_tracing=True)),
    )
    call = asyncio.ensure_future(handle.exec_async("sleep 100"))
    await asyncio.sleep(0.01)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    (span,) = _by_name(spans.get_finished_spans())["ate_env_client.exec"]
    assert span.status.status_code == StatusCode.ERROR
    assert span.status.description == "cancelled"


# --- attribute keys, run id and first command ---------------------------- #

# Every attribute key the client may set. Substrate identities use
# Substrate's ateattr keys; client-only fields use the ate_env. prefix.
_ALLOWED_ATTRIBUTE_KEYS = {
    "ate.actor.name",
    "ate.atespace",
    "ate.template.name",
    "ate.template.atespace",
    "ate_env.run_id",
    "ate_env.command.executable",
    "ate_env.exit_code",
    "ate_env.timed_out",
    "ate_env.first_command",
    "ate_env.file.path",
    "ate_env.file.size",
    "ate_env.output_resumes",
    "ate_env.replicas",
    "ate_env.rootfs_image",
    "ate_env.fault.tier",
    "ate_env.fault.category",
    "ate_env.fault.detail",
    "rpc.system.name",
    "rpc.method",
    "server.address",
    "server.port",
}


def _process_two_commands(task, handle):
    handle.write_file("/workspace/a.txt", "hello")
    handle.exec("echo first")
    handle.read_file_bytes("/workspace/a.txt")
    return handle.exec("echo second").exit_code


def test_span_attributes_use_substrate_and_ate_env_keys(spans, threaded_fake_server, monkeypatch):
    # The allowed keys below are the default convention's, whatever
    # OTEL_SEMCONV_STABILITY_OPT_IN the test runner has.
    monkeypatch.setattr(tracing, "_RPC_SEMCONV_MODE", tracing._SEMCONV_NEW)
    tasks = [Task(id=f"t{i}", image=IMAGE) for i in range(2)]
    with SandboxFleet(_substrate_cfg(threaded_fake_server, max_concurrent=2)) as fleet:
        fleet.load_tasks(tasks)
        assert fleet.run(_process_two_commands) == [0, 0]
        run_id = fleet.run_id
    finished = spans.get_finished_spans()
    keys = {k for s in finished if s.name.startswith("ate_env_client.") for k in s.attributes}
    assert keys <= _ALLOWED_ATTRIBUTE_KEYS, keys - _ALLOWED_ATTRIBUTE_KEYS
    names = _by_name(finished)
    for create in names["ate_env_client.create_environment"]:
        attrs = dict(create.attributes)
        assert attrs["ate.actor.name"] and attrs["ate.atespace"] == "ate-env"
    # Every step-level span carries the environment id and the run id.
    for op in ("exec", "write_file", "read_file"):
        assert names[f"ate_env_client.{op}"], op
        for s in names[f"ate_env_client.{op}"]:
            attrs = dict(s.attributes)
            assert attrs["ate_env.run_id"] == run_id, op
            assert attrs["ate.actor.name"], op
            assert attrs["ate.atespace"] == "ate-env", op
    for acquire in names["ate_env_client.acquire"]:
        assert dict(acquire.attributes)["ate_env.run_id"] == run_id


def test_first_command_marks_only_the_first_exec_per_sandbox(spans, threaded_fake_server):
    tasks = [Task(id=f"t{i}", image=IMAGE) for i in range(2)]
    with SandboxFleet(_substrate_cfg(threaded_fake_server, max_concurrent=2)) as fleet:
        fleet.load_tasks(tasks)
        assert fleet.run(_process_two_commands) == [0, 0]
    finished = spans.get_finished_spans()
    by_actor: dict[str, list] = {}
    for s in _by_name(finished)["ate_env_client.exec"]:
        by_actor.setdefault(dict(s.attributes)["ate.actor.name"], []).append(s)
    assert len(by_actor) == 2
    acquires = {
        dict(s.attributes)["ate.actor.name"]: s
        for s in _by_name(finished)["ate_env_client.acquire"]
    }
    for actor, execs in by_actor.items():
        execs.sort(key=lambda s: s.start_time)
        first, second = execs
        assert dict(first.attributes)["ate_env.first_command"] is True
        assert "ate_env.first_command" not in dict(second.attributes)
        # TTFC as the README defines it: acquire start to first command end.
        assert acquires[actor].start_time < first.end_time


async def test_client_builds_no_attributes_with_tracing_off(monkeypatch):
    import ate_env_rl.client as client_mod

    def fail(*args, **kwargs):
        raise AssertionError("attribute work on the tracing-off path")

    monkeypatch.setattr(client_mod, "image_ref_attr", fail)
    monkeypatch.setattr(client_mod, "_env_rpc_attrs", fail)
    server, port = await _start_fake_server()
    try:
        client = Client(f"127.0.0.1:{port}")
        env = await client.create(id="e1", atespace="a", rootfs_image=IMAGE)
        await client.get(env.id, atespace="a")
        await client.suspend(env.id, atespace="a")
        await client.delete(env.id, atespace="a")
        await client.close()
    finally:
        await server.stop(None)


async def test_image_status_spans_carry_the_template_and_follow_the_rpc(spans):
    server, port = await _start_fake_server()
    client = Client(f"127.0.0.1:{port}", tracer_config=TracerConfig(enable_tracing=True))
    image = "docker.io/library/python@sha256:" + "0123456789abcdef" * 4
    try:
        await client.image_status(image)
        await client.image_status(image, ensure=True, template_name="layered", template_atespace="t-space")
    finally:
        await client.close()
        await server.stop(None)
    names = _by_name(spans.get_finished_spans())
    (get,) = names["ate_env_client.get_image_status"]
    (ensure,) = names["ate_env_client.ensure_image_template"]
    assert get.attributes["rpc.method"].endswith("EnvironmentService/GetImageStatus")
    assert ensure.attributes["rpc.method"].endswith("EnvironmentService/EnsureImageTemplate")
    assert "ate.template.name" not in get.attributes  # unset values are not recorded
    assert ensure.attributes["ate.template.name"] == "layered"
    assert ensure.attributes["ate.template.atespace"] == "t-space"
    assert "ate_env.rootfs_image" in ensure.attributes
    for span in (get, ensure):
        assert span.status.status_code.name != "ERROR"


async def test_placement_spans_carry_the_template_and_follow_the_rpc(spans):
    """list_placement_domains and warm_image record the template and atespace
    they were asked about, as image_status and the Go client do."""
    server, port = await _start_fake_server()
    client = Client(f"127.0.0.1:{port}", tracer_config=TracerConfig(enable_tracing=True))
    image = "docker.io/library/python@sha256:" + "0123456789abcdef" * 4
    try:
        await client.list_placement_domains()
        await client.list_placement_domains(template_name="default-template", template_atespace="ate-env")
        await client.warm_image(image, nodes=1, template_name="default-template", atespace="ate-env")
    finally:
        await client.close()
        await server.stop(None)
    names = _by_name(spans.get_finished_spans())
    plain, named = names["ate_env_client.list_placement_domains"]
    (warm,) = names["ate_env_client.warm_image"]
    assert plain.attributes["rpc.method"].endswith("EnvironmentService/ListPlacementDomains")
    assert warm.attributes["rpc.method"].endswith("EnvironmentService/WarmImage")
    assert "ate.template.name" not in plain.attributes  # unset values are not recorded
    assert named.attributes["ate.template.name"] == "default-template"
    assert named.attributes["ate.template.atespace"] == "ate-env"
    assert warm.attributes["ate.template.name"] == "default-template"
    assert warm.attributes["ate.atespace"] == "ate-env"
    assert warm.attributes["ate_env.rootfs_image"] == image
    for span in (plain, named, warm):
        assert span.status.status_code.name != "ERROR"


async def test_shell_span_records_timed_out(spans, fake_stack):
    # Env.shell sets ate_env.timed_out on every completed span, as Go's
    # Env.Run does: the guest's Process.timed_out when it reports one, else
    # the exit-code heuristic (137 and at least the timeout elapsed).
    client, fakes = fake_stack
    client.tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))
    env = client.env("dev1")
    cases = [
        (FakeProc(timed_out=True, exit_code=137), 10, True),  # guest says so
        (FakeProc(timed_out=False, exit_code=137), 1e-6, False),  # guest wins
        (FakeProc(exit_code=0), 10, False),  # old guest, clean exit
        (FakeProc(exit_code=137), 10, False),  # old guest, killed early
        (FakeProc(exit_code=137), 1e-6, True),  # old guest, past the timeout
        (FakeProc(exit_code=1), 1e-6, False),  # old guest, non-137 exit code
        (FakeProc(exit_code=137), None, False),  # old guest, no timeout set
        (FakeProc(exit_code=137), 0, False),  # old guest, zero timeout
        (FakeProc(exit_code=137), timedelta(microseconds=1), True),  # timedelta timeout
    ]
    for i, (proc, timeout, _) in enumerate(cases):
        fakes.processes.next_procs.append(proc)
        await env.shell(f"echo {i}", timeout=timeout)

    shells = [s for s in spans.get_finished_spans() if s.name == "ate_env_client.shell"]
    shells.sort(key=lambda s: s.start_time)
    assert [s.attributes["ate_env.timed_out"] for s in shells] == [c[2] for c in cases]


# Values whose expansion holds a space, so the secret lands in a later word
# than the assignment's own (TestExecutableNeverRecordsAssignments draws the
# same shapes).
_ASSIGNMENT_VALUES = ["{}", '"$(echo "my {}")"', "${{B:-my {}}}", "`echo {} x`", "$'a\\' {}'", '"my {}"']


@settings(max_examples=300)
@given(
    prefix=st.sampled_from(
        [
            "",
            " ",
            "\n",
            "(",
            "{ ",
            ">out ",
            "2>&1 ",
            "<<<input ",
            "<<<${{B:-my {}}} ",
            "2>&1<<<{} ",
            "2>&-cmd {} ",
            "<&-cmd {} ",
            "(({}+1)) ",
            "(( {} > 3 )) ",
            "<<\\\n- {} ",
        ]
    ),
    name=st.sampled_from(["API_KEY", "TOKEN", "A", "X+"]),
    secret=st.text(alphabet="abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_", min_size=6, max_size=20),
    value=st.sampled_from(_ASSIGNMENT_VALUES),
    cmd=st.sampled_from(
        [
            "",
            " python x.py",
            " 'unterminated",
            " cmd",
            " cmd {}",
            " 2>&-cmd -p{}",
            " {{cmd,-p{}}}",
            " cmd{{,-p{}}}",
            " A[{} +1]=x cmd",
        ]
    ),
)
def test_executable_never_records_assignments_prop(prefix, name, secret, value, cmd):
    prefix_str = prefix.format(secret) if "{}" in prefix else prefix
    cmd_str = cmd.format(secret) if "{}" in cmd else cmd
    line = f"{prefix_str}{name}={value.format(secret)}{cmd_str}"
    got = tracing.executable_attr(line)
    if got is not None:
        assert secret not in got
        assert "=" not in got


# --- fault tier spans & client fault metrics (AC-25) --------------------- #


def _isolated_client_faults(monkeypatch):
    prom = pytest.importorskip("prometheus_client")
    from ate_env_rl.telemetry import metrics

    reg = prom.CollectorRegistry()
    counter = prom.Counter(
        "ate_env_client_faults_total",
        "Client faults (isolated test registry)",
        ["operation", "tier", "category"],
        registry=reg,
    )
    monkeypatch.setattr(metrics, "_CLIENT_FAULTS", counter)
    monkeypatch.setattr(metrics, "_ENABLED", True)
    return reg


def _client_fault_counts(reg) -> dict[tuple[str, str, str], float]:
    out: dict[tuple[str, str, str], float] = {}
    for family in reg.collect():
        if family.name == "ate_env_client_faults":
            for s in family.samples:
                if s.name == "ate_env_client_faults_total" and s.value:
                    key = (s.labels["operation"], s.labels["tier"], s.labels["category"])
                    out[key] = s.value
    return out


async def test_direct_caller_acquire_and_handle_fault_spans_and_metrics_ac25(
    spans, fake_stack, monkeypatch
):
    """AC-25.2 & AC-25.4: all 14 operations record fault spans & single-counted client metrics."""
    import asyncio

    from ate_env_rl import EgressPolicy
    from ate_env_rl.backend.substrate import SubstrateBackendDriver
    from ate_env_rl.config import ObservabilityConfig
    from ate_env_rl.errors import (
        START_FAILURE_CRASHED,
        START_FAILURE_NO_CAPACITY,
        CommandExecutionError,
        CommandTimeoutError,
        NotFoundError,
        RpcError,
        SandboxProtocolError,
        SandboxStartError,
        SandboxUnavailableError,
    )
    from ate_env_rl.faults import PERMITTED_FAULT_PAIRS
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.runtime.substrate_env_client import SubstrateEnvClientRuntime
    from ate_env_rl.telemetry import metrics
    from ate_env_rl.types import ExecResult

    reg = _isolated_client_faults(monkeypatch)
    client, fakes = fake_stack
    tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))
    client.tracer = tracer

    # Helper to inject one-shot gRPC errors on fake servicers.
    class _FakeRpcError(grpc.RpcError):
        def __init__(self, code: grpc.StatusCode, details: str, trailer: str | None = None):
            self._code = code
            self._details = details
            self._trailer = (("ate-env-start-failure", trailer),) if trailer else ()

        def code(self):
            return self._code

        def details(self):
            return self._details

        def trailing_metadata(self):
            return self._trailer

    # 1. Direct SandboxFleet.acquire (mock backend raising no_capacity)
    mock_fleet = SandboxFleet(
        FleetConfig(
            backend="mock",
            tracing=TracerConfig(enable_tracing=True),
            observability=ObservabilityConfig(enable_metrics=False),
        )
    )
    monkeypatch.setattr(
        mock_fleet.backend,
        "acquire",
        lambda *a, **k: (_ for _ in ()).throw(
            SandboxStartError("no room", reason=START_FAILURE_NO_CAPACITY)
        ),
    )
    with pytest.raises(SandboxStartError):
        mock_fleet.acquire(Task(id="t-acq", image="img"))

    acq_spans = _by_name(spans.get_finished_spans())["ate_env_fleet.acquire"]
    assert acq_spans[-1].attributes["ate_env.fault.tier"] == "tier1_before_episode"
    assert acq_spans[-1].attributes["ate_env.fault.category"] == "no_capacity"
    assert (
        f"SandboxStartError(reason={START_FAILURE_NO_CAPACITY})"
        in acq_spans[-1].attributes["ate_env.fault.detail"]
    )
    assert _client_fault_counts(reg)[("acquire", "tier1_before_episode", "no_capacity")] == 1.0

    # 2. Nested AsyncSandboxFleet.acquire -> SubstrateBackendDriver.acquire_async -> Client.create:
    # distinct ops (acquire + create_environment) each increment ONCE, never double-counting acquire.
    spans.clear()
    driver = SubstrateBackendDriver(client=client, tracer_config=TracerConfig(enable_tracing=True))
    async_fleet = AsyncSandboxFleet(
        FleetConfig(
            backend="substrate",
            tracing=TracerConfig(enable_tracing=True),
            observability=ObservabilityConfig(enable_metrics=False),
        ),
        driver=driver,
    )

    async def fail_create(req, metadata=None):
        raise _FakeRpcError(grpc.StatusCode.NOT_FOUND, "template missing")

    orig_create = client._environments.CreateEnvironment
    monkeypatch.setattr(client._environments, "CreateEnvironment", fail_create)
    with pytest.raises(SandboxStartError):
        await async_fleet.acquire(Task(id="t-sub", image="img"))
    monkeypatch.setattr(client._environments, "CreateEnvironment", orig_create)

    nested_by_name = _by_name(spans.get_finished_spans())
    for span_name in (
        "ate_env_fleet.acquire",
        "ate_env_client.acquire",
        "ate_env_client.create_environment",
    ):
        (sp,) = nested_by_name[span_name]
        assert sp.attributes["ate_env.fault.tier"] == "tier1_before_episode", span_name
        assert sp.attributes["ate_env.fault.category"] == "other", span_name
        assert "ate_env.fault.detail" in sp.attributes, span_name

    counts = _client_fault_counts(reg)
    assert counts[("acquire", "tier1_before_episode", "other")] == 1.0
    assert counts[("create_environment", "tier1_before_episode", "other")] == 1.0

    # Direct SubstrateBackendDriver.acquire_async timeout (without fleet wrapper) increments acquire once.
    spans.clear()

    async def slow_create(req, metadata=None):
        await asyncio.sleep(5)

    monkeypatch.setattr(client._environments, "CreateEnvironment", slow_create)
    with pytest.raises(SandboxStartError):
        await driver.acquire_async("tmpl", run_id="r-dir", timeout_s=0.05)
    monkeypatch.setattr(client._environments, "CreateEnvironment", orig_create)
    (dir_acq,) = _by_name(spans.get_finished_spans())["ate_env_client.acquire"]
    assert dir_acq.attributes["ate_env.fault.tier"] == "tier1_before_episode"
    assert dir_acq.attributes["ate_env.fault.category"] == "create_timeout"
    assert "ate_env.fault.detail" in dir_acq.attributes
    assert _client_fault_counts(reg)[("acquire", "tier1_before_episode", "create_timeout")] == 1.0

    # 3. Direct Client (8 classified ops) and thin Env wrappers (single count per failure!).
    env = await client.create("e-fault", atespace="a")
    spans.clear()

    async def fail_unavail(*args, **kwargs):
        raise _FakeRpcError(grpc.StatusCode.UNAVAILABLE, "backend unavailable")

    async def fail_not_found(*args, **kwargs):
        raise _FakeRpcError(grpc.StatusCode.NOT_FOUND, "missing env")

    async def fail_crashed(*args, **kwargs):
        raise _FakeRpcError(grpc.StatusCode.UNAVAILABLE, "died", trailer=START_FAILURE_CRASHED)

    client_ops = [
        (
            "create_environment",
            "CreateEnvironment",
            fail_unavail,
            lambda: client.create("e-fail", atespace="a"),
            "tier1_before_episode",
            "transport_error",
            True,
        ),
        (
            "get_environment",
            "GetEnvironment",
            fail_unavail,
            lambda: client.get("e-fault", atespace="a"),
            "tier3_during_episode",
            "other",
            True,
        ),
        (
            "suspend_environment",
            "SuspendEnvironment",
            fail_unavail,
            lambda: client.suspend("e-fault", atespace="a"),
            "tier3_during_episode",
            "other",
            True,
        ),
        (
            "set_environment_time_to_live",
            "SetEnvironmentTimeToLive",
            fail_not_found,
            lambda: client.set_time_to_live("e-fault", 60, atespace="a"),
            "tier2_policy",
            "nonzero_exit",
            False,
        ),
        (
            "fork_environment",
            "ForkEnvironment",
            fail_unavail,
            lambda: client.fork("e-fault", 1, atespace="a"),
            "tier3_during_episode",
            "other",
            True,
        ),
        (
            "set_environment_egress_policy",
            "SetEnvironmentEgressPolicy",
            fail_not_found,
            lambda: client.set_egress_policy("e-fault", EgressPolicy(), atespace="a"),
            "tier2_policy",
            "nonzero_exit",
            False,
        ),
        (
            "get_environment_egress_policy",
            "GetEnvironmentEgressPolicy",
            fail_not_found,
            lambda: client.get_egress_policy("e-fault", atespace="a"),
            "tier2_policy",
            "nonzero_exit",
            False,
        ),
        (
            "check_environment_egress",
            "CheckEnvironmentEgress",
            fail_crashed,
            lambda: client.check_egress("e-fault", ["example.com"], atespace="a"),
            "tier3_during_episode",
            "sandbox_crash",
            True,
        ),
    ]
    for op, rpc_attr, stub_fn, call_fn, exp_tier, exp_cat, want_detail in client_ops:
        before = _client_fault_counts(reg).get((op, exp_tier, exp_cat), 0.0)
        spans.clear()
        orig = getattr(client._environments, rpc_attr)
        monkeypatch.setattr(client._environments, rpc_attr, stub_fn)
        with pytest.raises((RpcError, NotFoundError, SandboxStartError)):
            await call_fn()
        monkeypatch.setattr(client._environments, rpc_attr, orig)
        (sp,) = _by_name(spans.get_finished_spans())[f"ate_env_client.{op}"]
        assert sp.attributes["ate_env.fault.tier"] == exp_tier, op
        assert sp.attributes["ate_env.fault.category"] == exp_cat, op
        assert ("ate_env.fault.detail" in sp.attributes) is want_detail, op
        assert _client_fault_counts(reg)[(op, exp_tier, exp_cat)] == before + 1.0

    # Thin Env wrappers delegating to Client increment each operation ONCE (no double-counting).
    env_wrapper_ops = [
        ("get_environment", "GetEnvironment", fail_unavail, lambda: env.info(), "tier3_during_episode", "other"),
        ("suspend_environment", "SuspendEnvironment", fail_unavail, lambda: env.suspend(), "tier3_during_episode", "other"),
        ("set_environment_time_to_live", "SetEnvironmentTimeToLive", fail_not_found, lambda: env.set_time_to_live(60), "tier2_policy", "nonzero_exit"),
        ("fork_environment", "ForkEnvironment", fail_unavail, lambda: env.fork(1), "tier3_during_episode", "other"),
        ("set_environment_egress_policy", "SetEnvironmentEgressPolicy", fail_not_found, lambda: env.set_egress_policy(EgressPolicy()), "tier2_policy", "nonzero_exit"),
        ("get_environment_egress_policy", "GetEnvironmentEgressPolicy", fail_not_found, lambda: env.egress_policy(), "tier2_policy", "nonzero_exit"),
        ("check_environment_egress", "CheckEnvironmentEgress", fail_crashed, lambda: env.check_egress(["a.test"]), "tier3_during_episode", "sandbox_crash"),
    ]
    for op, rpc_attr, stub_fn, call_fn, exp_tier, exp_cat in env_wrapper_ops:
        before = _client_fault_counts(reg).get((op, exp_tier, exp_cat), 0.0)
        orig = getattr(client._environments, rpc_attr)
        monkeypatch.setattr(client._environments, rpc_attr, stub_fn)
        with pytest.raises((RpcError, NotFoundError, SandboxStartError)):
            await call_fn()
        monkeypatch.setattr(client._environments, rpc_attr, orig)
        assert _client_fault_counts(reg)[(op, exp_tier, exp_cat)] == before + 1.0, op

    # 4. Direct Env guest operations: start_process, shell, read_file, read_file_bytes, write_file.
    orig_start = client._processes.StartProcess
    monkeypatch.setattr(client._processes, "StartProcess", fail_unavail)
    spans.clear()
    with pytest.raises(RpcError):
        await env.start_process(["echo", "hi"])
    (sp_start,) = _by_name(spans.get_finished_spans())["ate_env_client.start_process"]
    assert sp_start.attributes["ate_env.fault.tier"] == "tier3_during_episode"
    assert sp_start.attributes["ate_env.fault.category"] == "other"
    assert "ate_env.fault.detail" in sp_start.attributes
    assert _client_fault_counts(reg)[("start_process", "tier3_during_episode", "other")] == 1.0

    # Env.shell delegates to start_process internally, so failing shell increments shell=1, start_process unchanged!
    spans.clear()
    with pytest.raises(RpcError):
        await env.shell("echo hi")
    (sp_shell,) = _by_name(spans.get_finished_spans())["ate_env_client.shell"]
    assert sp_shell.attributes["ate_env.fault.tier"] == "tier3_during_episode"
    assert sp_shell.attributes["ate_env.fault.category"] == "other"
    assert _client_fault_counts(reg)[("shell", "tier3_during_episode", "other")] == 1.0
    assert _client_fault_counts(reg)[("start_process", "tier3_during_episode", "other")] == 1.0
    monkeypatch.setattr(client._processes, "StartProcess", orig_start)

    # Env.read_file and Env.read_file_bytes (single count each; early GeneratorExit records no fault).
    import contextlib

    fakes.filesystem.files["chunked.txt"] = b"chunk1" * 20
    spans.clear()
    before_rf = sum(v for k, v in _client_fault_counts(reg).items() if k[0] == "read_file")
    async with contextlib.aclosing(env.read_file("chunked.txt")) as chunks:
        async for _chunk in chunks:
            break  # triggers GeneratorExit -> must NOT record a fault
    (sp_ok_rf,) = _by_name(spans.get_finished_spans())["ate_env_client.read_file"]
    assert "ate_env.fault.tier" not in sp_ok_rf.attributes
    assert sum(v for k, v in _client_fault_counts(reg).items() if k[0] == "read_file") == before_rf

    spans.clear()
    with pytest.raises(NotFoundError):
        await env.read_file_bytes("definitely-missing.txt")
    (sp_rf_nf,) = _by_name(spans.get_finished_spans())["ate_env_client.read_file"]
    assert sp_rf_nf.attributes["ate_env.fault.tier"] == "tier2_policy"
    assert sp_rf_nf.attributes["ate_env.fault.category"] == "nonzero_exit"
    assert "ate_env.fault.detail" not in sp_rf_nf.attributes
    assert _client_fault_counts(reg)[("read_file", "tier2_policy", "nonzero_exit")] == 1.0

    # Env.write_file failure
    orig_write = client._filesystem.WriteFile
    monkeypatch.setattr(client._filesystem, "WriteFile", fail_unavail)
    spans.clear()
    with pytest.raises(RpcError):
        await env.write_file("/a.txt", b"hello")
    (sp_wf,) = _by_name(spans.get_finished_spans())["ate_env_client.write_file"]
    assert sp_wf.attributes["ate_env.fault.tier"] == "tier3_during_episode"
    assert sp_wf.attributes["ate_env.fault.category"] == "other"
    assert _client_fault_counts(reg)[("write_file", "tier3_during_episode", "other")] == 1.0
    monkeypatch.setattr(client._filesystem, "WriteFile", orig_write)

    # 5. SandboxHandle sync + async methods (exec, exec_async, read_file_bytes, read_file_bytes_async,
    # write_file, write_file_async) via SubstrateEnvClientRuntime (zero double-counting with Env).
    # Sync handle methods use a separate threaded_fake_server LoopRunner so run() doesn't block this loop.
    sync_runner = LoopRunner(name="ac25-sync-handle")
    sync_server, sync_port = sync_runner.run(_start_fake_server())
    try:
        # Async handle on fake_stack
        async_rt = SubstrateEnvClientRuntime(
            env_id=env.id, atespace="a", env=env, loop_runner=LoopRunner()
        )
        async_handle = SandboxHandle(
            sandbox_id=env.id,
            endpoint="",
            task=Task(id="th-async", image="img"),
            run_id="r-h",
            backend=None,
            runtime=async_rt,
            tracer=tracer,
        )

        # exec_async: non-zero exit 137 -> guest_oom (tier 2, no detail), exec +1, shell/start_process unchanged
        fakes.processes.next_procs.append(FakeProc(exit_code=137, timed_out=False))
        spans.clear()
        before_shell = sum(v for k, v in _client_fault_counts(reg).items() if k[0] == "shell")
        with pytest.raises(CommandExecutionError):
            await async_handle.exec_async("python oom.py")
        (sp_ex_oom,) = _by_name(spans.get_finished_spans())["ate_env_client.exec"]
        assert sp_ex_oom.attributes["ate_env.fault.tier"] == "tier2_policy"
        assert sp_ex_oom.attributes["ate_env.fault.category"] == "guest_oom"
        assert "ate_env.fault.detail" not in sp_ex_oom.attributes
        assert _client_fault_counts(reg)[("exec", "tier2_policy", "guest_oom")] == 1.0
        assert sum(v for k, v in _client_fault_counts(reg).items() if k[0] == "shell") == before_shell

        # read_file_bytes_async: NotFoundError -> FileNotFoundError (tier 2, single count)
        before_rf_t2 = _client_fault_counts(reg).get(("read_file", "tier2_policy", "nonzero_exit"), 0.0)
        spans.clear()
        with pytest.raises(FileNotFoundError):
            await async_handle.read_file_bytes_async("/no-such-file.txt")
        (sp_hrfa,) = _by_name(spans.get_finished_spans())["ate_env_client.read_file"]
        assert sp_hrfa.attributes["ate_env.fault.tier"] == "tier2_policy"
        assert sp_hrfa.attributes["ate_env.fault.category"] == "nonzero_exit"
        assert "ate_env.fault.detail" not in sp_hrfa.attributes
        assert _client_fault_counts(reg)[("read_file", "tier2_policy", "nonzero_exit")] == before_rf_t2 + 1.0

        # write_file_async: UNAVAILABLE -> SandboxUnavailableError (tier 3, single count)
        before_wf_t3 = _client_fault_counts(reg).get(("write_file", "tier3_during_episode", "other"), 0.0)
        monkeypatch.setattr(client._filesystem, "WriteFile", fail_unavail)
        spans.clear()
        with pytest.raises(SandboxUnavailableError):
            await async_handle.write_file_async("/fail-async.txt", b"payload")
        monkeypatch.setattr(client._filesystem, "WriteFile", orig_write)
        (sp_hwfa,) = _by_name(spans.get_finished_spans())["ate_env_client.write_file"]
        assert sp_hwfa.attributes["ate_env.fault.tier"] == "tier3_during_episode"
        assert sp_hwfa.attributes["ate_env.fault.category"] == "other"
        assert "ate_env.fault.detail" in sp_hwfa.attributes
        assert _client_fault_counts(reg)[("write_file", "tier3_during_episode", "other")] == before_wf_t3 + 1.0
        await async_rt.close_async()

        # Sync handle methods (exec, read_file_bytes, write_file) via SubstrateEnvClientRuntime
        sync_rt = SubstrateEnvClientRuntime(
            env_id="e-sync",
            endpoint=f"127.0.0.1:{sync_port}",
            atespace="ate-env",
            tracer_config=TracerConfig(enable_tracing=True),
        )
        sync_handle = SandboxHandle(
            sandbox_id="e-sync",
            endpoint=f"127.0.0.1:{sync_port}",
            task=Task(id="th-sync", image="img"),
            run_id="r-s",
            backend=None,
            runtime=sync_rt,
            tracer=tracer,
        )

        # sync read_file_bytes -> FileNotFoundError (tier 2, single count)
        before_rf_t2 = _client_fault_counts(reg).get(("read_file", "tier2_policy", "nonzero_exit"), 0.0)
        spans.clear()
        with pytest.raises(FileNotFoundError):
            sync_handle.read_file_bytes("/sync-missing.txt")
        (sp_hrfs,) = _by_name(spans.get_finished_spans())["ate_env_client.read_file"]
        assert sp_hrfs.attributes["ate_env.fault.tier"] == "tier2_policy"
        assert sp_hrfs.attributes["ate_env.fault.category"] == "nonzero_exit"
        assert _client_fault_counts(reg)[("read_file", "tier2_policy", "nonzero_exit")] == before_rf_t2 + 1.0

        # sync write_file -> InvalidArgumentError wrapped in SandboxProtocolError (row 14 -> tier 2, single count)
        async def fail_invalid(*args, **kwargs):
            raise _FakeRpcError(grpc.StatusCode.INVALID_ARGUMENT, "bad path")

        sync_env = sync_rt.env
        orig_sync_write = sync_env._client._filesystem.WriteFile
        monkeypatch.setattr(sync_env._client._filesystem, "WriteFile", fail_invalid)
        spans.clear()
        with pytest.raises(SandboxProtocolError):
            sync_handle.write_file("/bad-sync.txt", b"data")
        monkeypatch.setattr(sync_env._client._filesystem, "WriteFile", orig_sync_write)
        (sp_hwfs,) = _by_name(spans.get_finished_spans())["ate_env_client.write_file"]
        assert sp_hwfs.attributes["ate_env.fault.tier"] == "tier2_policy"
        assert sp_hwfs.attributes["ate_env.fault.category"] == "nonzero_exit"
        assert "ate_env.fault.detail" not in sp_hwfs.attributes
        assert _client_fault_counts(reg)[("write_file", "tier2_policy", "nonzero_exit")] == 1.0

        # sync exec -> UNAVAILABLE wrapped in SandboxUnavailableError (tier 3, single count)
        orig_sync_start = sync_env._client._processes.StartProcess
        monkeypatch.setattr(sync_env._client._processes, "StartProcess", fail_unavail)
        spans.clear()
        with pytest.raises(SandboxUnavailableError):
            sync_handle.exec(["echo", "sync-fail"])
        monkeypatch.setattr(sync_env._client._processes, "StartProcess", orig_sync_start)
        (sp_exs,) = _by_name(spans.get_finished_spans())["ate_env_client.exec"]
        assert sp_exs.attributes["ate_env.fault.tier"] == "tier3_during_episode"
        assert sp_exs.attributes["ate_env.fault.category"] == "other"
        assert "ate_env.fault.detail" in sp_exs.attributes
        assert _client_fault_counts(reg)[("exec", "tier3_during_episode", "other")] == 1.0

        # sync exec(check=True) returning non-zero exit and timeout (tier 2, no detail, single count)
        before_exec_nz = _client_fault_counts(reg).get(("exec", "tier2_policy", "nonzero_exit"), 0.0)
        before_exec_to = _client_fault_counts(reg).get(
            ("exec", "tier2_policy", "command_timeout"), 0.0
        )
        orig_sync_rt_exec = sync_rt.exec
        monkeypatch.setattr(
            sync_rt,
            "exec",
            lambda *a, **k: ExecResult(exit_code=2, stdout="", stderr="bad", timed_out=False),
        )
        spans.clear()
        with pytest.raises(CommandExecutionError):
            sync_handle.exec("false", check=True)
        (sp_ex_nz,) = _by_name(spans.get_finished_spans())["ate_env_client.exec"]
        assert sp_ex_nz.attributes["ate_env.fault.tier"] == "tier2_policy"
        assert sp_ex_nz.attributes["ate_env.fault.category"] == "nonzero_exit"
        assert "ate_env.fault.detail" not in sp_ex_nz.attributes
        assert _client_fault_counts(reg)[("exec", "tier2_policy", "nonzero_exit")] == (
            before_exec_nz + 1.0
        )

        monkeypatch.setattr(
            sync_rt,
            "exec",
            lambda *a, **k: ExecResult(exit_code=None, stdout="", stderr="", timed_out=True),
        )
        spans.clear()
        with pytest.raises(CommandTimeoutError):
            sync_handle.exec("sleep 99", check=True)
        monkeypatch.setattr(sync_rt, "exec", orig_sync_rt_exec)
        (sp_ex_to,) = _by_name(spans.get_finished_spans())["ate_env_client.exec"]
        assert sp_ex_to.attributes["ate_env.fault.tier"] == "tier2_policy"
        assert sp_ex_to.attributes["ate_env.fault.category"] == "command_timeout"
        assert "ate_env.fault.detail" not in sp_ex_to.attributes
        assert _client_fault_counts(reg)[("exec", "tier2_policy", "command_timeout")] == (
            before_exec_to + 1.0
        )
        sync_rt.close()
    finally:
        sync_runner.run(sync_server.stop(None))
        sync_runner.stop()

    # 6. Teardown (Client.delete, release/recycle) and healthy preflight probe record NO client faults.
    before_all = dict(_client_fault_counts(reg))
    spans.clear()
    await driver.preflight_async()  # probe returns NotFoundError -> healthy, suppressed
    for sp in spans.get_finished_spans():
        assert "ate_env.fault.tier" not in sp.attributes
    assert _client_fault_counts(reg) == before_all

    orig_del = client._environments.DeleteEnvironment
    monkeypatch.setattr(client._environments, "DeleteEnvironment", fail_unavail)
    spans.clear()
    with pytest.raises(RpcError):
        await client.delete("e-fault", atespace="a")
    monkeypatch.setattr(client._environments, "DeleteEnvironment", orig_del)
    for sp in spans.get_finished_spans():
        assert "ate_env.fault.tier" not in sp.attributes
    assert _client_fault_counts(reg) == before_all

    # Recycle suspend failure inside release_async stays outside fault classification (AC-26.1).
    orig_susp = client._environments.SuspendEnvironment
    monkeypatch.setattr(client._environments, "SuspendEnvironment", fail_unavail)
    spans.clear()
    inst = await driver.acquire_async("tmpl", run_id="r-rel")
    spans.clear()
    await driver.release_async(inst.instance_id, recycle=True)
    monkeypatch.setattr(client._environments, "SuspendEnvironment", orig_susp)
    for sp in spans.get_finished_spans():
        assert "ate_env.fault.tier" not in sp.attributes
    assert _client_fault_counts(reg) == before_all

    # Every one of the 14 operations was exercised and every emitted pair is in Go's 13 pairs.
    final_counts = _client_fault_counts(reg)
    assert {op for op, _, _ in final_counts} == metrics.CLIENT_FAULT_OPERATIONS
    for op, tier, cat in final_counts:
        assert (tier, cat) in PERMITTED_FAULT_PAIRS, (op, tier, cat)


async def test_nonstrict_exec_result_records_no_fault_ac25(spans, fake_stack, monkeypatch):
    """AC-25.2 & AC-25.4: exec(check=False) returning ExecResult records no fault; infra errors do."""
    from ate_env_rl.errors import SandboxUnavailableError
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.types import ExecResult

    reg = _isolated_client_faults(monkeypatch)
    tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))

    results_queue = [
        ExecResult(exit_code=1, stdout="out", stderr="err", timed_out=False),
        ExecResult(exit_code=137, stdout="", stderr="killed", timed_out=False),
        ExecResult(exit_code=None, stdout="", stderr="", timed_out=True),
    ]

    class _StubRuntime:
        def __init__(self):
            self.idx = 0

        def exec(self, *a, **k):
            r = results_queue[self.idx]
            self.idx += 1
            return r

        async def exec_async(self, *a, **k):
            return self.exec(*a, **k)

    rt = _StubRuntime()
    handle = SandboxHandle(
        sandbox_id="sb-ns",
        endpoint="",
        task=Task(id="t-ns", image="img"),
        run_id="r-ns",
        backend=None,
        runtime=rt,
        tracer=tracer,
    )

    # Sync check=False across non-zero, exit 137, and timed_out=True
    for _ in range(3):
        res = handle.exec("cmd", check=False)
        assert isinstance(res, ExecResult)

    # Async check=False across the same three results
    rt.idx = 0
    for _ in range(3):
        res = await handle.exec_async("cmd", check=False)
        assert isinstance(res, ExecResult)

    # Direct Env.shell returning non-zero exit code without raising records no fault either.
    client, fakes = fake_stack
    client.tracer = tracer
    fakes.processes.next_procs.append(FakeProc(exit_code=2, timed_out=False))
    shell_res = await client.env("e-ns").shell("exit 2")
    assert shell_res.exit_code == 2

    finished = spans.get_finished_spans()
    assert len(_by_name(finished)["ate_env_client.exec"]) == 6
    assert len(_by_name(finished)["ate_env_client.shell"]) == 1
    for sp in finished:
        attrs = dict(sp.attributes)
        assert "ate_env.fault.tier" not in attrs, sp.name
        assert "ate_env.fault.category" not in attrs, sp.name
        assert "ate_env.fault.detail" not in attrs, sp.name
    assert _client_fault_counts(reg) == {}

    # Contrast: infrastructure exception still raises and records fault even with check=False.
    monkeypatch.setattr(
        rt,
        "exec",
        lambda *a, **k: (_ for _ in ()).throw(
            SandboxUnavailableError("transport down", status="grpc UNAVAILABLE")
        ),
    )
    spans.clear()
    with pytest.raises(SandboxUnavailableError):
        handle.exec("cmd", check=False)
    (sp_infra,) = _by_name(spans.get_finished_spans())["ate_env_client.exec"]
    assert sp_infra.attributes["ate_env.fault.tier"] == "tier3_during_episode"
    assert sp_infra.attributes["ate_env.fault.category"] == "other"
    assert "ate_env.fault.detail" in sp_infra.attributes
    assert _client_fault_counts(reg) == {("exec", "tier3_during_episode", "other"): 1.0}


async def test_fault_detail_allowlist_and_tier2_omission_ac25(spans, monkeypatch):
    """AC-25.4 & AC-18: tier 1/3 spans carry structured detail <=200 chars; tier 2 omits detail."""
    import asyncio

    from ate_env_rl.config import ObservabilityConfig
    from ate_env_rl.errors import (
        START_FAILURE_CRASHED,
        CommandStartError,
        PermissionDeniedError,
        SandboxProtocolError,
        SandboxStartError,
        SandboxUnavailableError,
    )
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.types import ExecResult

    secret = "TOP_SECRET_BEARER_TOKEN_42"
    long_multiline_err_cls = type(
        "Long\nMultiline\rError" + "Z" * 260,
        (SandboxUnavailableError,),
        {},
    )

    cfg = FleetConfig(
        backend="mock",
        strategy="none",
        tracing=TracerConfig(enable_tracing=True),
        observability=ObservabilityConfig(enable_metrics=False),
    )
    fleet = SandboxFleet(cfg)
    fleet.load_tasks(
        [
            Task(id="t1-acquire", image="img"),
            Task(id="t2-timeout", image="img"),
            Task(id="t2-exit", image="img"),
            Task(id="t2-start", image="img"),
            Task(id="t2-user", image="img"),
            Task(id="t2-wrapped-policy", image="img"),
            Task(id="t3-crash", image="img"),
            Task(id="t3-secret-fields", image="img"),
            Task(id="t3-unavail", image="img"),
        ]
    )

    real_acq = fleet.backend.acquire

    def flaky_acq(template_id, run_id, **kw):
        # Fail only the first acquire (t1-acquire) with a long multiline subclass name
        # and secret-laden caller-set status string.
        if not getattr(flaky_acq, "_failed", False):
            flaky_acq._failed = True
            raise long_multiline_err_cls(
                f"leaked {secret}\nline2",
                status=f"custom_status_{secret}\nline2",
            )
        return real_acq(template_id, run_id, **kw)

    monkeypatch.setattr(fleet.backend, "acquire", flaky_acq)

    def process(task, handle):
        if task.id == "t2-timeout":
            handle.runtime.exec = lambda *a, **k: ExecResult(
                exit_code=None, stdout=secret, stderr=secret, timed_out=True
            )
            handle.exec(f"TOKEN={secret} sleep 10")
        elif task.id == "t2-exit":
            handle.runtime.exec = lambda *a, **k: ExecResult(
                exit_code=2, stdout=secret, stderr=secret, timed_out=False
            )
            handle.exec(f"TOKEN={secret} false")
        elif task.id == "t2-start":
            handle.runtime.exec = lambda *a, **k: (_ for _ in ()).throw(
                CommandStartError(f"missing {secret}")
            )
            handle.exec("missing-cmd")
        elif task.id == "t2-user":
            raise ValueError(f"user boom {secret}\nSTDOUT: {secret}")
        elif task.id == "t2-wrapped-policy":
            cause = PermissionDeniedError(f"denied {secret}")
            err = SandboxProtocolError(f"wrapped {secret}")
            err.__cause__ = cause
            raise err
        elif task.id == "t3-crash":
            handle.runtime.exec = lambda *a, **k: (_ for _ in ()).throw(
                SandboxStartError(f"died {secret}\nSTDERR: {secret}", reason=START_FAILURE_CRASHED)
            )
            handle.exec("echo hi")
        elif task.id == "t3-secret-fields":
            handle.runtime.exec = lambda *a, **k: (_ for _ in ()).throw(
                SandboxStartError(
                    f"wake failed {secret}",
                    reason=f"custom_reason_{secret}",
                    status=f"custom_status_{secret}",
                )
            )
            handle.exec("echo wake")
        elif task.id == "t3-unavail":
            handle.runtime.write_file = lambda *a, **k: (_ for _ in ()).throw(
                SandboxUnavailableError(f"lost {secret}", status="grpc UNAVAILABLE")
            )
            handle.write_file("/a.txt", "data")
        return "ok"

    fleet.run(process, concurrency=1)

    # Also test cancellation on handle.exec_async -> tier 2 without detail.
    class _CancelRuntime:
        async def exec_async(self, *a, **k):
            raise asyncio.CancelledError(secret)

    cancel_handle = SandboxHandle(
        sandbox_id="sb-cancel",
        endpoint="",
        task=Task(id="tc", image="img"),
        run_id="rc",
        backend=None,
        runtime=_CancelRuntime(),
        tracer=tracing.tracer_from_config(TracerConfig(enable_tracing=True)),
    )
    with pytest.raises(asyncio.CancelledError):
        await cancel_handle.exec_async("sleep 10")

    finished = spans.get_finished_spans()
    client_keys = {k for s in finished if s.name.startswith("ate_env_client.") for k in s.attributes}
    assert client_keys <= _ALLOWED_ATTRIBUTE_KEYS, client_keys - _ALLOWED_ATTRIBUTE_KEYS

    fault_spans = [s for s in finished if "ate_env.fault.tier" in s.attributes]
    assert fault_spans
    tier1_spans = [s for s in fault_spans if s.attributes["ate_env.fault.tier"] == "tier1_before_episode"]
    tier2_spans = [s for s in fault_spans if s.attributes["ate_env.fault.tier"] == "tier2_policy"]
    tier3_spans = [s for s in fault_spans if s.attributes["ate_env.fault.tier"] == "tier3_during_episode"]
    assert tier1_spans and tier2_spans and tier3_spans

    # Verify both fleet spans and client spans are represented.
    assert any(s.name == "ate_env_fleet.acquire" for s in tier1_spans)
    assert any(s.name == "ate_env_fleet.process" for s in tier2_spans)
    assert any(s.name == "ate_env_fleet.process" for s in tier3_spans)
    assert any(s.name == "ate_env_client.exec" for s in tier2_spans)
    assert any(s.name == "ate_env_client.exec" for s in tier3_spans)
    assert any(s.name == "ate_env_client.write_file" for s in tier3_spans)

    # Verify truncation and newline-stripping actually exercised on the long multiline subclass name.
    t1_details = [sp.attributes["ate_env.fault.detail"] for sp in tier1_spans]
    assert any(
        len(d) == 200 and d.endswith("...") and d.startswith("Long Multiline Error")
        for d in t1_details
    ), t1_details

    # Verify non-allowlisted caller-set reason and status on SandboxStartError are dropped.
    wake_spans = [
        sp
        for sp in tier3_spans
        if sp.attributes.get("ate_env.fault.category") == "wake_resume_failure"
    ]
    assert wake_spans
    for sp in wake_spans:
        assert sp.attributes["ate_env.fault.detail"] == "SandboxStartError"

    for sp in tier1_spans + tier3_spans:
        detail = sp.attributes.get("ate_env.fault.detail")
        assert isinstance(detail, str) and detail, (sp.name, dict(sp.attributes))
        assert len(detail) <= 200, (sp.name, len(detail))
        assert "\n" not in detail and "\r" not in detail, (sp.name, detail)
        assert secret not in detail, (sp.name, detail)
        assert "custom_status_" not in detail, (sp.name, detail)
        assert "custom_reason_" not in detail, (sp.name, detail)
        assert secret not in str(dict(sp.attributes)), (sp.name, dict(sp.attributes))

    for sp in tier2_spans:
        attrs = dict(sp.attributes)
        assert "ate_env.fault.detail" not in attrs, (sp.name, attrs)
        assert secret not in str(attrs), (sp.name, attrs)


def test_before_episode_scope_classifies_nested_client_faults_as_tier1_ac25(
    spans, threaded_fake_server, monkeypatch
):
    """AC-26.1 / AC-25.2 / AC-25.4: nested client ops inherit before_episode across LoopRunner."""
    from ate_env_rl.config import ObservabilityConfig
    from ate_env_rl.errors import PreflightError, SandboxStartError

    reg = _isolated_client_faults(monkeypatch)

    class _FakeRpcError(grpc.RpcError):
        def __init__(self, code: grpc.StatusCode, details: str):
            self._code = code
            self._details = details

        def code(self):
            return self._code

        def details(self):
            return self._details

        def trailing_metadata(self):
            return ()

    async def fail_unavail(*args, **kwargs):
        raise _FakeRpcError(grpc.StatusCode.UNAVAILABLE, "backend unavailable")

    async def fail_not_found(*args, **kwargs):
        raise _FakeRpcError(grpc.StatusCode.NOT_FOUND, "actor evicted")

    fleet = SandboxFleet(
        FleetConfig(
            backend="substrate",
            endpoint=threaded_fake_server,
            strategy="none",
            tracing=TracerConfig(enable_tracing=True),
            observability=ObservabilityConfig(enable_metrics=False),
        )
    )
    try:
        # 1. Warm-claim GetEnvironment UNAVAILABLE inside sync SandboxFleet.acquire (via LoopRunner):
        # both get_environment and acquire classify as tier1_before_episode/transport_error.
        fleet.warm_image(IMAGE, replicas=1)
        client = fleet.backend.client
        orig_get = client._environments.GetEnvironment
        monkeypatch.setattr(client._environments, "GetEnvironment", fail_unavail)
        spans.clear()
        with pytest.raises(SandboxStartError):
            fleet.acquire(Task(id="t-warm-unavail", image=IMAGE))
        monkeypatch.setattr(client._environments, "GetEnvironment", orig_get)

        by_name = _by_name(spans.get_finished_spans())
        for span_name in (
            "ate_env_fleet.acquire",
            "ate_env_client.acquire",
            "ate_env_client.get_environment",
        ):
            (sp,) = by_name[span_name]
            assert sp.attributes["ate_env.fault.tier"] == "tier1_before_episode", span_name
            assert sp.attributes["ate_env.fault.category"] == "transport_error", span_name
            assert "ate_env.fault.detail" in sp.attributes, span_name

        counts = _client_fault_counts(reg)
        assert counts == {
            ("get_environment", "tier1_before_episode", "transport_error"): 1.0,
            ("acquire", "tier1_before_episode", "transport_error"): 1.0,
        }

        # 2. Warm-claim GetEnvironment NotFoundError drops stale actor and recovers via cold create:
        # expected-missing probe is suppressed, so zero faults are recorded.
        before_nf = dict(_client_fault_counts(reg))
        monkeypatch.setattr(client._environments, "GetEnvironment", fail_not_found)
        spans.clear()
        handle = fleet.acquire(Task(id="t-warm-nf", image=IMAGE))
        monkeypatch.setattr(client._environments, "GetEnvironment", orig_get)
        handle.release()
        for sp in spans.get_finished_spans():
            assert "ate_env.fault.tier" not in sp.attributes, sp.name
        assert _client_fault_counts(reg) == before_nf

        # 3. SuspendEnvironment UNAVAILABLE inside warm_image (warm_pool scope):
        # suspend_environment classifies as tier1_before_episode/transport_error (never tier 3).
        orig_suspend = client._environments.SuspendEnvironment
        monkeypatch.setattr(client._environments, "SuspendEnvironment", fail_unavail)
        spans.clear()
        fleet.warm_image(IMAGE, replicas=1)
        monkeypatch.setattr(client._environments, "SuspendEnvironment", orig_suspend)
        (sp_susp,) = _by_name(spans.get_finished_spans())["ate_env_client.suspend_environment"]
        assert sp_susp.attributes["ate_env.fault.tier"] == "tier1_before_episode"
        assert sp_susp.attributes["ate_env.fault.category"] == "transport_error"
        assert "ate_env.fault.detail" in sp_susp.attributes
        assert (
            _client_fault_counts(reg)[
                ("suspend_environment", "tier1_before_episode", "transport_error")
            ]
            == 1.0
        )

        # 4. Non-NotFound GetEnvironment failure inside preflight():
        # get_environment classifies as tier1_before_episode/transport_error (never tier 3).
        before_pre = _client_fault_counts(reg)[
            ("get_environment", "tier1_before_episode", "transport_error")
        ]
        monkeypatch.setattr(client._environments, "GetEnvironment", fail_unavail)
        spans.clear()
        with pytest.raises(PreflightError):
            fleet.preflight()
        monkeypatch.setattr(client._environments, "GetEnvironment", orig_get)
        (sp_pre_get,) = _by_name(spans.get_finished_spans())["ate_env_client.get_environment"]
        assert sp_pre_get.attributes["ate_env.fault.tier"] == "tier1_before_episode"
        assert sp_pre_get.attributes["ate_env.fault.category"] == "transport_error"
        assert "ate_env.fault.detail" in sp_pre_get.attributes
        assert (
            _client_fault_counts(reg)[
                ("get_environment", "tier1_before_episode", "transport_error")
            ]
            == before_pre + 1.0
        )

        # 5. Nested Client.get inside Observer.phase("ensure_template") (propagated across LoopRunner):
        # get_environment classifies as tier1_before_episode/transport_error (never tier 3).
        from ate_env_rl.errors import RpcError

        before_et = _client_fault_counts(reg)[
            ("get_environment", "tier1_before_episode", "transport_error")
        ]
        monkeypatch.setattr(client._environments, "GetEnvironment", fail_unavail)
        spans.clear()
        with (
            fleet._obs.phase("ensure_template", backend="substrate", family="fam"),
            pytest.raises(RpcError),
        ):
            fleet.backend._sync(client.get("e-et", atespace=fleet.backend.atespace))
        monkeypatch.setattr(client._environments, "GetEnvironment", orig_get)
        (sp_et_get,) = _by_name(spans.get_finished_spans())["ate_env_client.get_environment"]
        assert sp_et_get.attributes["ate_env.fault.tier"] == "tier1_before_episode"
        assert sp_et_get.attributes["ate_env.fault.category"] == "transport_error"
        assert "ate_env.fault.detail" in sp_et_get.attributes
        assert (
            _client_fault_counts(reg)[
                ("get_environment", "tier1_before_episode", "transport_error")
            ]
            == before_et + 1.0
        )
    finally:
        fleet.close()


async def test_verify_teardown_suppresses_all_client_faults_ac25(spans, fake_stack, monkeypatch):
    """AC-25 / AC-26.1: verify_teardown_async fallback GetEnvironment suppresses UNAVAILABLE and NotFound."""
    from ate_env_rl.backend.substrate import SubstrateBackendDriver
    from ate_env_rl.errors import RpcError

    reg = _isolated_client_faults(monkeypatch)
    client, _fakes = fake_stack
    tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))
    client.tracer = tracer

    driver = SubstrateBackendDriver(
        api_endpoint="127.0.0.1:0",
        atespace="a",
        client=client,
        tracer_config=TracerConfig(enable_tracing=True),
    )

    class _FakeRpcError(grpc.RpcError):
        def __init__(self, code: grpc.StatusCode, details: str):
            self._code = code
            self._details = details

        def code(self):
            return self._code

        def details(self):
            return self._details

        def trailing_metadata(self):
            return ()

    async def fail_unimplemented(*args, **kwargs):
        raise _FakeRpcError(grpc.StatusCode.UNIMPLEMENTED, "list unsupported")

    async def fail_unavail(*args, **kwargs):
        raise _FakeRpcError(grpc.StatusCode.UNAVAILABLE, "backend unavailable")

    async def fail_not_found(*args, **kwargs):
        raise _FakeRpcError(grpc.StatusCode.NOT_FOUND, "already gone")

    inst = await driver.acquire_async("tmpl", run_id="r-vtd")
    await driver.reap_async("r-vtd")

    monkeypatch.setattr(client._environments, "ListEnvironments", fail_unimplemented)
    monkeypatch.setattr(client._environments, "GetEnvironment", fail_unavail)
    spans.clear()
    with pytest.raises(RpcError):
        await driver.verify_teardown_async("r-vtd")

    finished = spans.get_finished_spans()
    assert _by_name(finished)["ate_env_client.get_environment"]
    for sp in finished:
        attrs = dict(sp.attributes)
        assert "ate_env.fault.tier" not in attrs, sp.name
        assert "ate_env.fault.category" not in attrs, sp.name
        assert "ate_env.fault.detail" not in attrs, sp.name
    assert _client_fault_counts(reg) == {}

    # Target stayed tracked after the UNAVAILABLE error; NotFoundError confirms it gone, still with 0 faults.
    monkeypatch.setattr(client._environments, "GetEnvironment", fail_not_found)
    spans.clear()
    report = await driver.verify_teardown_async("r-vtd")
    assert report.checked == 1
    assert report.surviving == ()
    assert inst.instance_id not in report.surviving
    for sp in spans.get_finished_spans():
        assert "ate_env.fault.tier" not in sp.attributes, sp.name
    assert _client_fault_counts(reg) == {}


async def test_suppressed_handle_acquire_and_sync_read_file_fault_ac25(
    spans, fake_stack, monkeypatch
):
    """Suppressing client faults suppresses handle/acquire span attrs; sync ReadFile error records fault."""
    from ate_env_rl.backend.substrate import SubstrateBackendDriver
    from ate_env_rl.errors import (
        CommandExecutionError,
        RpcError,
        SandboxStartError,
        SandboxUnavailableError,
    )
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.telemetry import metrics
    from ate_env_rl.types import ExecResult

    reg = _isolated_client_faults(monkeypatch)
    client, _fakes = fake_stack
    tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))
    client.tracer = tracer

    class _FakeRpcError(grpc.RpcError):
        def __init__(self, code: grpc.StatusCode, details: str):
            self._code = code
            self._details = details

        def code(self):
            return self._code

        def details(self):
            return self._details

        def trailing_metadata(self):
            return ()

    class _FailingRuntime:
        def exec(self, *a, **k):
            return ExecResult(exit_code=1, stdout="", stderr="err", timed_out=False)

        async def exec_async(self, *a, **k):
            raise SandboxUnavailableError("down", status="grpc UNAVAILABLE")

        def write_file(self, *a, **k):
            raise SandboxUnavailableError("down", status="grpc UNAVAILABLE")

        async def write_file_async(self, *a, **k):
            raise SandboxUnavailableError("down", status="grpc UNAVAILABLE")

        def read_file_bytes(self, *a, **k):
            raise SandboxUnavailableError("down", status="grpc UNAVAILABLE")

        async def read_file_bytes_async(self, *a, **k):
            raise SandboxUnavailableError("down", status="grpc UNAVAILABLE")

    handle = SandboxHandle(
        sandbox_id="sb-sup",
        endpoint="",
        task=Task(id="t-sup", image="img"),
        run_id="r-sup",
        backend=None,
        runtime=_FailingRuntime(),
        tracer=tracer,
    )
    driver = SubstrateBackendDriver(
        api_endpoint="127.0.0.1:0",
        atespace="a",
        client=client,
        tracer_config=TracerConfig(enable_tracing=True),
    )

    async def fail_unavail(*args, **kwargs):
        raise _FakeRpcError(grpc.StatusCode.UNAVAILABLE, "backend unavailable")

    monkeypatch.setattr(client._environments, "CreateEnvironment", fail_unavail)
    spans.clear()
    with metrics.suppress_client_faults():
        with pytest.raises(CommandExecutionError):
            handle.exec("false", check=True)
        with pytest.raises(SandboxUnavailableError):
            await handle.exec_async("echo hi")
        with pytest.raises(SandboxUnavailableError):
            handle.write_file("/a", b"x")
        with pytest.raises(SandboxUnavailableError):
            await handle.write_file_async("/a", b"x")
        with pytest.raises(SandboxUnavailableError):
            handle.read_file_bytes("/a")
        with pytest.raises(SandboxUnavailableError):
            await handle.read_file_bytes_async("/a")
        with pytest.raises(SandboxStartError):
            await driver.acquire_async("tmpl", run_id="r-sup")

    finished = spans.get_finished_spans()
    assert _by_name(finished)["ate_env_client.exec"]
    assert _by_name(finished)["ate_env_client.write_file"]
    assert _by_name(finished)["ate_env_client.read_file"]
    assert _by_name(finished)["ate_env_client.acquire"]
    for sp in finished:
        attrs = dict(sp.attributes)
        assert "ate_env.fault.tier" not in attrs, sp.name
        assert "ate_env.fault.category" not in attrs, sp.name
        assert "ate_env.fault.detail" not in attrs, sp.name
    assert _client_fault_counts(reg) == {}

    # Synchronous exception raised by ReadFile stub still attaches fault attrs and records counter.
    def sync_fail_read(*args, **kwargs):
        raise _FakeRpcError(grpc.StatusCode.UNAVAILABLE, "sync stub error")

    monkeypatch.setattr(client._filesystem, "ReadFile", sync_fail_read)
    spans.clear()
    with pytest.raises(RpcError):
        await client.env("e-sync-rf", atespace="a").read_file_bytes("/a.txt")

    (sp_rf,) = _by_name(spans.get_finished_spans())["ate_env_client.read_file"]
    assert sp_rf.attributes["ate_env.fault.tier"] == "tier3_during_episode"
    assert sp_rf.attributes["ate_env.fault.category"] == "other"
    assert sp_rf.attributes["ate_env.fault.detail"] == "RpcError(code=UNAVAILABLE, cause=_FakeRpcError)"
    assert _client_fault_counts(reg) == {("read_file", "tier3_during_episode", "other"): 1.0}


async def test_fault_classification_error_never_replaces_caller_exception_ac25(
    spans, fake_stack, monkeypatch
):
    """AC-2.3: a broken exception attribute during fault classification never masks caller errors."""
    from ate_env_rl.config import ObservabilityConfig
    from ate_env_rl.errors import RpcError, SandboxStartError
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.observability import Observer

    _isolated_client_faults(monkeypatch)
    client, _fakes = fake_stack
    tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))
    client.tracer = tracer

    class _BrokenCodeRpcError(RpcError):
        def __init__(self, message: str):
            Exception.__init__(self, message)

        @property
        def code(self):
            raise RuntimeError("broken code property")

    class _BrokenReasonStartError(SandboxStartError):
        def __init__(self, message: str):
            Exception.__init__(self, message)

        @property
        def reason(self):
            raise RuntimeError("broken reason property")

    # Client._rpc_span preserves caller error when RpcError.code raises.
    async def fail_broken_rpc(*args, **kwargs):
        raise _BrokenCodeRpcError("original rpc err")

    monkeypatch.setattr(client._environments, "GetEnvironment", fail_broken_rpc)
    with pytest.raises(_BrokenCodeRpcError, match="original rpc err"):
        await client.get("e-broken", atespace="a")

    # Env.start_process preserves caller error when RpcError.code raises.
    monkeypatch.setattr(client._processes, "StartProcess", fail_broken_rpc)
    with pytest.raises(_BrokenCodeRpcError, match="original rpc err"):
        await client.env("e-broken", atespace="a").start_process(["echo", "hi"])

    # SandboxHandle.exec preserves caller error when SandboxStartError.reason raises.
    class _BrokenStartRuntime:
        def exec(self, *a, **k):
            raise _BrokenReasonStartError("original start err")

    handle = SandboxHandle(
        sandbox_id="sb-broken",
        endpoint="",
        task=Task(id="t-broken", image="img"),
        run_id="r-broken",
        backend=None,
        runtime=_BrokenStartRuntime(),
        tracer=tracer,
    )
    with pytest.raises(_BrokenReasonStartError, match="original start err"):
        handle.exec("echo hi")

    # Observer.phase preserves caller error when RpcError.code raises.
    obs = Observer(ObservabilityConfig(enable_metrics=False, enable_tracing=True))
    obs.tracer = tracer
    with pytest.raises(_BrokenCodeRpcError, match="original rpc err"):
        with obs.phase("process", backend="mock", family="fam"):
            raise _BrokenCodeRpcError("original rpc err")


# --- ate_env.output_resumes (docs/plans/resumable-exec) ------------------- #

_UNAVAILABLE = {"code": 14, "message": "router: upstream reset"}
_LOST = {"code": 5, "message": 'process "proc-1" not found'}


def _exit_with(stdout: str) -> dict:
    return {"messages": [{"stdout": stdout}, {"exit_code": 0}], "end": {"eof": True}}


# (name, script, want resumes or None for absent, whether the call fails)
_RESUME_CASES = [
    ("no break", [_exit_with("a")], None, False),
    (
        "two breaks",
        [{"end": _UNAVAILABLE}, {"messages": [{"stdout": "a"}], "end": _UNAVAILABLE}, _exit_with("b")],
        2,
        False,
    ),
    ("budget", [{"end": _UNAVAILABLE, "repeat": 11}], 10, True),
    ("lost", [{"end": _UNAVAILABLE}, {"end": _LOST}], 1, True),
    (
        "window",
        [{"messages": [{"stdout": "a"}], "end": {"hold": True, "header": True}}, _exit_with("b")],
        None,
        False,
    ),
]


@pytest.fixture
def fast_resume(monkeypatch):
    """Reopens wait 1 ms at first, backing off to 5 ms, and a 20 ms window."""
    from ate_env_rl import follow

    monkeypatch.setattr(follow, "_BACKOFF_S", (0.001, 0.005))
    monkeypatch.setattr(follow, "_OUTPUT_WINDOW_S", 0.02)


@pytest.mark.parametrize("name, script, want, fails", _RESUME_CASES, ids=[c[0] for c in _RESUME_CASES])
async def test_shell_span_output_resumes(spans, fake_stack, fast_resume, name, script, want, fails):
    """RS-40: the shell span carries ate_env.output_resumes when the output
    reopened after a failure, also when the call then fails, and omits it
    otherwise, also after a window reopen."""
    client, fakes = fake_stack
    client.tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))
    fakes.processes.output_script = [dict(a) for a in script]
    if fails:
        with pytest.raises(Exception):
            await client.env("dev1").shell("x")
    else:
        await client.env("dev1").shell("x")
    (span,) = _by_name(spans.get_finished_spans())["ate_env_client.shell"]
    assert span.attributes.get("ate_env.output_resumes") == want


@pytest.mark.parametrize("command", ["echo a", ["echo", "a"]], ids=["string", "argv"])
@pytest.mark.parametrize("sync", [False, True], ids=["exec_async", "exec"])
@pytest.mark.parametrize("name, script, want, fails", _RESUME_CASES, ids=[c[0] for c in _RESUME_CASES])
async def test_handle_exec_span_output_resumes(
    spans, fake_stack, fast_resume, name, script, want, fails, command, sync
):
    """RS-41: the exec span of SandboxHandle.exec and exec_async, which
    suppress the shell span, carries ate_env.output_resumes when it is above
    zero, also when the call fails and for the argv path, and omits it
    otherwise."""
    import asyncio

    from ate_env_rl import InfrastructureError
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.runtime.substrate_env_client import SubstrateEnvClientRuntime

    client, fakes = fake_stack
    fakes.processes.output_script = [dict(a) for a in script]
    # The sync exec runs on the runtime's own loop, with a client of its own.
    if sync:
        runtime = SubstrateEnvClientRuntime("dev1", endpoint=client.endpoint)
    else:
        runtime = SubstrateEnvClientRuntime(env_id="dev1", env=client.env("dev1"))
    handle = SandboxHandle(
        sandbox_id="dev1",
        endpoint="",
        task=Task(id="t", image="img"),
        run_id="r",
        backend=None,
        runtime=runtime,
        tracer=tracing.tracer_from_config(TracerConfig(enable_tracing=True)),
    )

    async def run():
        if sync:
            return await asyncio.to_thread(handle.exec, command, check=False)
        return await handle.exec_async(command, check=False)

    try:
        if fails:
            with pytest.raises(InfrastructureError):
                await run()
        else:
            await run()
    finally:
        if sync:
            await asyncio.to_thread(runtime.close)
    names = _by_name(spans.get_finished_spans())
    assert "ate_env_client.shell" not in names
    (span,) = names["ate_env_client.exec"]
    assert span.attributes.get("ate_env.output_resumes") == want


@pytest.mark.parametrize("sync", [True, False], ids=["exec", "exec_async"])
@pytest.mark.parametrize("case", ["probe_timed_out", "budget_exhausted_exit0"])
async def test_issue18_probe_timeout_does_not_leak_command_or_output_to_spans_or_trace(
    spans, monkeypatch, tmp_path, sync, case
):
    """Issue #18 / AC-18 / AC-3: a timed-out readiness probe raises CommandTimeoutError
    after the exec span exits so command text, secrets, stdout, and stderr never leak
    into OTel span events, status.description, attributes, or trace.jsonl err; the span
    uses the pre-probe start_time and emits ate_env.first_command=true at most once."""
    import asyncio
    import time

    from ate_env_rl.errors import CommandTimeoutError
    from ate_env_rl.handle import SandboxHandle
    from ate_env_rl.types import ExecResult

    trace_path = tmp_path / "trace.jsonl"
    monkeypatch.setenv("ENV_BENCH_MODE", "trace")
    monkeypatch.setenv("ENV_BENCH_TRACE_PATH", str(trace_path))

    # tracer_from_config wraps the real OTel tracer in TraceTapTracer when ENV_BENCH_MODE=trace.
    tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))

    attempt = 0

    class _ProbeRuntime:
        def exec(self, command, cwd="", env=None, timeout_s=None):
            nonlocal attempt
            if command == "true":
                attempt += 1
                if attempt == 1:
                    if case == "probe_timed_out":
                        time.sleep(0.03)
                        return ExecResult(
                            exit_code=None,
                            stdout="SECRET_STDOUT",
                            stderr="SECRET_STDERR",
                            duration_s=0.03,
                            timed_out=True,
                        )
                    time.sleep(0.05)
                    return ExecResult(
                        exit_code=0,
                        stdout="SECRET_STDOUT",
                        stderr="SECRET_STDERR",
                        duration_s=0.05,
                        timed_out=False,
                    )
                return ExecResult(exit_code=0, stdout="", stderr="", duration_s=0.001)
            return ExecResult(exit_code=0, stdout="ok", stderr="", duration_s=0.001)

        async def exec_async(self, command, cwd="", env=None, timeout_s=None):
            nonlocal attempt
            if command == "true":
                attempt += 1
                if attempt == 1:
                    if case == "probe_timed_out":
                        await asyncio.sleep(0.03)
                        return ExecResult(
                            exit_code=None,
                            stdout="SECRET_STDOUT",
                            stderr="SECRET_STDERR",
                            duration_s=0.03,
                            timed_out=True,
                        )
                    await asyncio.sleep(0.05)
                    return ExecResult(
                        exit_code=0,
                        stdout="SECRET_STDOUT",
                        stderr="SECRET_STDERR",
                        duration_s=0.05,
                        timed_out=False,
                    )
                return ExecResult(exit_code=0, stdout="", stderr="", duration_s=0.001)
            return ExecResult(exit_code=0, stdout="ok", stderr="", duration_s=0.001)

    handle = SandboxHandle(
        sandbox_id="sb-secret-leak",
        endpoint="http://fake",
        task=Task(id="t-secret", image="img"),
        run_id="run-secret",
        backend=None,  # type: ignore[arg-type]
        runtime=_ProbeRuntime(),  # type: ignore[arg-type]
        tracer=tracer,
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )

    secret_cmd = "API_KEY=SECRET_TOKEN cmd --arg=SECRET_ARG"
    timeout_s = 0.5 if case == "probe_timed_out" else 0.02

    with pytest.raises(CommandTimeoutError) as exc_info:
        if sync:
            handle.exec(secret_cmd, timeout_s=timeout_s)
        else:
            await handle.exec_async(secret_cmd, timeout_s=timeout_s)

    assert exc_info.value.result is not None
    assert exc_info.value.result.timed_out is True

    # Retry succeeds and must NOT emit a second ate_env.first_command=true span.
    if sync:
        handle.exec("echo ok", timeout_s=5.0)
    else:
        await handle.exec_async("echo ok", timeout_s=5.0)

    exec_spans = _by_name(spans.get_finished_spans())["ate_env_client.exec"]
    assert len(exec_spans) == 2
    timeout_span, retry_span = exec_spans

    # Blocking AC-18 checks: no span events, no secret/output anywhere on OTel span.
    assert len(timeout_span.events) == 0
    assert timeout_span.status.status_code.name == "ERROR"
    assert timeout_span.status.description == "command timed out"
    attrs = dict(timeout_span.attributes)
    assert attrs["ate_env.command.executable"] == "cmd"
    assert attrs["ate_env.timed_out"] is True
    assert attrs["ate_env.fault.tier"] == "tier2_policy"
    assert attrs["ate_env.fault.category"] == "command_timeout"
    assert attrs.get("ate_env.first_command") is True
    assert "ate_env.first_command" not in dict(retry_span.attributes)

    serialized_attrs = json.dumps(attrs)
    for forbidden in ("SECRET_TOKEN", "SECRET_ARG", "SECRET_STDOUT", "SECRET_STDERR"):
        assert forbidden not in (timeout_span.status.description or "")
        assert forbidden not in serialized_attrs

    # Pre-probe start_time gives real probe duration on OTel span and trace.jsonl.
    assert (timeout_span.end_time - timeout_span.start_time) >= 15_000_000

    trace_lines = [json.loads(line) for line in trace_path.read_text().splitlines() if line.strip()]
    assert len(trace_lines) == 2
    timeout_rec = trace_lines[0]
    assert timeout_rec["ok"] is False
    assert timeout_rec["err"] == "command timed out"
    assert timeout_rec["dur_ms"] >= 15.0
    for forbidden in ("SECRET_TOKEN", "SECRET_ARG", "SECRET_STDOUT", "SECRET_STDERR"):
        assert forbidden not in (timeout_rec.get("err") or "")

    # check=False probe timeout leaves real OTel span status UNSET with zero events.
    spans.clear()
    attempt = 0
    h_nocheck = SandboxHandle(
        sandbox_id="sb-nocheck-otel",
        endpoint="http://fake",
        task=Task(id="t-nocheck", image="img"),
        run_id="run-secret",
        backend=None,  # type: ignore[arg-type]
        runtime=_ProbeRuntime(),  # type: ignore[arg-type]
        tracer=tracer,
        claim_source="warm_pool",
        _acquire_started_at=time.monotonic(),
    )
    res_nc = (
        h_nocheck.exec(secret_cmd, timeout_s=timeout_s, check=False)
        if sync
        else await h_nocheck.exec_async(secret_cmd, timeout_s=timeout_s, check=False)
    )
    assert res_nc.timed_out is True
    (nc_span,) = _by_name(spans.get_finished_spans())["ate_env_client.exec"]
    assert nc_span.status.status_code.name == "UNSET"
    assert len(nc_span.events) == 0
    assert dict(nc_span.attributes)["ate_env.timed_out"] is True
    assert "ate_env.fault.tier" not in dict(nc_span.attributes)
