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

from dataclasses import dataclass

import grpc.aio
import pytest

from ate_env_rl import Client
from ate_env_rl._gen.ateenv.v1alpha import env_pb2_grpc, guest_pb2_grpc

from .fakes import FakeEnvironmentService, FakeFileSystemService, FakeProcessService


@dataclass
class Fakes:
    environments: FakeEnvironmentService
    processes: FakeProcessService
    filesystem: FakeFileSystemService


@pytest.fixture(autouse=True)
def _no_auth_token_env(monkeypatch):
    """Client reads SUBSTRATE_ENV_AUTH_TOKEN*, and SUBSTRATE_ENV_TLS_*; values exported in the shell must not reach the tests."""
    for var in (
        "SUBSTRATE_ENV_AUTH_TOKEN",
        "SUBSTRATE_ENV_AUTH_TOKEN_FILE",
        "SUBSTRATE_ENV_TLS_CA_FILE",
        "SUBSTRATE_ENV_TLS_SERVER_NAME",
        "SUBSTRATE_ENV_TLS_CLIENT_CERT",
    ):
        monkeypatch.delenv(var, raising=False)


@pytest.fixture
async def fake_stack():
    """An in-process grpc.aio server with the three fake services, plus a Client."""
    server = grpc.aio.server()
    fakes = Fakes(FakeEnvironmentService(), FakeProcessService(), FakeFileSystemService())
    env_pb2_grpc.add_EnvironmentServiceServicer_to_server(fakes.environments, server)
    guest_pb2_grpc.add_ProcessServiceServicer_to_server(fakes.processes, server)
    guest_pb2_grpc.add_FileSystemServiceServicer_to_server(fakes.filesystem, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    client = Client(f"127.0.0.1:{port}")
    try:
        yield client, fakes
    finally:
        await client.close()
        await server.stop(None)


# The OpenTelemetry SDK accepts one global tracer provider per process, so the
# in-memory exporter that span tests read lives here, shared by all modules.
_PROVIDER = None


@pytest.fixture
def spans():
    """An in-memory exporter on the process-wide SDK provider; returns the exporter."""
    pytest.importorskip("opentelemetry.sdk")
    from opentelemetry import trace
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )

    global _PROVIDER
    if _PROVIDER is None:
        provider = TracerProvider(resource=Resource(attributes={"service.name": "ate-env-client"}))
        exporter = InMemorySpanExporter()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        trace.set_tracer_provider(provider)
        _PROVIDER = (provider, exporter)
    provider, exporter = _PROVIDER
    exporter.clear()
    yield exporter
    exporter.clear()


@pytest.fixture
def lifecycle_rpc_spy(monkeypatch):
    """Spy on Client.suspend and Client.delete while forwarding to real RPCs."""
    suspends: list[str] = []
    deletes: list[str] = []
    orig_suspend = Client.suspend
    orig_delete = Client.delete

    async def suspend(self, id, *args, **kwargs):
        suspends.append(id)
        return await orig_suspend(self, id, *args, **kwargs)

    async def delete(self, id, *args, **kwargs):
        deletes.append(id)
        return await orig_delete(self, id, *args, **kwargs)

    monkeypatch.setattr(Client, "suspend", suspend)
    monkeypatch.setattr(Client, "delete", delete)
    return suspends, deletes


@pytest.fixture
def phase_recorder(monkeypatch):
    """Return a helper that records observer phase names transparently."""

    def record_on(observer) -> list[str]:
        phases: list[str] = []
        orig = observer.record_phase

        def record(name, *args, **kwargs):
            phases.append(name)
            return orig(name, *args, **kwargs)

        monkeypatch.setattr(observer, "record_phase", record)
        return phases

    return record_on
