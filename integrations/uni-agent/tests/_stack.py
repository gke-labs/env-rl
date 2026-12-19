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
"""Shared in-process gRPC fake stack helper for uni-agent provider tests."""

from __future__ import annotations

import contextlib
from dataclasses import dataclass, field

import grpc.aio
from ate_env_rl import Client
from ate_env_rl._gen.ateenv.v1alpha import env_pb2_grpc, guest_pb2_grpc

from .fakes import FakeEnvironmentService, FakeFileSystemService, FakeProcessService


@dataclass
class Fakes:
    environments: FakeEnvironmentService
    processes: FakeProcessService
    filesystem: FakeFileSystemService
    endpoint: str = ""
    grpc_auth: list[tuple[str, list[str]]] = field(default_factory=list)


class _RecordAuthInterceptor(grpc.aio.ServerInterceptor):
    def __init__(self, fakes: Fakes) -> None:
        self._fakes = fakes

    async def intercept_service(self, continuation, handler_call_details):
        vals = [
            v
            for k, v in (handler_call_details.invocation_metadata or ())
            if k == "authorization"
        ]
        self._fakes.grpc_auth.append((handler_call_details.method, vals))
        return await continuation(handler_call_details)


@contextlib.asynccontextmanager
async def serve_fakes(*, fs_servicer=None):
    """Run an in-process grpc.aio server with fake Substrate services and a bound Client."""
    fakes = Fakes(
        FakeEnvironmentService(),
        FakeProcessService(),
        fs_servicer or FakeFileSystemService(),
    )
    server = grpc.aio.server(interceptors=[_RecordAuthInterceptor(fakes)])
    env_pb2_grpc.add_EnvironmentServiceServicer_to_server(fakes.environments, server)
    guest_pb2_grpc.add_ProcessServiceServicer_to_server(fakes.processes, server)
    guest_pb2_grpc.add_FileSystemServiceServicer_to_server(fakes.filesystem, server)
    port = server.add_insecure_port("127.0.0.1:0")
    fakes.endpoint = f"127.0.0.1:{port}"
    await server.start()
    client = Client(fakes.endpoint)
    try:
        yield client, fakes
    finally:
        await client.close()
        await server.stop(None)
