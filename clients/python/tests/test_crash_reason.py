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

"""Tests for EnvironmentInfo.crash_reason and the 32 MiB receive limit (AE-21)."""

from __future__ import annotations

import grpc
import grpc.aio
import pytest
from google.protobuf.timestamp_pb2 import Timestamp

from ate_env_rl import Client, EnvironmentInfo, EnvironmentStatus
from ate_env_rl._gen.ateenv.v1alpha import env_pb2, env_pb2_grpc
from ate_env_rl.errors import RpcError

from .fakes import FakeEnvironmentService


def _wire_field_numbers(data: bytes) -> set[int]:
    """Return protobuf field numbers present in raw wire bytes."""
    fields: set[int] = set()
    i = 0

    def read_varint() -> int:
        nonlocal i
        shift = 0
        val = 0
        while True:
            b = data[i]
            i += 1
            val |= (b & 0x7F) << shift
            if not (b & 0x80):
                return val
            shift += 7

    while i < len(data):
        tag = read_varint()
        fields.add(tag >> 3)
        wire_type = tag & 0x07
        if wire_type == 0:
            read_varint()
        elif wire_type == 1:
            i += 8
        elif wire_type == 2:
            length = read_varint()
            i += length
        elif wire_type == 5:
            i += 4
        else:
            raise AssertionError(f"unexpected wire type {wire_type}")
    return fields


async def test_ae21_crash_reason_get_and_list(fake_stack):
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    await client.create("crashed-msg", labels={"team": "rl"})
    await client.create("crashed-empty")
    await client.create("running-env")

    want_reason = "restore failed: snapshot missing 🔥\nline 2"
    fakes.environments.crash("crashed-msg", want_reason)
    fakes.environments.crash("crashed-empty", "")

    info_msg = await client.get("crashed-msg")
    assert info_msg.status == EnvironmentStatus.CRASHED
    assert info_msg.crash_reason == want_reason
    assert isinstance(hash(info_msg), int)
    assert len({info_msg}) == 1

    env_handle = client.env("crashed-msg")
    assert (await env_handle.info()) == info_msg

    info_empty = await client.get("crashed-empty")
    assert info_empty.status == EnvironmentStatus.CRASHED
    assert info_empty.crash_reason == ""

    info_running = await client.get("running-env")
    assert info_running.status == EnvironmentStatus.RUNNING
    assert info_running.crash_reason == ""

    page = await client.list_environments()
    by_id = {e.id: e for e in page.environments}
    assert by_id["crashed-msg"] == info_msg
    assert by_id["crashed-empty"] == info_empty
    assert by_id["running-env"] == info_running

    # A CRASHED response from an older server omits field 10 on the wire.
    wire = env_pb2.Environment(
        id="old",
        atespace="ate-env",
        status=env_pb2.ENVIRONMENT_STATUS_CRASHED,
    ).SerializeToString()
    assert 10 not in _wire_field_numbers(wire)
    old_pb = env_pb2.Environment()
    old_pb.ParseFromString(wire)
    fakes.environments.environments[("ate-env", "old")] = old_pb

    old_info = await client.get("old")
    assert old_info.status == EnvironmentStatus.CRASHED
    assert old_info.crash_reason == ""
    listed_old = {e.id: e for e in (await client.list_environments()).environments}["old"]
    assert listed_old.status == EnvironmentStatus.CRASHED
    assert listed_old.crash_reason == ""


async def test_ae21_crash_reason_parity(fake_stack):
    client, fakes = fake_stack
    reasons = {
        "env-0": "",
        "env-1": "line1\nline2\r\n日本語 🚀",
        "env-2": ("z" * 4090) + "-tail!",
    }
    assert len(reasons["env-2"].encode("utf-8")) == 4096

    for env_id in sorted(reasons):
        await client.create(env_id)
    await client.create("env-3")
    fakes.environments.crash("env-0", reasons["env-0"])
    fakes.environments.crash("env-1", reasons["env-1"])
    fakes.environments.crash("env-2", reasons["env-2"])
    # env-3 stays RUNNING so statuses=[CRASHED] filters it out.

    seen: list[EnvironmentInfo] = []
    token = ""
    while True:
        page = await client.list_environments(
            page_size=2,
            page_token=token,
            statuses=[EnvironmentStatus.CRASHED],
        )
        seen.extend(page.environments)
        token = page.next_page_token
        if not token:
            break

    assert [e.id for e in seen] == ["env-0", "env-1", "env-2"]
    for item in seen:
        got = await client.get(item.id)
        assert item == got
        assert item.status == EnvironmentStatus.CRASHED
        assert item.crash_reason == reasons[item.id]

    assert (await client.get("env-3")).crash_reason == ""

    # Suspending a crashed environment in the fake clears a non-empty crash_reason.
    await client.suspend("env-1")
    suspended = await client.get("env-1")
    assert suspended.status == EnvironmentStatus.SUSPENDED
    assert suspended.crash_reason == ""

    default_info = EnvironmentInfo(
        id="local",
        atespace="ate-env",
        template=None,
        status=EnvironmentStatus.RUNNING,
    )
    assert default_info.crash_reason == ""
    other_reason_info = EnvironmentInfo(
        id="local",
        atespace="ate-env",
        template=None,
        status=EnvironmentStatus.CRASHED,
        crash_reason="boom",
    )
    same_status_other_reason = EnvironmentInfo(
        id="local",
        atespace="ate-env",
        template=None,
        status=EnvironmentStatus.CRASHED,
        crash_reason="other",
    )
    assert other_reason_info != same_status_other_reason
    assert len({other_reason_info, same_status_other_reason}) == 2
    assert hash(default_info) == hash(
        EnvironmentInfo(
            id="local",
            atespace="ate-env",
            template=None,
            status=EnvironmentStatus.RUNNING,
            crash_reason="",
        )
    )


async def test_ae21_list_full_page_crashed_environments():
    server = grpc.aio.server()
    service = FakeEnvironmentService()
    env_pb2_grpc.add_EnvironmentServiceServicer_to_server(service, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()

    client: Client | None = None
    small_client: Client | None = None
    mid_client: Client | None = None
    large_client: Client | None = None
    try:
        prefix = "r" * 4090
        ts = Timestamp(seconds=1794441600)
        long_atespace = "a" * 63
        template = env_pb2.Template(name="t" * 63, atespace=long_atespace)
        max_labels = {
            f"{'k' * 60}{j:03d}": f"{'v' * 252}{j:04d}"
            for j in range(32)
        }
        max_selector = {
            f"sel-{j:02d}-" + ("s" * 56): "w" * 256
            for j in range(10)
        }
        max_node = "n" * 253
        for i in range(1000):
            env_id = f"c-{i:04d}-" + ("e" * 56)
            service.environments[(long_atespace, env_id)] = env_pb2.Environment(
                id=env_id,
                atespace=long_atespace,
                template=template,
                status=env_pb2.ENVIRONMENT_STATUS_CRASHED,
                node=max_node,
                worker_selector=max_selector,
                labels=max_labels,
                create_time=ts,
                crash_reason=f"{prefix}{i:06d}",
            )

        encoded_size = len(
            env_pb2.ListEnvironmentsResponse(
                environments=list(service.environments.values())
            ).SerializeToString()
        )
        assert encoded_size > 17 * 1024 * 1024

        client = Client(f"127.0.0.1:{port}")
        page = await client.list_environments(atespace=long_atespace, page_size=1000)
        assert len(page.environments) == 1000
        for i, item in enumerate(page.environments):
            assert item.status == EnvironmentStatus.CRASHED
            assert item.crash_reason == f"{prefix}{i:06d}"

        # Negative control / channel_options override: 4 MiB and 16 MiB reject the >17 MiB page.
        for limit in (4 * 1024 * 1024, 16 * 1024 * 1024):
            small_client = Client(
                f"127.0.0.1:{port}",
                channel_options=[("grpc.max_receive_message_length", limit)],
            )
            with pytest.raises(RpcError) as exc_info:
                await small_client.list_environments(atespace=long_atespace, page_size=1000)
            assert exc_info.value.code == grpc.StatusCode.RESOURCE_EXHAUSTED
            await small_client.close()
            small_client = None

        # Exact 32 MiB wire boundary: 32 MiB succeeds by default, 32 MiB + 1 fails
        # by default with RESOURCE_EXHAUSTED, and a 64 MiB channel_options override succeeds.
        def _exact_size_response(target_bytes: int) -> env_pb2.ListEnvironmentsResponse:
            def _make(reason_len: int) -> env_pb2.ListEnvironmentsResponse:
                return env_pb2.ListEnvironmentsResponse(
                    environments=[
                        env_pb2.Environment(
                            id="exact",
                            atespace="ate-env",
                            status=env_pb2.ENVIRONMENT_STATUS_CRASHED,
                            crash_reason="a" * reason_len,
                        )
                    ]
                )

            probe = _make(target_bytes)
            reason_len = target_bytes - (len(probe.SerializeToString()) - target_bytes)
            resp = _make(reason_len)
            assert len(resp.SerializeToString()) == target_bytes
            return resp

        max_recv = 32 * 1024 * 1024
        exact_resp = _exact_size_response(max_recv)
        over_resp = _exact_size_response(max_recv + 1)

        class _BoundaryListServicer(env_pb2_grpc.EnvironmentServiceServicer):
            async def ListEnvironments(self, request, context):
                return over_resp if request.page_token == "over" else exact_resp

        boundary_server = grpc.aio.server()
        env_pb2_grpc.add_EnvironmentServiceServicer_to_server(_BoundaryListServicer(), boundary_server)
        boundary_port = boundary_server.add_insecure_port("127.0.0.1:0")
        await boundary_server.start()
        try:
            mid_client = Client(f"127.0.0.1:{boundary_port}")
            exact_page = await mid_client.list_environments(atespace=long_atespace, page_size=1000)
            assert [e.id for e in exact_page.environments] == ["exact"]

            with pytest.raises(RpcError) as exc_info:
                await mid_client.list_environments(
                    atespace=long_atespace, page_size=1000, page_token="over"
                )
            assert exc_info.value.code == grpc.StatusCode.RESOURCE_EXHAUSTED

            large_client = Client(
                f"127.0.0.1:{boundary_port}",
                channel_options=[("grpc.max_receive_message_length", 64 * 1024 * 1024)],
            )
            large_page = await large_client.list_environments(
                atespace=long_atespace, page_size=1000, page_token="over"
            )
            assert [e.id for e in large_page.environments] == ["exact"]
        finally:
            await boundary_server.stop(None)
    finally:
        if small_client is not None:
            await small_client.close()
        if mid_client is not None:
            await mid_client.close()
        if large_client is not None:
            await large_client.close()
        if client is not None:
            await client.close()
        await server.stop(None)
