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

"""A fake ate-env-api for the class's tests: no cluster, no envd.

Two listeners share one state. The gRPC one is EnvironmentService, and the
guest's ProcessService for one command. The HTTP one stands in for the port
proxy with envd behind it, for the three routes the class itself calls:
``/health``, ``/init`` and one process start. It answers as the port proxy
does for an environment that is gone, crashed or waking, and wakes a
suspended environment on a request.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import datetime
import json
import re
import ssl
import struct
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import grpc
import grpc.aio
from ate_env_rl import DEFAULT_ATESPACE, EnvironmentStatus
from ate_env_rl._gen.ateenv.v1alpha import (
    env_pb2,
    env_pb2_grpc,
    guest_pb2,
    guest_pb2_grpc,
)
from ate_env_rl.types import _egress_policy_from_pb


@dataclass
class FakeAteEnv:
    """The environments, what the listeners saw, and the faults to play."""

    # The caller token both listeners require; None for an open server.
    require_token: str | None = None
    envs: dict[str, dict] = field(default_factory=dict)
    # CreateEnvironment requests: (id, atespace, template, rootfs_image).
    creates: list[tuple[str, str, str, str]] = field(default_factory=list)
    # The egress_policy of each CreateEnvironment request, in the same order:
    # an ate_env_rl.EgressPolicy, or None when the request has none.
    egress_policies: list = field(default_factory=list)
    # What GetServerInfo lists (None: UNIMPLEMENTED, as a server from before
    # it), and how often it was called.
    features: list[str] | None = field(
        default_factory=lambda: [
            "rootfs_image",
            "egress_policy",
            "egress_policy_wait",
            "labels",
            "time_to_live",
        ]
    )
    server_info_calls: int = 0
    # GetServerInfo calls answered UNAVAILABLE before it answers.
    server_info_failures: int = 0
    # time_to_live (seconds, or None) sent on each CreateEnvironment request.
    create_ttls: list[float | None] = field(default_factory=list)
    # When set, CreateEnvironment refuses BEFORE creating any environment.
    create_error: tuple[grpc.StatusCode, str] | None = None
    # SetEnvironmentTimeToLive requests: (id, atespace, seconds).
    ttl_sets: list[tuple[str, str, float]] = field(default_factory=list)
    # Queued SetEnvironmentTimeToLive faults: (code, message, apply_first).
    ttl_set_errors: list[tuple[grpc.StatusCode, str, bool]] = field(default_factory=list)
    # Recorded GetEnvironment ids, queued faults, and optional read-override hook
    # (for simulating stale informer reads or state changes between reads).
    get_calls: list[str] = field(default_factory=list)
    get_errors: list[tuple[grpc.StatusCode, str]] = field(default_factory=list)
    on_get: Callable[[str, dict[str, Any]], dict[str, Any] | None] | None = None
    # Queued SuspendEnvironment faults and optional hook invoked during suspend.
    suspend_errors: list[tuple[grpc.StatusCode, str]] = field(default_factory=list)
    on_suspend: Callable[[str], None] | None = None
    # Optional hook invoked on proxy HTTP requests: (method, path, env_id).
    on_proxy: Callable[[str, str, str], None] | None = None
    # Events signaled as soon as an RPC or proxy wake handler starts (before delays).
    entered: dict[str, threading.Event] = field(default_factory=dict)
    # ListEnvironments requests: (atespace, page_size, page_token, statuses, label_selector).
    list_requests: list[tuple[str, int, str, list[int], dict[str, str]]] = field(default_factory=list)
    # Allowed atespaces for ListEnvironments (defaults to [DEFAULT_ATESPACE] like ate-env-api).
    list_atespaces: list[str] | None = field(default_factory=lambda: [DEFAULT_ATESPACE])
    # One-shot ListEnvironments fault injection: (code, message).
    fail_next_list: tuple[grpc.StatusCode, str] | None = None
    suspends: list[tuple[str, int]] = field(default_factory=list)
    # SetEnvironmentEgressPolicy requests: (id, atespace, policy,
    # wait_for_enforcement, the seconds left of the caller's deadline).
    policy_sets: list[tuple] = field(default_factory=list)
    # When set, SetEnvironmentEgressPolicy writes nothing and fails with it:
    # (code, message).
    policy_set_error: tuple[grpc.StatusCode, str] | None = None
    # The process starts that envd got.
    starts: list[dict] = field(default_factory=list)
    # The commands that the guest ran.
    guest_commands: list[list[str]] = field(default_factory=list)
    # DeleteEnvironment requests, by id.
    deletes: list[str] = field(default_factory=list)
    # HTTP requests the proxy forwarded or answered: (method, path, env id).
    requests: list[tuple[str, str, str]] = field(default_factory=list)
    # Every header value of every HTTP request and every metadata value of
    # every gRPC call, to prove what never leaves.
    header_values: list[str] = field(default_factory=list)
    # The lower-case name of every header of every HTTP request.
    header_names: set[str] = field(default_factory=set)
    # The JSON bodies of POST /init, by environment.
    inits: dict[str, list[dict]] = field(default_factory=dict)
    # The user of the image: what a process prints for `id -u` and `id -un`.
    image_user: tuple[int, str] = (0, "root")
    # When set, envd fails each process start with it; as a default, envd
    # fails the start in an image whose user is not root.
    start_error: str | None = None
    # When set, /init answers this status.
    init_status: int | None = None
    # Seconds that an RPC waits before it answers, by RPC name; and seconds
    # that envd waits before it answers a path ("/init", the process start).
    delays: dict[str, float] = field(default_factory=dict)
    # How many requests of a waking environment get 503 before it answers.
    wake_503s: int = 0
    # When set, /health answers this status for a running environment.
    health_status: int | None = None
    # When set, CreateEnvironment makes the environment and then fails with it.
    create_code_after: grpc.StatusCode | None = None
    # When set, DeleteEnvironment refuses with it.
    delete_code: grpc.StatusCode | None = None

    def set_status(self, env_id: str, status: EnvironmentStatus) -> None:
        self.envs[env_id]["status"] = int(status)

    def status(self, env_id: str) -> EnvironmentStatus:
        return EnvironmentStatus(self.envs[env_id]["status"])


_DNS_1123_LABEL = re.compile(r"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")
_VALID_STATUSES = frozenset(int(st) for st in EnvironmentStatus)


def _validate_labels(field_name: str, labels: Mapping[str, str]) -> str | None:
    """Mirrors internal/apiservice/labels.go:validateLabels."""
    if len(labels) == 0:
        return None
    if len(labels) > 32:
        return f"{field_name} has {len(labels)} labels; at most 32 are allowed"
    for k in sorted(labels):
        if len(k) == 0:
            return f"{field_name} has an empty label key"
        if len(k) > 63:
            return f"{field_name} label {k[:63]!r}... key is {len(k)} bytes; at most 63 bytes are allowed"
        if any(ord(ch) < 0x20 or ord(ch) > 0x7E for ch in k):
            return f"{field_name} label {k!r} key must be printable ASCII (0x20..0x7e)"
        try:
            raw = labels[k].encode("utf-8")
        except UnicodeEncodeError:
            return f"{field_name} label {k!r} value is not valid UTF-8"
        if len(raw) > 256:
            return f"{field_name} label {k!r} value is {len(raw)} bytes; at most 256 bytes are allowed"
    return None


class _Environments(env_pb2_grpc.EnvironmentServiceServicer):
    def __init__(self, state: FakeAteEnv) -> None:
        self.state = state

    def _pb(self, env_id: str, override: dict[str, Any] | None = None) -> env_pb2.Environment:
        e = self.state.envs[env_id] if override is None else {**self.state.envs[env_id], **override}
        atespace = e.get("atespace", DEFAULT_ATESPACE)
        pb = env_pb2.Environment(
            id=env_id,
            atespace=atespace,
            template=env_pb2.Template(name=e.get("template", "e2b-base"), atespace=atespace),
            status=e.get("status", int(EnvironmentStatus.RUNNING)),
            labels=e.get("labels", {}),
        )
        create_time = e.get("create_time")
        if create_time is not None:
            pb.create_time.FromDatetime(create_time)
        expire_time = e.get("expire_time")
        if expire_time is not None:
            pb.expire_time.FromDatetime(expire_time)
        return pb

    async def CreateEnvironment(self, request, context):
        s = self.state
        await asyncio.sleep(s.delays.get("CreateEnvironment", 0))
        s.creates.append(
            (request.id, request.atespace, request.template.name, request.rootfs_image)
        )
        ttl_s: float | None = None
        if request.HasField("time_to_live"):
            td = request.time_to_live.ToTimedelta()
            if td.total_seconds() != 0:
                ttl_s = td.total_seconds()
        s.create_ttls.append(ttl_s)
        s.egress_policies.append(
            _egress_policy_from_pb(request.egress_policy)
            if request.HasField("egress_policy")
            else None
        )
        if s.create_error is not None:
            await context.abort(*s.create_error)
        if ttl_s is not None and ttl_s < 0:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "time_to_live must be >= 0")
        if ttl_s is not None and "time_to_live" not in (s.features or ()):
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                "time_to_live requires --environment-store=configmaps (feature time_to_live)",
            )
        if err := _validate_labels("labels", request.labels):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, err)
        if request.labels and "labels" not in (s.features or ()):
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                "labels require --environment-store=configmaps (feature labels)",
            )
        if request.id in s.envs:
            await context.abort(grpc.StatusCode.ALREADY_EXISTS, "exists")
        now = datetime.datetime.now(datetime.UTC)
        expire_time = now + datetime.timedelta(seconds=ttl_s) if ttl_s is not None else None
        s.envs[request.id] = {
            "atespace": request.atespace or DEFAULT_ATESPACE,
            "template": request.template.name,
            "status": int(EnvironmentStatus.RUNNING),
            "labels": dict(request.labels),
            "create_time": now,
            "expire_time": expire_time,
        }
        if s.create_code_after is not None:
            await context.abort(s.create_code_after, "the answer was lost")
        return env_pb2.CreateEnvironmentResponse(environment=self._pb(request.id))

    async def GetEnvironment(self, request, context):
        s = self.state
        s.get_calls.append(request.id)
        if ev := s.entered.get("GetEnvironment"):
            ev.set()
        await asyncio.sleep(s.delays.get("GetEnvironment", 0))
        if s.get_errors:
            await context.abort(*s.get_errors.pop(0))
        if request.id not in s.envs:
            await context.abort(grpc.StatusCode.NOT_FOUND, f"environment {request.id} not found")
        override = s.on_get(request.id, s.envs[request.id]) if s.on_get is not None else None
        return env_pb2.GetEnvironmentResponse(environment=self._pb(request.id, override))

    async def ListEnvironments(self, request, context):
        s = self.state
        atespace = request.atespace or DEFAULT_ATESPACE
        s.list_requests.append(
            (
                atespace,
                request.page_size,
                request.page_token,
                list(request.statuses),
                dict(request.label_selector),
            )
        )
        await asyncio.sleep(s.delays.get("ListEnvironments", 0))
        if s.fail_next_list is not None:
            err = s.fail_next_list
            s.fail_next_list = None
            await context.abort(*err)
        if s.list_atespaces and atespace not in s.list_atespaces:
            await context.abort(
                grpc.StatusCode.PERMISSION_DENIED,
                f"ListEnvironments does not read atespace {atespace!r}; "
                "-list-environments-atespaces names the atespaces it reads",
            )
        if request.page_size < 0:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, f"page_size {request.page_size} is negative"
            )
        for st in request.statuses:
            if st not in _VALID_STATUSES:
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT, f"status {st} is not an EnvironmentStatus"
                )
        if err := _validate_labels("label_selector", request.label_selector):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, err)
        size = 100 if request.page_size == 0 else min(request.page_size, 1000)
        keep = set(request.statuses)

        if request.label_selector:
            if "labels" not in (s.features or ()):
                await context.abort(
                    grpc.StatusCode.FAILED_PRECONDITION,
                    "label_selector needs the environment store (feature labels)",
                )
            if request.page_token and not _DNS_1123_LABEL.fullmatch(request.page_token):
                await context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    f"page_token {request.page_token!r} is not a valid environment id",
                )
            matched = [
                (eid, e)
                for eid, e in sorted(s.envs.items())
                if e.get("atespace", DEFAULT_ATESPACE) == atespace
                and all(
                    k in e.get("labels", {}) and e["labels"][k] == v
                    for k, v in request.label_selector.items()
                )
            ]
            if request.page_token:
                matched = [(eid, e) for eid, e in matched if eid > request.page_token]
            page = matched[:size]
            next_token = page[-1][0] if len(matched) > size else ""
        else:
            offset = 0
            if request.page_token:
                if not request.page_token.startswith("sub-cursor:"):
                    await context.abort(
                        grpc.StatusCode.INVALID_ARGUMENT,
                        f"page_token {request.page_token!r} is not a valid page token",
                    )
                try:
                    offset = int(request.page_token.removeprefix("sub-cursor:"))
                except ValueError:
                    await context.abort(
                        grpc.StatusCode.INVALID_ARGUMENT,
                        f"page_token {request.page_token!r} is not a valid page token",
                    )
                if offset < 0:
                    await context.abort(
                        grpc.StatusCode.INVALID_ARGUMENT,
                        f"page_token {request.page_token!r} is not a valid page token",
                    )
            matched = [
                (eid, e)
                for eid, e in sorted(s.envs.items())
                if e.get("atespace", DEFAULT_ATESPACE) == atespace
            ]
            page = matched[offset : offset + size]
            next_token = f"sub-cursor:{offset + len(page)}" if offset + size < len(matched) else ""

        envs = [
            self._pb(eid)
            for eid, e in page
            if not keep or e.get("status", int(EnvironmentStatus.RUNNING)) in keep
        ]
        return env_pb2.ListEnvironmentsResponse(environments=envs, next_page_token=next_token)

    async def SuspendEnvironment(self, request, context):
        s = self.state
        if ev := s.entered.get("SuspendEnvironment"):
            ev.set()
        await asyncio.sleep(s.delays.get("SuspendEnvironment", 0))
        if request.id not in s.envs:
            await context.abort(grpc.StatusCode.NOT_FOUND, f"environment {request.id} not found")
        s.suspends.append((request.id, int(request.mode)))
        if s.on_suspend is not None:
            s.on_suspend(request.id)
        if s.suspend_errors:
            await context.abort(*s.suspend_errors.pop(0))
        # Like ate-env-api: no change for an environment that is not running.
        if request.id in s.envs and s.status(request.id) is EnvironmentStatus.RUNNING:
            s.set_status(request.id, EnvironmentStatus.SUSPENDED)
        return env_pb2.SuspendEnvironmentResponse()

    async def SetEnvironmentTimeToLive(self, request, context):
        s = self.state
        if ev := s.entered.get("SetEnvironmentTimeToLive"):
            ev.set()
        await asyncio.sleep(s.delays.get("SetEnvironmentTimeToLive", 0))
        ttl_s = request.time_to_live.ToTimedelta().total_seconds() if request.HasField("time_to_live") else 0.0
        s.ttl_sets.append((request.id, request.atespace or DEFAULT_ATESPACE, ttl_s))
        if ttl_s < 0:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "time_to_live must be >= 0")
        if "time_to_live" not in (s.features or ()):
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                "SetEnvironmentTimeToLive requires --environment-store=configmaps (feature time_to_live)",
            )
        err = s.ttl_set_errors.pop(0) if s.ttl_set_errors else None
        if err is not None and not err[2]:
            await context.abort(err[0], err[1])
        if request.id not in s.envs:
            await context.abort(grpc.StatusCode.NOT_FOUND, f"environment {request.id} not found")
        if ttl_s == 0:
            s.envs[request.id]["expire_time"] = None
        else:
            s.envs[request.id]["expire_time"] = datetime.datetime.now(datetime.UTC) + datetime.timedelta(
                seconds=ttl_s
            )
        if err is not None:
            await context.abort(err[0], err[1])
        return env_pb2.SetEnvironmentTimeToLiveResponse(environment=self._pb(request.id))

    async def DeleteEnvironment(self, request, context):
        await asyncio.sleep(self.state.delays.get("DeleteEnvironment", 0))
        self.state.deletes.append(request.id)
        if self.state.delete_code is not None:
            await context.abort(self.state.delete_code, "delete refused")
        if self.state.envs.pop(request.id, None) is None:
            await context.abort(grpc.StatusCode.NOT_FOUND, f"environment {request.id} not found")
        return env_pb2.DeleteEnvironmentResponse()


    async def SetEnvironmentEgressPolicy(self, request, context):
        s = self.state
        await asyncio.sleep(s.delays.get("SetEnvironmentEgressPolicy", 0))
        s.policy_sets.append(
            (
                request.id,
                request.atespace,
                _egress_policy_from_pb(request.egress_policy),
                request.wait_for_enforcement,
                context.time_remaining(),
            )
        )
        if s.policy_set_error is not None:
            await context.abort(*s.policy_set_error)
        if request.id not in s.envs:
            await context.abort(grpc.StatusCode.NOT_FOUND, f"environment {request.id} not found")
        return env_pb2.SetEnvironmentEgressPolicyResponse(
            egress_policy=request.egress_policy,
            enforcement=env_pb2.EgressEnforcement() if request.wait_for_enforcement else None,
        )

    async def GetServerInfo(self, request, context):
        self.state.server_info_calls += 1
        await asyncio.sleep(self.state.delays.get("GetServerInfo", 0))
        if self.state.server_info_failures > 0:
            self.state.server_info_failures -= 1
            await context.abort(grpc.StatusCode.UNAVAILABLE, "ate-env-api is restarting")
        if self.state.features is None:
            await context.abort(grpc.StatusCode.UNIMPLEMENTED, "unknown method GetServerInfo")
        return env_pb2.GetServerInfoResponse(
            server="fake-ate-env-api", version="v0.0.0-fake", features=self.state.features
        )


class _Guest(guest_pb2_grpc.ProcessServiceServicer):
    """The guest, for one command: it prints the user of the image."""

    def __init__(self, state: FakeAteEnv) -> None:
        self.state = state

    async def StartProcess(self, request, context):
        self.state.guest_commands.append(list(request.command))
        return guest_pb2.Process(process_id="proc-1", state=guest_pb2.PROCESS_STATE_RUNNING)

    async def StreamProcessOutput(self, request, context):
        uid, name = self.state.image_user
        yield guest_pb2.ProcessOutput(stdout=f"{uid} {name}\n".encode())
        yield guest_pb2.ProcessOutput(
            exit=guest_pb2.Process(process_id="proc-1", state=guest_pb2.PROCESS_STATE_EXITED)
        )


class _BearerCheck(grpc.aio.ServerInterceptor):
    def __init__(self, state: FakeAteEnv) -> None:
        self.state = state

    async def intercept_service(self, continuation, handler_call_details):
        handler = await continuation(handler_call_details)
        want = self.state.require_token
        metadata = dict(handler_call_details.invocation_metadata or ())
        self.state.header_values.extend(str(value) for value in metadata.values())
        if want is None or handler is None or metadata.get("authorization") == f"Bearer {want}":
            return handler

        async def deny(_request, context):
            await context.abort(grpc.StatusCode.UNAUTHENTICATED, "missing or invalid bearer token")

        return grpc.unary_unary_rpc_method_handler(
            deny,
            request_deserializer=handler.request_deserializer,
            response_serializer=handler.response_serializer,
        )


def _proxy_handler(state: FakeAteEnv) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args) -> None:  # quiet
            pass

        def _answer(self, code: int, text: str = "", headers: dict[str, str] | None = None) -> None:
            body = text.encode()
            self.send_response(code)
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _body(self) -> bytes:
            """The whole request body. A body that stays in the connection is
            read as the next request, and the client gets a 400 for a request
            that it sent correctly."""
            if "chunked" not in (self.headers.get("Transfer-Encoding") or "").lower():
                length = int(self.headers.get("Content-Length") or 0)
                return self.rfile.read(length) if length else b""
            body = b""
            while True:
                size = int(self.rfile.readline().split(b";")[0].strip() or b"0", 16)
                if size == 0:
                    break
                body += self.rfile.read(size)
                self.rfile.readline()  # the CRLF after the chunk
            while self.rfile.readline() not in (b"\r\n", b"\n", b""):  # trailers
                pass
            return body

        def _serve(self) -> None:
            body = self._body()
            env_id = self.headers.get("X-Env-Id", "")
            state.requests.append((self.command, self.path, env_id))
            state.header_values.extend(self.headers.values())
            state.header_names.update(name.lower() for name in self.headers)
            if state.on_proxy is not None:
                state.on_proxy(self.command, self.path, env_id)

            # The port proxy: the caller token, then the environment's state.
            if state.require_token is not None and (
                self.headers.get("X-Env-Authorization") != f"Bearer {state.require_token}"
            ):
                return self._answer(401, "the port proxy needs the caller token")
            if self.headers.get("X-Env-Port") != "49983":
                return self._answer(400, "no X-Env-Port")
            env = state.envs.get(env_id)
            if env is None:
                return self._answer(404, f"environment {env_id} was not found")
            status = EnvironmentStatus(env["status"])
            if status is EnvironmentStatus.CRASHED:
                return self._answer(410, f"environment {env_id} has crashed", {"X-Env-State": "CRASHED"})
            if status is EnvironmentStatus.DELETING:
                # As the port proxy: a request never wakes it.
                return self._answer(
                    404,
                    f"environment {env_id} is being deleted (actor state DELETING)",
                    {"X-Env-State": "DELETING"},
                )
            if status is not EnvironmentStatus.RUNNING:
                if state.wake_503s > 0:
                    if ev := state.entered.get("wake"):
                        ev.set()
                    state.wake_503s -= 1
                    return self._answer(
                        503, f"environment {env_id} is still waking; retry", {"Retry-After": "1"}
                    )
                env["status"] = int(EnvironmentStatus.RUNNING)

            # envd.
            time.sleep(state.delays.get(self.path, 0))
            if self.path == "/health":
                if state.health_status == 404:  # as the proxy answers for no actor
                    return self._answer(404, f"environment {env_id} was not found")
                return self._answer(state.health_status or 204)
            if self.command == "POST" and self.path == "/init":
                if state.init_status:
                    return self._answer(state.init_status, "init refused")
                state.inits.setdefault(env_id, []).append(json.loads(body or b"{}"))
                return self._answer(204)
            if self.path == "/process.Process/Start" and body[:1] == b"\x00":
                return self._start(json.loads(body[5:]))
            return self._answer(404, "the fake envd has only /health, /init and one process start")

        def _start(self, request: dict) -> None:
            """envd's server stream: the output of the process, then the end."""
            uid, name = state.image_user
            error = state.start_error
            if error is None and uid != 0:
                # envd without SETUID: it cannot give the process its user.
                error = "error starting process: fork/exec /bin/sh: operation not permitted"
            if error is not None:
                frames = [(2, {"error": {"code": "internal", "message": error}})]
            else:
                out = base64.b64encode(f"{uid} {name}\n".encode()).decode()
                frames = [
                    (0, {"event": {"start": {"pid": 7}}}),
                    (0, {"event": {"data": {"stdout": out}}}),
                    (0, {"event": {"end": {"exited": True, "status": "exit status 0"}}}),
                    (2, {}),
                ]
            state.starts.append(request)
            stream = b""
            for flags, frame in frames:
                data = json.dumps(frame).encode()
                stream += struct.pack(">BI", flags, len(data)) + data
            self.send_response(200)
            self.send_header("Content-Type", "application/connect+json")
            self.send_header("Content-Length", str(len(stream)))
            self.end_headers()
            self.wfile.write(stream)

        do_GET = do_POST = _serve

    return Handler


@contextlib.contextmanager
def serve(
    state: FakeAteEnv | None = None,
    tls: grpc.ServerCredentials | None = None,
    http_tls: ssl.SSLContext | None = None,
) -> Iterator[tuple[str, str, FakeAteEnv]]:
    """Runs both listeners; yields the gRPC target, the proxy's URL and the state.

    With tls, the gRPC listener serves TLS on localhost; with http_tls, the
    proxy serves https on localhost.
    """
    state = state or FakeAteEnv()
    proxy = ThreadingHTTPServer(("127.0.0.1", 0), _proxy_handler(state))
    if http_tls is not None:
        proxy.socket = http_tls.wrap_socket(proxy.socket, server_side=True)
    threading.Thread(target=proxy.serve_forever, daemon=True).start()

    loop = asyncio.new_event_loop()
    threading.Thread(target=loop.run_forever, daemon=True).start()

    async def start() -> tuple[grpc.aio.Server, int]:
        server = grpc.aio.server(interceptors=[_BearerCheck(state)])
        env_pb2_grpc.add_EnvironmentServiceServicer_to_server(_Environments(state), server)
        guest_pb2_grpc.add_ProcessServiceServicer_to_server(_Guest(state), server)
        if tls is None:
            port = server.add_insecure_port("127.0.0.1:0")
        else:
            port = server.add_secure_port("localhost:0", tls)
        await server.start()
        return server, port

    server, port = asyncio.run_coroutine_threadsafe(start(), loop).result(10)
    try:
        host = "127.0.0.1" if tls is None else "localhost"
        url = (
            f"http://127.0.0.1:{proxy.server_address[1]}"
            if http_tls is None
            else f"https://localhost:{proxy.server_address[1]}"
        )
        yield f"{host}:{port}", url, state
    finally:
        asyncio.run_coroutine_threadsafe(server.stop(None), loop).result(10)
        loop.call_soon_threadsafe(loop.stop)
        proxy.shutdown()
        proxy.server_close()
