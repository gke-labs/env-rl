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

"""AteEnvWorkspace against a fake ate-env-api and port proxy, and a real agent-server."""

from __future__ import annotations

import base64
import concurrent.futures
import gc
import logging
import os
import ssl
import sys
import threading
import time
import uuid
import warnings
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

import grpc
import httpx
import pytest
from ate_env_rl import (
    EnvError,
    EnvironmentInfo,
    EnvironmentStatus,
    FailedPreconditionError,
    GuestProbe,
    InfrastructureError,
    InvalidArgumentError,
    NotFoundError,
    ProbeResult,
    RpcError,
    SandboxLostError,
    SandboxStartError,
    SandboxUnavailableError,
    resolve_auth_token_source,
)
from ate_env_rl._gen.ateenv.v1alpha import env_pb2
from ate_env_rl.errors import START_FAILURE_CRASHED
from hypothesis import example, given, settings
from hypothesis import strategies as st
from openhands.sdk.conversation.exceptions import ConversationRunError
from openhands.sdk.workspace import RemoteWorkspace
from openhands.sdk.workspace.models import CommandResult

from ate_env_openhands import AteEnvWorkspace, port_capability, port_url

from .conftest import IMAGE, SESSION_KEY, _free_port
from .fakes import DEFAULT_ATESPACE, FakeAteEnv, serve


def make(api_url, state, tmp_path, **kw) -> AteEnvWorkspace:
    args = dict(
        template="oh-agent-server",
        image=IMAGE,
        api_url=api_url,
        proxy_url=state.proxy_url,
        api_key=SESSION_KEY,
        working_dir=str(tmp_path / "work"),
        health_check_timeout=15,
    )
    args.update(kw)
    return AteEnvWorkspace(**args)


@pytest.fixture
def no_finalizer(monkeypatch):
    """Stub __del__, so a test proves the explicit cleanup and not the
    finalizer that CPython runs as soon as the failed object is released."""
    monkeypatch.setattr(AteEnvWorkspace, "__del__", lambda self: None)


# -- validation, before any call ---------------------------------------------


def test_requires_template_or_env_id():
    with pytest.raises(ValueError, match="template is required"):
        AteEnvWorkspace(api_url="127.0.0.1:1")


def test_rejects_an_image_tag():
    with pytest.raises(ValueError, match="pinned by digest"):
        AteEnvWorkspace(template="t", image="python:3.12", api_url="127.0.0.1:1")


def test_rejects_an_image_when_attaching():
    with pytest.raises(ValueError, match="only when creating"):
        AteEnvWorkspace(env_id="e1", image=IMAGE, api_url="127.0.0.1:1")


def test_rejects_a_host():
    with pytest.raises(ValueError, match="host is set by the workspace"):
        AteEnvWorkspace(template="t", host="http://elsewhere", api_url="127.0.0.1:1")


def test_proxy_headers_carry_the_api_token_only():
    proxy_headers = AteEnvWorkspace.proxy_headers
    assert proxy_headers(
        SimpleNamespace(_auth_token_source=resolve_auth_token_source(auth_token="tok"))
    ) == {"X-Env-Authorization": "Bearer tok"}
    assert proxy_headers(SimpleNamespace(_auth_token_source=None)) == {}


def test_is_a_remote_workspace():
    assert issubclass(AteEnvWorkspace, RemoteWorkspace)
    for name in ("template", "image", "atespace", "env_id", "server_port",
                 "health_check_timeout", "delete_on_exit", "working_dir", "api_key"):
        assert name in AteEnvWorkspace.model_fields


def test_port_url_always_names_the_atespace():
    assert port_url("ate-env-api.ate-env:7777", "ate-env", "e1", 8000) == (
        "http://ate-env-api.ate-env:7777/v1alpha/atespaces/ate-env/envs/e1/ports/8000")
    assert port_url("https://env.example.com/", "team-a", "e1", 9100) == (
        "https://env.example.com/v1alpha/atespaces/team-a/envs/e1/ports/9100")


# -- lifecycle -------------------------------------------------------------------


def test_creates_runs_and_deletes_on_exit(stack, tmp_path):
    api_url, state = stack
    with make(api_url, state, tmp_path, template_atespace="ate-env") as ws:
        env_id = ws.env_id
        assert state.creates == [{
            "id": env_id, "atespace": DEFAULT_ATESPACE, "template": "oh-agent-server",
            "template_atespace": "ate-env", "rootfs_image": IMAGE,
        }]
        assert ws.host == port_url(state.proxy_url, DEFAULT_ATESPACE, env_id, 8000)
        result = ws.execute_command("echo hello", timeout=30)
        assert (result.exit_code, result.stdout.strip()) == (0, "hello")
        assert os.path.isdir(tmp_path / "work"), "working_dir is created"
        assert ws.alive
    assert state.deletes == [env_id]
    assert env_id not in state.envs


def test_files_round_trip(stack, tmp_path):
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        remote = str(tmp_path / "work" / "data.bin")
        up = ws.file_upload(b"\x00\x01payload", remote)
        assert up.success, up.error
        down = ws.file_download(remote, tmp_path / "out.bin")
        assert down.success, down.error
        assert (tmp_path / "out.bin").read_bytes() == b"\x00\x01payload"


def test_health_waits_through_a_booting_environment(stack, tmp_path):
    api_url, state = stack
    state.unhealthy_polls = 3
    with make(api_url, state, tmp_path) as ws:
        assert ws.execute_command("true", timeout=30).exit_code == 0
    assert state.unhealthy_polls == 0, "the three 503s were waited out"


def test_a_health_attempt_can_wait_for_the_whole_remaining_budget(stack, tmp_path,
                                                                  monkeypatch):
    api_url, state = stack
    import ate_env_openhands.workspace as wsmod

    seen: list = []
    real_get = httpx.get

    def recording_get(url, **kw):
        seen.append(kw["timeout"])
        return real_get(url, **kw)

    monkeypatch.setattr(wsmod.httpx, "get", recording_get)
    with make(api_url, state, tmp_path, health_check_timeout=100):
        pass
    assert seen, "the health wait made a request"
    # Not capped at 30 s: the proxy holds a request while the actor wakes.
    assert seen[0].read > 90 and seen[0].connect <= 10


def test_health_check_timeout_defaults_to_a_first_use_budget():
    assert AteEnvWorkspace.model_fields["health_check_timeout"].default >= 300


def test_health_timeout_deletes_the_environment(no_finalizer, tmp_path):
    with serve(FakeAteEnv()) as (api_url, state):  # nothing listens on the port
        with pytest.raises(RuntimeError, match="did not answer /health.*502"):
            make(api_url, state, tmp_path, health_check_timeout=1.5)
        assert len(state.creates) == 1
        assert state.deletes == [state.creates[0]["id"]]
        assert state.envs == {}


def test_a_lost_create_answer_still_deletes_by_name(no_finalizer, stack, tmp_path):
    api_url, state = stack
    state.create_but_fail = True
    with pytest.raises(Exception, match="DEADLINE_EXCEEDED|lost the answer"):
        make(api_url, state, tmp_path)
    assert state.deletes == [state.creates[0]["id"]]
    assert state.envs == {}


def test_a_wrong_session_key_fails_and_cleans_up(no_finalizer, stack, tmp_path):
    api_url, state = stack
    with pytest.raises(PermissionError, match="rejected the session key"):
        make(api_url, state, tmp_path, api_key="wrong")
    assert state.deletes == [state.creates[0]["id"]]


def test_a_proxy_refusal_in_the_key_check_blames_the_token(no_finalizer, stack, tmp_path,
                                                          monkeypatch):
    api_url, state = stack
    state.api_token = "tok"
    wait = AteEnvWorkspace._wait_for_health

    def wait_then_rotate(self, *, timeout):
        wait(self, timeout=timeout)
        state.api_token = "rotated"  # the token changes after the health wait

    monkeypatch.setattr(AteEnvWorkspace, "_wait_for_health", wait_then_rotate)
    with pytest.raises(PermissionError, match="port proxy refused") as ei:
        make(api_url, state, tmp_path, api_token="tok")
    assert "session key" not in str(ei.value)
    assert "HTTP 401" in str(ei.value)
    assert len(state.deletes) == 1, "the failed constructor deletes what it created"


def test_attach_neither_creates_nor_deletes(stack, tmp_path):
    api_url, state = stack
    owner = make(api_url, state, tmp_path, delete_on_exit=False)
    owner.cleanup()
    env_id = owner.env_id
    assert env_id in state.envs and state.deletes == []
    with AteEnvWorkspace(env_id=env_id, api_url=api_url, proxy_url=state.proxy_url,
                         api_key=SESSION_KEY, working_dir=str(tmp_path)) as ws:
        assert ws.execute_command("echo attached", timeout=30).stdout.strip() == "attached"
    assert len(state.creates) == 1
    assert state.deletes == []
    assert env_id in state.envs


def test_attach_to_an_unknown_environment_raises(stack, tmp_path):
    api_url, state = stack
    with pytest.raises(NotFoundError):
        AteEnvWorkspace(env_id="no-such-env", api_url=api_url, proxy_url=state.proxy_url)
    assert state.creates == [] and state.deletes == []


def test_pause_suspends_and_resume_wakes(stack, tmp_path):
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        marker = tmp_path / "work" / "marker"
        ws.execute_command(f"echo kept > {marker}", timeout=30)
        ws.pause()
        assert state.suspends == [ws.env_id]
        assert state.envs[ws.env_id]["status"] != 0
        ws.resume()
        assert state.wakes == 1
        assert ws.execute_command(f"cat {marker}", timeout=30).stdout.strip() == "kept"


def test_cleanup_on_the_loop_thread_schedules_the_delete(stack, tmp_path):
    """__del__ can run on the loop thread (cyclic GC there); a blocking delete
    would wait for the loop that has to run it."""
    from ate_env_openhands import _runtime

    api_url, state = stack
    ws = make(api_url, state, tmp_path)
    env_id = ws.env_id

    async def on_loop():
        ws.cleanup()  # returns at once instead of waiting on itself
        return _runtime.on_loop_thread()

    assert _runtime.run(on_loop(), timeout=30) is True
    deadline = time.time() + 30
    while state.deletes != [env_id] and time.time() < deadline:
        time.sleep(0.05)
    assert state.deletes == [env_id]
    ws.cleanup()  # idempotent
    assert state.deletes == [env_id]


def test_exit_cleans_up_even_when_the_parent_exit_raises(stack, tmp_path, monkeypatch):
    api_url, state = stack
    ws = make(api_url, state, tmp_path)

    def boom(self, *args):
        raise RuntimeError("callback failed")

    monkeypatch.setattr(RemoteWorkspace, "__exit__", boom)
    with pytest.raises(RuntimeError, match="callback failed"):
        ws.__exit__(None, None, None)
    assert state.deletes == [ws.env_id]
    ws.cleanup()  # idempotent
    assert state.deletes == [ws.env_id]


def test_the_api_token_authenticates_at_the_proxy_and_never_reaches_the_sandbox(stack, tmp_path):
    api_url, state = stack
    state.api_token = "api-secret"
    with make(api_url, state, tmp_path, api_token="api-secret") as ws:
        assert ws.execute_command("echo ok", timeout=30).stdout.strip() == "ok"
        up = ws.file_upload(b"x", str(tmp_path / "work" / "f"))
        assert up.success, up.error
    assert state.proxied, "requests went through the proxy"
    for request in state.proxied:
        assert "api-secret" not in str(request["headers"])
        assert not {"authorization", "x-env-authorization"} & {k.lower() for k in request["headers"]}


# -- secrets ---------------------------------------------------------------------


def _put_secret(ws: AteEnvWorkspace, name: str, value: str) -> None:
    response = ws.client.put("/api/settings/secrets", json={"name": name, "value": value},
                             headers=ws._headers)
    response.raise_for_status()


def test_secret_lookups_name_the_agent_server_loopback_and_carry_no_api_token(agent_server,
                                                                                tmp_path):
    """With the token required, each LookupSecret names the agent-server's own loopback
    address, carries the session key only, and resolves there."""
    port = int(agent_server.rsplit(":", 1)[1])
    with serve(FakeAteEnv(upstreams={port: agent_server}, api_token="api-secret")) as (
            api_url, state):
        with make(api_url, state, tmp_path, api_token="api-secret", server_port=port) as ws:
            _put_secret(ws, "GH_TOKEN", "s3cret-value")
            lookup = ws.get_secrets(names=["GH_TOKEN"])["GH_TOKEN"]
            assert lookup.url == f"http://127.0.0.1:{port}/api/settings/secrets/GH_TOKEN"
            assert lookup.headers.get("X-Session-API-Key") == SESSION_KEY
            assert "X-Env-Authorization" not in lookup.headers
            exposed = lookup.model_dump_json(context={"expose_secrets": True})
            assert "api-secret" not in exposed
            # This process resolves the lookup over HTTP; the in-process path that the
            # agent-server uses in the sandbox is in the next test.
            assert lookup.get_value() == "s3cret-value"


def test_secret_lookups_resolve_in_process_under_the_layer_start_command(tmp_path, monkeypatch):
    """The agent-server resolves a lookup in process, without a request, when it runs as
    the layer starts it (``python -m openhands.agent_server --host 0.0.0.0``)."""
    pytest.importorskip("openhands.agent_server", reason="needs the [test] extra")
    from openhands.agent_server.__main__ import _get_internal_server_url
    from openhands.agent_server.config import Config
    from openhands.agent_server.local_secret_resolver import local_secret_resolution
    from openhands.agent_server.persistence import store
    from openhands.sdk.secret import LookupSecret

    port = _free_port()  # nothing listens here: a lookup that goes to HTTP fails
    monkeypatch.setenv("OH_PERSISTENCE_DIR", str(tmp_path / "persistence"))
    # What __main__ sets for the layer's --host 0.0.0.0.
    monkeypatch.setenv("OH_INTERNAL_SERVER_URL", _get_internal_server_url("0.0.0.0", port))
    store.reset_stores()
    try:
        config = Config()
        store.get_secrets_store(config).set_secret("GH_TOKEN", "s3cret-value")
        workspace = SimpleNamespace(server_port=port)
        url = AteEnvWorkspace.local_secret_url(workspace, "GH_TOKEN")  # type: ignore[arg-type]
        with local_secret_resolution(config):
            lookup = LookupSecret(url=url, headers={"X-Session-API-Key": SESSION_KEY})
            assert lookup.get_value() == "s3cret-value"
            other = LookupSecret(url=url.replace(f":{port}/", f":{port + 1}/"), headers={})
            with pytest.raises(httpx.ConnectError):
                other.get_value()
    finally:
        store.reset_stores()


@pytest.mark.parametrize("name", ["", "1TOKEN", "GH-TOKEN", "GH%5FTOKEN", "a/b", "A" * 65])
def test_local_secret_url_rejects_names_the_agent_server_refuses(name):
    with pytest.raises(ValueError, match="secret name"):
        AteEnvWorkspace.local_secret_url(SimpleNamespace(server_port=8000), name)  # type: ignore[arg-type]


def test_secrets_sent_to_a_conversation_never_carry_the_api_token(agent_server, tmp_path):
    """The agent-server receives the lookups in a conversation's secret update. No header
    and no body that reaches it through the proxy contains the caller token."""
    pytest.importorskip("openhands.tools")
    from openhands.sdk import LLM, Conversation
    from openhands.tools.preset.default import get_default_agent
    from pydantic import SecretStr

    port = int(agent_server.rsplit(":", 1)[1])
    llm = LLM(usage_id="agent", model="openai/unused", api_key=SecretStr("x"),
              base_url="http://127.0.0.1:9")  # never called: the conversation is not run
    # The workspace holds api_token and sends it on each REST request. The test checks only
    # what reaches the agent-server, thus this proxy does not require the token.
    with serve(FakeAteEnv(upstreams={port: agent_server})) as (api_url, state):
        with make(api_url, state, tmp_path, api_token="api-secret", server_port=port) as ws:
            _put_secret(ws, "GH_TOKEN", "s3cret-value")
            conversation = Conversation(agent=get_default_agent(llm=llm, cli_mode=True),
                                        workspace=ws)
            try:
                conversation.update_secrets(ws.get_secrets())
            finally:
                conversation.close()
    updates = [p for p in state.proxied
               if p["method"] == "POST" and p["path"].endswith("/secrets")]
    assert updates, "the secret update reached the agent-server through the proxy"
    assert f"127.0.0.1:{port}/api/settings/secrets/GH_TOKEN".encode() in updates[0]["body"]
    for request in state.proxied:
        assert "api-secret" not in str(request["headers"])
        assert b"api-secret" not in request["body"]


def test_port_capability_matches_the_proxy_vector():
    """The vector of ate-env-api's TestCapabilityVector, so the two stay in step."""
    assert port_capability("s3cret", "ate-env", "env1", 8000, 1700000000) == (
        "v1.1700000000.a2f01c6feececba10e18c15123f7f7124cd436d7ec370910c470f75325920f2f")


def _open_conversation(ws):
    pytest.importorskip("openhands.tools")
    from openhands.sdk import LLM, Conversation, RemoteConversation
    from openhands.tools.preset.default import get_default_agent
    from pydantic import SecretStr

    llm = LLM(usage_id="agent", model="openai/unused", api_key=SecretStr("x"),
              base_url="http://127.0.0.1:9")  # never called: the conversation is not run
    conversation = Conversation(agent=get_default_agent(llm=llm, cli_mode=True), workspace=ws)
    assert isinstance(conversation, RemoteConversation)
    return conversation


def _websocket_upgrades(state):
    return [p for p in state.proxied if p["headers"].get("Upgrade", "").lower() == "websocket"]


def test_with_the_api_token_the_event_websocket_carries_a_capability_only(stack, tmp_path,
                                                                         monkeypatch):
    """The SDK's event WebSocket sends no headers; the host's capability lets it through."""
    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "5")
    api_url, state = stack
    state.api_token = "api-secret"
    with make(api_url, state, tmp_path, api_token="api-secret") as ws:
        assert "ate-env-capability:v1." in ws.host and "api-secret" not in ws.host
        conversation = _open_conversation(ws)
        try:
            assert conversation.state.id
        finally:
            conversation.close()
    upgrades = _websocket_upgrades(state)
    assert upgrades, "the event stream went through the proxy as a WebSocket"
    for request in state.proxied:
        assert "api-secret" not in str(request["headers"])
        assert "ate-env-capability" not in str(request["headers"])
        assert not {"authorization", "x-env-authorization"} & {k.lower() for k in request["headers"]}


def test_an_expired_capability_does_not_open_the_websocket(stack, tmp_path, monkeypatch):
    """Without a valid capability the SDK cannot subscribe, and the conversation fails."""
    from openhands.sdk.conversation.exceptions import WebSocketConnectionError

    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "3")
    api_url, state = stack
    state.api_token = "api-secret"
    # A v1 capability: a server that lists port_capability_mint refuses a 1 s TTL (CA-74).
    state.features = None
    with make(api_url, state, tmp_path, api_token="api-secret", ws_capability_ttl=1) as ws:
        time.sleep(1.5)
        assert ws.execute_command("echo ok", timeout=30).stdout.strip() == "ok"  # the token
        with pytest.raises(WebSocketConnectionError):
            _open_conversation(ws)
    assert not _websocket_upgrades(state), "the proxy refused the expired capability"


def _capability_of(ws) -> str:
    return ws.host.split("ate-env-capability:", 1)[1].split("@", 1)[0]


def _is_upgrade(request) -> bool:
    return request["headers"].get("Upgrade", "").lower() == "websocket"


def test_rest_requests_never_carry_the_capability(stack, tmp_path, monkeypatch):
    """Only the event WebSocket sends the capability: REST requests, as the proxy
    receives them, carry no Authorization at all."""
    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "5")
    api_url, state = stack
    state.api_token = "api-secret"
    with make(api_url, state, tmp_path, api_token="api-secret") as ws:
        assert ws.execute_command("echo ok", timeout=30).stdout.strip() == "ok"
        assert ws.file_upload(b"x", str(tmp_path / "work" / "f")).success
        assert ws.alive
        conversation = _open_conversation(ws)
        try:
            assert conversation.state.id
        finally:
            conversation.close()
    rest = [r for r in state.received if not _is_upgrade(r)]
    upgrades = [r for r in state.received if _is_upgrade(r)]
    assert len(rest) >= 5 and upgrades
    for request in rest:
        assert "authorization" not in {k.lower() for k in request["headers"]}, request
        assert request["headers"].get("X-Env-Authorization") == "Bearer api-secret"
    for request in upgrades:
        assert request["headers"].get("Authorization", "").startswith("Basic ")


def test_repr_and_dumps_hide_the_token_and_the_capability(stack, tmp_path):
    api_url, state = stack
    state.api_token = "api-secret"
    with make(api_url, state, tmp_path, api_token="api-secret") as ws:
        capability = _capability_of(ws)
        for text in (repr(ws), str(ws), str(ws.model_dump()), ws.model_dump_json()):
            assert "api-secret" not in text
            assert capability not in text
        assert "ate-env-capability:***@" in repr(ws)
        assert "api_token" not in ws.model_dump()
        assert ws.model_dump()["host"].startswith("http://ate-env-capability:***@")


def test_errors_do_not_contain_the_capability(stack, tmp_path, no_finalizer):
    api_url, state = stack
    state.api_token = "api-secret"
    ws = make(api_url, state, tmp_path, api_token="api-secret")
    capability = _capability_of(ws)
    try:
        state.refuse = (500, "boom")
        with pytest.raises(httpx.HTTPStatusError) as status_error:
            ws._check_session_key()
        assert capability not in str(status_error.value)
        assert capability not in str(status_error.value.request.url)
        state.refuse = (400, "bad port")
        with pytest.raises(ValueError) as bad_request:
            ws._wait_for_health(timeout=5)
        assert capability not in str(bad_request.value)
        assert "ate-env-capability" not in str(bad_request.value)
    finally:
        state.refuse = None
        ws.cleanup()


def test_resume_renews_the_capability(stack, tmp_path, monkeypatch):
    """A pause longer than ws_capability_ttl: the resume renews the capability, thus
    a conversation reattached after it opens its event WebSocket. A v1 capability: a server
    that lists port_capability_mint refuses a 1 s TTL (test_ca74_workspace_rounds_ttl_up)."""
    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "5")
    api_url, state = stack
    state.api_token = "api-secret"
    state.features = None
    with make(api_url, state, tmp_path, api_token="api-secret", ws_capability_ttl=1) as ws:
        before = _capability_of(ws)
        ws.pause()
        time.sleep(1.5)  # the first capability expires during the pause
        # The expiry is in whole seconds, thus a 1 s capability can expire before the
        # conversation opens its WebSocket. The renewed one has time for that.
        ws.ws_capability_ttl = 60
        ws.resume()
        assert _capability_of(ws) != before
        conversation = _open_conversation(ws)
        try:
            assert conversation.state.id
        finally:
            conversation.close()
    assert _websocket_upgrades(state)


def test_renewing_the_capability_keeps_a_live_conversation_working(stack, tmp_path,
                                                                  monkeypatch):
    """renew_ws_capability() changes only host's user info, which REST requests do not
    use, thus a live conversation keeps its HTTP client and can still send messages."""
    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "5")
    api_url, state = stack
    state.api_token = "api-secret"
    with make(api_url, state, tmp_path, api_token="api-secret") as ws:
        conversation = _open_conversation(ws)
        try:
            before = _capability_of(ws)
            time.sleep(1.1)  # a new expiry second gives a new capability
            ws.renew_ws_capability()
            assert _capability_of(ws) != before
            conversation.send_message("still connected")
        finally:
            conversation.close()


def test_capabilities_are_masked_in_logs(stack, tmp_path, caplog, monkeypatch):
    """httpx logs show no capability (REST URLs have none), and the websockets
    handshake log masks the Basic header."""
    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "5")
    api_url, state = stack
    state.api_token = "api-secret"
    caplog.set_level(logging.INFO, logger="httpx")
    caplog.set_level(logging.DEBUG, logger="websockets.client")
    with make(api_url, state, tmp_path, api_token="api-secret") as ws:
        capability = _capability_of(ws)
        ws.execute_command("echo ok", timeout=30)
        conversation = _open_conversation(ws)
        conversation.close()
    assert "HTTP Request" in caplog.text
    assert capability not in caplog.text
    assert "YXRlLWVudi1jYXBhYmlsaXR5" not in caplog.text  # base64 of the capability user


def test_the_log_filter_covers_child_loggers():
    """A filter on "httpcore" would miss "httpcore.http11"; each logger is named."""
    from ate_env_openhands import workspace as wsmod

    wsmod._redact_capabilities_in_logs()
    record = logging.LogRecord("httpcore.http11", logging.DEBUG, __file__, 1,
                               "send_request url=%s", ("http://ate-env-capability:v1.9.ab@h/x",), None)
    for name in ("httpcore.http11", "httpcore.connection", "websockets.client"):
        assert wsmod._redact_filter in logging.getLogger(name).filters
    wsmod._redact_filter.filter(record)
    assert "v1.9.ab" not in record.getMessage()
    header = logging.LogRecord("websockets.client", logging.DEBUG, __file__, 1, "> %s: %s",
                               ("Authorization", "Basic YXRlLWVudi1jYXBhYmlsaXR5OnYxLjEuYQ=="), None)
    wsmod._redact_filter.filter(header)
    assert header.getMessage() == "> Authorization: ***"


def test_capability_ttl_stays_below_the_proxy_maximum(stack, tmp_path):
    from ate_env_openhands.workspace import CAPABILITY_CLOCK_MARGIN, MAX_CAPABILITY_TTL

    api_url, state = stack
    state.api_token = "api-secret"
    with pytest.raises(ValueError):
        make(api_url, state, tmp_path, api_token="api-secret",
             ws_capability_ttl=MAX_CAPABILITY_TTL)
    longest = MAX_CAPABILITY_TTL - CAPABILITY_CLOCK_MARGIN
    with make(api_url, state, tmp_path, api_token="api-secret", ws_capability_ttl=longest) as ws:
        expiry = int(_capability_of(ws).split(".")[1])
        assert expiry <= time.time() + longest + 1


def test_get_secrets_urls_carry_no_capability(monkeypatch, no_finalizer):
    from openhands.sdk.secret import LookupSecret

    url = "http://ate-env-capability:v1.9.ab@127.0.0.1:7777/v1alpha/atespaces/a/envs/e/ports/8000"
    monkeypatch.setattr(RemoteWorkspace, "get_secrets", lambda self, names=None, **kw: {
        "GH": LookupSecret(url=f"{url}/api/settings/secrets/GH", headers={})})
    monkeypatch.setattr(AteEnvWorkspace, "model_post_init", lambda self, context: None)
    ws = AteEnvWorkspace.model_construct(host=url)
    secrets = ws.get_secrets()
    # Only the property: the URL has no user info. Its host can change (the proxy here,
    # the agent-server's loopback address with the in-process secret lookup).
    assert "@" not in secrets["GH"].url
    assert "ate-env-capability" not in secrets["GH"].url
    assert secrets["GH"].url.endswith("/api/settings/secrets/GH")


# -- minted port capabilities (CA-74) ---------------------------------------------

MINT = "port_capability_mint"


def _minted(state, ws) -> dict:
    """The fake server's record of the capability in host."""
    return state.minted[_capability_of(ws)]


def _converse(ws) -> None:
    conversation = _open_conversation(ws)
    try:
        assert conversation.state.id
    finally:
        conversation.close()


@pytest.mark.parametrize("source", ["api_token", "env"])
def test_ca74_workspace_mints_capability(source, stack, tmp_path, monkeypatch):
    """CA-74: on a server that lists port_capability_mint, host carries the capability that
    the server minted for the bearer token, and the event WebSocket opens with it."""
    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "5")
    api_url, state = stack
    state.api_token = "api-secret"
    state.features = ["rootfs_image", MINT]
    kw = {"api_token": "api-secret"}
    if source == "env":
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "api-secret")
        kw = {}
    with make(api_url, state, tmp_path, **kw) as ws:
        assert _capability_of(ws).startswith("v2.")
        assert state.mints == [{"id": ws.env_id, "atespace": DEFAULT_ATESPACE, "port": 8000,
                                "ttl": 86400.0, "token": "api-secret", "client_cn": None}]
        assert _minted(state, ws)["token"] == "api-secret"
        _converse(ws)
    assert _websocket_upgrades(state)


@pytest.mark.parametrize("source", ["api_token_file", "env"])
def test_ca74_workspace_mints_from_token_file(source, stack, tmp_path, monkeypatch):
    """CA-74: api_token_file and SUBSTRATE_ENV_AUTH_TOKEN_FILE mint with the file's token."""
    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "5")
    api_url, state = stack
    token_file = tmp_path / "token"
    token_file.write_text("file-secret\n", encoding="utf-8")
    state.api_token = "file-secret"
    state.features = [MINT]
    kw = {"api_token_file": token_file}
    if source == "env":
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(token_file))
        kw = {}
    with make(api_url, state, tmp_path, **kw) as ws:
        assert [m["token"] for m in state.mints] == ["file-secret"]
        assert _minted(state, ws)["token"] == "file-secret"
        _converse(ws)


def test_ca74_workspace_resume_mints_capability(stack, tmp_path, monkeypatch):
    """CA-74: resume() and renew_ws_capability() each mint a new capability."""
    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "5")
    api_url, state = stack
    state.api_token = "api-secret"
    state.features = [MINT]
    with make(api_url, state, tmp_path, api_token="api-secret", ws_capability_ttl=60) as ws:
        first = _capability_of(ws)
        ws.pause()
        ws.resume()
        resumed = _capability_of(ws)
        assert resumed != first and resumed in state.minted
        ws.renew_ws_capability()
        assert _capability_of(ws) not in (first, resumed)
        assert [m["ttl"] for m in state.mints] == [60.0, 60.0, 60.0]
        _converse(ws)


def test_ca74_workspace_token_file_rotation(stack, tmp_path, monkeypatch):
    """CA-74, CA-78: a token file rotation revokes the minted capability, and
    renew_ws_capability() and resume() mint again with the current token."""
    from openhands.sdk.conversation.exceptions import WebSocketConnectionError

    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "3")
    api_url, state = stack
    token_file = tmp_path / "token"
    token_file.write_text("tok-v1\n", encoding="utf-8")
    state.api_token = "tok-v1"
    state.features = [MINT]
    with make(api_url, state, tmp_path, api_token_file=token_file) as ws:
        _atomic_write_token(token_file, "tok-v2\n")
        state.api_token = "tok-v2"
        with pytest.raises(WebSocketConnectionError):
            _open_conversation(ws)
        ws.renew_ws_capability()
        assert _minted(state, ws)["token"] == "tok-v2"
        _converse(ws)

        _atomic_write_token(token_file, "tok-v3\n")
        state.api_token = "tok-v3"
        ws.pause()
        ws.resume()
        assert _minted(state, ws)["token"] == "tok-v3"
        _converse(ws)
    assert [m["token"] for m in state.mints] == ["tok-v1", "tok-v2", "tok-v3"]


@pytest.mark.parametrize("features", [None, [], ["rootfs_image"]])
def test_ca74_workspace_v1_fallback(features, stack, tmp_path, monkeypatch):
    """CA-74: a server that does not list port_capability_mint, or predates GetServerInfo,
    gets a v1 capability from the bearer token at construction, renewal and resume."""
    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "5")
    api_url, state = stack
    state.api_token = "api-secret"
    state.features = features
    with make(api_url, state, tmp_path, api_token="api-secret") as ws:
        assert _capability_of(ws).startswith("v1.")
        ws.renew_ws_capability()
        assert _capability_of(ws).startswith("v1.")
        ws.pause()
        ws.resume()
        assert _capability_of(ws).startswith("v1.")
        _converse(ws)
    assert state.mints == []


@pytest.mark.parametrize("knob, code, error", [
    ("mint_code", grpc.StatusCode.FAILED_PRECONDITION, FailedPreconditionError),
    ("mint_code", grpc.StatusCode.UNIMPLEMENTED, RpcError),
    ("server_info_code", grpc.StatusCode.UNAVAILABLE, RpcError),
])
def test_ca74_workspace_mint_error_no_fallback(knob, code, error, no_finalizer, stack,
                                               tmp_path):
    """CA-74: when the server lists port_capability_mint and the mint fails, the workspace
    raises the error and computes no v1 capability. A GetServerInfo error other than
    UNIMPLEMENTED is raised too."""
    api_url, state = stack
    state.api_token = "api-secret"
    state.features = [MINT]
    setattr(state, knob, code)
    with pytest.raises(error):
        make(api_url, state, tmp_path, api_token="api-secret")
    assert state.deletes == [state.creates[0]["id"]], "the failed constructor cleans up"

    setattr(state, knob, None)
    ws = make(api_url, state, tmp_path, api_token="api-secret")
    try:
        host = ws.host
        setattr(state, knob, code)
        for renew in (ws.renew_ws_capability, ws.resume):
            with pytest.raises(error):
                renew()
            assert ws.host == host
    finally:
        ws.cleanup()
    assert len(state.mints) == (4 if knob == "mint_code" else 1)


def test_ca74_workspace_rounds_ttl_up(no_finalizer, stack, tmp_path):
    """CA-74: the mint asks for ws_capability_ttl rounded up to whole seconds, thus a
    value between 59 and 60 seconds passes as 60, and the server's InvalidArgument for a
    value of 59 seconds or less is raised."""
    api_url, state = stack
    state.api_token = "api-secret"
    state.features = [MINT]
    with make(api_url, state, tmp_path, api_token="api-secret", ws_capability_ttl=90.2) as ws:
        assert state.mints[-1]["ttl"] == 91.0
        assert _minted(state, ws)
    with make(api_url, state, tmp_path, api_token="api-secret", ws_capability_ttl=59.5) as ws:
        assert state.mints[-1]["ttl"] == 60.0
        assert _minted(state, ws)
    with pytest.raises(InvalidArgumentError):
        make(api_url, state, tmp_path, api_token="api-secret", ws_capability_ttl=1)
    assert state.mints[-1]["ttl"] == 1.0
    assert len(state.deletes) == 3


# -- answers that waiting cannot change ------------------------------------------


def _fails_fast(exc_type, match, **kw):
    t0 = time.monotonic()
    with pytest.raises(exc_type, match=match) as caught:
        make(**kw, health_check_timeout=30)
    assert time.monotonic() - t0 < 5, "the health wait stopped at once"
    return caught


def test_health_stops_at_once_when_the_proxy_wants_a_token(no_finalizer, stack, tmp_path):
    api_url, state = stack
    state.api_token = "api-secret"
    _fails_fast(PermissionError, "refused the request.*401",
                api_url=api_url, state=state, tmp_path=tmp_path)
    assert state.deletes == [state.creates[0]["id"]]


def test_health_stops_at_once_on_a_wrong_token(no_finalizer, stack, tmp_path):
    api_url, state = stack
    state.api_token = "api-secret"
    _fails_fast(PermissionError, "401", api_url=api_url, state=state, tmp_path=tmp_path,
                api_token="wrong")
    assert state.deletes == [state.creates[0]["id"]]


def test_health_stops_at_once_on_a_forbidden_request(no_finalizer, stack, tmp_path):
    api_url, state = stack
    state.refuse = (403, "cross-origin request refused")
    _fails_fast(PermissionError, "403", api_url=api_url, state=state, tmp_path=tmp_path)
    assert state.deletes == [state.creates[0]["id"]]


def test_health_stops_at_once_on_a_rejected_port(no_finalizer, stack, tmp_path):
    api_url, state = stack
    _fails_fast(ValueError, "port 80 is the ate-env guest",
                api_url=api_url, state=state, tmp_path=tmp_path, server_port=80)
    assert state.deletes == [state.creates[0]["id"]]


# ate-env-api's port proxy answers a crashed environment with 410 Gone and
# X-Env-State: CRASHED; waiting cannot fix it.
CRASHED = (410, "environment ate-env/x port 8000 has crashed (actor state CRASHED); "
                "delete it and create a new one", {"X-Env-State": "CRASHED"})


def test_health_stops_at_once_on_a_crashed_environment(no_finalizer, stack, tmp_path):
    api_url, state = stack
    state.refuse = CRASHED
    caught = _fails_fast(
        SandboxStartError,
        r"has crashed and will not recover \(HTTP 410.*delete it and create a new one",
        api_url=api_url,
        state=state,
        tmp_path=tmp_path,
    )
    assert caught.value.reason == START_FAILURE_CRASHED
    assert caught.value.retryable is True
    assert state.deletes == [state.creates[0]["id"]]


@pytest.mark.parametrize("answer", [
    (502, "connection refused", {"X-Env-State": "CRASHED"}),  # the header decides, any status
    (410, "gone", {}),  # 410 alone is final too
])
def test_health_stops_at_once_on_any_crashed_answer(no_finalizer, stack, tmp_path, answer):
    api_url, state = stack
    state.refuse = answer
    caught = _fails_fast(
        SandboxStartError,
        "has crashed",
        api_url=api_url,
        state=state,
        tmp_path=tmp_path,
    )
    assert caught.value.reason == START_FAILURE_CRASHED
    assert caught.value.retryable is True


def test_health_stops_at_once_on_a_deleting_environment(no_finalizer, stack, tmp_path):
    api_url, state = stack
    state.refuse = (404, "environment is being deleted (actor state DELETING)", {"X-Env-State": "DELETING"})
    caught = _fails_fast(
        SandboxUnavailableError,
        "is being deleted",
        api_url=api_url,
        state=state,
        tmp_path=tmp_path,
    )
    assert caught.value.retryable is True


def test_resume_stops_at_once_when_the_environment_crashed(stack, tmp_path):
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        state.refuse = CRASHED
        t0 = time.monotonic()
        with pytest.raises(SandboxStartError, match="has crashed") as caught:
            ws.resume()
        assert time.monotonic() - t0 < 5
        assert caught.value.reason == START_FAILURE_CRASHED
        assert caught.value.retryable is True


# What an ate-env-api without the port-proxy rewrite passes through for a
# crashed environment: the Substrate router's 503, with no X-Env-State.
ROUTER_503 = (503, "actor ate-env/x unavailable: AssignWorker prerequisite not met for Actor: "
                   "ate-env/x (got: ACTOR_STATE_CRASHED, want ACTOR_STATE_SUSPENDED)")


@pytest.mark.parametrize("status,exc_type,match", [
    (EnvironmentStatus.CRASHED, SandboxStartError, r"has crashed and will not recover \(state CRASHED.*delete it and create a new one"),
    (EnvironmentStatus.DELETING, SandboxUnavailableError, r"is being deleted \(state DELETING"),
])
def test_health_reads_the_state_behind_a_proxy_without_the_rewrite(no_finalizer, stack, tmp_path,
                                                                   status, exc_type, match):
    api_url, state = stack
    state.new_status = int(status)
    state.refuse = ROUTER_503
    caught = _fails_fast(
        exc_type,
        match,
        api_url=api_url,
        state=state,
        tmp_path=tmp_path,
    )
    assert caught.value.retryable is True
    if exc_type is SandboxStartError:
        assert caught.value.reason == START_FAILURE_CRASHED
    assert state.refusals == 1, "the state check stopped the wait after the first 503"
    assert state.deletes == [state.creates[0]["id"]]


@pytest.mark.parametrize("wait,reads", [(4, 2), (7, 3)])
def test_health_state_checks_are_spaced(no_finalizer, stack, tmp_path, wait, reads):
    api_url, state = stack
    state.refuse = ROUTER_503  # the environment itself stays RUNNING
    with pytest.raises(RuntimeError, match="did not answer /health"):
        make(api_url, state, tmp_path, health_check_timeout=wait)
    assert state.refusals >= 3
    assert state.gets == reads, (
        f"{state.gets} state reads in a {wait} s wait, want {reads} "
        "(one each 5 s plus one final check before timeout)"
    )


def test_a_stalled_existence_check_cannot_hold_the_wait(no_finalizer, stack, tmp_path):
    api_url, state = stack
    state.refuse = (404, "no such page")  # a 404 with no X-Env-State: the wait asks whether the env exists
    state.get_delay = 40.0  # a control plane that does not answer
    t0 = time.monotonic()
    with pytest.raises(RuntimeError, match="did not answer /health"):
        make(api_url, state, tmp_path, health_check_timeout=3)
    assert time.monotonic() - t0 < 5, "the wait ends at its deadline with no extra 5 s state read"
    assert state.gets == 1


def test_resume_reads_the_state_behind_a_proxy_without_the_rewrite(stack, tmp_path):
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        state.envs[ws.env_id]["status"] = int(EnvironmentStatus.CRASHED)
        state.refuse = ROUTER_503
        t0 = time.monotonic()
        with pytest.raises(SandboxStartError, match="has crashed") as caught:
            ws.resume()
        assert time.monotonic() - t0 < 5
        assert caught.value.reason == START_FAILURE_CRASHED
        assert caught.value.retryable is True


def test_resume_stops_at_once_when_the_environment_is_gone(stack, tmp_path):
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        state.envs.pop(ws.env_id)  # deleted by someone else
        t0 = time.monotonic()
        with pytest.raises(SandboxUnavailableError, match="no longer exists") as caught:
            ws.resume()
        assert time.monotonic() - t0 < 5
        assert caught.value.retryable is True


# -- ownership -------------------------------------------------------------------


def test_a_validation_error_never_deletes_an_existing_environment(stack, tmp_path):
    api_url, state = stack
    owner = make(api_url, state, tmp_path, delete_on_exit=False)
    owner.cleanup()
    with pytest.raises(ValueError, match="only when creating"):
        AteEnvWorkspace(env_id=owner.env_id, image=IMAGE, delete_on_exit=True,
                        api_url=api_url, proxy_url=state.proxy_url)
    gc.collect()  # the failed object's __del__ runs here at the latest
    assert state.deletes == []
    assert owner.env_id in state.envs


def test_a_failed_attach_deletes_nothing(stack, tmp_path):
    api_url, state = stack
    with pytest.raises(NotFoundError):
        AteEnvWorkspace(env_id="no-such-env", delete_on_exit=True,
                        api_url=api_url, proxy_url=state.proxy_url)
    gc.collect()
    assert state.deletes == []


def test_a_copy_never_deletes_the_environment_or_closes_the_client(stack, tmp_path):
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        client = ws.client
        copy = ws.model_copy()
        assert copy.client is not client, "the copy opens its own HTTP client"
        copy.cleanup()
        del copy
        gc.collect()
        assert state.deletes == []
        assert ws.client is client and not client.is_closed
        assert ws.execute_command("echo still", timeout=30).stdout.strip() == "still"
    assert state.deletes == [ws.env_id]


def test_a_workspace_in_a_reference_cycle_still_deletes_on_collection(stack, tmp_path):
    api_url, state = stack
    ws = make(api_url, state, tmp_path)
    env_id = ws.env_id
    # The cycle makes the workspace cyclic garbage: the collector, not the
    # reference count, finalizes it, and it clears weakrefs before __del__.
    holder: list = [ws]
    holder.append(holder)
    del ws, holder
    gc.collect()
    assert state.deletes == [env_id]


def test_a_copy_in_a_reference_cycle_never_deletes(stack, tmp_path):
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        holder: list = [ws.model_copy()]
        holder.append(holder)
        del holder
        gc.collect()
        assert state.deletes == []
    assert state.deletes == [ws.env_id]


def test_del_skips_cleanup_at_interpreter_shutdown(stack, tmp_path, monkeypatch):
    api_url, state = stack
    ws = make(api_url, state, tmp_path)
    monkeypatch.setattr(sys, "is_finalizing", lambda: True)
    ws.__del__()
    assert state.deletes == []
    monkeypatch.undo()
    ws.cleanup()
    assert state.deletes == [ws.env_id]


# -- failed creates --------------------------------------------------------------


def test_a_create_that_lands_after_the_timeout_is_still_deleted(no_finalizer, stack, tmp_path):
    api_url, state = stack
    state.create_lands_after = 1.5
    with pytest.raises(TimeoutError):
        make(api_url, state, tmp_path, create_timeout=0.3)
    env_id = state.creates[0]["id"]
    assert len(state.deletes) >= 2 and set(state.deletes) == {env_id}, (
        "the first delete found nothing and a retry deleted the late environment")
    assert state.envs == {}


@pytest.mark.parametrize("code", [grpc.StatusCode.ALREADY_EXISTS,
                                  grpc.StatusCode.INVALID_ARGUMENT,
                                  grpc.StatusCode.FAILED_PRECONDITION])
def test_a_refused_create_deletes_nothing(no_finalizer, stack, tmp_path, code):
    api_url, state = stack
    state.create_code = code
    with pytest.raises(EnvError):
        make(api_url, state, tmp_path)
    # A refused create made nothing, and an environment of the same name
    # (ALREADY_EXISTS) is not this workspace's to delete.
    assert state.deletes == []


def test_port_url_reaches_another_port(stack, tmp_path):
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        assert ws.port_url(9100) == port_url(state.proxy_url, DEFAULT_ATESPACE, ws.env_id, 9100)
        assert httpx.get(f"{ws.port_url(9100)}/x").status_code == 502  # nothing listens


def test_a_conversation_runs_through_the_port_proxy(stack, tmp_path):
    """RemoteConversation: REST calls and the event WebSocket through the path form."""
    pytest.importorskip("openhands.tools")
    from openhands.sdk import LLM, Conversation, RemoteConversation
    from openhands.tools.preset.default import get_default_agent
    from pydantic import SecretStr

    api_url, state = stack
    llm = LLM(usage_id="agent", model="openai/unused", api_key=SecretStr("x"),
              base_url="http://127.0.0.1:9")  # never called: the conversation is not run
    with make(api_url, state, tmp_path) as ws:
        conversation = Conversation(agent=get_default_agent(llm=llm, cli_mode=True), workspace=ws)
        try:
            assert isinstance(conversation, RemoteConversation)
            assert conversation.state.id
        finally:
            conversation.close()
    assert any(p["headers"].get("Upgrade", "").lower() == "websocket" for p in state.proxied), (
        "the event stream went through the proxy as a WebSocket")


def test_a_conversation_survives_pause_and_resume(stack, tmp_path):
    """A live RemoteConversation holds the workspace's HTTP client; pause() and
    resume() keep that client open, thus the conversation works afterwards."""
    pytest.importorskip("openhands.tools")
    from openhands.sdk import LLM, Conversation
    from openhands.tools.preset.default import get_default_agent
    from pydantic import SecretStr

    api_url, state = stack
    llm = LLM(usage_id="agent", model="openai/unused", api_key=SecretStr("x"),
              base_url="http://127.0.0.1:9")  # never called: the conversation is not run
    with make(api_url, state, tmp_path) as ws:
        conversation = Conversation(agent=get_default_agent(llm=llm, cli_mode=True), workspace=ws)
        try:
            client = ws.client
            ws.pause()
            ws.resume()
            assert ws.client is client and not client.is_closed
            before = len(state.proxied)
            conversation.send_message("still connected after resume")
            events = f"/api/conversations/{conversation.state.id}/events"
            sent = [p for p in state.proxied[before:]
                    if p["method"] == "POST" and p["path"].split("?")[0] == events]
            assert sent, "the message after the resume reached the agent-server"
        finally:
            conversation.close()
        target = tmp_path / "work" / "after-resume.txt"
        ws.execute_command(f"echo ok > {target}", timeout=30)
        assert ws.execute_command(f"cat {target}", timeout=30).stdout.strip() == "ok"
    assert client.is_closed, "cleanup() closes the client that pause and resume kept"


def test_a_closed_conversation_lets_the_environment_stay_parked(stack, tmp_path):
    """The park pattern: close the conversation, pause, resume, reattach by id."""
    pytest.importorskip("openhands.tools")
    from openhands.sdk import LLM, Conversation
    from openhands.tools.preset.default import get_default_agent
    from pydantic import SecretStr

    api_url, state = stack
    llm = LLM(usage_id="agent", model="openai/unused", api_key=SecretStr("x"),
              base_url="http://127.0.0.1:9")  # never called: the conversation is not run
    agent = get_default_agent(llm=llm, cli_mode=True)
    with make(api_url, state, tmp_path) as ws:
        conversation = Conversation(agent=agent, workspace=ws)
        conversation_id = conversation.state.id
        conversation.close()  # stops the event WebSocket; the agent-server keeps the conversation
        ws.pause()
        wakes = state.wakes
        time.sleep(2.5)  # longer than the SDK's WebSocket reconnect delay
        assert state.wakes == wakes, "nothing woke the parked environment"
        ws.resume()
        again = Conversation(agent=agent, workspace=ws, conversation_id=conversation_id)
        try:
            assert again.state.id == conversation_id
        finally:
            again.close()


# -- lost sandbox (OH-15 to OH-20) ---------------------------------------------


_DELETING = (404, "environment ate-env/x port 8000 is being deleted (actor state DELETING)",
             {"X-Env-State": "DELETING"})


def _assert_lost_error(exc: InfrastructureError, kind: str, env_id: str | None) -> None:
    assert exc.retryable is True
    assert exc.sandbox_id == env_id
    if kind == "crashed":
        assert isinstance(exc, SandboxStartError)
        assert exc.reason == START_FAILURE_CRASHED
    else:
        assert isinstance(exc, SandboxUnavailableError)


@pytest.mark.parametrize("kind,refuse", [
    ("crashed", CRASHED),
    ("deleting", _DELETING),
])
def test_oh15_shared_client_and_workspace_methods_raise_infrastructure_error(
    stack, tmp_path, kind, refuse
):
    """OH-15: Every HTTP call through the workspace's shared client and every
    catch-all method raises SandboxStartError or SandboxUnavailableError on a
    lost sandbox with zero retries."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        local_src = tmp_path / "upload.txt"
        local_src.write_bytes(b"hello")
        scoped = ws.model_copy(update={"runtime_conversation_id": uuid.uuid4()})

        state.refuse = refuse
        calls = [
            lambda: ws.client.get("/health"),
            lambda: ws.execute_command("echo hi"),
            lambda: ws.file_upload(local_src, str(tmp_path / "work" / "u.txt")),
            lambda: ws.file_download(str(tmp_path / "work" / "u.txt"), tmp_path / "d.txt"),
            lambda: ws._get_secret_value("GH_TOKEN"),
            lambda: ws._call_skills_api(str(tmp_path / "work")),
            lambda: ws.start_command("echo hi"),
            lambda: ws.get_command_output("cmd-1"),
            lambda: ws.stop_command("cmd-1"),
            lambda: ws.git_changes("."),
            lambda: ws.git_diff("README.md"),
            lambda: ws.get_server_info(),
            lambda: ws.get_llm(),
            lambda: ws.get_secrets(),
            lambda: ws.get_mcp_config(),
            lambda: scoped.get_runtime_session_key(),
        ]
        try:
            for fn in calls:
                before = state.refusals
                with pytest.raises(InfrastructureError) as caught:
                    fn()
                _assert_lost_error(caught.value, kind, ws.env_id)
                assert state.refusals == before + 1
        finally:
            state.refuse = None
            scoped.cleanup()


def test_oh15_check_versions_propagates_infrastructure_error(stack, tmp_path):
    """OH-15: _check_versions propagates InfrastructureError while still
    suppressing non-infrastructure errors."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        state.refuse = CRASHED
        try:
            with pytest.raises(SandboxStartError) as crashed:
                ws._check_versions()
            assert crashed.value.reason == START_FAILURE_CRASHED

            state.refuse = _DELETING
            with pytest.raises(SandboxUnavailableError):
                ws._check_versions()

            state.refuse = (500, '{"detail":"server error"}', {"Content-Type": "application/json"})
            ws._check_versions()  # non-infrastructure error stays suppressed
        finally:
            state.refuse = None


@pytest.mark.parametrize("kind,refuse", [
    ("crashed", CRASHED),
    ("deleting", _DELETING),
])
def test_oh15_remote_conversation_attaches_infrastructure_error_cause(
    stack, tmp_path, monkeypatch, kind, refuse
):
    """OH-15: RemoteConversation wraps lost-sandbox errors in ConversationRunError
    with SandboxStartError or SandboxUnavailableError as __cause__, both on the
    run trigger POST and during status polling."""
    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "5")
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        conversation = _open_conversation(ws)
        try:
            # 1) Failure on POST /api/conversations/{id}/run
            state.refuse = refuse
            before = state.refusals
            with pytest.raises(ConversationRunError) as run_err:
                conversation.run(blocking=True, poll_interval=0.05, timeout=5)
            assert isinstance(run_err.value.__cause__, InfrastructureError)
            _assert_lost_error(run_err.value.__cause__, kind, ws.env_id)
            assert run_err.value.original_exception is run_err.value.__cause__
            assert state.refusals == before + 1

            # 2) Failure during polling in _wait_for_run_completion
            state.refuse = None
            transport = ws.client._transport
            inner = transport._inner

            class _TriggerThenLose(httpx.BaseTransport):
                def handle_request(self, request: httpx.Request) -> httpx.Response:
                    if request.method == "POST" and request.url.path.endswith("/run"):
                        state.refuse = refuse
                        return httpx.Response(200, json={"status": "running"})
                    return inner.handle_request(request)

                def close(self) -> None:
                    inner.close()

            transport._inner = _TriggerThenLose()
            try:
                before = state.refusals
                with pytest.raises(ConversationRunError) as poll_err:
                    conversation.run(blocking=True, poll_interval=0.01, timeout=5)
                assert isinstance(poll_err.value.__cause__, InfrastructureError)
                _assert_lost_error(poll_err.value.__cause__, kind, ws.env_id)
                assert poll_err.value.original_exception is poll_err.value.__cause__
                assert state.refusals == before + 1
            finally:
                transport._inner = inner
                state.refuse = None
        finally:
            state.refuse = None
            conversation.close()


def test_oh15_in_guest_failure_and_timeout_stay_results(stack, tmp_path):
    """OH-15: In-guest non-zero exit codes and command timeouts stay CommandResult
    values and never raise InfrastructureError."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        failed = ws.execute_command("exit 7", timeout=30)
        assert isinstance(failed, CommandResult)
        assert failed.exit_code == 7
        assert failed.timeout_occurred is False

        t0 = time.monotonic()
        timed_out = ws.execute_command("sleep 10", timeout=1.0)
        assert time.monotonic() - t0 < 8.0
        assert isinstance(timed_out, CommandResult)
        assert timed_out.exit_code == -1


@pytest.mark.parametrize("kind,refuse", [
    ("crashed", (410, "gone", {})),
    ("crashed", (410, "crashed", {"X-Env-State": "CRASHED"})),
    ("crashed", (502, "connection refused", {"X-Env-State": "CRASHED"})),
    ("crashed", (503, "crashed", {"X-Env-State": "CRASHED"})),
    ("deleting", (404, "deleting", {"X-Env-State": "DELETING"})),
    ("deleting", (503, "deleting", {"X-Env-State": "DELETING"})),
])
def test_oh16_port_proxy_crashed_and_deleting_fail_fast(stack, tmp_path, kind, refuse):
    """OH-16: 410 and X-Env-State CRASHED/DELETING fail immediately with zero
    retries and zero control-plane GetEnvironment/ProbeEnvironment calls."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        gets_before = state.gets
        probes_before = state.probes
        refusals_before = state.refusals
        state.refuse = refuse
        try:
            with pytest.raises(InfrastructureError) as caught:
                ws.execute_command("echo hi")
            _assert_lost_error(caught.value, kind, ws.env_id)
            assert state.gets == gets_before
            assert state.probes == probes_before
            assert state.refusals == refusals_before + 1
        finally:
            state.refuse = None


def test_oh16_dropped_connection_raises_sandbox_unavailable_immediately(stack, tmp_path):
    """OH-16: Dropped HTTP connections and transport errors (excluding timeouts)
    raise SandboxUnavailableError immediately without a control-plane read."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        gets_before = state.gets
        probes_before = state.probes
        state.get_delay = 30.0
        state.probe_delay = 30.0
        state.drop_connection = True
        try:
            t0 = time.monotonic()
            with pytest.raises(SandboxUnavailableError) as caught:
                ws.execute_command("echo hi")
            assert time.monotonic() - t0 < 2.0
            assert caught.value.retryable is True
            assert caught.value.sandbox_id == ws.env_id
            assert state.gets == gets_before
            assert state.probes == probes_before
            assert state.refusals == 1
        finally:
            state.drop_connection = False
            state.get_delay = 0.0
            state.probe_delay = 0.0

        transport = ws.client._transport
        real_inner = transport._inner
        try:
            for exc_cls in (httpx.ConnectError, httpx.ReadError, httpx.RemoteProtocolError):
                def _boom(request: httpx.Request, cls=exc_cls) -> httpx.Response:
                    raise cls("socket broken", request=request)

                transport._inner = httpx.MockTransport(_boom)
                with pytest.raises(SandboxUnavailableError) as err:
                    ws.client.get("/health")
                assert err.value.retryable is True
                assert err.value.status == exc_cls.__name__
                assert state.gets == gets_before
                assert state.probes == probes_before
        finally:
            transport._inner = real_inner


def test_oh16_read_timeout_of_live_agent_server_stays_timeout(stack, tmp_path):
    """OH-16: A read timeout of a live agent-server stays httpx.TimeoutException
    and never becomes an InfrastructureError or triggers a control-plane read."""
    import contextlib

    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        class _SlowPathHandler(BaseHTTPRequestHandler):
            def log_message(self, *args) -> None:
                pass

            def do_GET(self) -> None:
                if self.path == "/health":
                    body = b'{"status":"ok"}'
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                time.sleep(0.4)
                body = b'{"status":"late"}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                with contextlib.suppress(OSError):
                    self.wfile.write(body)

        slow2 = ThreadingHTTPServer(("127.0.0.1", 0), _SlowPathHandler)
        slow2.daemon_threads = True
        threading.Thread(target=slow2.serve_forever, daemon=True).start()
        prev_upstream = state.upstreams[8000]
        state.upstreams[8000] = f"127.0.0.1:{slow2.server_address[1]}"
        gets_before = state.gets
        probes_before = state.probes
        try:
            with pytest.raises(httpx.ReadTimeout) as exc_info:
                ws.client.get("/slow", timeout=0.05)
            assert not isinstance(exc_info.value, InfrastructureError)
            assert state.gets == gets_before
            assert state.probes == probes_before

            transport = ws.client._transport
            real_inner = transport._inner
            try:
                for timeout_cls in (httpx.ReadTimeout, httpx.ConnectTimeout):
                    transport._inner = httpx.MockTransport(
                        lambda req, cls=timeout_cls: (_ for _ in ()).throw(cls("timed out", request=req))
                    )
                    with pytest.raises(timeout_cls) as caught:
                        ws.client.get("/slow")
                    assert not isinstance(caught.value, InfrastructureError)
                    assert state.gets == gets_before
                    assert state.probes == probes_before
            finally:
                transport._inner = real_inner
        finally:
            state.upstreams[8000] = prev_upstream
            slow2.shutdown()
            slow2.server_close()


def test_oh17_ambiguous_statuses_and_empty_500_confirm_state_within_timeout(
    stack, tmp_path, monkeypatch
):
    """OH-17: Ambiguous text/plain 404/502/503/504 and empty-body 500 check
    GetEnvironment within STATE_READ_TIMEOUT and map CRASHED/DELETING/NotFound."""
    import ate_env_openhands.workspace as wsmod

    assert wsmod.STATE_READ_TIMEOUT == 5.0
    ambiguous_responses = [
        (404, "no actor", {"Content-Type": "text/plain"}),
        (502, "bad gateway", {"Content-Type": "text/plain; charset=utf-8"}),
        (503, "actor unavailable", {"Content-Type": "text/plain"}),
        (504, "gateway timeout", {"Content-Type": "text/plain"}),
        (500, "", {}),
    ]

    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_env = dict(state.envs[ws.env_id])
        call_timeouts: list[float] = []
        orig_call = ws._call

        def _spy_call(coro, timeout=wsmod.CALL_TIMEOUT):
            call_timeouts.append(timeout)
            return orig_call(coro, timeout=timeout)

        monkeypatch.setattr(ws, "_call", _spy_call)
        try:
            for refuse in ambiguous_responses:
                for outcome in ("crashed", "deleting", "not_found"):
                    if outcome == "crashed":
                        state.envs[ws.env_id]["status"] = int(EnvironmentStatus.CRASHED)
                        expected_cls = SandboxStartError
                    elif outcome == "deleting":
                        state.envs[ws.env_id]["status"] = int(EnvironmentStatus.DELETING)
                        expected_cls = SandboxUnavailableError
                    else:
                        state.envs.pop(ws.env_id)
                        expected_cls = SandboxUnavailableError

                    state.refuse = refuse
                    probes_before = state.probes
                    gets_before = state.gets
                    call_timeouts.clear()
                    try:
                        with pytest.raises(expected_cls) as caught:
                            ws.execute_command("echo hi")
                        assert state.probes == probes_before + 1
                        assert state.gets == gets_before
                        assert call_timeouts == [wsmod.STATE_READ_TIMEOUT]
                        assert caught.value.retryable is True
                        if outcome == "crashed":
                            assert isinstance(caught.value, SandboxStartError)
                            assert caught.value.reason == START_FAILURE_CRASHED
                        else:
                            assert type(caught.value) is SandboxUnavailableError
                    finally:
                        state.refuse = None
                        state.envs[ws.env_id] = dict(orig_env)
                        ws.client._transport._final_state = None
                        ws.client._transport._last_non_final_check = None
        finally:
            monkeypatch.undo()

        # Also cover chunked/streaming empty-body 500 without Content-Length and timeout bounding.
        state.envs[ws.env_id]["status"] = int(EnvironmentStatus.CRASHED)
        transport = ws.client._transport
        real_inner = transport._inner
        try:
            class _EmptyStream(httpx.SyncByteStream):
                def __iter__(self):
                    return iter(())

            transport._inner = httpx.MockTransport(
                lambda req: httpx.Response(500, stream=_EmptyStream())
            )
            probes_before = state.probes
            with pytest.raises(SandboxStartError) as caught:
                ws.client.get("/health")
            assert caught.value.reason == START_FAILURE_CRASHED
            assert state.probes == probes_before + 1
        finally:
            transport._inner = real_inner
            transport._final_state = None
            transport._last_non_final_check = None
            state.envs[ws.env_id] = dict(orig_env)

        monkeypatch.setattr(wsmod, "STATE_READ_TIMEOUT", 0.2)
        state.probe_delay = 5.0
        state.refuse = (503, "actor unavailable", {"Content-Type": "text/plain"})
        try:
            t0 = time.monotonic()
            resp = ws.client.get("/health")
            assert time.monotonic() - t0 < 2.0
            assert resp.status_code == 503
        finally:
            state.probe_delay = 0.0
            state.refuse = None


def test_oh17_state_read_failure_or_running_passes_response_through(stack, tmp_path, monkeypatch):
    """OH-17: Ambiguous responses pass through when ProbeEnvironment returns
    RUNNING, fails, or times out; JSON errors, non-empty 500s, and waking 503s
    pass through with zero control-plane calls."""
    import ate_env_openhands.workspace as wsmod

    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        try:
            # Ambiguous 503 / empty 500 while RUNNING -> pass through
            for refuse in (
                (503, "actor unavailable", {"Content-Type": "text/plain"}),
                (500, "", {}),
            ):
                ws.client._transport._last_non_final_check = None
                state.refuse = refuse
                probes_before = state.probes
                resp = ws.client.get("/health")
                assert resp.status_code == refuse[0]
                assert state.probes == probes_before + 1

            # ProbeEnvironment RPC error -> pass through
            ws.client._transport._last_non_final_check = None
            state.refuse = (503, "actor unavailable", {"Content-Type": "text/plain"})
            state.probe_code = grpc.StatusCode.UNAVAILABLE
            probes_before = state.probes
            resp = ws.client.get("/health")
            assert resp.status_code == 503
            assert state.probes == probes_before + 1
            state.probe_code = None

            # ProbeEnvironment timeout -> pass through
            ws.client._transport._last_non_final_check = None
            monkeypatch.setattr(wsmod, "STATE_READ_TIMEOUT", 0.1)
            state.probe_delay = 2.0
            resp = ws.client.get("/health")
            assert resp.status_code == 503
            state.probe_delay = 0.0

            # Non-ambiguous responses must never trigger ProbeEnvironment or GetEnvironment,
            # even when CRASHED.
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.CRASHED)
            non_ambiguous = [
                (404, '{"detail":"not found"}', {"Content-Type": "application/json"}),
                (500, '{"error":"boom"}', {"Content-Type": "application/json"}),
                (500, '{"title":"err"}', {"Content-Type": "application/problem+json"}),
                (500, "", {"Content-Type": "application/problem+json"}),
                (502, '{"e":1}', {"Content-Type": "application/json"}),
                (503, '{"e":1}', {"Content-Type": "application/json"}),
                (504, '{"e":1}', {"Content-Type": "application/json"}),
                (500, "internal server error", {"Content-Type": "text/plain"}),
                (503, "waking", {"Content-Type": "text/plain", "X-Env-State": "SUSPENDED"}),
                (503, "waking", {"Content-Type": "text/plain", "X-Env-State": "RESUMING"}),
            ]
            gets_before = state.gets
            probes_before = state.probes
            for refuse in non_ambiguous:
                ws.client._transport._last_non_final_check = None
                ws.client._transport._final_state = None
                state.refuse = refuse
                resp = ws.client.get("/health")
                assert resp.status_code == refuse[0]
                assert state.gets == gets_before
                assert state.probes == probes_before
        finally:
            state.probe_delay = 0.0
            state.probe_code = None
            state.refuse = None
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.RUNNING)


def test_oh18_health_wait_raises_infrastructure_error_on_lost_sandbox(
    no_finalizer, stack, tmp_path
):
    """OH-18: Startup and resume _wait_for_health raise SandboxStartError or
    SandboxUnavailableError on lost sandboxes and keep RuntimeError on timeout."""
    api_url, state = stack

    # Startup: crashed via proxy, deleting via proxy, crashed via state, deleting via state, 404 deleted
    for refuse, status, exc_cls in (
        (CRASHED, None, SandboxStartError),
        (_DELETING, None, SandboxUnavailableError),
        (ROUTER_503, int(EnvironmentStatus.CRASHED), SandboxStartError),
        (ROUTER_503, int(EnvironmentStatus.DELETING), SandboxUnavailableError),
    ):
        state.refuse = refuse
        state.new_status = status
        try:
            with pytest.raises(exc_cls) as caught:
                make(api_url, state, tmp_path, health_check_timeout=10)
            assert caught.value.retryable is True
            if exc_cls is SandboxStartError:
                assert caught.value.reason == START_FAILURE_CRASHED
        finally:
            state.refuse = None
            state.new_status = None

    # Startup 404 when environment does not exist (deleted concurrently)
    with make(api_url, state, tmp_path) as ws:
        state.envs.pop(ws.env_id)
        with pytest.raises(SandboxUnavailableError, match="no longer exists"):
            ws._wait_for_health(timeout=5)

    # Resume: crashed, deleting, deleted
    with make(api_url, state, tmp_path) as ws:
        state.refuse = _DELETING
        with pytest.raises(SandboxUnavailableError, match="is being deleted"):
            ws.resume()
        state.refuse = None

        state.refuse = CRASHED
        with pytest.raises(SandboxStartError, match="has crashed") as crashed:
            ws.resume()
        assert crashed.value.reason == START_FAILURE_CRASHED
        state.refuse = None

    # Genuine health timeout of a still-running environment keeps RuntimeError
    state.refuse = (502, "connection refused")
    try:
        with pytest.raises(RuntimeError, match="did not answer /health"):
            make(api_url, state, tmp_path, health_check_timeout=1.2)
    finally:
        state.refuse = None


def test_oh19_release_runtime_ignores_lost_sandbox(stack, tmp_path):
    """OH-19: release_runtime ignores lost-sandbox InfrastructureError so cleanup
    does not mask the original error, while non-lost-sandbox errors still raise."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_env = dict(state.envs[ws.env_id])
        scoped = ws.model_copy(update={"runtime_conversation_id": uuid.uuid4()})
        try:
            for action in (
                lambda: setattr(state, "refuse", CRASHED),
                lambda: setattr(state, "refuse", _DELETING),
                lambda: setattr(state, "drop_connection", True),
            ):
                state.refuse = None
                state.drop_connection = False
                action()
                scoped.release_runtime()  # must not raise

            # Deleted environment (text/plain 404 -> NotFoundError -> SandboxUnavailableError)
            state.refuse = (404, "no actor", {"Content-Type": "text/plain"})
            state.drop_connection = False
            state.envs.pop(ws.env_id)
            probes_before = state.probes
            try:
                scoped.release_runtime()  # must not raise
                assert state.probes == probes_before + 1
            finally:
                state.envs[ws.env_id] = dict(orig_env)

            # In try/finally, original InfrastructureError is preserved unmasked
            state.drop_connection = False
            state.refuse = CRASHED
            with pytest.raises(SandboxStartError) as caught:
                try:
                    scoped.execute_command("echo hi")
                finally:
                    scoped.release_runtime()
            assert caught.value.reason == START_FAILURE_CRASHED

            # Non-lost-sandbox HTTP errors (e.g. 401 or agent-server JSON 500) still raise
            state.refuse = (401, "bad key", {"Content-Type": "text/plain"})
            with pytest.raises(httpx.HTTPStatusError):
                scoped.release_runtime()

            state.refuse = (500, '{"detail":"boom"}', {"Content-Type": "application/json"})
            with pytest.raises(httpx.HTTPStatusError):
                scoped.release_runtime()
        finally:
            state.refuse = None
            state.drop_connection = False
            if ws.env_id not in state.envs:
                state.envs[ws.env_id] = dict(orig_env)
            scoped.cleanup()


def test_oh19_remote_conversation_close_regression_ignores_lost_sandbox(
    stack, tmp_path, monkeypatch
):
    """OH-19: RemoteConversation.close() ignores lost-sandbox errors even with
    delete_on_close=True and does not mask an escaping ConversationRunError."""
    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "5")
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        for mode, refuse, drop, expected_cause in (
            ("crashed", CRASHED, False, SandboxStartError),
            ("deleting", _DELETING, False, SandboxUnavailableError),
            ("dropped", None, True, SandboxUnavailableError),
        ):
            conversation = _open_conversation(ws)
            conversation.delete_on_close = True
            state.refuse = refuse
            state.drop_connection = drop
            try:
                with pytest.raises(ConversationRunError) as caught:
                    try:
                        conversation.run(blocking=True, poll_interval=0.05, timeout=5)
                    finally:
                        conversation.close()
                assert isinstance(caught.value.__cause__, expected_cause)
                if mode == "crashed":
                    assert caught.value.__cause__.reason == START_FAILURE_CRASHED
            finally:
                state.refuse = None
                state.drop_connection = False


@settings(max_examples=250, deadline=None)
@example(("http", 500, None, None, b"", "crashed"))
@example(("http", 503, "SUSPENDED", "text/plain", b"proxy error", "crashed"))
@example(("http", 404, None, "application/json", b'{"detail":"err"}', "crashed"))
@example(("http", 500, None, "application/json", b'{"detail":"err"}', "crashed"))
@example(("http", 410, None, "text/plain", b"proxy error", "running"))
@example(("http", 502, "CRASHED", "text/plain", b"proxy error", "running"))
@example(("transport", "ReadTimeout", None, None, None, None))
@example(("transport", "ConnectError", None, None, None, None))
@example(("guest", 1, False, None, None, None))
@example(("guest", 1, True, None, None, None))
@given(
    scenario=st.one_of(
        st.tuples(
            st.just("http"),
            st.sampled_from([200, 400, 401, 403, 404, 410, 500, 502, 503, 504]),
            st.sampled_from([None, "", "CRASHED", "DELETING", "SUSPENDED", "RESUMING", "RUNNING"]),
            st.sampled_from([
                None,
                "text/plain",
                "text/plain; charset=utf-8",
                "application/json",
                "text/html",
            ]),
            st.sampled_from([b"", b'{"detail":"err"}', b"proxy error"]),
            st.sampled_from(["running", "crashed", "deleting", "suspended", "not_found", "rpc_error", "timeout"]),
        ),
        st.tuples(
            st.just("transport"),
            st.sampled_from(["ConnectError", "ReadError", "RemoteProtocolError", "ReadTimeout", "ConnectTimeout"]),
            st.none(),
            st.none(),
            st.none(),
            st.none(),
        ),
        st.tuples(
            st.just("guest"),
            st.integers(min_value=1, max_value=255),
            st.booleans(),
            st.none(),
            st.none(),
            st.none(),
        ),
    )
)
def test_oh20_prop_error_classification_invariants(scenario):
    """OH-20: Property test across HTTP status, X-Env-State, Content-Type, body,
    control-plane outcome, transport errors, and in-guest results."""
    kind = scenario[0]
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(AteEnvWorkspace, "model_post_init", lambda self, ctx: None)
        ws = AteEnvWorkspace.model_construct(
            host="http://127.0.0.1:7777/v1alpha/atespaces/ate-env/envs/env-prop/ports/8000",
            working_dir="/workspace",
            atespace="ate-env",
            env_id="env-prop",
        )

        try:
            if kind == "guest":
                _, exit_code, timed_out, _, _, _ = scenario

                def _guest_handler(request: httpx.Request) -> httpx.Response:
                    if request.url.path.endswith("/bash/start_bash_command"):
                        return httpx.Response(200, json={"id": "cmd-1"})
                    return httpx.Response(
                        200,
                        json={
                            "items": [
                                {
                                    "kind": "BashOutput",
                                    "id": "ev-1",
                                    "order": 1,
                                    "stdout": "",
                                    "stderr": "Command timed out" if timed_out else "",
                                    "exit_code": -1 if timed_out else exit_code,
                                }
                            ]
                        },
                    )

                ws._client = httpx.Client(
                    base_url=ws._rest_host,
                    transport=httpx.MockTransport(_guest_handler),
                )
                res = ws.execute_command("cmd", timeout=5)
                assert isinstance(res, CommandResult)
                assert res.exit_code == (-1 if timed_out else exit_code)
                return

            counts = {"http": 0, "cp": 0}
            cp_outcome = scenario[5]

            class _FakeAte:
                def get(self, env_id: str, *, atespace: str = "ate-env"):
                    counts["cp"] += 1
                    if cp_outcome == "not_found":
                        raise NotFoundError("no such env")
                    if cp_outcome == "rpc_error":
                        raise RpcError("unavailable", grpc.StatusCode.UNAVAILABLE)
                    if cp_outcome == "timeout":
                        raise TimeoutError("timed out")
                    status_map = {
                        "running": EnvironmentStatus.RUNNING,
                        "crashed": EnvironmentStatus.CRASHED,
                        "deleting": EnvironmentStatus.DELETING,
                        "suspended": EnvironmentStatus.SUSPENDED,
                    }
                    return EnvironmentInfo(
                        id=env_id,
                        atespace=atespace,
                        template=None,
                        status=status_map[cp_outcome],
                    )

                def probe(self, env_id: str, *, atespace: str = "ate-env", timeout=None):
                    info = self.get(env_id, atespace=atespace)
                    return ProbeResult(
                        status=info.status,
                        guest=(
                            GuestProbe.REACHABLE
                            if info.status == EnvironmentStatus.RUNNING
                            else GuestProbe.NOT_PROBED
                        ),
                    )

            mp.setattr(ws, "_ate", lambda: _FakeAte())
            mp.setattr(ws, "_call", lambda value, timeout=30.0: value)

            if kind == "transport":
                _, exc_name, _, _, _, _ = scenario
                exc_cls = getattr(httpx, exc_name)

                def _raise_transport(request: httpx.Request) -> httpx.Response:
                    counts["http"] += 1
                    raise exc_cls("boom", request=request)

                ws._client = httpx.Client(
                    base_url=ws._rest_host,
                    transport=httpx.MockTransport(_raise_transport),
                )
                is_timeout = issubclass(exc_cls, httpx.TimeoutException)
                if is_timeout:
                    with pytest.raises(exc_cls) as caught_to:
                        ws.client.get("/health")
                    assert not isinstance(caught_to.value, InfrastructureError)
                    with pytest.raises(exc_cls) as caught_cmd:
                        ws.execute_command("echo hi")
                    assert not isinstance(caught_cmd.value, InfrastructureError)
                    assert counts["cp"] == 0
                else:
                    with pytest.raises(SandboxUnavailableError) as caught:
                        ws.execute_command("echo hi")
                    assert caught.value.retryable is True
                    assert counts["http"] == 1
                    assert counts["cp"] == 0
                return

            _, status, env_state, ctype, body, cp_outcome = scenario
            headers: dict[str, str] = {}
            if env_state is not None:
                headers["X-Env-State"] = env_state
            if ctype is not None:
                headers["Content-Type"] = ctype

            def _http_handler(request: httpx.Request) -> httpx.Response:
                counts["http"] += 1
                return httpx.Response(status, headers=headers, content=body)

            ws._client = httpx.Client(
                base_url=ws._rest_host,
                transport=httpx.MockTransport(_http_handler),
            )

            norm_state = (env_state or "").strip().upper()
            media = (ctype or "").split(";", 1)[0].strip().lower()
            is_json = media == "application/json" or media.endswith("+json")
            immediate_crash = status == 410 or norm_state == "CRASHED"
            immediate_deleting = (not immediate_crash) and norm_state == "DELETING"
            waking_503 = (
                (not immediate_crash)
                and (not immediate_deleting)
                and status == 503
                and norm_state in {"SUSPENDED", "RESUMING"}
            )
            ambiguous = (
                (not immediate_crash)
                and (not immediate_deleting)
                and (not waking_503)
                and (
                    (status in {404, 502, 503, 504} and media == "text/plain")
                    or (status == 500 and not is_json and len(body) == 0)
                )
            )

            expected: str | None = None
            if immediate_crash:
                expected = "crashed"
            elif immediate_deleting:
                expected = "deleting"
            elif ambiguous:
                if cp_outcome == "crashed":
                    expected = "crashed"
                elif cp_outcome in ("deleting", "not_found"):
                    expected = "deleting"

            if expected == "crashed":
                with pytest.raises(SandboxStartError) as caught:
                    ws.execute_command("echo hi")
                assert caught.value.reason == START_FAILURE_CRASHED
                assert caught.value.retryable is True
                assert counts["http"] == 1
                assert counts["cp"] == (1 if ambiguous else 0)
            elif expected == "deleting":
                with pytest.raises(SandboxUnavailableError) as caught_u:
                    ws.execute_command("echo hi")
                assert caught_u.value.retryable is True
                assert counts["http"] == 1
                assert counts["cp"] == (1 if ambiguous else 0)
            else:
                resp = ws.client.get("/probe")
                assert resp.status_code == status
                assert counts["cp"] == (1 if ambiguous else 0)
                counts["cp"] = 0
                ws.client._transport._last_non_final_check = None
                res = ws.execute_command("echo hi")
                assert isinstance(res, CommandResult)
                assert not isinstance(res, InfrastructureError)
                assert counts["cp"] == (1 if ambiguous else 0)

            if expected in ("crashed", "deleting"):
                counts["http"] = 0
                counts["cp"] = 0
                expected_cls = (
                    SandboxStartError if expected == "crashed" else SandboxUnavailableError
                )
                with pytest.raises(expected_cls):
                    ws._get_secret_value("GH_TOKEN")
                assert counts["http"] == 1
                assert counts["cp"] == 0
        finally:
            ws.reset_client()


class _MidBodyErrorStream(httpx.SyncByteStream):
    """Stream that yields an initial chunk, then raises during body iteration."""

    def __init__(self, exc: Exception, chunk: bytes = b"partial") -> None:
        self._exc = exc
        self._chunk = chunk
        self.closed = False

    def __iter__(self):
        if self._chunk:
            yield self._chunk
        raise self._exc

    def close(self) -> None:
        self.closed = True


def _mid_body_transport(
    exc_cls: type[httpx.RequestError],
    *,
    status_code: int = 200,
    headers: dict[str, str] | None = None,
    chunk: bytes = b"partial",
    counter: list[int] | None = None,
) -> httpx.MockTransport:
    def _handler(request: httpx.Request) -> httpx.Response:
        if counter is not None:
            counter[0] += 1
        return httpx.Response(
            status_code,
            headers=headers or {"Content-Type": "application/json"},
            stream=_MidBodyErrorStream(exc_cls("mid-body drop", request=request), chunk=chunk),
        )

    return httpx.MockTransport(_handler)


@pytest.mark.parametrize("exc_cls", [httpx.RemoteProtocolError, httpx.ReadError])
def test_mid_body_drop_on_shared_client_and_stream_maps_to_sandbox_unavailable(
    stack, tmp_path, exc_cls
):
    """Mid-body non-timeout RequestError on regular and streaming reads raises
    SandboxUnavailableError, while ReadTimeout stays httpx.ReadTimeout."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        transport = ws.client._transport
        real_inner = transport._inner
        try:
            transport._inner = _mid_body_transport(exc_cls)
            with pytest.raises(SandboxUnavailableError) as caught:
                ws.client.get("/health")
            assert caught.value.retryable is True
            assert caught.value.sandbox_id == ws.env_id
            assert caught.value.status == exc_cls.__name__

            with pytest.raises(SandboxUnavailableError) as stream_caught:
                with ws.client.stream("GET", "/health") as resp:
                    list(resp.iter_bytes())
            assert stream_caught.value.retryable is True
            assert stream_caught.value.sandbox_id == ws.env_id
            assert stream_caught.value.status == exc_cls.__name__

            transport._inner = _mid_body_transport(httpx.ReadTimeout)
            with pytest.raises(httpx.ReadTimeout) as timeout_err:
                ws.client.get("/health")
            assert not isinstance(timeout_err.value, InfrastructureError)
            with pytest.raises(httpx.ReadTimeout) as stream_timeout_err:
                with ws.client.stream("GET", "/health") as resp:
                    list(resp.iter_bytes())
            assert not isinstance(stream_timeout_err.value, InfrastructureError)
            assert ws._infra_stack() == []
        finally:
            transport._inner = real_inner


def test_mid_body_drop_propagates_out_of_catch_all_methods(stack, tmp_path, monkeypatch):
    """Mid-body RequestError propagates as SandboxUnavailableError from
    execute_command, file_download, file_upload, _get_secret_value,
    _call_skills_api, and clone_repos."""
    monkeypatch.setattr(
        "openhands.sdk.workspace.repo._clone_single_repo",
        lambda repo, dest, token: False,
    )
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        local_src = tmp_path / "upload.txt"
        local_src.write_bytes(b"hello")
        transport = ws.client._transport
        real_inner = transport._inner
        try:
            calls = [
                lambda: ws.execute_command("echo hi"),
                lambda: ws.file_download(str(tmp_path / "work" / "u.txt"), tmp_path / "d.txt"),
                lambda: ws.file_upload(local_src, str(tmp_path / "work" / "u.txt")),
                lambda: ws._get_secret_value("GH_TOKEN"),
                lambda: ws._call_skills_api(str(tmp_path / "work")),
                lambda: ws.clone_repos(
                    [{"url": "owner/repo", "provider": "github"}],
                    target_dir=tmp_path / "repos",
                ),
            ]
            for exc_cls in (httpx.RemoteProtocolError, httpx.ReadError):
                for fn in calls:
                    count = [0]
                    transport._inner = _mid_body_transport(exc_cls, counter=count)
                    with pytest.raises(SandboxUnavailableError) as caught:
                        fn()
                    assert caught.value.retryable is True
                    assert caught.value.sandbox_id == ws.env_id
                    assert caught.value.status == exc_cls.__name__
                    assert count[0] == 1
        finally:
            transport._inner = real_inner


def test_mid_body_drop_release_runtime_suppressed_and_isolated(stack, tmp_path):
    """Mid-body drop inside release_runtime() is suppressed and does not leak
    into an enclosing _propagate_infra_error() frame or subsequent calls."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        scoped = ws.model_copy(update={"runtime_conversation_id": uuid.uuid4()})
        transport = scoped.client._transport
        real_inner = transport._inner
        try:
            transport._inner = _mid_body_transport(httpx.RemoteProtocolError)
            with scoped._propagate_infra_error():
                scoped.release_runtime()  # must not raise or record into outer frame

            # Normal calls work afterwards with clean infra stack.
            transport._inner = real_inner
            assert scoped._infra_stack() == []
            assert scoped.get_server_info()
            assert ws.execute_command("echo ok", timeout=30).stdout.strip() == "ok"
        finally:
            transport._inner = real_inner
            scoped.cleanup()


def test_mid_body_drop_remote_conversation_attaches_cause(stack, tmp_path, monkeypatch):
    """RemoteConversation.run() hitting a mid-body drop on POST /run or status
    polling wraps SandboxUnavailableError in ConversationRunError with 0 retries."""
    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "5")
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        conversation = _open_conversation(ws)
        transport = ws.client._transport
        real_inner = transport._inner
        try:
            # 1) Mid-body drop on POST /run
            count = [0]
            transport._inner = _mid_body_transport(httpx.RemoteProtocolError, counter=count)
            with pytest.raises(ConversationRunError) as run_err:
                conversation.run(blocking=True, poll_interval=0.05, timeout=5)
            assert isinstance(run_err.value.__cause__, SandboxUnavailableError)
            assert run_err.value.original_exception is run_err.value.__cause__
            assert run_err.value.__cause__.sandbox_id == ws.env_id
            assert count[0] == 1

            # 2) Mid-body drop during polling GET /api/conversations/{id}
            poll_count = [0]

            class _TriggerThenMidBodyDrop(httpx.BaseTransport):
                def handle_request(self, request: httpx.Request) -> httpx.Response:
                    if request.method == "POST" and request.url.path.endswith("/run"):
                        return httpx.Response(200, json={"status": "running"})
                    poll_count[0] += 1
                    return httpx.Response(
                        200,
                        headers={"Content-Type": "application/json"},
                        stream=_MidBodyErrorStream(
                            httpx.ReadError("mid-body poll drop", request=request)
                        ),
                    )

                def close(self) -> None:
                    real_inner.close()

            transport._inner = _TriggerThenMidBodyDrop()
            with pytest.raises(ConversationRunError) as poll_err:
                conversation.run(blocking=True, poll_interval=0.01, timeout=5)
            assert isinstance(poll_err.value.__cause__, SandboxUnavailableError)
            assert poll_err.value.original_exception is poll_err.value.__cause__
            assert poll_err.value.__cause__.sandbox_id == ws.env_id
            assert poll_count[0] == 1
        finally:
            transport._inner = real_inner
            conversation.close()


def test_model_copy_deep_resets_infra_local_and_client(stack, tmp_path):
    """model_copy(deep=True) succeeds and isolates the copy's client and infra stack."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_client = ws.client
        assert ws.execute_command("true", timeout=30).exit_code == 0

        copy = ws.model_copy(deep=True)
        assert copy._is_copy is True
        assert copy._client is None
        assert ws._client is orig_client
        assert copy._infra_stack() == []

        assert copy.execute_command("true", timeout=30).exit_code == 0
        assert copy.client is not orig_client

        copy2 = copy.model_copy(
            update={"runtime_conversation_id": uuid.uuid4()}, deep=True
        )
        assert copy2._is_copy is True
        assert copy2._client is None
        assert copy2._infra_stack() == []

        copy2.cleanup()
        copy.cleanup()


@pytest.mark.parametrize("kind,refuse", [
    ("crashed", CRASHED),
    ("deleting", _DELETING),
])
def test_clone_repos_propagates_lost_sandbox(stack, tmp_path, monkeypatch, kind, refuse):
    """clone_repos propagates SandboxStartError / SandboxUnavailableError from
    _get_secret_value instead of swallowing it into CloneResult.failed_repos."""
    monkeypatch.setattr(
        "openhands.sdk.workspace.repo._clone_single_repo",
        lambda repo, dest, token: False,
    )
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        state.refuse = refuse
        before = state.refusals
        try:
            with pytest.raises(InfrastructureError) as caught:
                ws.clone_repos(
                    [{"url": "owner/repo", "provider": "github"}],
                    target_dir=tmp_path / "repos",
                )
            _assert_lost_error(caught.value, kind, ws.env_id)
            assert state.refusals == before + 1
        finally:
            state.refuse = None


def test_nested_propagate_infra_error_and_release_runtime_boundary(stack, tmp_path, monkeypatch):
    """Nested _propagate_infra_error frames bubble InfrastructureError across
    intermediate catches, while release_runtime() acts as a suppression boundary."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        scoped = ws.model_copy(update={"runtime_conversation_id": uuid.uuid4()})
        try:
            # 1) Recorded-and-swallowed inside inner _propagate_infra_error(),
            #    then caught between inner and outer frames -> outer still raises.
            recorded_err = SandboxUnavailableError("recorded", sandbox_id=ws.env_id)
            with pytest.raises(SandboxUnavailableError) as caught_recorded:
                with ws._propagate_infra_error():
                    try:
                        with ws._propagate_infra_error():
                            ws._record_infra_error(recorded_err)
                    except InfrastructureError:
                        pass
            assert caught_recorded.value is recorded_err

            # 2) Directly raised inside inner _propagate_infra_error() and caught
            #    between inner and outer frames -> outer still raises.
            direct_err = SandboxStartError(
                "crashed", sandbox_id=ws.env_id, reason=START_FAILURE_CRASHED
            )
            with pytest.raises(SandboxStartError) as caught_direct:
                with ws._propagate_infra_error():
                    try:
                        with ws._propagate_infra_error():
                            raise direct_err
                    except InfrastructureError:
                        pass
            assert caught_direct.value is direct_err

            # 3) Suppression boundary: nested _propagate_infra_error() inside
            #    release_runtime() must not leak into an enclosing outer frame.
            def _nested_release(self) -> None:
                with self._propagate_infra_error():
                    self._record_infra_error(
                        SandboxUnavailableError("during release", sandbox_id=self.env_id)
                    )

            monkeypatch.setattr(RemoteWorkspace, "release_runtime", _nested_release)
            with scoped._propagate_infra_error():
                scoped.release_runtime()  # suppressed; outer frame does not raise

            # 4) Existing error in outer frame is preserved across release_runtime().
            outer_err = SandboxStartError(
                "outer crash", sandbox_id=scoped.env_id, reason=START_FAILURE_CRASHED
            )
            with pytest.raises(SandboxStartError) as preserved:
                with scoped._propagate_infra_error():
                    scoped._record_infra_error(outer_err)
                    scoped.release_runtime()
            assert preserved.value is outer_err

            # 5) Secondary connection drop in the same frame must not overwrite
            #    the first confirmed SandboxStartError(reason="crashed").
            first_crash = SandboxStartError(
                "first crash", sandbox_id=ws.env_id, reason=START_FAILURE_CRASHED
            )
            secondary_drop = SandboxUnavailableError("secondary drop", sandbox_id=ws.env_id)
            with pytest.raises(SandboxStartError) as first_kept:
                with ws._propagate_infra_error():
                    ws._record_infra_error(first_crash)
                    ws._record_infra_error(secondary_drop)
            assert first_kept.value is first_crash
        finally:
            monkeypatch.undo()
            scoped.cleanup()


def test_chunked_500_closes_stream_on_non_request_error(stack, tmp_path):
    """Chunked/no-Content-Length HTTP 500 closes its stream when _is_empty_body
    raises a non-RequestError exception."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        stream = _MidBodyErrorStream(RuntimeError("decoder exploded"), chunk=b"")
        transport = ws.client._transport
        real_inner = transport._inner
        try:
            transport._inner = httpx.MockTransport(
                lambda req: httpx.Response(
                    500,
                    headers={"Content-Type": "text/plain"},
                    stream=stream,
                )
            )
            with pytest.raises(RuntimeError, match="decoder exploded"):
                ws.client.get("/health")
            assert stream.closed is True
        finally:
            transport._inner = real_inner


@pytest.mark.parametrize("exc_cls", [httpx.LocalProtocolError, httpx.UnsupportedProtocol])
def test_client_protocol_errors_propagate_unwrapped(stack, tmp_path, exc_cls):
    """OH-16: Client/config protocol errors are not peer transport drops and propagate unwrapped."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        scoped = ws.model_copy(update={"runtime_conversation_id": uuid.uuid4()}, deep=True)
        ws_transport = ws.client._transport
        real_ws_inner = ws_transport._inner
        scoped_transport = scoped.client._transport
        real_scoped_inner = scoped_transport._inner
        try:
            def _raise(request: httpx.Request) -> httpx.Response:
                raise exc_cls("bad client request", request=request)

            ws_transport._inner = httpx.MockTransport(_raise)
            scoped_transport._inner = httpx.MockTransport(_raise)
            with pytest.raises(exc_cls, match="bad client request"):
                ws.client.get("/health")
            with pytest.raises(exc_cls, match="bad client request"):
                ws.execute_command("echo hi")
            with pytest.raises(exc_cls, match="bad client request"):
                scoped.release_runtime()
        finally:
            ws_transport._inner = real_ws_inner
            scoped_transport._inner = real_scoped_inner
            scoped.cleanup()


def test_release_runtime_logs_warning_on_network_drop_vs_debug_on_confirmed(
    stack, tmp_path, caplog
):
    """release_runtime logs WARNING on an unconfirmed drop and DEBUG on confirmed loss."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        scoped = ws.model_copy(update={"runtime_conversation_id": uuid.uuid4()}, deep=True)
        transport = scoped.client._transport
        real_inner = transport._inner
        try:
            transport._inner = httpx.MockTransport(
                lambda req: (_ for _ in ()).throw(
                    httpx.ConnectError("connection dropped", request=req)
                )
            )
            with caplog.at_level(logging.DEBUG, logger="ate_env_openhands.workspace"):
                scoped.release_runtime()
            warnings = [
                r for r in caplog.records
                if r.levelno == logging.WARNING and scoped.env_id in r.message
            ]
            assert len(warnings) == 1
            assert scoped.atespace in warnings[0].message

            caplog.clear()
            transport._inner = real_inner
            state.refuse = CRASHED
            with caplog.at_level(logging.DEBUG, logger="ate_env_openhands.workspace"):
                scoped.release_runtime()
            assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
            assert any(
                r.levelno == logging.DEBUG and scoped.env_id in r.message
                for r in caplog.records
            )
        finally:
            transport._inner = real_inner
            state.refuse = None
            scoped.cleanup()


class _CountingChunkStream(httpx.SyncByteStream):
    """Chunked stream that tracks pulled chunks and whether close() was called."""

    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = chunks
        self.pulled = 0
        self.closed = False

    def __iter__(self):
        for chunk in self._chunks:
            self.pulled += 1
            yield chunk

    def close(self) -> None:
        self.closed = True


def test_response_detail_caps_read_sanitizes_control_chars_and_chunked_500_streams(
    stack, tmp_path
):
    """Chunked non-empty 500 preserves the full stream via _PrefixedByteStream;
    empty chunked 500 closes the original stream on both pass-through and error paths;
    crashed 410 reads at most ~1 KiB and strips control characters."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        transport = ws.client._transport
        real_inner = transport._inner
        try:
            full_chunks = [b"first-", b"second-line\r\nforged: header", b"X" * 5000]
            state.new_status = int(EnvironmentStatus.RUNNING)
            transport._inner = httpx.MockTransport(
                lambda req: httpx.Response(
                    500,
                    headers={"Content-Type": "text/plain"},
                    stream=_CountingChunkStream(full_chunks),
                )
            )
            resp = ws.client.get("/health")
            assert resp.status_code == 500
            assert resp.content == b"".join(full_chunks)

            empty_running_stream = _CountingChunkStream([b"", b""])
            ws.client._transport._last_non_final_check = None
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.RUNNING)
            transport._inner = httpx.MockTransport(
                lambda req: httpx.Response(
                    500,
                    headers={"Content-Type": "text/plain"},
                    stream=empty_running_stream,
                )
            )
            resp = ws.client.get("/health")
            assert resp.status_code == 500
            assert resp.content == b""
            assert empty_running_stream.closed is True

            empty_crashed_stream = _CountingChunkStream([b""])
            ws.client._transport._last_non_final_check = None
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.CRASHED)
            transport._inner = httpx.MockTransport(
                lambda req: httpx.Response(
                    500,
                    headers={"Content-Type": "text/plain"},
                    stream=empty_crashed_stream,
                )
            )
            with pytest.raises(SandboxStartError):
                ws.client.get("/health")
            assert empty_crashed_stream.closed is True

            crashed_chunks = [b"err\r\nfake: log\t" + b"B" * 300] + [b"A" * 512 for _ in range(10)]
            counting = _CountingChunkStream(crashed_chunks)
            transport._inner = httpx.MockTransport(
                lambda req: httpx.Response(
                    410,
                    headers={"Content-Type": "text/plain"},
                    stream=counting,
                )
            )
            with pytest.raises(SandboxStartError) as caught:
                ws.client.get("/health")
            msg = str(caught.value)
            assert "\r" not in msg and "\n" not in msg and "\t" not in msg
            assert "err fake: log " in msg
            assert counting.pulled == 1
            # Detail text is truncated at 200 characters after "HTTP 410: ".
            detail_part = msg.split("(HTTP 410: ", 1)[1].split(");", 1)[0]
            assert len(detail_part) == 200

            # Stalled body after a short first chunk does not wait for read timeout.
            release_stall = threading.Event()

            class _StalledAfterFirstChunk(httpx.SyncByteStream):
                def __iter__(self):
                    yield b"gone"
                    release_stall.wait(timeout=5.0)

                def close(self) -> None:
                    release_stall.set()

            transport._inner = httpx.MockTransport(
                lambda req: httpx.Response(
                    410,
                    headers={"Content-Type": "text/plain"},
                    stream=_StalledAfterFirstChunk(),
                )
            )
            t0 = time.monotonic()
            with pytest.raises(SandboxStartError, match="HTTP 410: gone"):
                ws.client.get("/health")
            assert time.monotonic() - t0 < 1.0
        finally:
            transport._inner = real_inner
            transport._final_state = None
            transport._last_non_final_check = None
            state.new_status = int(EnvironmentStatus.RUNNING)
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.RUNNING)


def test_state_read_bounds_timeout_and_throttles_non_final_checks(
    stack, tmp_path, monkeypatch
):
    """OH-17: GetEnvironment respects a shorter request timeout, arms throttling after
    both failed and non-final reads, and throttles subsequent ambiguous responses."""
    import ate_env_openhands.workspace as wsmod

    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        captured_timeouts: list[float] = []
        orig_call = ws._call

        def _spy_call(coro, timeout=wsmod.CALL_TIMEOUT):
            captured_timeouts.append(timeout)
            return orig_call(coro, timeout=timeout)

        monkeypatch.setattr(ws, "_call", _spy_call)
        try:
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.RUNNING)
            state.refuse = ROUTER_503

            ws.client._transport._last_non_final_check = None
            resp = ws.client.get("/health", timeout=0.1)
            assert resp.status_code == 503
            assert captured_timeouts == [0.1]

            ws.client._transport._last_non_final_check = None
            captured_timeouts.clear()
            resp = ws.client.get("/health", timeout=10.0)
            assert resp.status_code == 503
            assert captured_timeouts == [wsmod.STATE_READ_TIMEOUT]

            # Failed ProbeEnvironment read (RPC error) arms the throttle so repeated
            # ambiguous responses do not hammer the control plane on every request.
            ws.client._transport._last_non_final_check = None
            state.probe_code = grpc.StatusCode.UNAVAILABLE
            probes_before = state.probes
            assert ws.client.get("/health").status_code == 503
            assert state.probes == probes_before + 1
            assert ws.client._transport._last_non_final_check is not None
            assert ws.client.get("/health").status_code == 503
            assert state.probes == probes_before + 1
            assert ws.execute_command("echo hi").exit_code == -1
            assert state.probes == probes_before + 1
            state.probe_code = None

            # Timed-out ProbeEnvironment read also arms the throttle so subsequent
            # ambiguous requests return immediately without blocking again.
            ws.client._transport._last_non_final_check = None
            monkeypatch.setattr(wsmod, "STATE_READ_TIMEOUT", 0.1)
            state.probe_delay = 2.0
            probes_before = state.probes
            assert ws.client.get("/health").status_code == 503
            assert state.probes == probes_before + 1
            t0 = time.monotonic()
            assert ws.client.get("/health").status_code == 503
            assert time.monotonic() - t0 < 0.5
            assert state.probes == probes_before + 1
            state.probe_delay = 0.0
            monkeypatch.setattr(wsmod, "STATE_READ_TIMEOUT", 5.0)

            # Once STATE_CHECK_INTERVAL elapses, ProbeEnvironment runs again and
            # throttles subsequent ambiguous calls after a RUNNING read.
            ws.client._transport._last_non_final_check = (
                time.monotonic() - wsmod.STATE_CHECK_INTERVAL - 1.0
            )
            probes_before = state.probes
            assert ws.client.get("/health").status_code == 503
            assert state.probes == probes_before + 1
            assert ws.client._transport._last_non_final_check is not None
            assert ws.client.get("/health").status_code == 503
            assert state.probes == probes_before + 1
            cmd_res = ws.execute_command("echo hi")
            assert cmd_res.exit_code == -1
            assert state.probes == probes_before + 1

            state.refuse = CRASHED
            with pytest.raises(SandboxStartError):
                ws.client.get("/health")
        finally:
            state.probe_delay = 0.0
            state.probe_code = None
            state.refuse = None
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.RUNNING)


def test_model_copy_concurrent_with_execute_command_is_thread_safe(stack, tmp_path):
    """model_copy() running concurrently while another thread holds an active
    _propagate_infra_error() frame preserves the active thread's infra stack."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        transport = ws.client._transport
        real_inner = transport._inner
        in_flight = threading.Event()
        proceed = threading.Event()
        thread_exc: list[BaseException] = []

        def _blocking_410(request: httpx.Request) -> httpx.Response:
            in_flight.set()
            assert proceed.wait(timeout=5)
            return httpx.Response(410, text="crashed")

        transport._inner = httpx.MockTransport(_blocking_410)

        def _worker() -> None:
            try:
                ws._get_secret_value("GH_TOKEN")
            except BaseException as exc:  # noqa: BLE001
                thread_exc.append(exc)

        t = threading.Thread(target=_worker)
        t.start()
        try:
            assert in_flight.wait(timeout=5)
            copy = ws.model_copy(deep=True)
            proceed.set()
            t.join(timeout=5)
            assert not t.is_alive()
            assert len(thread_exc) == 1
            assert isinstance(thread_exc[0], SandboxStartError)
            assert copy.execute_command("true", timeout=30).exit_code == 0
            copy.cleanup()
        finally:
            proceed.set()
            transport._inner = real_inner


def test_client_raises_if_no_httpx_transport_wrapped(stack, tmp_path, monkeypatch):
    """AteEnvWorkspace.client fails loudly if httpx internals lack transport hooks."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        copy = ws.model_copy(deep=True)
        empty_client = httpx.Client()
        orig_transport = empty_client._transport
        empty_client._transport = None
        empty_client._mounts = {}
        monkeypatch.setattr(RemoteWorkspace, "client", property(lambda self: empty_client))
        try:
            with pytest.raises(RuntimeError, match="could not install lost-sandbox transport") as err:
                _ = copy.client
            assert httpx.__version__ in str(err.value)
        finally:
            copy._client = None
            empty_client._transport = orig_transport
            empty_client.close()


@pytest.mark.parametrize(
    "final_state,exc_cls",
    [
        ("crashed", SandboxStartError),
        ("deleting", SandboxUnavailableError),
        ("deleted", SandboxUnavailableError),
    ],
)
def test_oh18_health_wait_checks_state_before_timeout(
    stack, tmp_path, monkeypatch, final_state, exc_cls
):
    """OH-18: _wait_for_health runs a final state check before raising RuntimeError
    so a sandbox lost inside the last STATE_CHECK_INTERVAL window behind a proxy
    omitting X-Env-State still surfaces as SandboxStartError / SandboxUnavailableError."""
    import ate_env_openhands.workspace as wsmod

    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_env = dict(state.envs[ws.env_id])
        orig_call = ws._call
        captured_timeouts: list[float] = []
        transitioned = False

        def _spy_call(coro, timeout=wsmod.CALL_TIMEOUT):
            nonlocal transitioned
            captured_timeouts.append(timeout)
            result = orig_call(coro, timeout=timeout)
            if not transitioned:
                transitioned = True
                if final_state == "crashed":
                    state.envs[ws.env_id]["status"] = int(EnvironmentStatus.CRASHED)
                elif final_state == "deleting":
                    state.envs[ws.env_id]["status"] = int(EnvironmentStatus.DELETING)
                else:
                    state.envs.pop(ws.env_id, None)
            return result

        monkeypatch.setattr(ws, "_call", _spy_call)
        state.envs[ws.env_id]["status"] = int(EnvironmentStatus.SUSPENDED)
        state.refuse = ROUTER_503
        gets_before = state.gets
        try:
            with pytest.raises(exc_cls) as caught:
                ws._wait_for_health(timeout=1.5)
            assert caught.value.retryable is True
            if final_state == "crashed":
                assert isinstance(caught.value, SandboxStartError)
                assert caught.value.reason == START_FAILURE_CRASHED
            assert state.gets == gets_before + 2
            assert captured_timeouts[-1] == wsmod.STATE_READ_TIMEOUT
        finally:
            monkeypatch.undo()
            state.refuse = None
            state.envs[ws.env_id] = dict(orig_env)


def _make_ssl_error(reason: str | None) -> ssl.SSLError:
    if reason is None:
        return ssl.SSLCertVerificationError(1, "certificate verify failed")
    err = ssl.SSLError(1, f"[SSL: {reason}] tls failed")
    err.reason = reason
    return err


@pytest.mark.parametrize(
    "httpx_cls,ssl_reason",
    [
        (httpx.ConnectError, None),
        (httpx.ConnectError, "WRONG_VERSION_NUMBER"),
        (httpx.ReadError, "TLSV13_ALERT_CERTIFICATE_REQUIRED"),
        (httpx.ReadError, "SSLV3_ALERT_CERTIFICATE_EXPIRED"),
    ],
)
def test_oh24_fatal_tls_errors_propagate_unwrapped_on_shared_client(
    stack, tmp_path, httpx_cls, ssl_reason
):
    """OH-16 / OH-24: Fatal TLS handshake and certificate errors propagate unwrapped across
    ws.client, execute_command, release_runtime, mid-body streams, and chunked 500
    body peeks instead of becoming retryable SandboxUnavailableError."""
    import ate_env_openhands.workspace as wsmod

    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        scoped = ws.model_copy(update={"runtime_conversation_id": uuid.uuid4()}, deep=True)
        ws_transport = ws.client._transport
        real_ws_inner = ws_transport._inner
        scoped_transport = scoped.client._transport
        real_scoped_inner = scoped_transport._inner
        try:
            def _make_tls_exc(request: httpx.Request) -> httpx.RequestError:
                err = httpx_cls("tls failed", request=request)
                err.__cause__ = _make_ssl_error(ssl_reason)
                return err

            def _raise_tls(request: httpx.Request) -> httpx.Response:
                raise _make_tls_exc(request)

            # 1) Direct transport error during handle_request
            ws_transport._inner = httpx.MockTransport(_raise_tls)
            scoped_transport._inner = httpx.MockTransport(_raise_tls)
            for fn in (
                lambda: ws.client.get("/health"),
                lambda: ws.execute_command("echo hi"),
                lambda: scoped.release_runtime(),
            ):
                with pytest.raises(httpx_cls) as caught:
                    fn()
                assert not isinstance(caught.value, InfrastructureError)
                assert wsmod._tls_failed(caught.value)

            # 2) Mid-body TLS alert on _LostSandboxStream.__iter__
            mid_stream: list[_MidBodyErrorStream] = []

            def _mid_body_tls(request: httpx.Request) -> httpx.Response:
                stream = _MidBodyErrorStream(_make_tls_exc(request), chunk=b"partial")
                mid_stream.append(stream)
                return httpx.Response(200, headers={"Content-Type": "text/plain"}, stream=stream)

            ws_transport._inner = httpx.MockTransport(_mid_body_tls)
            with pytest.raises(httpx_cls) as mid_caught:
                ws.client.get("/health")
            assert not isinstance(mid_caught.value, InfrastructureError)
            assert wsmod._tls_failed(mid_caught.value)

            # 3) Chunked 500 peek closes the response stream before re-raising
            peek_stream: list[_MidBodyErrorStream] = []

            def _chunked_500_tls(request: httpx.Request) -> httpx.Response:
                stream = _MidBodyErrorStream(_make_tls_exc(request), chunk=b"")
                peek_stream.append(stream)
                return httpx.Response(500, headers={"Content-Type": "text/plain"}, stream=stream)

            ws_transport._inner = httpx.MockTransport(_chunked_500_tls)
            with pytest.raises(httpx_cls) as peek_caught:
                ws.client.get("/health")
            assert not isinstance(peek_caught.value, InfrastructureError)
            assert wsmod._tls_failed(peek_caught.value)
            assert peek_stream[0].closed is True

            # 4) Non-fatal SSL EOF (peer dropped connection) still maps to SandboxUnavailableError
            def _raise_eof(request: httpx.Request) -> httpx.Response:
                err = httpx.ReadError("eof", request=request)
                err.__cause__ = ssl.SSLEOFError(8, "EOF occurred in violation of protocol")
                raise err

            ws_transport._inner = httpx.MockTransport(_raise_eof)
            with pytest.raises(SandboxUnavailableError) as eof_caught:
                ws.client.get("/health")
            assert eof_caught.value.retryable is True
        finally:
            ws_transport._inner = real_ws_inner
            scoped_transport._inner = real_scoped_inner
            scoped.cleanup()


def test_response_detail_and_health_wait_redact_capability_and_mounts_are_wrapped(
    stack, tmp_path
):
    """Error details from both shared client and _wait_for_health redact port capabilities,
    and mounted httpx transports in _mounts are wrapped with _LostSandboxTransport."""
    api_url, state = stack
    state.api_token = "api-secret"
    try:
        with make(api_url, state, tmp_path, api_token="api-secret") as ws:
            capability = _capability_of(ws)
            basic = base64.b64encode(f"ate-env-capability:{capability}".encode()).decode()
            leaking_body = (
                f"proxy error at http://ate-env-capability:{capability}@127.0.0.1:7777/x "
                f"Authorization: Basic {basic}"
            )
            state.refuse = (410, leaking_body, {"X-Env-State": "CRASHED"})
            try:
                with pytest.raises(SandboxStartError) as client_err:
                    ws.client.get("/health")
                client_msg = str(client_err.value)
                assert capability not in client_msg
                assert basic not in client_msg
                assert "ate-env-capability:***@" in client_msg
                assert "Basic ***" in client_msg

                with pytest.raises(SandboxStartError) as health_err:
                    ws._wait_for_health(timeout=5)
                health_msg = str(health_err.value)
                assert capability not in health_msg
                assert basic not in health_msg
                assert "ate-env-capability:***@" in health_msg
                assert "Basic ***" in health_msg
            finally:
                state.refuse = None

            # Split-chunk capability URLs (split before '@' or mid-secret) stay redacted.
            ws_transport = ws.client._transport
            real_inner = ws_transport._inner
            try:
                split_cases = [
                    (
                        [
                            f"proxy error http://ate-env-capability:{capability}".encode(),
                            b"@127.0.0.1:7777/x",
                        ],
                        capability,
                    ),
                    (
                        [
                            f"proxy error http://ate-env-capability:{capability[:12]}".encode(),
                            f"{capability[12:]}@127.0.0.1:7777/x".encode(),
                        ],
                        capability[:12],
                    ),
                ]
                for chunks, secret_fragment in split_cases:
                    ws_transport._inner = httpx.MockTransport(
                        lambda req, c=chunks: httpx.Response(
                            410,
                            headers={"Content-Type": "text/plain"},
                            stream=_CountingChunkStream(c),
                        )
                    )
                    with pytest.raises(SandboxStartError) as split_err:
                        ws.client.get("/health")
                    split_msg = str(split_err.value)
                    assert secret_fragment not in split_msg
                    assert "ate-env-capability:***" in split_msg
            finally:
                ws_transport._inner = real_inner

            # Mounted httpx transports (_mounts) are also wrapped on ws.client.
            mounted_copy = ws.model_copy(deep=True)
            mounted_copy._client = httpx.Client(
                base_url=mounted_copy._rest_host,
                mounts={"http://": httpx.MockTransport(lambda req: httpx.Response(410, text="gone"))},
                trust_env=False,
            )
            try:
                with pytest.raises(SandboxStartError) as mount_err:
                    mounted_copy.client.get("/health")
                assert mount_err.value.reason == START_FAILURE_CRASHED
            finally:
                mounted_copy.cleanup()
    finally:
        state.api_token = None


def test_oh17_concurrent_state_reads_share_one_rpc(stack, tmp_path, monkeypatch):
    """OH-17: Concurrent ambiguous responses share one in-flight GetEnvironment RPC
    across CRASHED, RUNNING, and stalled/failed control-plane reads."""
    import ate_env_openhands.workspace as wsmod

    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_env = dict(state.envs[ws.env_id])
        transport = ws.client._transport
        real_inner = transport._inner
        workers = 20
        try:
            transport._inner = httpx.MockTransport(
                lambda req: httpx.Response(
                    503,
                    headers={"Content-Type": "text/plain"},
                    content=b"actor unavailable",
                )
            )

            # 1) CRASHED: 20 concurrent calls issue 1 RPC and all raise SandboxStartError.
            transport._final_state = None
            transport._last_non_final_check = None
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.CRASHED)
            state.probe_delay = 0.05
            probes_before = state.probes
            barrier = threading.Barrier(workers)

            def _call_crashed() -> type[BaseException]:
                barrier.wait(timeout=5)
                try:
                    ws.client.get("/health")
                except BaseException as exc:  # noqa: BLE001
                    return type(exc)
                return type(None)

            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
                results = list(pool.map(lambda _: _call_crashed(), range(workers)))
            assert results == [SandboxStartError] * workers
            assert state.probes == probes_before + 1

            # 2) RUNNING: 20 concurrent calls issue 1 RPC and all pass through 503.
            transport._final_state = None
            transport._last_non_final_check = None
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.RUNNING)
            probes_before = state.probes
            barrier = threading.Barrier(workers)

            def _call_passthrough() -> int:
                barrier.wait(timeout=5)
                return ws.client.get("/health").status_code

            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
                statuses = list(pool.map(lambda _: _call_passthrough(), range(workers)))
            assert statuses == [503] * workers
            assert state.probes == probes_before + 1

            # 3) Stalled ProbeEnvironment: 20 concurrent calls share 1 bounded RPC.
            transport._final_state = None
            transport._last_non_final_check = None
            monkeypatch.setattr(wsmod, "STATE_READ_TIMEOUT", 0.15)
            state.probe_delay = 2.0
            probes_before = state.probes
            barrier = threading.Barrier(workers)
            t0 = time.monotonic()
            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
                stalled_statuses = list(pool.map(lambda _: _call_passthrough(), range(workers)))
            assert time.monotonic() - t0 < 1.5
            assert stalled_statuses == [503] * workers
            assert state.probes == probes_before + 1
        finally:
            transport._inner = real_inner
            transport._final_state = None
            transport._last_non_final_check = None
            state.probe_delay = 0.0
            state.envs[ws.env_id] = dict(orig_env)


def test_oh17_short_timeout_leader_does_not_poison_long_waiters(stack, tmp_path, monkeypatch):
    """OH-17: A short-timeout _read_state leader that times out does not arm the 5 s
    throttle, a concurrent longer-timeout waiter retries once using its remaining
    budget, an equal-budget waiter does not retry, and a short caller's non-timeout
    RPC failure still arms the throttle."""
    import ate_env_openhands.workspace as wsmod

    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_env = dict(state.envs[ws.env_id])
        transport = ws.client._transport
        real_inner = transport._inner
        orig_call = ws._call
        leader_started = threading.Event()
        captured_timeouts: list[float] = []

        def _spy_call(coro, timeout=wsmod.CALL_TIMEOUT):
            captured_timeouts.append(timeout)
            leader_started.set()
            return orig_call(coro, timeout=timeout)

        monkeypatch.setattr(ws, "_call", _spy_call)
        try:
            transport._inner = httpx.MockTransport(
                lambda req: httpx.Response(
                    503,
                    headers={"Content-Type": "text/plain"},
                    content=b"actor unavailable",
                )
            )
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.CRASHED)
            state.probe_delay = 0.25

            # 1) Concurrent race: 100 ms leader times out; 1.0 s waiter retries using
            #    only its remaining budget (< 1.0 s) and classifies CRASHED.
            transport._final_state = None
            transport._last_non_final_check = None
            captured_timeouts.clear()
            leader_started.clear()
            probes_before = state.probes

            def _short_caller() -> int:
                return ws.client.get("/health", timeout=0.1).status_code

            def _long_waiter() -> BaseException | None:
                assert leader_started.wait(timeout=5.0)
                try:
                    ws.client.get("/health", timeout=1.0)
                except BaseException as exc:  # noqa: BLE001
                    return exc
                return None

            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                f_short = pool.submit(_short_caller)
                f_long = pool.submit(_long_waiter)
                assert f_short.result(timeout=5.0) == 503
                long_exc = f_long.result(timeout=5.0)
            assert isinstance(long_exc, SandboxStartError)
            assert long_exc.reason == START_FAILURE_CRASHED
            assert state.probes == probes_before + 2
            assert len(captured_timeouts) == 2
            assert captured_timeouts[0] == 0.1
            assert 0.0 < captured_timeouts[1] < 0.95

            # 2) Equal-budget concurrent race: second 80 ms waiter does not retry.
            transport._final_state = None
            transport._last_non_final_check = None
            captured_timeouts.clear()
            leader_started.clear()
            probes_before = state.probes

            def _equal_leader() -> int:
                return ws.client.get("/health", timeout=0.08).status_code

            def _equal_waiter() -> int:
                assert leader_started.wait(timeout=5.0)
                return ws.client.get("/health", timeout=0.08).status_code

            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                f_l = pool.submit(_equal_leader)
                f_w = pool.submit(_equal_waiter)
                assert f_l.result(timeout=5.0) == 503
                assert f_w.result(timeout=5.0) == 503
            assert state.probes == probes_before + 1

            # 3) Sequential: 50 ms caller times out without arming throttle; next 5 s call sees CRASHED.
            transport._final_state = None
            transport._last_non_final_check = None
            probes_before = state.probes
            assert ws.client.get("/health", timeout=0.05).status_code == 503
            assert transport._last_non_final_check is None
            with pytest.raises(SandboxStartError) as seq_err:
                ws.client.get("/health", timeout=5.0)
            assert seq_err.value.reason == START_FAILURE_CRASHED
            assert state.probes == probes_before + 2

            # 3b) Direct gRPC DEADLINE_EXCEEDED on a short caller also leaves the throttle off.
            transport._final_state = None
            transport._last_non_final_check = None
            state.probe_delay = 0.0
            state.probe_code = grpc.StatusCode.DEADLINE_EXCEEDED
            probes_before = state.probes
            assert ws.client.get("/health", timeout=0.05).status_code == 503
            assert transport._last_non_final_check is None
            assert state.probes == probes_before + 1
            state.probe_code = None

            # 4) Non-timeout RPC error (UNAVAILABLE) on a short caller DOES arm the throttle.
            transport._final_state = None
            transport._last_non_final_check = None
            state.probe_delay = 0.0
            state.probe_code = grpc.StatusCode.UNAVAILABLE
            probes_before = state.probes
            for _ in range(3):
                assert ws.client.get("/health", timeout=0.05).status_code == 503
            assert transport._last_non_final_check is not None
            assert state.probes == probes_before + 1
        finally:
            monkeypatch.undo()
            transport._inner = real_inner
            transport._final_state = None
            transport._last_non_final_check = None
            state.probe_delay = 0.0
            state.probe_code = None
            state.envs[ws.env_id] = dict(orig_env)


# -- liveness probe and identity (OH-28 to OH-30) ------------------------------


def test_oh28_alive_needs_probe_and_health(stack, tmp_path):
    """OH-28: alive requires both Client.probe (5 s deadline) and /health to succeed,
    and wakes a suspended workspace via /health."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        state.probe_deadlines.clear()
        probes_before = state.probes
        received_before = len(state.received)
        assert ws.alive is True
        assert state.probes == probes_before + 1
        assert len(state.received) == received_before + 1
        assert state.received[-1]["path"].endswith("/health")
        dl = state.probe_deadlines[-1]
        assert dl is not None and 4.0 < dl <= 5.5

        # Healthy probe + failing /health -> False.
        state.refuse = (503, "agent-server down")
        try:
            probes_before = state.probes
            received_before = len(state.received)
            assert ws.alive is False
            assert state.probes == probes_before + 1
            assert len(state.received) == received_before + 1
        finally:
            state.refuse = None

        # Healthy probe + dropped /health connection -> False.
        state.drop_connection = True
        try:
            assert ws.alive is False
        finally:
            state.drop_connection = False

        # Suspended workspace passes the probe and /health wakes it.
        ws.pause()
        wakes_before = state.wakes
        probes_before = state.probes
        received_before = len(state.received)
        assert ws.alive is True
        assert state.probes == probes_before + 1
        assert len(state.received) == received_before + 1
        assert state.wakes == wakes_before + 1

        # Other non-final states and GUEST_PROBE_UNSPECIFIED also pass the probe to /health.
        orig_env = dict(state.envs[ws.env_id])
        try:
            for st_val, guest_val in (
                (int(EnvironmentStatus.PAUSED), env_pb2.GUEST_PROBE_NOT_PROBED),
                (int(EnvironmentStatus.RESUMING), env_pb2.GUEST_PROBE_NOT_PROBED),
                (int(EnvironmentStatus.SUSPENDING), env_pb2.GUEST_PROBE_NOT_PROBED),
                (int(EnvironmentStatus.UNSPECIFIED), env_pb2.GUEST_PROBE_NOT_PROBED),
                (int(EnvironmentStatus.RUNNING), env_pb2.GUEST_PROBE_UNSPECIFIED),
            ):
                state.envs[ws.env_id]["status"] = st_val
                state.envs[ws.env_id]["guest_probe"] = guest_val
                assert ws.alive is True
        finally:
            state.envs[ws.env_id] = orig_env


def test_oh28_alive_false_skips_health(stack, tmp_path):
    """OH-28: alive returns False without sending /health on CRASHED, DELETING,
    NotFound, or GUEST_PROBE_UNREACHABLE."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_env = dict(state.envs[ws.env_id])
        try:
            for label, mutate in (
                ("crashed", lambda e: e.update(status=int(EnvironmentStatus.CRASHED))),
                ("deleting", lambda e: e.update(status=int(EnvironmentStatus.DELETING))),
                (
                    "unreachable",
                    lambda e: e.update(
                        status=int(EnvironmentStatus.RUNNING),
                        guest_probe=env_pb2.GUEST_PROBE_UNREACHABLE,
                    ),
                ),
            ):
                state.envs[ws.env_id] = dict(orig_env)
                mutate(state.envs[ws.env_id])
                probes_before = state.probes
                received_before = len(state.received)
                assert ws.alive is False, label
                assert state.probes == probes_before + 1, label
                assert len(state.received) == received_before, f"{label} must skip /health"

            # NotFound also skips /health.
            state.envs.pop(ws.env_id)
            probes_before = state.probes
            received_before = len(state.received)
            assert ws.alive is False
            assert state.probes == probes_before + 1
            assert len(state.received) == received_before
        finally:
            state.envs[ws.env_id] = orig_env


def test_oh28_alive_false_on_identity_change(stack, tmp_path):
    """OH-28: alive returns False without /health when uid or guest_boot_id differs
    from the kept identity, and ignores empty uid/guest_boot_id (AE-29)."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_env = dict(state.envs[ws.env_id])
        try:
            # Replaced (uid changed) -> False, no /health.
            state.envs[ws.env_id]["uid"] = "uid-replaced"
            received_before = len(state.received)
            assert ws.alive is False
            assert len(state.received) == received_before

            # Restarted (same uid, guest_boot_id changed) -> False, no /health.
            state.envs[ws.env_id] = dict(orig_env)
            state.envs[ws.env_id]["guest_boot_id"] = "deadbeef" * 4
            received_before = len(state.received)
            assert ws.alive is False
            assert len(state.received) == received_before

            # Empty uid or guest_boot_id on the response is not compared (AE-29).
            state.envs[ws.env_id] = dict(orig_env)
            state.envs[ws.env_id]["uid"] = ""
            assert ws.alive is True
            state.envs[ws.env_id]["uid"] = orig_env["uid"]
            state.envs[ws.env_id]["guest_boot_id"] = ""
            assert ws.alive is True

            # With uid kept and no guest_boot_id yet, record guest_boot_id only when
            # uid matches the kept one: neither a mismatched uid nor an empty uid may
            # populate it (OH-29, AE-29).
            ws._guest_boot_id = ""
            state.envs[ws.env_id] = dict(orig_env)
            state.envs[ws.env_id]["uid"] = "uid-replaced"
            state.envs[ws.env_id]["guest_boot_id"] = "12345678" * 4
            assert ws.alive is False
            assert ws._guest_boot_id == ""

            state.envs[ws.env_id]["uid"] = ""
            state.envs[ws.env_id]["guest_boot_id"] = "87654321" * 4
            assert ws.alive is True
            assert ws._guest_boot_id == ""

            state.envs[ws.env_id]["uid"] = orig_env["uid"]
            state.envs[ws.env_id]["guest_boot_id"] = orig_env["guest_boot_id"]
            assert ws.alive is True
            assert ws._guest_boot_id == orig_env["guest_boot_id"]
        finally:
            state.envs[ws.env_id] = orig_env
            ws._uid = orig_env["uid"]
            ws._guest_boot_id = orig_env["guest_boot_id"]


def test_oh28_alive_false_on_probe_error(stack, tmp_path, monkeypatch):
    """OH-28: alive returns False without /health when Client.probe fails with a
    client error or times out."""
    import ate_env_openhands.workspace as wsmod

    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        try:
            for code in (
                grpc.StatusCode.UNAVAILABLE,
                grpc.StatusCode.DEADLINE_EXCEEDED,
                grpc.StatusCode.INTERNAL,
                grpc.StatusCode.PERMISSION_DENIED,
                grpc.StatusCode.INVALID_ARGUMENT,
            ):
                state.probe_code = code
                probes_before = state.probes
                received_before = len(state.received)
                assert ws.alive is False
                assert state.probes == probes_before + 1
                assert len(state.received) == received_before
            state.probe_code = None

            # Timeout past ALIVE_PROBE_TIMEOUT -> False without /health.
            monkeypatch.setattr(wsmod, "ALIVE_PROBE_TIMEOUT", 0.15)
            state.probe_delay = 2.0
            received_before = len(state.received)
            t0 = time.monotonic()
            assert ws.alive is False
            assert time.monotonic() - t0 < 1.5
            assert len(state.received) == received_before

            # Direct local TimeoutError (distinct from gRPC DEADLINE_EXCEEDED) -> False without /health.
            state.probe_delay = 0.0
            received_before = len(state.received)

            def _raise_timeout(coro, timeout=wsmod.CALL_TIMEOUT):
                coro.close()
                raise TimeoutError("timed out")

            with pytest.MonkeyPatch.context() as mp:
                mp.setattr(ws, "_call", _raise_timeout)
                assert ws.alive is False
            assert len(state.received) == received_before

            # Calling alive on the shared loop thread raises RuntimeError (OH-28)
            # without leaving the Client.probe coroutine unawaited.

            async def _read_alive() -> bool:
                return ws.alive

            with warnings.catch_warnings(record=True) as caught_warnings:
                warnings.simplefilter("always", RuntimeWarning)
                with pytest.raises(RuntimeError):
                    wsmod._runtime.submit(_read_alive()).result(timeout=5.0)
                gc.collect()
            runtime_warnings = [
                w for w in caught_warnings if issubclass(w.category, RuntimeWarning)
            ]
            assert runtime_warnings == []
        finally:
            state.probe_code = None
            state.probe_delay = 0.0


def test_oh28_alive_unimplemented_uses_health(stack, tmp_path):
    """OH-28: when the server answers Unimplemented to ProbeEnvironment, alive
    returns the /health answer alone."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        state.probe_unimplemented = True
        try:
            probes_before = state.probes
            received_before = len(state.received)
            assert ws.alive is True
            assert state.probes == probes_before + 1
            assert len(state.received) == received_before + 1

            state.refuse = (503, "unhealthy")
            assert ws.alive is False
            state.refuse = None
        finally:
            state.probe_unimplemented = False
            state.refuse = None


def test_oh29_start_records_identity(stack, tmp_path):
    """OH-29: after its first health wait succeeds, the workspace probes once with
    a 10 s deadline to record the first uid and first non-empty guest_boot_id."""
    api_url, state = stack
    state.probe_deadlines.clear()
    with make(api_url, state, tmp_path) as ws:
        assert state.probes == 1
        dl = state.probe_deadlines[-1]
        assert dl is not None and 9.0 < dl <= 10.5
        assert ws._uid == state.envs[ws.env_id]["uid"]
        assert ws._guest_boot_id == state.envs[ws.env_id]["guest_boot_id"]
        assert ws._uid and ws._guest_boot_id

        # Attach also probes once with a 10 s deadline after its first health wait.
        probes_before = state.probes
        state.probe_deadlines.clear()
        with AteEnvWorkspace(
            env_id=ws.env_id,
            api_url=api_url,
            proxy_url=state.proxy_url,
            api_key=SESSION_KEY,
            working_dir=str(tmp_path / "work"),
            health_check_timeout=15,
        ) as attached:
            assert state.probes == probes_before + 1
            dl_attach = state.probe_deadlines[-1]
            assert dl_attach is not None and 9.0 < dl_attach <= 10.5
            assert attached._uid == ws._uid
            assert attached._guest_boot_id == ws._guest_boot_id

            # If start probe saw an empty guest_boot_id (e.g. older guest), the first
            # later probe returning a non-empty guest_boot_id records it.
            orig_boot = state.envs[ws.env_id]["guest_boot_id"]
            state.envs[ws.env_id]["guest_boot_id"] = ""
            try:
                with AteEnvWorkspace(
                    env_id=ws.env_id,
                    api_url=api_url,
                    proxy_url=state.proxy_url,
                    api_key=SESSION_KEY,
                    working_dir=str(tmp_path / "work"),
                    health_check_timeout=15,
                ) as partial:
                    assert partial._uid == ws._uid
                    assert partial._guest_boot_id == ""
                    state.envs[ws.env_id]["guest_boot_id"] = orig_boot
                    assert partial.alive is True
                    assert partial._guest_boot_id == orig_boot
                    state.envs[ws.env_id]["guest_boot_id"] = "feedface" * 4
                    assert partial.alive is False
            finally:
                state.envs[ws.env_id]["guest_boot_id"] = orig_boot


def test_oh29_start_ignores_probe_failure(stack, tmp_path):
    """OH-29: a start probe failure does not fail construction, and the first later
    probe records uid and guest_boot_id."""
    api_url, state = stack
    for mode in ("error", "unimplemented"):
        if mode == "error":
            state.probe_code = grpc.StatusCode.UNAVAILABLE
        else:
            state.probe_unimplemented = True
        try:
            with make(api_url, state, tmp_path) as ws:
                assert ws._uid == ""
                assert ws._guest_boot_id == ""

                # Recover the server: first later probe via alive records identity.
                state.probe_code = None
                state.probe_unimplemented = False
                assert ws.alive is True
                assert ws._uid == state.envs[ws.env_id]["uid"]
                assert ws._guest_boot_id == state.envs[ws.env_id]["guest_boot_id"]

                # Subsequent identity change is now detected.
                orig_boot = state.envs[ws.env_id]["guest_boot_id"]
                state.envs[ws.env_id]["guest_boot_id"] = "cafebabe" * 4
                try:
                    assert ws.alive is False
                finally:
                    state.envs[ws.env_id]["guest_boot_id"] = orig_boot
        finally:
            state.probe_code = None
            state.probe_unimplemented = False

    # Also verify that an OH-30 ambiguous-response probe records identity when start probe failed.
    state.probe_code = grpc.StatusCode.UNAVAILABLE
    try:
        with make(api_url, state, tmp_path) as ws:
            assert ws._uid == "" and ws._guest_boot_id == ""
            state.probe_code = None
            state.refuse = ROUTER_503
            try:
                assert ws.client.get("/health").status_code == 503
                assert ws._uid == state.envs[ws.env_id]["uid"]
                assert ws._guest_boot_id == state.envs[ws.env_id]["guest_boot_id"]
            finally:
                state.refuse = None
    finally:
        state.probe_code = None


def test_oh29_copy_keeps_identity(stack, tmp_path):
    """OH-29: shallow and deep model_copy() copies preserve the workspace's kept
    uid and guest_boot_id."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_env = dict(state.envs[ws.env_id])
        shallow = ws.model_copy()
        deep = ws.model_copy(update={"runtime_conversation_id": uuid.uuid4()}, deep=True)
        try:
            for copy in (shallow, deep):
                assert copy._uid == ws._uid and copy._uid == orig_env["uid"]
                assert (
                    copy._guest_boot_id == ws._guest_boot_id
                    and copy._guest_boot_id == orig_env["guest_boot_id"]
                )
                assert copy.alive is True

            # Replaced uid detected on both shallow and deep copies without /health.
            state.envs[ws.env_id]["uid"] = "uid-other"
            received_before = len(state.received)
            assert shallow.alive is False
            assert deep.alive is False
            assert len(state.received) == received_before

            # Restarted guest_boot_id detected on both alive and OH-30 probe of a deep copy.
            state.envs[ws.env_id] = dict(orig_env)
            state.envs[ws.env_id]["guest_boot_id"] = "11223344" * 4
            assert shallow.alive is False
            assert deep.alive is False
            state.refuse = ROUTER_503
            with pytest.raises(SandboxLostError) as lost:
                deep.client.get("/health")
            assert lost.value.reason == "restarted"
        finally:
            state.refuse = None
            state.envs[ws.env_id] = orig_env
            shallow.cleanup()
            deep.cleanup()


def test_oh29_resume_keeps_identity(stack, tmp_path):
    """OH-29: resume() does not probe or re-record identity, so a cold boot on
    resume shows as False in alive."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_uid = ws._uid
        orig_boot = ws._guest_boot_id
        assert orig_uid and orig_boot

        # Warm resume (same guest_boot_id): resume sends no probe, alive stays True.
        ws.pause()
        probes_before = state.probes
        ws.resume()
        assert state.probes == probes_before
        assert ws._uid == orig_uid and ws._guest_boot_id == orig_boot
        assert ws.alive is True

        # Cold boot on resume (new guest_boot_id, same uid): resume sends no probe
        # and keeps the original identity, so alive returns False without /health.
        ws.pause()
        state.envs[ws.env_id]["guest_boot_id"] = "99887766" * 4
        try:
            probes_before = state.probes
            ws.resume()
            assert state.probes == probes_before
            assert ws._guest_boot_id == orig_boot
            received_before = len(state.received)
            assert ws.alive is False
            assert len(state.received) == received_before
        finally:
            state.envs[ws.env_id]["guest_boot_id"] = orig_boot


def test_oh30_dead_guest_behind_running_raises_lost(stack, tmp_path):
    """OH-30: on ambiguous OH-17 responses, RUNNING with GUEST_PROBE_UNREACHABLE
    raises SandboxLostError(reason='unreachable') across workspace calls."""
    import ate_env_openhands.workspace as wsmod

    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_env = dict(state.envs[ws.env_id])
        scoped = ws.model_copy(update={"runtime_conversation_id": uuid.uuid4()}, deep=True)
        ambiguous = [
            (404, "no actor", {"Content-Type": "text/plain"}),
            (502, "bad gateway", {"Content-Type": "text/plain"}),
            (503, "actor unavailable", {"Content-Type": "text/plain"}),
            (504, "gateway timeout", {"Content-Type": "text/plain"}),
            (500, "", {}),
        ]
        try:
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.RUNNING)
            state.envs[ws.env_id]["guest_probe"] = env_pb2.GUEST_PROBE_UNREACHABLE
            for refuse in ambiguous:
                ws.client._transport._final_state = None
                ws.client._transport._last_non_final_check = None
                state.probe_deadlines.clear()
                state.refuse = refuse
                with pytest.raises(SandboxLostError) as caught:
                    ws.execute_command("echo hi")
                assert caught.value.reason == "unreachable"
                assert caught.value.retryable is True
                assert caught.value.sandbox_id == ws.env_id
                assert caught.value.crash_reason == ""
                assert caught.value.status == f"HTTP {refuse[0]}"
                assert ws.client._transport._final_state == "unreachable"
                dl = state.probe_deadlines[-1]
                assert dl is not None and 4.0 < dl <= wsmod.STATE_READ_TIMEOUT + 0.5

            # Propagates out of _get_secret_value and is suppressed by release_runtime.
            state.refuse = ROUTER_503
            with pytest.raises(SandboxLostError) as sec_err:
                ws._get_secret_value("GH_TOKEN")
            assert sec_err.value.reason == "unreachable"
            scoped.release_runtime()  # must not raise

            # Cached "unreachable" stays sticky on the transport even if the guest
            # recovers, while alive can return True again.
            state.envs[ws.env_id]["guest_probe"] = env_pb2.GUEST_PROBE_REACHABLE
            state.refuse = None
            assert ws.alive is True
            probes_before = state.probes
            state.refuse = ROUTER_503
            with pytest.raises(SandboxLostError) as cached:
                ws.client.get("/health")
            assert cached.value.reason == "unreachable"
            assert state.probes == probes_before
        finally:
            state.refuse = None
            state.envs[ws.env_id] = orig_env
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None
            scoped.cleanup()


def test_oh30_replaced_or_restarted_raises_lost(stack, tmp_path):
    """OH-30: on ambiguous OH-17 responses, a changed uid raises
    SandboxLostError(reason='replaced') and a changed guest_boot_id raises
    SandboxLostError(reason='restarted'), with replaced taking precedence."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_env = dict(state.envs[ws.env_id])
        try:
            state.refuse = ROUTER_503

            # 1) Changed uid and changed guest_boot_id with a reachable guest ->
            #    "replaced" (both values are returned by the probe; uid beats boot ID).
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None
            state.envs[ws.env_id]["uid"] = "uid-new"
            state.envs[ws.env_id]["guest_boot_id"] = "abcd1234" * 4
            state.envs[ws.env_id]["guest_probe"] = env_pb2.GUEST_PROBE_REACHABLE
            with pytest.raises(SandboxLostError) as rep:
                ws.execute_command("echo hi")
            assert rep.value.reason == "replaced"
            assert rep.value.retryable is True
            assert rep.value.sandbox_id == ws.env_id
            assert rep.value.crash_reason == ""
            assert rep.value.status == "HTTP 503"
            assert ws.client._transport._final_state == "replaced"

            # 1b) Changed uid with an unreachable guest -> "replaced".
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None
            state.envs[ws.env_id]["uid"] = "uid-new-2"
            state.envs[ws.env_id]["guest_boot_id"] = "abcd5678" * 4
            state.envs[ws.env_id]["guest_probe"] = env_pb2.GUEST_PROBE_UNREACHABLE
            with pytest.raises(SandboxLostError) as rep_unreach:
                ws.execute_command("echo hi")
            assert rep_unreach.value.reason == "replaced"
            assert ws.client._transport._final_state == "replaced"

            # 2) Same uid, changed guest_boot_id -> "restarted".
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None
            state.envs[ws.env_id] = dict(orig_env)
            state.envs[ws.env_id]["guest_boot_id"] = "dcba4321" * 4
            with pytest.raises(SandboxLostError) as rst:
                ws.execute_command("echo hi")
            assert rst.value.reason == "restarted"
            assert rst.value.retryable is True
            assert rst.value.sandbox_id == ws.env_id
            assert rst.value.crash_reason == ""
            assert rst.value.status == "HTTP 503"
            assert ws.client._transport._final_state == "restarted"
        finally:
            state.refuse = None
            state.envs[ws.env_id] = orig_env
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None


def test_oh30_crashed_and_deleting_win_over_identity(stack, tmp_path, monkeypatch):
    """OH-30: CRASHED, DELETING, and NotFound take precedence over uid/boot_id
    mismatch and keep their OH-17 error types."""
    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_env = dict(state.envs[ws.env_id])
        try:
            state.refuse = ROUTER_503

            # 1) CRASHED with a different uid -> SandboxStartError(reason="crashed"), not SandboxLostError.
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.CRASHED)
            state.envs[ws.env_id]["uid"] = "uid-replacement"
            with pytest.raises(SandboxStartError) as crashed:
                ws.execute_command("echo hi")
            assert crashed.value.reason == START_FAILURE_CRASHED
            assert not isinstance(crashed.value, SandboxLostError)

            # 2) DELETING with a different uid -> plain SandboxUnavailableError, not SandboxLostError.
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.DELETING)
            state.envs[ws.env_id]["uid"] = "uid-replacement"
            with pytest.raises(SandboxUnavailableError) as deleting:
                ws.execute_command("echo hi")
            assert type(deleting.value) is SandboxUnavailableError

            # 3) NotFound -> plain SandboxUnavailableError, not SandboxLostError.
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None
            state.envs.pop(ws.env_id)
            with pytest.raises(SandboxUnavailableError) as missing:
                ws.execute_command("echo hi")
            assert type(missing.value) is SandboxUnavailableError

            # 4) CRASHED and DELETING also win even if a probe carries both changed uid and guest_boot_id.
            state.envs[ws.env_id] = dict(orig_env)
            for status, expected_cls in (
                (EnvironmentStatus.CRASHED, SandboxStartError),
                (EnvironmentStatus.DELETING, SandboxUnavailableError),
            ):
                ws.client._transport._final_state = None
                ws.client._transport._last_non_final_check = None

                async def _fake_probe(*args, st=status, **kwargs):
                    return ProbeResult(
                        status=st,
                        guest=GuestProbe.UNREACHABLE,
                        uid="uid-other",
                        guest_boot_id="ffff" * 8,
                    )

                with pytest.MonkeyPatch.context() as mp:
                    mp.setattr(ws._ate(), "probe", _fake_probe)
                    with pytest.raises(expected_cls) as caught:
                        ws.client.get("/health")
                    assert type(caught.value) is expected_cls
        finally:
            state.refuse = None
            state.envs[ws.env_id] = orig_env
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None


def test_oh30_other_states_as_oh17(stack, tmp_path, monkeypatch):
    """OH-30: non-final probe results, probe failures/timeouts, and non-ambiguous
    responses behave as in OH-17."""
    import ate_env_openhands.workspace as wsmod

    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_env = dict(state.envs[ws.env_id])
        try:
            state.refuse = ROUTER_503
            passthrough_cases = [
                (int(EnvironmentStatus.RUNNING), env_pb2.GUEST_PROBE_REACHABLE),
                (int(EnvironmentStatus.RUNNING), env_pb2.GUEST_PROBE_UNSPECIFIED),
                (int(EnvironmentStatus.RUNNING), env_pb2.GUEST_PROBE_NOT_PROBED),
                (int(EnvironmentStatus.SUSPENDED), env_pb2.GUEST_PROBE_NOT_PROBED),
                # Only RUNNING + UNREACHABLE raises "unreachable".
                (int(EnvironmentStatus.SUSPENDED), env_pb2.GUEST_PROBE_UNREACHABLE),
                (int(EnvironmentStatus.PAUSED), env_pb2.GUEST_PROBE_NOT_PROBED),
                (int(EnvironmentStatus.RESUMING), env_pb2.GUEST_PROBE_NOT_PROBED),
                (int(EnvironmentStatus.SUSPENDING), env_pb2.GUEST_PROBE_NOT_PROBED),
                (int(EnvironmentStatus.UNSPECIFIED), env_pb2.GUEST_PROBE_NOT_PROBED),
            ]
            for st_val, guest_val in passthrough_cases:
                ws.client._transport._final_state = None
                ws.client._transport._last_non_final_check = None
                state.envs[ws.env_id] = dict(orig_env)
                state.envs[ws.env_id]["status"] = st_val
                state.envs[ws.env_id]["guest_probe"] = guest_val
                probes_before = state.probes
                assert ws.client.get("/health").status_code == 503
                assert state.probes == probes_before + 1
                # Armed throttle prevents a second probe inside STATE_CHECK_INTERVAL.
                assert ws.client.get("/health").status_code == 503
                assert state.probes == probes_before + 1

            # Non-ambiguous responses send zero probes even when guest is unreachable or replaced.
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.RUNNING)
            state.envs[ws.env_id]["guest_probe"] = env_pb2.GUEST_PROBE_UNREACHABLE
            state.envs[ws.env_id]["uid"] = "uid-replaced"
            probes_before = state.probes
            for refuse in (
                (503, '{"error":"busy"}', {"Content-Type": "application/json"}),
                (503, "waking", {"Content-Type": "text/plain", "X-Env-State": "SUSPENDED"}),
                (503, "waking", {"Content-Type": "text/plain", "X-Env-State": "RESUMING"}),
                (500, "non-empty error", {"Content-Type": "text/plain"}),
            ):
                ws.client._transport._final_state = None
                ws.client._transport._last_non_final_check = None
                state.refuse = refuse
                assert ws.client.get("/health").status_code == refuse[0]
                assert state.probes == probes_before

            # Probe error / timeout passes through and arms throttle.
            state.envs[ws.env_id] = dict(orig_env)
            state.refuse = ROUTER_503
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None
            monkeypatch.setattr(wsmod, "STATE_READ_TIMEOUT", 0.15)
            state.probe_delay = 2.0
            probes_before = state.probes
            assert ws.client.get("/health").status_code == 503
            assert state.probes == probes_before + 1
            assert ws.client.get("/health").status_code == 503
            assert state.probes == probes_before + 1
        finally:
            state.probe_delay = 0.0
            state.refuse = None
            state.envs[ws.env_id] = orig_env
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None


def test_oh30_unimplemented_reads_state(stack, tmp_path, monkeypatch):
    """OH-30: when ProbeEnvironment returns Unimplemented, the check falls back to
    GetEnvironment within the remaining OH-17 budget."""
    import ate_env_openhands.workspace as wsmod

    api_url, state = stack
    with make(api_url, state, tmp_path) as ws:
        orig_env = dict(state.envs[ws.env_id])
        orig_call = ws._call
        captured_timeouts: list[float] = []

        def _spy_call(coro, timeout=wsmod.CALL_TIMEOUT):
            captured_timeouts.append(timeout)
            return orig_call(coro, timeout=timeout)

        monkeypatch.setattr(ws, "_call", _spy_call)
        state.probe_unimplemented = True
        state.refuse = ROUTER_503
        try:
            # 1) CRASHED, DELETING, NotFound fall back to GetEnvironment within STATE_READ_TIMEOUT.
            for outcome, expected_cls in (
                ("crashed", SandboxStartError),
                ("deleting", SandboxUnavailableError),
                ("not_found", SandboxUnavailableError),
            ):
                ws.client._transport._final_state = None
                ws.client._transport._last_non_final_check = None
                state.envs[ws.env_id] = dict(orig_env)
                if outcome == "crashed":
                    state.envs[ws.env_id]["status"] = int(EnvironmentStatus.CRASHED)
                elif outcome == "deleting":
                    state.envs[ws.env_id]["status"] = int(EnvironmentStatus.DELETING)
                else:
                    state.envs.pop(ws.env_id)
                captured_timeouts.clear()
                probes_before = state.probes
                gets_before = state.gets
                with pytest.raises(expected_cls) as caught:
                    ws.execute_command("echo hi")
                assert type(caught.value) is expected_cls
                if outcome == "crashed":
                    assert caught.value.reason == START_FAILURE_CRASHED
                assert state.probes == probes_before + 1
                assert state.gets == gets_before + 1
                assert len(captured_timeouts) == 2
                assert captured_timeouts[0] == wsmod.STATE_READ_TIMEOUT
                assert 0.0 < captured_timeouts[1] <= wsmod.STATE_READ_TIMEOUT

            # 2) RUNNING passes through and arms throttle (neither probe nor get runs again).
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None
            state.envs[ws.env_id] = dict(orig_env)
            probes_before = state.probes
            gets_before = state.gets
            assert ws.client.get("/health").status_code == 503
            assert state.probes == probes_before + 1
            assert state.gets == gets_before + 1
            assert ws.client.get("/health").status_code == 503
            assert state.probes == probes_before + 1
            assert state.gets == gets_before + 1

            # 3) Fallback GetEnvironment shares the single OH-17 budget (remaining time
            #    after ProbeEnvironment). Exceeding the full STATE_READ_TIMEOUT passes the
            #    503 through and arms the throttle; fitting inside it classifies CRASHED.
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None
            state.envs[ws.env_id]["status"] = int(EnvironmentStatus.CRASHED)
            monkeypatch.setattr(wsmod, "STATE_READ_TIMEOUT", 1.0)
            state.probe_delay = 0.6
            state.get_delay = 0.6
            captured_timeouts.clear()
            t0 = time.monotonic()
            assert ws.client.get("/health").status_code == 503
            assert time.monotonic() - t0 < 2.5
            assert len(captured_timeouts) == 2
            assert captured_timeouts[0] == 1.0
            assert 0.0 < captured_timeouts[1] < 0.6
            assert ws.client._transport._last_non_final_check is not None

            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None
            monkeypatch.setattr(wsmod, "STATE_READ_TIMEOUT", 0.8)
            state.probe_delay = 0.1
            state.get_delay = 0.1
            captured_timeouts.clear()
            with pytest.raises(SandboxStartError) as shared_ok:
                ws.client.get("/health")
            assert shared_ok.value.reason == START_FAILURE_CRASHED
            assert len(captured_timeouts) == 2
            assert captured_timeouts[0] == 0.8
            assert 0.0 < captured_timeouts[1] < 0.75

            # 4) Request read timeout below STATE_READ_TIMEOUT bounds probe + fallback
            #    together and keeps the OH-17 short-timeout rule (no throttle on timeout).
            monkeypatch.setattr(wsmod, "STATE_READ_TIMEOUT", 5.0)
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None
            state.probe_delay = 0.0
            state.get_delay = 0.0
            captured_timeouts.clear()
            with pytest.raises(SandboxStartError) as short_ok:
                ws.client.get("/health", timeout=0.5)
            assert short_ok.value.reason == START_FAILURE_CRASHED
            assert len(captured_timeouts) == 2
            assert captured_timeouts[0] == 0.5
            assert 0.0 < captured_timeouts[1] <= 0.5

            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None
            state.probe_delay = 0.6
            state.get_delay = 0.6
            captured_timeouts.clear()
            t0 = time.monotonic()
            assert ws.client.get("/health", timeout=1.0).status_code == 503
            assert time.monotonic() - t0 < 2.5
            assert len(captured_timeouts) == 2
            assert captured_timeouts[0] == 1.0
            assert 0.0 < captured_timeouts[1] < 0.6
            assert ws.client._transport._last_non_final_check is None

            # Subsequent full-budget call runs immediately and classifies CRASHED.
            with pytest.raises(SandboxStartError) as full_ok:
                ws.client.get("/health", timeout=5.0)
            assert full_ok.value.reason == START_FAILURE_CRASHED

            # 5) If Unimplemented arrives after the budget is already exhausted, skip
            #    GetEnvironment and leave the throttle off for a short request timeout.
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None
            state.probe_delay = 0.0
            state.get_delay = 0.0
            gets_before = state.gets
            exhausted_calls = 0

            def _slow_unimplemented(coro, timeout=wsmod.CALL_TIMEOUT):
                nonlocal exhausted_calls
                exhausted_calls += 1
                coro.close()
                time.sleep(0.15)
                raise RpcError("not implemented", code=grpc.StatusCode.UNIMPLEMENTED)

            with pytest.MonkeyPatch.context() as mp:
                mp.setattr(ws, "_call", _slow_unimplemented)
                assert ws.client.get("/health", timeout=0.05).status_code == 503
            assert exhausted_calls == 1
            assert state.gets == gets_before
            assert ws.client._transport._last_non_final_check is None
        finally:
            monkeypatch.undo()
            state.probe_unimplemented = False
            state.probe_delay = 0.0
            state.get_delay = 0.0
            state.refuse = None
            state.envs[ws.env_id] = orig_env
            ws.client._transport._final_state = None
            ws.client._transport._last_non_final_check = None


# -- bearer token files (OH-37 to OH-39) ----------------------------------------


def _atomic_write_token(path: Path, text: str) -> None:
    tmp = path.parent / f".{path.name}.tmp.{uuid.uuid4().hex}"
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


class _StrSubclass(str):
    pass


class _StrPathLike:
    def __init__(self, value: str) -> None:
        self._value = value

    def __fspath__(self) -> str:
        return self._value


class _BytesPathLike:
    def __init__(self, value: bytes) -> None:
        self._value = value

    def __fspath__(self) -> bytes:
        return self._value


def test_oh37_workspace_resolves_token_file_and_env(stack, tmp_path, monkeypatch):
    """OH-37: AteEnvWorkspace accepts api_token_file (str/Path/PathLike) and resolves
    SUBSTRATE_ENV_AUTH_TOKEN / SUBSTRATE_ENV_AUTH_TOKEN_FILE with CA-15 precedence."""
    api_url, state = stack
    token_file = tmp_path / "tok.txt"
    token_file.write_text("  file-secret \n", encoding="utf-8")
    state.api_token = "file-secret"

    # 1) Explicit api_token_file as Path -> stored as plain str; overrides ambient env token.
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "ignored-env-tok")
    with make(api_url, state, tmp_path, api_token_file=token_file) as ws:
        assert type(ws.api_token_file) is str
        assert ws.api_token_file == str(token_file)
        assert ws._auth_token_source is not None
        assert ws._resolved_token is None
        assert ws._resolved_token_file == str(token_file)
        assert ws.execute_command("echo path-ok", timeout=30).stdout.strip() == "path-ok"
        assert ws.proxy_headers() == {"X-Env-Authorization": "Bearer file-secret"}
        assert "ate-env-capability:v1." in ws.host
        # Attach mode also resolves api_token_file (PathLike and str subclass normalized to plain str).
        with AteEnvWorkspace(
            env_id=ws.env_id,
            api_url=api_url,
            proxy_url=state.proxy_url,
            api_key=SESSION_KEY,
            api_token_file=_StrPathLike(str(token_file)),
            working_dir=str(tmp_path / "work"),
        ) as attached:
            assert type(attached.api_token_file) is str
            assert attached._resolved_token_file == str(token_file)
            assert attached.execute_command("echo attach-ok", timeout=30).stdout.strip() == "attach-ok"
        with AteEnvWorkspace(
            env_id=ws.env_id,
            api_url=api_url,
            proxy_url=state.proxy_url,
            api_key=SESSION_KEY,
            api_token_file=_StrSubclass(str(token_file)),
            working_dir=str(tmp_path / "work"),
        ) as attached_sub:
            assert type(attached_sub.api_token_file) is str
    assert state.proxied
    for req in state.proxied:
        assert "file-secret" not in str(req["headers"])

    # 2) Ambient SUBSTRATE_ENV_AUTH_TOKEN when both fields are None.
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "  env-secret\n")
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)
    state.api_token = "env-secret"
    with make(api_url, state, tmp_path) as ws:
        assert ws.api_token is None and ws.api_token_file is None
        assert ws._resolved_token == "env-secret"
        assert ws._resolved_token_file is None
        assert ws.execute_command("echo env-tok", timeout=30).stdout.strip() == "env-tok"

    # 3) Ambient SUBSTRATE_ENV_AUTH_TOKEN_FILE when both fields are None.
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
    env_file = tmp_path / "env-tok.txt"
    env_file.write_text("env-file-secret\n", encoding="utf-8")
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(env_file))
    state.api_token = "env-file-secret"
    with make(api_url, state, tmp_path) as ws:
        assert ws.api_token is None and ws.api_token_file is None
        assert ws._resolved_token is None
        assert ws._resolved_token_file == str(env_file)
        assert ws.execute_command("echo env-file", timeout=30).stdout.strip() == "env-file"

    # 4) Explicit api_token overrides ambient SUBSTRATE_ENV_AUTH_TOKEN_FILE (CA-15).
    state.api_token = "explicit-static"
    with make(api_url, state, tmp_path, api_token="explicit-static") as ws:
        assert ws._resolved_token == "explicit-static"
        assert ws._resolved_token_file is None
        assert ws.execute_command("echo explicit-tok", timeout=30).stdout.strip() == "explicit-tok"


def test_oh37_workspace_token_opt_out_and_conflicts_before_create(stack, tmp_path, monkeypatch):
    """OH-37: api_token='' opts out of both env vars; invalid types, conflicts, bad files,
    and CA-14 TLS client-cert conflicts raise ValueError before _create() or get()."""
    import ate_env_openhands.workspace as wsmod

    api_url, state = stack
    token_file = tmp_path / "tok.txt"
    token_file.write_text("secret\n", encoding="utf-8")

    # 1) api_token="" opts out of ambient SUBSTRATE_ENV_AUTH_TOKEN and SUBSTRATE_ENV_AUTH_TOKEN_FILE.
    state.api_token = None
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "env-secret")
    with make(api_url, state, tmp_path, api_token="") as ws:
        assert ws._auth_token_source is None
        assert ws._resolved_token is None
        assert ws._resolved_token_file is None
        assert ws.proxy_headers() == {}
        assert "ate-env-capability" not in ws.host
        assert ws.execute_command("echo opt-out-tok", timeout=30).stdout.strip() == "opt-out-tok"

    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(token_file))
    with make(api_url, state, tmp_path, api_token="") as ws:
        assert ws._auth_token_source is None
        assert ws.proxy_headers() == {}
        assert "ate-env-capability" not in ws.host
        assert ws.execute_command("echo opt-out-file", timeout=30).stdout.strip() == "opt-out-file"
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)

    creates_before = len(state.creates)
    gets_before = state.gets

    # 2) Reject bytes, bytearray, non-str/PathLike, and bytes-returning PathLike before Pydantic coercion.
    for bad in (b"/tmp/tok", bytearray(b"/tmp/tok"), 123, _BytesPathLike(b"/tmp/tok")):
        with pytest.raises(ValueError, match="api_token_file"):
            make(api_url, state, tmp_path, api_token_file=bad)

    # 3) Conflicting explicit fields (including api_token="" with api_token_file) before create & attach.
    for tok in ("tok", ""):
        with pytest.raises(ValueError, match="not both"):
            make(api_url, state, tmp_path, api_token=tok, api_token_file=str(token_file))
        with pytest.raises(ValueError, match="not both"):
            AteEnvWorkspace(
                env_id="e1",
                api_url=api_url,
                proxy_url=state.proxy_url,
                api_token=tok,
                api_token_file=str(token_file),
            )

    # 4) Conflicting env vars when both fields are None, before create & attach.
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "env-tok")
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(token_file))
    with pytest.raises(ValueError):
        make(api_url, state, tmp_path)
    with pytest.raises(ValueError):
        AteEnvWorkspace(env_id="e1", api_url=api_url, proxy_url=state.proxy_url)
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)

    # 5) Empty path, missing file, empty file, and multiline file fail before create & attach.
    empty_file = tmp_path / "empty.txt"
    empty_file.write_text("   \n", encoding="utf-8")
    multi_file = tmp_path / "multi.txt"
    multi_file.write_text("line1\nline2\n", encoding="utf-8")
    for bad_path in ("", str(tmp_path / "missing.txt"), str(empty_file), str(multi_file)):
        with pytest.raises(ValueError):
            make(api_url, state, tmp_path, api_token_file=bad_path)
        with pytest.raises(ValueError):
            AteEnvWorkspace(
                env_id="e1",
                api_url=api_url,
                proxy_url=state.proxy_url,
                api_token_file=bad_path,
            )

    # 6) CA-14 / OH-25: SUBSTRATE_ENV_TLS_CLIENT_CERT with any active bearer source fails before create & attach.
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(AteEnvWorkspace, "_verify", lambda self: True)
        mp.setattr(wsmod, "tls_context_from_env", lambda endpoint: None)
        mp.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", "/tmp/client.pem")
        # 6a) api_token_file
        with pytest.raises(ValueError, match="CA-14"):
            make(api_url, state, tmp_path, api_token_file=token_file)
        with pytest.raises(ValueError, match="CA-14"):
            AteEnvWorkspace(
                env_id="e1", api_url=api_url, proxy_url=state.proxy_url, api_token_file=token_file
            )
        # 6b) SUBSTRATE_ENV_AUTH_TOKEN
        mp.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "env-secret")
        with pytest.raises(ValueError, match="CA-14"):
            make(api_url, state, tmp_path)
        with pytest.raises(ValueError, match="CA-14"):
            AteEnvWorkspace(env_id="e1", api_url=api_url, proxy_url=state.proxy_url)
        # 6c) SUBSTRATE_ENV_AUTH_TOKEN_FILE
        mp.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
        mp.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(token_file))
        with pytest.raises(ValueError, match="CA-14"):
            make(api_url, state, tmp_path)
        with pytest.raises(ValueError, match="CA-14"):
            AteEnvWorkspace(env_id="e1", api_url=api_url, proxy_url=state.proxy_url)

    assert len(state.creates) == creates_before
    assert state.gets == gets_before


def test_oh37_workspace_model_copy_preserves_and_reresolves_source(stack, tmp_path, monkeypatch):
    """OH-37: model_copy() and model_copy(deep=True) keep _auth_token_source without clearing
    self; updates validate, reject conflicts, re-resolve (including CA-14), and refresh host."""
    api_url, state = stack
    f1 = tmp_path / "tok1.txt"
    f1.write_text("tok-1\n", encoding="utf-8")
    f2 = tmp_path / "tok2.txt"
    f2.write_text("tok-2\n", encoding="utf-8")
    state.api_token = "tok-1"

    with make(api_url, state, tmp_path, api_token_file=f1) as ws:
        orig_source = ws._auth_token_source
        orig_host = ws.host
        assert ws.client is not None

        # 1) Shallow and deep copy keep _auth_token_source intact on both self and copy.
        shallow = ws.model_copy()
        deep = ws.model_copy(deep=True)
        assert ws._auth_token_source is orig_source
        assert shallow._auth_token_source is orig_source
        assert deep._auth_token_source is orig_source
        assert ws.execute_command("echo orig", timeout=30).stdout.strip() == "orig"
        assert shallow.execute_command("echo shallow", timeout=30).stdout.strip() == "shallow"
        assert deep.execute_command("echo deep", timeout=30).stdout.strip() == "deep"
        shallow.cleanup()
        deep.cleanup()

        # 2) Conflict when update leaves both auth fields non-None.
        with pytest.raises(ValueError, match="not both"):
            ws.model_copy(update={"api_token": "static-tok"})

        # 3) Switching auth mode by setting the other field to None refreshes source and host.
        as_static = ws.model_copy(update={"api_token_file": None, "api_token": "tok-static"})
        assert as_static.api_token == "tok-static"
        assert as_static.api_token_file is None
        assert as_static._resolved_token == "tok-static"
        assert as_static._resolved_token_file is None
        assert as_static.proxy_headers() == {"X-Env-Authorization": "Bearer tok-static"}
        assert as_static.host != orig_host
        assert "ate-env-capability:v1." in as_static.host
        # Original workspace is untouched.
        assert ws._auth_token_source is orig_source
        assert ws.host == orig_host

        # Conflict in reverse direction (static -> adding api_token_file without clearing api_token).
        with pytest.raises(ValueError, match="not both"):
            as_static.model_copy(update={"api_token_file": f2})

        # Static -> file with Path normalizes to plain str and refreshes host.
        as_file2 = as_static.model_copy(update={"api_token": None, "api_token_file": f2})
        assert type(as_file2.api_token_file) is str
        assert as_file2.api_token_file == str(f2)
        assert as_file2._resolved_token is None
        assert as_file2._resolved_token_file == str(f2)
        assert as_file2.proxy_headers() == {"X-Env-Authorization": "Bearer tok-2"}
        assert as_file2.host != as_static.host
        assert "ate-env-capability:v1." in as_file2.host
        # Verify the switched copy's newly opened httpx.Client hook uses the updated source.
        state.api_token = "tok-2"
        assert as_file2.execute_command("echo switched-file2", timeout=30).stdout.strip() == "switched-file2"
        state.api_token = "tok-1"

        # Switching to explicit opt-out removes capability from copy.host.
        as_unauth = ws.model_copy(update={"api_token_file": None, "api_token": ""})
        assert as_unauth._auth_token_source is None
        assert as_unauth._resolved_token is None
        assert as_unauth._resolved_token_file is None
        assert as_unauth.proxy_headers() == {}
        assert "ate-env-capability" not in as_unauth.host

        # Explicit "host" in update is preserved instead of calling _set_host().
        custom_host = "http://custom-host:8000"
        with_host = ws.model_copy(
            update={"api_token_file": None, "api_token": "tok-static", "host": custom_host}
        )
        assert with_host.host == custom_host

        # Rejects bytes and bytearray on api_token_file in update.
        for bad in (b"/tmp/bad", bytearray(b"/tmp/bad")):
            with pytest.raises(ValueError, match="api_token_file"):
                ws.model_copy(update={"api_token_file": bad})

        # Re-checks CA-14 SUBSTRATE_ENV_TLS_CLIENT_CERT during model_copy update.
        with pytest.MonkeyPatch.context() as mp:
            mp.setenv("SUBSTRATE_ENV_TLS_CLIENT_CERT", "/tmp/client.pem")
            with pytest.raises(ValueError, match="CA-14"):
                ws.model_copy(update={"api_token_file": f2})
            with pytest.raises(ValueError, match="CA-14"):
                as_unauth.model_copy(update={"api_token": "tok-static"})

        as_static.cleanup()
        as_file2.cleanup()
        as_unauth.cleanup()
        with_host.cleanup()


def test_oh37_workspace_redacts_resolved_token(stack, tmp_path, monkeypatch):
    """OH-37: repr, str, model_dump(), and model_dump_json() never expose a resolved token."""
    api_url, state = stack

    f1 = tmp_path / "tok-file.txt"
    f1.write_text("file-only-secret\n", encoding="utf-8")
    f2 = tmp_path / "env-tok-file.txt"
    f2.write_text("env-file-secret\n", encoding="utf-8")

    cases = [
        ("file-only-secret", {}, {"api_token_file": f1}),
        ("env-inline-secret", {"SUBSTRATE_ENV_AUTH_TOKEN": "env-inline-secret"}, {}),
        ("env-file-secret", {"SUBSTRATE_ENV_AUTH_TOKEN_FILE": str(f2)}, {}),
    ]
    for secret, env_vars, kw in cases:
        with pytest.MonkeyPatch.context() as mp:
            mp.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
            mp.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)
            for k, v in env_vars.items():
                mp.setenv(k, v)
            state.api_token = secret
            with make(api_url, state, tmp_path, **kw) as ws:
                capability = _capability_of(ws)
                texts = (
                    repr(ws),
                    str(ws),
                    str(ws.model_dump()),
                    ws.model_dump_json(),
                    repr(ws._auth_token_source),
                    str(ws._auth_token_source),
                )
                for text in texts:
                    assert secret not in text
                    assert capability not in text
                assert "ate-env-capability:***@" in repr(ws)
                assert ws.model_dump()["host"].startswith("http://ate-env-capability:***@")


def test_oh38_workspace_http_and_proxy_headers_reload_on_rotation(stack, tmp_path):
    """OH-38: proxy_headers() and workspace.client reload rotated token files without
    recreating the workspace or httpx.Client, omit X-Env-Authorization from client.headers,
    and raise ValueError before sending an HTTP request on a broken file."""
    api_url, state = stack
    token_file = tmp_path / "token"
    token_file.write_text("tok-v1\n", encoding="utf-8")
    state.api_token = "tok-v1"

    with make(api_url, state, tmp_path, api_token_file=token_file) as ws:
        try:
            orig_client = ws.client
            assert "x-env-authorization" not in {k.lower() for k in orig_client.headers}
            assert ws.proxy_headers() == {"X-Env-Authorization": "Bearer tok-v1"}
            assert ws.execute_command("echo v1", timeout=30).stdout.strip() == "v1"

            # Atomic replace rotates the token without recreating ws or ws.client.
            _atomic_write_token(token_file, "tok-v2\n")
            state.api_token = "tok-v2"
            assert ws.client is orig_client
            assert ws.proxy_headers() == {"X-Env-Authorization": "Bearer tok-v2"}
            before_v2 = len(state.received)
            assert ws.execute_command("echo v2", timeout=30).stdout.strip() == "v2"
            v2_reqs = [r for r in state.received[before_v2:] if not _is_upgrade(r)]
            assert v2_reqs
            for req in v2_reqs:
                assert req["headers"].get("X-Env-Authorization") == "Bearer tok-v2"
                assert "authorization" not in {k.lower() for k in req["headers"]}
            for req in state.proxied:
                assert "tok-v1" not in str(req["headers"])
                assert "tok-v2" not in str(req["headers"])

            # Breaking the token file raises ValueError before sending any HTTP request.
            _atomic_write_token(token_file, "   \n")
            received_before = len(state.received)
            with pytest.raises(ValueError):
                ws.client.get("/health")
            assert len(state.received) == received_before
            with pytest.raises(ValueError):
                ws.proxy_headers()
        finally:
            _atomic_write_token(token_file, "tok-v2\n")


def test_oh38_workspace_health_wait_and_alive_reload_and_raise_on_bad_file(
    stack, tmp_path, monkeypatch
):
    """OH-38: _wait_for_health rebuilds headers per poll attempt, alive reloads on rotation,
    and both raise ValueError before sending an HTTP request on a broken token file."""
    import ate_env_openhands.workspace as wsmod

    api_url, state = stack
    token_file = tmp_path / "token"
    token_file.write_text("tok-v1\n", encoding="utf-8")
    state.api_token = "tok-v1"

    with make(api_url, state, tmp_path, api_token_file=token_file) as ws:
        try:
            # 1) _wait_for_health rebuilds dict(self._headers) on each poll attempt.
            seen_auth: list[str | None] = []
            real_get = httpx.get

            def rotating_get(url, **kw):
                hdrs = kw.get("headers") or {}
                seen_auth.append(hdrs.get("X-Env-Authorization"))
                resp = real_get(url, **kw)
                if len(seen_auth) == 1:
                    _atomic_write_token(token_file, "tok-v2\n")
                    state.api_token = "tok-v2"
                return resp

            state.unhealthy_polls = 2
            with pytest.MonkeyPatch.context() as mp:
                mp.setattr(wsmod.httpx, "get", rotating_get)
                ws._wait_for_health(timeout=15)
            assert seen_auth[0] == "Bearer tok-v1"
            assert seen_auth[1:] and all(h == "Bearer tok-v2" for h in seen_auth[1:])

            # 2) _wait_for_health raises ValueError before sending any HTTP request on broken file.
            token_file.unlink()
            received_before = len(state.received)
            with pytest.raises(ValueError):
                ws._wait_for_health(timeout=5)
            assert len(state.received) == received_before

            # 3) alive reloads on rotation.
            _atomic_write_token(token_file, "tok-v3\n")
            state.api_token = "tok-v3"
            received_before = len(state.received)
            assert ws.alive is True
            assert state.received[received_before:][-1]["headers"].get("X-Env-Authorization") == (
                "Bearer tok-v3"
            )

            # 4a) alive raises ValueError before sending /health or probe when file breaks before probe.
            _atomic_write_token(token_file, "")
            probes_before = state.probes
            received_before = len(state.received)
            with pytest.raises(ValueError):
                _ = ws.alive
            assert state.probes == probes_before
            assert len(state.received) == received_before

            # 4b) alive also raises ValueError before sending /health when file breaks after probe.
            _atomic_write_token(token_file, "tok-v3\n")
            orig_probe = ws._ate().probe

            async def probe_then_break(*args, **kwargs):
                res = await orig_probe(*args, **kwargs)
                _atomic_write_token(token_file, "line1\nline2\n")
                return res

            received_before = len(state.received)
            with pytest.MonkeyPatch.context() as mp:
                mp.setattr(ws._ate(), "probe", probe_then_break)
                with pytest.raises(ValueError):
                    _ = ws.alive
            assert len(state.received) == received_before
        finally:
            _atomic_write_token(token_file, "tok-v3\n")


def test_oh38_workspace_capability_renews_from_rotated_file(stack, tmp_path, monkeypatch):
    """OH-38: _set_host(), renew_ws_capability(), and resume() sign capabilities from the
    current rotated token, and omit only the capability step when no source is active."""
    from openhands.sdk.conversation.exceptions import WebSocketConnectionError

    monkeypatch.setenv("OPENHANDS_REMOTE_WS_READY_TIMEOUT", "3")
    api_url, state = stack
    token_file = tmp_path / "token"
    token_file.write_text("tok-v1\n", encoding="utf-8")
    state.api_token = "tok-v1"

    with make(api_url, state, tmp_path, api_token_file=token_file) as ws:
        cap_v1 = _capability_of(ws)
        conv = _open_conversation(ws)
        try:
            assert conv.state.id
        finally:
            conv.close()

        # Rotate token on disk and proxy: old capability in ws.host is now rejected until renewed.
        _atomic_write_token(token_file, "tok-v2\n")
        state.api_token = "tok-v2"
        with pytest.raises(WebSocketConnectionError):
            _open_conversation(ws)

        ws.renew_ws_capability()
        cap_v2 = _capability_of(ws)
        assert cap_v2 != cap_v1
        conv2 = _open_conversation(ws)
        try:
            assert conv2.state.id
        finally:
            conv2.close()

        # Rotate again, pause, and resume: resume() signs a fresh capability from tok-v3.
        _atomic_write_token(token_file, "tok-v3\n")
        state.api_token = "tok-v3"
        ws.pause()
        ws.resume()
        cap_v3 = _capability_of(ws)
        assert cap_v3 != cap_v2
        conv3 = _open_conversation(ws)
        try:
            assert conv3.state.id
        finally:
            conv3.close()

    # With no active source, _set_host keeps proxy URL without capability, renew_ws_capability is
    # a no-op, and resume still waits for /health.
    state.api_token = None
    with make(api_url, state, tmp_path, api_token="") as ws_noauth:
        host_before = ws_noauth.host
        assert "ate-env-capability" not in host_before
        ws_noauth.renew_ws_capability()
        assert ws_noauth.host == host_before
        ws_noauth.pause()
        wakes_before = state.wakes
        ws_noauth.resume()
        assert state.wakes == wakes_before + 1
        assert ws_noauth.host == host_before


def test_oh38_get_secrets_omits_file_token(agent_server, tmp_path):
    """OH-38: get_secrets() carries session headers only and never exposes a file-backed token."""
    port = int(agent_server.rsplit(":", 1)[1])
    token_file = tmp_path / "token"
    token_file.write_text("file-api-secret-v1\n", encoding="utf-8")
    with serve(FakeAteEnv(upstreams={port: agent_server}, api_token="file-api-secret-v1")) as (
        api_url,
        state,
    ):
        with make(api_url, state, tmp_path, api_token_file=token_file, server_port=port) as ws:
            _put_secret(ws, "GH_TOKEN", "s3cret-value")
            lookup = ws.get_secrets(names=["GH_TOKEN"])["GH_TOKEN"]
            assert lookup.url == f"http://127.0.0.1:{port}/api/settings/secrets/GH_TOKEN"
            assert lookup.headers.get("X-Session-API-Key") == SESSION_KEY
            assert "X-Env-Authorization" not in lookup.headers
            exposed = lookup.model_dump_json(context={"expose_secrets": True})
            assert "file-api-secret-v1" not in exposed

            _atomic_write_token(token_file, "file-api-secret-v2\n")
            state.api_token = "file-api-secret-v2"
            lookup2 = ws.get_secrets(names=["GH_TOKEN"])["GH_TOKEN"]
            assert "X-Env-Authorization" not in lookup2.headers
            exposed2 = lookup2.model_dump_json(context={"expose_secrets": True})
            assert "file-api-secret-v1" not in exposed2
            assert "file-api-secret-v2" not in exposed2


def test_oh39_workspace_grpc_reloads_on_rotation(stack, tmp_path):
    """OH-39: AteEnvWorkspace._ate() shares one cached Client across Path/str for the same file
    and reloads rotated tokens on subsequent gRPC RPCs without evicting the cached client."""
    api_url, state = stack
    token_file = tmp_path / "grpc-token"
    token_file.write_text("grpc-v1\n", encoding="utf-8")
    state.api_token = "grpc-v1"

    with make(api_url, state, tmp_path, api_token_file=token_file) as ws_path:
        with AteEnvWorkspace(
            env_id=ws_path.env_id,
            api_url=api_url,
            proxy_url=state.proxy_url,
            api_key=SESSION_KEY,
            api_token_file=str(token_file),
            working_dir=str(tmp_path / "work"),
        ) as ws_str:
            client = ws_path._ate()
            assert ws_str._ate() is client
            assert any("Bearer grpc-v1" in vals for _, vals in state.grpc_auth)

            # Rotate token on disk: gRPC calls reuse the cached Client and send grpc-v2.
            _atomic_write_token(token_file, "grpc-v2\n")
            state.api_token = "grpc-v2"
            idx_before = len(state.grpc_auth)
            ws_path.pause()
            assert ws_path.alive is True
            assert ws_path._ate() is client
            post_rotation = state.grpc_auth[idx_before:]
            assert post_rotation
            assert all(vals == ["Bearer grpc-v2"] for _, vals in post_rotation)
    # Delete on exit also used grpc-v2.
    assert any(
        method.endswith("/DeleteEnvironment") and vals == ["Bearer grpc-v2"]
        for method, vals in state.grpc_auth
    )
