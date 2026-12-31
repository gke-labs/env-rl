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

"""Bearer token files, precedence, and SecretStr handling for ate_env_rl (CA-15, CA-51 to CA-54)."""

from __future__ import annotations

import asyncio
import builtins
import copy
import dataclasses
import os
import re
import threading
from collections.abc import Callable
from enum import Enum
from pathlib import Path

import grpc
import grpc.aio
import pytest

import ate_env_rl
import ate_env_rl.client as ate_client_mod
from ate_env_rl import (
    AsyncSandboxFleet,
    AuthTokenSource,
    Client,
    FleetConfig,
    SandboxFleet,
    reap_by_label,
    reap_by_label_async,
    reap_orphans,
    reap_orphans_async,
    resolve_auth_token_source,
    verify_by_label,
    verify_by_label_async,
)
from ate_env_rl._gen.ateenv.v1alpha import env_pb2, env_pb2_grpc, guest_pb2_grpc
from ate_env_rl.backend.substrate import SubstrateBackendDriver
from ate_env_rl.config import (
    FLEET_OWNER_LABEL,
    FLEET_RUN_ID_LABEL,
    SecretStr,
    ValidationError,
)
from ate_env_rl.runtime.substrate_env_client import SubstrateEnvClientRuntime

from .fakes import (
    FakeEnvironmentService,
    FakeFileSystemService,
    FakeProc,
    FakeProcessService,
)


class _RecordAuthInterceptor(grpc.aio.ServerInterceptor):
    def __init__(self) -> None:
        self.seen: list[tuple[str, list[str]]] = []
        self.on_call: Callable[[str], None] | None = None

    async def intercept_service(self, continuation, handler_call_details):
        vals = [
            v
            for k, v in (handler_call_details.invocation_metadata or ())
            if k == "authorization"
        ]
        self.seen.append((handler_call_details.method, vals))
        if self.on_call is not None:
            self.on_call(handler_call_details.method)
        return await continuation(handler_call_details)


async def _start_auth_server(*, environment_store: bool = False):
    recorder = _RecordAuthInterceptor()
    server = grpc.aio.server(interceptors=[recorder])
    fakes_env = FakeEnvironmentService()
    fakes_env.environment_store = environment_store
    fakes_proc = FakeProcessService()
    fakes_fs = FakeFileSystemService()
    env_pb2_grpc.add_EnvironmentServiceServicer_to_server(fakes_env, server)
    guest_pb2_grpc.add_ProcessServiceServicer_to_server(fakes_proc, server)
    guest_pb2_grpc.add_FileSystemServiceServicer_to_server(fakes_fs, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    return server, f"127.0.0.1:{port}", recorder, fakes_proc


def _replace_file_atomic(path: Path, content: str) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(content, encoding="utf-8")
    os.replace(tmp, path)


@pytest.mark.parametrize("external_channel", [False, True], ids=["owned", "external"])
@pytest.mark.parametrize("via_env", [False, True], ids=["arg", "env"])
async def test_ca15_token_file_reload(
    tmp_path, monkeypatch, external_channel, via_env
):
    """CA-15: auth_token_file and SUBSTRATE_ENV_AUTH_TOKEN_FILE send the trimmed token and reload on stat change."""
    server, target, recorder, fakes_proc = await _start_auth_server()
    tok_file = tmp_path / "token"
    tok_file.write_text("  tok-1 \r\n", encoding="utf-8")

    channel = grpc.aio.insecure_channel(target) if external_channel else None
    if via_env:
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", f"  {tok_file}\n")
        client = Client(target, channel=channel)
    else:
        # Exercise both pathlib.Path and str inputs across the matrix.
        arg: str | Path = tok_file if external_channel else str(tok_file)
        client = Client(target, channel=channel, auth_token_file=arg)

    async def exercise_all_shapes(want: str) -> None:
        recorder.seen.clear()
        env = await client.create("dev1")
        await client.server_info()
        await env.write_file("/workspace/a.txt", b"hi")
        assert await env.read_file_bytes("/workspace/a.txt") == b"hi"
        fakes_proc.next_procs.append(
            FakeProc(chunks=[("stdout", b"ok\n")], exit_code=0, echo_stdin=True)
        )
        res = await env.shell("cat", stdin=b"in")
        assert res.exit_code == 0
        await env.delete()
        if not external_channel:
            # Direct stub call on client._channel goes through the auth interceptors.
            stub = env_pb2_grpc.EnvironmentServiceStub(client._channel)
            await stub.GetServerInfo(env_pb2.GetServerInfoRequest())
        methods = {m for m, _ in recorder.seen}
        assert "/ateenv.v1alpha.EnvironmentService/CreateEnvironment" in methods
        assert "/ateenv.v1alpha.EnvironmentService/GetServerInfo" in methods
        assert "/ateenv.v1alpha.EnvironmentService/DeleteEnvironment" in methods
        assert "/ateenv.v1alpha.FileSystemService/WriteFile" in methods
        assert "/ateenv.v1alpha.FileSystemService/ReadFile" in methods
        assert "/ateenv.v1alpha.ProcessService/StartProcess" in methods
        assert "/ateenv.v1alpha.ProcessService/WriteProcessInput" in methods
        assert "/ateenv.v1alpha.ProcessService/StreamProcessOutput" in methods
        for method, vals in recorder.seen:
            assert vals == [f"Bearer {want}"], f"unexpected auth on {method}: {vals}"

    try:
        # Initial trimmed token across unary and streaming RPCs.
        await exercise_all_shapes("tok-1")

        # Size-only change (preserving mtime) reloads the token.
        orig_st = os.stat(tok_file)
        tok_file.write_text("tok-two\n", encoding="utf-8")
        os.utime(tok_file, ns=(orig_st.st_atime_ns, orig_st.st_mtime_ns))
        await exercise_all_shapes("tok-two")

        # An in-place rewrite with the same size and mtime keeps the cached token.
        st = os.stat(tok_file)
        tok_file.write_text("tok-tw2\n", encoding="utf-8")
        os.utime(tok_file, ns=(st.st_atime_ns, st.st_mtime_ns))
        recorder.seen.clear()
        await client.server_info()
        assert recorder.seen == [
            ("/ateenv.v1alpha.EnvironmentService/GetServerInfo", ["Bearer tok-two"])
        ]

        # Bumping mtime reloads the new token.
        later_ns = st.st_mtime_ns + 1_000_000_000
        os.utime(tok_file, ns=(later_ns, later_ns))
        recorder.seen.clear()
        await client.server_info()
        assert recorder.seen == [
            ("/ateenv.v1alpha.EnvironmentService/GetServerInfo", ["Bearer tok-tw2"])
        ]

        # Atomic replacement keeping the same size and mtime (new inode) reloads it.
        _replace_file_atomic(tok_file, "tok-tw3\n")
        os.utime(tok_file, ns=(later_ns, later_ns))
        recorder.seen.clear()
        await client.server_info()
        assert recorder.seen == [
            ("/ateenv.v1alpha.EnvironmentService/GetServerInfo", ["Bearer tok-tw3"])
        ]

        # Sync path via LoopRunner (SubstrateEnvClientRuntime) also reloads on change.
        if via_env and not external_channel:
            runtime = SubstrateEnvClientRuntime("dev1", endpoint=target)
            try:
                recorder.seen.clear()
                await asyncio.to_thread(runtime.write_file, "/sync.txt", b"v1")
                assert recorder.seen[-1][1] == ["Bearer tok-tw3"]

                _replace_file_atomic(tok_file, "tok-sync\n")
                recorder.seen.clear()
                assert await asyncio.to_thread(runtime.read_file_bytes, "/sync.txt") == b"v1"
                assert recorder.seen[-1][1] == ["Bearer tok-sync"]
            finally:
                await asyncio.to_thread(runtime.close)

        # Kubelet projected token symlink swap (token -> ..data/token).
        if not via_env and not external_channel:
            sym_dir = tmp_path / "kubelet"
            v1 = sym_dir / "..2026_1"
            v2 = sym_dir / "..2026_2"
            v1.mkdir(parents=True)
            v2.mkdir(parents=True)
            (v1 / "token").write_text("jwt-v1\n", encoding="utf-8")
            (v2 / "token").write_text("jwt-v2\n", encoding="utf-8")
            os.utime(v1 / "token", ns=(later_ns, later_ns))
            os.utime(v2 / "token", ns=(later_ns, later_ns))
            data_link = sym_dir / "..data"
            os.symlink(v1, data_link)
            tok_link = sym_dir / "token"
            os.symlink(os.path.join("..data", "token"), tok_link)

            sym_client = Client(target, auth_token_file=tok_link)
            try:
                recorder.seen.clear()
                await sym_client.server_info()
                assert recorder.seen[-1][1] == ["Bearer jwt-v1"]

                tmp_link = sym_dir / "..data_tmp"
                os.symlink(v2, tmp_link)
                os.replace(tmp_link, data_link)
                recorder.seen.clear()
                await sym_client.server_info()
                assert recorder.seen[-1][1] == ["Bearer jwt-v2"]
            finally:
                await sym_client.close()

        # Refresh the client cache with the current file before testing deletion.
        await client.server_info()

        # Deleting the file directly after a live cached call fails locally and
        # names the full path without sending the cached token to the server.
        recorder.seen.clear()
        tok_file.unlink()
        with pytest.raises(ValueError, match=re.escape(str(tok_file))):
            await client.server_info()
        assert recorder.seen == []

        # Restore and call to repopulate the cache before testing an empty file.
        tok_file.write_text("tok-mid\n", encoding="utf-8")
        recorder.seen.clear()
        await client.server_info()
        assert recorder.seen == [
            ("/ateenv.v1alpha.EnvironmentService/GetServerInfo", ["Bearer tok-mid"])
        ]

        # Emptying the file fails the next call locally without reaching the server.
        tok_file.write_text(" \n", encoding="utf-8")
        recorder.seen.clear()
        with pytest.raises(ValueError, match="is empty"):
            await client.server_info()
        assert recorder.seen == []

        # Writing a control character fails the next call locally without leaking
        # the token or reaching the server.
        tok_file.write_text("tok-ok\n", encoding="utf-8")
        await client.server_info()
        tok_file.write_text("bad\ntok\n", encoding="utf-8")
        recorder.seen.clear()
        with pytest.raises(ValueError, match=re.escape(str(tok_file))) as exc_info:
            await client.server_info()
        assert "bad" not in str(exc_info.value)
        assert recorder.seen == []

        # Restoring the file makes subsequent calls succeed with the new token.
        tok_file.write_text("tok-back\n", encoding="utf-8")
        recorder.seen.clear()
        await client.server_info()
        assert recorder.seen == [
            ("/ateenv.v1alpha.EnvironmentService/GetServerInfo", ["Bearer tok-back"])
        ]
    finally:
        await client.close()
        if channel is not None:
            await channel.close()
        await server.stop(None)


@pytest.mark.parametrize("external_channel", [False, True], ids=["owned", "external"])
async def test_ca15_token_precedence(tmp_path, monkeypatch, external_channel):
    """CA-15: explicit arguments win over env vars; conflicting args or conflicting env vars fail at construction."""
    server, target, recorder, _ = await _start_auth_server()
    arg_file = tmp_path / "arg-token"
    arg_file.write_text("  from-arg-file \n", encoding="utf-8")
    env_file = tmp_path / "env-token"
    env_file.write_text("  from-env-file \n", encoding="utf-8")
    missing_file = tmp_path / "missing-token"
    empty_file = tmp_path / "empty-token"
    empty_file.write_text(" \t\r\n", encoding="utf-8")
    bad_utf8 = tmp_path / "bad-utf8"
    bad_utf8.write_bytes(b"\xff\xfe")

    async def call_once(*, auth_token=None, auth_token_file=None) -> list[str]:
        recorder.seen.clear()
        ch = grpc.aio.insecure_channel(target) if external_channel else None
        client = Client(
            target,
            channel=ch,
            auth_token=auth_token,
            auth_token_file=auth_token_file,
        )
        try:
            await client.server_info()
        finally:
            await client.close()
            if ch is not None:
                await ch.close()
        assert len(recorder.seen) == 1
        return recorder.seen[0][1]

    async def construct_expecting(
        exc: type[Exception], match: str, **kwargs
    ) -> None:
        ch = grpc.aio.insecure_channel(target) if external_channel else None
        try:
            with pytest.raises(exc, match=match):
                Client(target, channel=ch, **kwargs)
        finally:
            if ch is not None:
                await ch.close()

    try:
        # Both env vars set with no argument -> error at construction.
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "env-tok")
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(env_file))
        await construct_expecting(
            ValueError, "SUBSTRATE_ENV_AUTH_TOKEN.*SUBSTRATE_ENV_AUTH_TOKEN_FILE"
        )

        # Explicit auth_token wins over both env vars (even when env file is missing).
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(missing_file))
        assert await call_once(auth_token="explicit") == ["Bearer explicit"]

        # Explicit auth_token="" opts out of both env vars and sends no token.
        assert await call_once(auth_token="") == []

        # Explicit auth_token_file wins over both env vars.
        assert await call_once(auth_token_file=arg_file) == ["Bearer from-arg-file"]

        # Whitespace-only SUBSTRATE_ENV_AUTH_TOKEN does not conflict with SUBSTRATE_ENV_AUTH_TOKEN_FILE.
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", " \n")
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(env_file))
        assert await call_once() == ["Bearer from-env-file"]

        # Whitespace-only SUBSTRATE_ENV_AUTH_TOKEN_FILE does not conflict with SUBSTRATE_ENV_AUTH_TOKEN.
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", " env-tok\n")
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", " \n")
        assert await call_once() == ["Bearer env-tok"]

        # Both whitespace-only -> no token.
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", " \n")
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", " \n")
        assert await call_once() == []

        # Passing both auth_token and auth_token_file is always an error at construction.
        monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
        monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)
        for tok, path in (
            ("explicit", str(arg_file)),
            ("", str(arg_file)),
            ("explicit", ""),
            ("", ""),
            ("explicit", str(missing_file)),
        ):
            await construct_expecting(
                ValueError,
                "auth_token.*auth_token_file",
                auth_token=tok,
                auth_token_file=path,
            )

        # Missing, empty, invalid UTF-8 or empty-path token file fails at construction.
        await construct_expecting(
            ValueError, re.escape(str(missing_file)), auth_token_file=missing_file
        )
        await construct_expecting(ValueError, "is empty", auth_token_file=empty_file)
        await construct_expecting(
            ValueError, re.escape(str(bad_utf8)), auth_token_file=bad_utf8
        )
        await construct_expecting(ValueError, "must not be empty", auth_token_file="")
        for name, content in (
            ("newline", "a\nb\n"),
            ("cr", "a\rb\n"),
            ("nul", "a\x00b\n"),
            ("utf8-bom", "\ufefftok\n"),
            ("non-ascii", "toké\n"),
        ):
            bad_tok = tmp_path / f"bad-{name}"
            bad_tok.write_text(content, encoding="utf-8")
            await construct_expecting(
                ValueError,
                f"{re.escape(str(bad_tok))}.*control or non-ASCII",
                auth_token_file=bad_tok,
            )

        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(missing_file))
        await construct_expecting(
            ValueError, f"SUBSTRATE_ENV_AUTH_TOKEN_FILE.*{re.escape(str(missing_file))}"
        )
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(empty_file))
        await construct_expecting(ValueError, "SUBSTRATE_ENV_AUTH_TOKEN_FILE.*is empty")
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tmp_path / "bad-newline"))
        await construct_expecting(
            ValueError,
            f"SUBSTRATE_ENV_AUTH_TOKEN_FILE.*{re.escape(str(tmp_path / 'bad-newline'))}.*control or non-ASCII",
        )
        monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)
        for bad_env in ("a\nb", "a\tb", "toké"):
            monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", bad_env)
            await construct_expecting(
                ValueError, "SUBSTRATE_ENV_AUTH_TOKEN.*control or non-ASCII"
            )
        monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)

        # Wrong type for auth_token_file (including a PathLike returning bytes) raises TypeError.
        class _BytesPath:
            def __fspath__(self) -> bytes:
                return b"/tmp/token"

        monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)
        for bad in (123, b"/tmp/token", _BytesPath()):
            await construct_expecting(TypeError, "auth_token_file", auth_token_file=bad)
    finally:
        await server.stop(None)


def _make_foreign_secret(value: str) -> object:
    class SecretStr:
        def __init__(self, v: str) -> None:
            self._v = v

        def get_secret_value(self) -> str:
            return self._v

        def __str__(self) -> str:
            return "**********"

    return SecretStr(value)


def _invalid_auth_tokens() -> list[tuple[str, object, str | None, str | None]]:
    """(id, value, leaked_substring, expected_type_fragment)."""

    class _NoneSecret(SecretStr):
        def get_secret_value(self):  # type: ignore[override]
            return None

    class _NonStrSecret(SecretStr):
        def get_secret_value(self):  # type: ignore[override]
            return b"nested-secret-bytes"

    class _NestedSecret(SecretStr):
        def get_secret_value(self):  # type: ignore[override]
            return SecretStr("inner-secret")

    foreign = _make_foreign_secret("foreign-secret-val")
    foreign_name = f"{type(foreign).__module__}.{type(foreign).__qualname__}"
    return [
        ("int", 123, "123", "not int"),
        ("bool", True, "True", "not bool"),
        ("bytes", b"super-secret-bytes", "super-secret-bytes", "not bytes"),
        ("bytearray", bytearray(b"arr-secret"), "arr-secret", "not bytearray"),
        ("path", Path("/tmp/path-secret"), "path-secret", f"not {type(Path()).__name__}"),
        ("object", object(), None, "not object"),
        ("foreign-secret", foreign, "foreign-secret-val", f"not {foreign_name}"),
        ("subclass-none", _NoneSecret("x"), None, "get_secret_value() must return a str, not NoneType"),
        (
            "subclass-non-str",
            _NonStrSecret("x"),
            "nested-secret-bytes",
            "get_secret_value() must return a str, not bytes",
        ),
        (
            "subclass-nested-secret",
            _NestedSecret("x"),
            "inner-secret",
            "get_secret_value() must return a str, not ate_env_rl.config.SecretStr",
        ),
    ]


@pytest.mark.parametrize("external_channel", [False, True], ids=["owned", "external"])
async def test_ca51_client_secretstr_auth_token(tmp_path, monkeypatch, external_channel):
    """CA-51: Client unwraps SecretStr tokens, treats SecretStr('') as '', and rejects conflicts."""
    server, target, recorder, fakes_proc = await _start_auth_server()
    arg_file = tmp_path / "tok"
    arg_file.write_text("from-file\n", encoding="utf-8")
    cfg = FleetConfig(endpoint=target, auth_token="s3cr3t-tok")
    assert isinstance(cfg.auth_token, SecretStr)

    try:
        ch = grpc.aio.insecure_channel(target) if external_channel else None
        client = Client(target, channel=ch, auth_token=cfg.auth_token)
        try:
            recorder.seen.clear()
            env = await client.create("dev1")
            await client.server_info()
            await env.write_file("/workspace/a.txt", b"hi")
            assert await env.read_file_bytes("/workspace/a.txt") == b"hi"
            fakes_proc.next_procs.append(
                FakeProc(chunks=[("stdout", b"ok\n")], exit_code=0, echo_stdin=True)
            )
            assert (await env.shell("cat", stdin=b"in")).exit_code == 0
            await env.delete()
            if not external_channel:
                stub = env_pb2_grpc.EnvironmentServiceStub(client._channel)
                await stub.GetServerInfo(env_pb2.GetServerInfoRequest())
            assert recorder.seen
            for method, vals in recorder.seen:
                assert vals == ["Bearer s3cr3t-tok"], f"unexpected auth on {method}: {vals}"
        finally:
            await client.close()
            if ch is not None:
                await ch.close()

        # Non-empty SecretStr overrides both env vars (even when the env file is missing).
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "env-tok")
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tmp_path / "missing"))
        for token, want in (
            (SecretStr("override-tok"), ["Bearer override-tok"]),
            (SecretStr(""), []),
        ):
            recorder.seen.clear()
            ch = grpc.aio.insecure_channel(target) if external_channel else None
            c = Client(target, channel=ch, auth_token=token)
            try:
                await c.server_info()
            finally:
                await c.close()
                if ch is not None:
                    await ch.close()
            assert recorder.seen == [("/ateenv.v1alpha.EnvironmentService/GetServerInfo", want)]

        # SecretStr("") with no env vars sends no header, and whitespace inside SecretStr is preserved like str.
        monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
        monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)
        recorder.seen.clear()
        ch = grpc.aio.insecure_channel(target) if external_channel else None
        c = Client(target, channel=ch, auth_token=SecretStr(""))
        try:
            await c.server_info()
        finally:
            await c.close()
            if ch is not None:
                await ch.close()
        assert recorder.seen == [("/ateenv.v1alpha.EnvironmentService/GetServerInfo", [])]

        ch = grpc.aio.insecure_channel(target) if external_channel else None
        c = Client(target, channel=ch, auth_token=SecretStr("  tok  "))
        try:
            assert c._auth_metadata() == (("authorization", "Bearer   tok  "),)
        finally:
            await c.close()
            if ch is not None:
                await ch.close()

        # Any non-None auth_token (including SecretStr, empty SecretStr, and invalid types)
        # combined with auth_token_file raises ValueError before type validation.
        for tok in (SecretStr("tok"), SecretStr(""), 123, b"bad"):
            ch = grpc.aio.insecure_channel(target) if external_channel else None
            try:
                with pytest.raises(ValueError, match="auth_token.*auth_token_file"):
                    Client(target, channel=ch, auth_token=tok, auth_token_file=arg_file)  # type: ignore[arg-type]
            finally:
                if ch is not None:
                    await ch.close()
    finally:
        await server.stop(None)


def _forbid_channel_creation(monkeypatch: pytest.MonkeyPatch) -> None:
    def _fail(*args, **kwargs):
        raise AssertionError("grpc channel must not be created for invalid auth_token")

    monkeypatch.setattr(grpc.aio, "insecure_channel", _fail)
    monkeypatch.setattr(grpc.aio, "secure_channel", _fail)


@pytest.mark.parametrize("external_channel", [False, True], ids=["owned", "external"])
async def test_ca51_client_rejects_invalid_auth_token_type(monkeypatch, external_channel):
    """CA-51: Client rejects non-str, non-SecretStr auth_token with TypeError before creating a channel."""
    # Keep env vars set so a SecretStr subclass returning None cannot silently fall back to them.
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "env-tok")
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", "/nonexistent/token")
    if not external_channel:
        _forbid_channel_creation(monkeypatch)
    targets = ("127.0.0.1:1",) if external_channel else ("127.0.0.1:1", "https://example.invalid:443")
    for label, bad, leaked, expected_type in _invalid_auth_tokens():
        for target in targets:
            ch = grpc.aio.insecure_channel(target) if external_channel else None
            try:
                with pytest.raises(TypeError) as exc_info:
                    Client(target, channel=ch, auth_token=bad)  # type: ignore[arg-type]
            finally:
                if ch is not None:
                    await ch.close()
            msg = str(exc_info.value)
            assert "auth_token" in msg, f"{label}: {msg}"
            if expected_type is not None:
                assert expected_type in msg, f"{label}: {msg}"
            if leaked is not None:
                assert leaked not in msg, f"{label} leaked token value: {msg}"


async def test_ca51_substrate_driver_secretstr_auth_token(tmp_path, monkeypatch):
    """CA-51: SubstrateBackendDriver unwraps SecretStr at construction and rejects invalid types."""
    server, target, recorder, _ = await _start_auth_server()
    cfg = FleetConfig(endpoint=target, auth_token="driver-secret")
    assert isinstance(cfg.auth_token, SecretStr)
    try:
        driver = SubstrateBackendDriver(target, auth_token=cfg.auth_token)
        assert driver.auth_token == "driver-secret"
        assert isinstance(driver.auth_token, str)
        try:
            recorder.seen.clear()
            await driver.client.server_info()
            assert recorder.seen == [
                ("/ateenv.v1alpha.EnvironmentService/GetServerInfo", ["Bearer driver-secret"])
            ]

            renewal = driver._new_renewal_client()
            try:
                recorder.seen.clear()
                await renewal.server_info()
                assert recorder.seen == [
                    ("/ateenv.v1alpha.EnvironmentService/GetServerInfo", ["Bearer driver-secret"])
                ]
            finally:
                await renewal.close()
        finally:
            await driver.close_async()

        # SecretStr("") unwraps to "" and opts out of both auth env vars.
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "env-tok")
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tmp_path / "missing"))
        opt_out = SubstrateBackendDriver(target, auth_token=SecretStr(""))
        assert opt_out.auth_token == ""
        try:
            recorder.seen.clear()
            await opt_out.client.server_info()
            assert recorder.seen == [("/ateenv.v1alpha.EnvironmentService/GetServerInfo", [])]
        finally:
            await opt_out.close_async()

        # Invalid types fail at construction even before accessing .client or when client is given.
        injected = Client(target, auth_token="")
        try:
            for label, bad, leaked, expected_type in _invalid_auth_tokens():
                for kwargs in ({}, {"client": injected}):
                    with pytest.raises(TypeError) as exc_info:
                        SubstrateBackendDriver(target, auth_token=bad, **kwargs)  # type: ignore[arg-type]
                    msg = str(exc_info.value)
                    assert "auth_token" in msg, f"{label}: {msg}"
                    if expected_type is not None:
                        assert expected_type in msg, f"{label}: {msg}"
                    if leaked is not None:
                        assert leaked not in msg, f"{label} leaked token value: {msg}"
        finally:
            await injected.close()
    finally:
        await server.stop(None)


async def test_ca51_reap_helpers_secretstr_auth_token(tmp_path, monkeypatch):
    """CA-51: reap, orphan-reap, and verify helpers unwrap SecretStr on every RPC and reject bad types."""
    server, target, recorder, _ = await _start_auth_server(environment_store=True)
    cfg = FleetConfig(endpoint=target, auth_token="reap-secret")
    assert isinstance(cfg.auth_token, SecretStr)
    seed_client = Client(target, auth_token=cfg.auth_token)
    try:
        async def _seed(env_id: str, run_id: str, owner: str = "owner-1") -> None:
            await seed_client.create(
                env_id,
                labels={FLEET_RUN_ID_LABEL: run_id, FLEET_OWNER_LABEL: owner},
            )

        # Async helpers: every RPC (GetServerInfo, ListEnvironments, DeleteEnvironment) carries the unwrapped token.
        await _seed("env-r1", "run-1")
        recorder.seen.clear()
        rep = await reap_by_label_async(target, "run-1", auth_token=cfg.auth_token)
        assert rep.deleted == ("env-r1",)
        methods = {m for m, _ in recorder.seen}
        assert "/ateenv.v1alpha.EnvironmentService/GetServerInfo" in methods
        assert "/ateenv.v1alpha.EnvironmentService/ListEnvironments" in methods
        assert "/ateenv.v1alpha.EnvironmentService/DeleteEnvironment" in methods
        assert all(vals == ["Bearer reap-secret"] for _, vals in recorder.seen), recorder.seen

        recorder.seen.clear()
        ver = await verify_by_label_async(target, "run-1", auth_token=cfg.auth_token)
        assert ver.checked == 0
        methods = {m for m, _ in recorder.seen}
        assert "/ateenv.v1alpha.EnvironmentService/GetServerInfo" in methods
        assert "/ateenv.v1alpha.EnvironmentService/ListEnvironments" in methods
        assert all(vals == ["Bearer reap-secret"] for _, vals in recorder.seen), recorder.seen

        await _seed("env-o1", "orphan-run")
        recorder.seen.clear()
        orep = await reap_orphans_async(
            target, alive_runs=["live-run"], min_age_s=0.0, auth_token=cfg.auth_token
        )
        assert orep.deleted == ("env-o1",)
        methods = {m for m, _ in recorder.seen}
        assert "/ateenv.v1alpha.EnvironmentService/GetServerInfo" in methods
        assert "/ateenv.v1alpha.EnvironmentService/ListEnvironments" in methods
        assert "/ateenv.v1alpha.EnvironmentService/DeleteEnvironment" in methods
        assert all(vals == ["Bearer reap-secret"] for _, vals in recorder.seen), recorder.seen

        # Sync wrappers forward SecretStr the same way.
        await _seed("env-r2", "run-2")
        recorder.seen.clear()
        srep = await asyncio.to_thread(reap_by_label, target, "run-2", auth_token=cfg.auth_token)
        assert srep.deleted == ("env-r2",)
        assert recorder.seen and all(vals == ["Bearer reap-secret"] for _, vals in recorder.seen), recorder.seen

        recorder.seen.clear()
        sver = await asyncio.to_thread(verify_by_label, target, "run-2", auth_token=cfg.auth_token)
        assert sver.checked == 0
        assert recorder.seen and all(vals == ["Bearer reap-secret"] for _, vals in recorder.seen), recorder.seen

        await _seed("env-o2", "orphan-run-2")
        recorder.seen.clear()
        sorep = await asyncio.to_thread(
            reap_orphans,
            target,
            alive_runs=["live-run"],
            min_age_s=0.0,
            auth_token=cfg.auth_token,
        )
        assert sorep.deleted == ("env-o2",)
        assert recorder.seen and all(vals == ["Bearer reap-secret"] for _, vals in recorder.seen), recorder.seen

        # SecretStr("") opts out of auth env vars across async and sync helpers.
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "env-tok")
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tmp_path / "missing"))
        for call in (
            lambda: reap_by_label_async(target, "run-2", auth_token=SecretStr("")),
            lambda: verify_by_label_async(target, "run-2", auth_token=SecretStr("")),
            lambda: reap_orphans_async(target, alive_runs=["live-run"], auth_token=SecretStr("")),
            lambda: asyncio.to_thread(reap_by_label, target, "run-2", auth_token=SecretStr("")),
            lambda: asyncio.to_thread(verify_by_label, target, "run-2", auth_token=SecretStr("")),
            lambda: asyncio.to_thread(
                reap_orphans, target, alive_runs=["live-run"], auth_token=SecretStr("")
            ),
        ):
            recorder.seen.clear()
            await call()
            assert recorder.seen and all(vals == [] for _, vals in recorder.seen), recorder.seen

        # Combining SecretStr (non-empty or empty) or a bad type with an existing Client still raises ValidationError.
        for tok in (SecretStr("tok"), SecretStr(""), 123):
            for call in (
                lambda t=tok: reap_by_label_async(seed_client, "run-2", auth_token=t),
                lambda t=tok: verify_by_label_async(seed_client, "run-2", auth_token=t),
                lambda t=tok: reap_orphans_async(seed_client, alive_runs=["live-run"], auth_token=t),
            ):
                with pytest.raises(ValidationError, match="existing Client"):
                    await call()

        # Invalid auth_token types raise TypeError before creating a channel or sending RPCs,
        # without leaking the value.
        monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
        monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)
        _forbid_channel_creation(monkeypatch)
        recorder.seen.clear()
        for label, bad, leaked, expected_type in _invalid_auth_tokens():
            for call in (
                lambda b=bad: reap_by_label_async(target, "run-2", auth_token=b),  # type: ignore[arg-type]
                lambda b=bad: verify_by_label_async(target, "run-2", auth_token=b),  # type: ignore[arg-type]
                lambda b=bad: reap_orphans_async(target, alive_runs=["live-run"], auth_token=b),  # type: ignore[arg-type]
                lambda b=bad: asyncio.to_thread(reap_by_label, target, "run-2", auth_token=b),  # type: ignore[arg-type]
                lambda b=bad: asyncio.to_thread(verify_by_label, target, "run-2", auth_token=b),  # type: ignore[arg-type]
                lambda b=bad: asyncio.to_thread(reap_orphans, target, alive_runs=["live-run"], auth_token=b),  # type: ignore[arg-type]
            ):
                with pytest.raises(TypeError) as exc_info:
                    await call()
                msg = str(exc_info.value)
                assert "auth_token" in msg, f"{label}: {msg}"
                if expected_type is not None:
                    assert expected_type in msg, f"{label}: {msg}"
                if leaked is not None:
                    assert leaked not in msg, f"{label} leaked token value: {msg}"
        assert recorder.seen == []
    finally:
        await seed_client.close()
        await server.stop(None)


class _FalsyStr(str):
    def __bool__(self) -> bool:
        return False


class _TokenEnum(str, Enum):
    TOK = "enum-tok"


class _RaisingSecretStr(SecretStr):
    def __init__(self) -> None:
        super().__init__("unused")

    def get_secret_value(self) -> str:
        raise AssertionError("get_secret_value() must not run when conflict raises first")


class _StrPathLike:
    def __init__(self, path: str) -> None:
        self._path = path

    def __fspath__(self) -> str:
        return self._path


class _BytesPathLike:
    def __fspath__(self) -> bytes:
        return b"/tmp/token"


class _IntPathLike:
    def __fspath__(self):
        return 123


class _RaisingPathLike:
    def __fspath__(self):
        raise TypeError("bad fspath")


def _invalid_auth_token_files() -> list[tuple[str, object]]:
    return [
        ("bytes", b"/tmp/token"),
        ("bytearray", bytearray(b"/tmp/token")),
        ("int", 123),
        ("bool", True),
        ("pathlike_bytes", _BytesPathLike()),
        ("pathlike_int", _IntPathLike()),
        ("pathlike_raising", _RaisingPathLike()),
    ]


async def test_ca52_resolve_auth_token_source_precedence_and_reload(tmp_path, monkeypatch):
    """CA-52: Shared resolver exports, precedence, None on unset, Client backing, and reload."""
    assert ate_env_rl.resolve_auth_token_source is ate_client_mod.resolve_auth_token_source
    assert ate_env_rl.AuthTokenSource is ate_client_mod.AuthTokenSource
    assert "resolve_auth_token_source" in ate_env_rl.__all__
    assert "AuthTokenSource" in ate_env_rl.__all__
    assert "resolve_auth_token_source" in ate_client_mod.__all__
    assert "AuthTokenSource" in ate_client_mod.__all__

    # Keyword-only signature.
    with pytest.raises(TypeError):
        resolve_auth_token_source("tok")  # type: ignore[misc]

    # Neither argument nor env variable (or whitespace-only env vars) returns None.
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)
    assert resolve_auth_token_source() is None
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "  \t\n ")
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", "  \n ")
    assert resolve_auth_token_source() is None

    # Explicit auth_token: verbatim str, SecretStr unwrap, str subclasses, and "" / SecretStr("") opt-out over env.
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "env-tok")
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tmp_path / "missing"))
    for arg, want in (
        ("  raw-tok  ", "  raw-tok  "),
        (SecretStr("secret-tok"), "secret-tok"),
        (SecretStr("  padded  "), "  padded  "),
        (_TokenEnum.TOK, "enum-tok"),
        (_FalsyStr("falsy-tok"), "falsy-tok"),
    ):
        src = resolve_auth_token_source(auth_token=arg)
        assert isinstance(src, AuthTokenSource)
        assert src.path is None
        val = src()
        assert val == want
        assert type(val) is str
    assert resolve_auth_token_source(auth_token="") is None
    assert resolve_auth_token_source(auth_token=SecretStr("")) is None

    # Explicit auth_token_file (str, Path, str subclasses, custom PathLike[str]) overrides both env vars.
    tok_file = tmp_path / "tok"
    tok_file.write_text("  tok-1 \r\n", encoding="utf-8")

    class _PathEnum(str, Enum):
        FILE = str(tok_file)

    for raw in (
        str(tok_file),
        tok_file,
        _StrPathLike(str(tok_file)),
        _PathEnum.FILE,
        _FalsyStr(str(tok_file)),
    ):
        src = resolve_auth_token_source(auth_token_file=raw)
        assert isinstance(src, AuthTokenSource)
        assert src.path == str(tok_file)
        assert type(src.path) is str
        assert src() == "tok-1"

    # Env fallback: SUBSTRATE_ENV_AUTH_TOKEN stripped (static) and SUBSTRATE_ENV_AUTH_TOKEN_FILE stripped (file).
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "  env-only \n")
    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)
    env_static = resolve_auth_token_source()
    assert isinstance(env_static, AuthTokenSource)
    assert env_static.path is None
    assert env_static() == "env-only"

    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN", raising=False)
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", f"  {tok_file}\n")
    env_file = resolve_auth_token_source()
    assert isinstance(env_file, AuthTokenSource)
    assert env_file.path == str(tok_file)
    assert env_file() == "tok-1"

    # Atomic replace reloads on stat change; reload failure clears cache and raises ValueError;
    # restoring a valid file recovers cleanly.
    _replace_file_atomic(tok_file, "tok-2\n")
    assert env_file() == "tok-2"
    tok_file.unlink()
    with pytest.raises(ValueError, match=r"^ate_env_rl: reading SUBSTRATE_ENV_AUTH_TOKEN_FILE "):
        env_file()
    assert env_file._file is not None and env_file._file._cached is None
    _replace_file_atomic(tok_file, "tok-3\n")
    assert env_file() == "tok-3"
    _replace_file_atomic(tok_file, "   \n")
    with pytest.raises(ValueError, match=r"^ate_env_rl: SUBSTRATE_ENV_AUTH_TOKEN_FILE .*is empty"):
        env_file()
    assert env_file._file._cached is None
    _replace_file_atomic(tok_file, "tok-4\n")
    assert env_file() == "tok-4"

    # Client.__init__ is backed by AuthTokenSource.
    client = Client("127.0.0.1:1", auth_token_file=tok_file)
    try:
        assert isinstance(client._auth_token_source, AuthTokenSource)
        assert client._auth_token_source.path == str(tok_file)
        assert client._auth_token_source() == "tok-4"
    finally:
        await client.close()


def test_ca52_auth_token_source_concurrent_reload(tmp_path, monkeypatch):
    """CA-52: File-backed AuthTokenSource reloads safely across concurrent threads."""
    tok_file = tmp_path / "rot-token"
    tok_file.write_text("tok-000\n", encoding="utf-8")
    src = resolve_auth_token_source(auth_token_file=tok_file)
    assert src is not None

    valid_tokens = {f"tok-{i:03d}" for i in range(60)} | {f"longer-token-{i}" for i in range(60)}
    stop = threading.Event()
    errors: list[BaseException] = []
    num_readers = 6
    seen_counts = [0] * num_readers
    start_barrier = threading.Barrier(num_readers + 1, timeout=10.0)

    def _reader(idx: int) -> None:
        try:
            start_barrier.wait()
            while True:
                val = src()
                if val not in valid_tokens:
                    raise AssertionError(f"unexpected token {val!r}")
                seen_counts[idx] += 1
                if stop.is_set():
                    break
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_reader, args=(i,)) for i in range(num_readers)]
    for t in threads:
        t.start()
    try:
        start_barrier.wait()
        for i in range(1, 60):
            tok = f"tok-{i:03d}" if i % 2 == 0 else f"longer-token-{i}"
            _replace_file_atomic(tok_file, f"{tok}\n")
    finally:
        stop.set()
        for t in threads:
            t.join(timeout=10.0)
            assert not t.is_alive()

    assert not errors, errors
    assert all(c > 0 for c in seen_counts), seen_counts
    assert src() == "longer-token-59"

    # Concurrent failure on removed file raises ValueError without deadlocking and recovers.
    tok_file.unlink()
    barrier = threading.Barrier(4, timeout=10.0)
    fail_errors: list[BaseException] = []

    def _failing_reader() -> None:
        barrier.wait()
        try:
            src()
        except ValueError as exc:
            fail_errors.append(exc)

    fail_threads = [threading.Thread(target=_failing_reader) for _ in range(4)]
    for t in fail_threads:
        t.start()
    for t in fail_threads:
        t.join(timeout=10.0)
        assert not t.is_alive()
    assert len(fail_errors) == 4
    _replace_file_atomic(tok_file, "recovered-tok\n")
    assert src() == "recovered-tok"

    # Deterministic serialization check: hold a reloading reader in os.fstat and confirm a
    # concurrent reader waits for the reload and reuses the cached value (one open).
    _replace_file_atomic(tok_file, "serialized-tok\n")
    expected_st = os.stat(tok_file)
    real_open = builtins.open
    real_fstat = os.fstat
    target_path = str(tok_file)
    probe_lock = threading.Lock()
    open_count = 0
    held_once = False
    in_fstat = threading.Event()
    release_fstat = threading.Event()
    second_started = threading.Event()
    second_returned = threading.Event()
    serialized_results: list[str | None] = [None, None]
    serialized_errors: list[BaseException | None] = [None, None]

    def _counting_open(file, *args, **kwargs):
        nonlocal open_count
        if file == target_path or (
            isinstance(file, os.PathLike) and os.fspath(file) == target_path
        ):
            with probe_lock:
                open_count += 1
        return real_open(file, *args, **kwargs)

    def _blocking_fstat(fd):
        nonlocal held_once
        st = real_fstat(fd)
        should_hold = False
        if st.st_dev == expected_st.st_dev and st.st_ino == expected_st.st_ino:
            with probe_lock:
                if not held_once:
                    held_once = True
                    should_hold = True
        if should_hold:
            in_fstat.set()
            if not release_fstat.wait(timeout=5.0):
                raise AssertionError("timed out waiting to release os.fstat")
        return st

    def _first_reader() -> None:
        try:
            serialized_results[0] = src()
        except BaseException as exc:
            serialized_errors[0] = exc

    def _second_reader() -> None:
        second_started.set()
        try:
            serialized_results[1] = src()
        except BaseException as exc:
            serialized_errors[1] = exc
        finally:
            second_returned.set()

    with monkeypatch.context() as mp:
        mp.setattr(builtins, "open", _counting_open)
        mp.setattr(os, "fstat", _blocking_fstat)
        t1 = threading.Thread(target=_first_reader)
        t2 = threading.Thread(target=_second_reader)
        t1.start()
        try:
            assert in_fstat.wait(timeout=5.0), "first reader did not reach os.fstat"
            t2.start()
            assert second_started.wait(timeout=5.0)
            assert not second_returned.wait(timeout=0.05), (
                "second reader returned before first reader left os.fstat"
            )
        finally:
            release_fstat.set()
            t1.join(timeout=5.0)
            if t2.ident is not None:
                t2.join(timeout=5.0)

    assert not t1.is_alive()
    assert not t2.is_alive()
    assert serialized_errors == [None, None], serialized_errors
    assert serialized_results == ["serialized-tok", "serialized-tok"]
    assert open_count == 1


def test_ca52_auth_token_source_redacts_and_deepcopy(tmp_path):
    """CA-52: AuthTokenSource redacts static and cached tokens in repr/str and deepcopy returns self."""
    static_secret = "s3cr3t-static-value"
    static_src = resolve_auth_token_source(auth_token=static_secret)
    assert static_src is not None
    assert static_secret not in repr(static_src)
    assert static_secret not in str(static_src)
    assert copy.copy(static_src) is static_src
    assert copy.deepcopy(static_src) is static_src

    file_secret = "s3cr3t-file-value"
    tok_file = tmp_path / "tok"
    tok_file.write_text(f"{file_secret}\n", encoding="utf-8")
    file_src = resolve_auth_token_source(auth_token_file=tok_file)
    assert file_src is not None
    assert file_secret not in repr(file_src)
    assert file_secret not in str(file_src)
    assert file_src._file is not None and file_secret not in repr(file_src._file)
    assert str(tok_file) in repr(file_src)

    @dataclasses.dataclass
    class _Holder:
        source: AuthTokenSource

    holder = _Holder(source=file_src)
    copied = copy.deepcopy(holder)
    assert copied.source is file_src
    assert copy.copy(file_src) is file_src
    assert copy.deepcopy(file_src) is file_src

    rotated = "s3cr3t-rotated-value"
    _replace_file_atomic(tok_file, f"{rotated}\n")
    assert copied.source() == rotated
    assert rotated not in repr(file_src)
    assert rotated not in str(file_src)


def test_ca52_resolve_auth_token_source_errors(tmp_path, monkeypatch):
    """CA-52: Conflict order, invalid types, empty/corrupt files, prefixes, and env errors."""
    tok_file = tmp_path / "tok"
    tok_file.write_text("ok\n", encoding="utf-8")

    # Conflict wins before unwrapping or type checks on either argument.
    for tok, file_arg in (
        ("tok", tok_file),
        ("", tok_file),
        (SecretStr(""), tok_file),
        (_RaisingSecretStr(), _RaisingPathLike()),
        (123, b"/bad"),
        (b"tok", 456),
    ):
        with pytest.raises(ValueError, match="auth_token.*auth_token_file"):
            resolve_auth_token_source(auth_token=tok, auth_token_file=file_arg)  # type: ignore[arg-type]

    # Invalid auth_token types follow CA-51 without leaking values.
    for label, bad, leaked, expected_type in _invalid_auth_tokens():
        with pytest.raises(TypeError) as exc_info:
            resolve_auth_token_source(auth_token=bad)  # type: ignore[arg-type]
        msg = str(exc_info.value)
        assert "auth_token" in msg, f"{label}: {msg}"
        if expected_type is not None:
            assert expected_type in msg, f"{label}: {msg}"
        if leaked is not None:
            assert leaked not in msg, f"{label} leaked token value: {msg}"

    # Invalid auth_token_file types raise TypeError without leaking payloads.
    for label, bad in _invalid_auth_token_files():
        with pytest.raises(TypeError, match="auth_token_file") as exc_info:
            resolve_auth_token_source(auth_token_file=bad)  # type: ignore[arg-type]
        assert "/tmp/token" not in str(exc_info.value), f"{label} leaked bytes payload"

    # Empty auth_token_file keeps the ate_env_rl: auth_token_file prefix (matched by cli.py).
    for empty in ("", _StrPathLike("")):
        with pytest.raises(ValueError, match=r"^ate_env_rl: auth_token_file "):
            resolve_auth_token_source(auth_token_file=empty)

    # Missing, NUL-byte, non-UTF-8, empty, control, and non-ASCII files keep exact cli.py prefixes.
    with pytest.raises(ValueError, match=r"^ate_env_rl: reading auth_token_file "):
        resolve_auth_token_source(auth_token_file=tmp_path / "missing")

    with pytest.raises(ValueError, match=r"^ate_env_rl: reading auth_token_file "):
        resolve_auth_token_source(auth_token_file="bad\x00path")

    bad_utf8 = tmp_path / "bad_utf8"
    bad_utf8.write_bytes(b"\xff\xfe")
    with pytest.raises(ValueError, match=r"^ate_env_rl: reading auth_token_file "):
        resolve_auth_token_source(auth_token_file=bad_utf8)

    empty_file = tmp_path / "empty"
    empty_file.write_text("   \n\t ", encoding="utf-8")
    with pytest.raises(ValueError, match=r"^ate_env_rl: auth_token_file .*is empty"):
        resolve_auth_token_source(auth_token_file=empty_file)

    ctrl_file = tmp_path / "ctrl"
    ctrl_file.write_text("bad\ntoken", encoding="utf-8")
    with pytest.raises(ValueError, match=r"^ate_env_rl: auth_token_file .*control or non-ASCII"):
        resolve_auth_token_source(auth_token_file=ctrl_file)

    non_ascii = tmp_path / "non_ascii"
    non_ascii.write_text("tok-\u00e9", encoding="utf-8")
    with pytest.raises(ValueError, match=r"^ate_env_rl: auth_token_file .*control or non-ASCII"):
        resolve_auth_token_source(auth_token_file=non_ascii)

    # Conflicting env vars and invalid SUBSTRATE_ENV_AUTH_TOKEN.
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "env-tok")
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tok_file))
    with pytest.raises(ValueError, match="SUBSTRATE_ENV_AUTH_TOKEN.*SUBSTRATE_ENV_AUTH_TOKEN_FILE"):
        resolve_auth_token_source()

    monkeypatch.delenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", raising=False)
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "bad\ntok")
    with pytest.raises(ValueError, match="SUBSTRATE_ENV_AUTH_TOKEN.*control or non-ASCII") as exc_info:
        resolve_auth_token_source()
    assert "bad\ntok" not in str(exc_info.value)

    # Direct construction without internal factories is refused.
    with pytest.raises(ValueError, match="resolve_auth_token_source"):
        AuthTokenSource()


async def test_ca53_substrate_driver_and_fleet_auth_token_file(tmp_path, monkeypatch):
    """CA-53: SubstrateBackendDriver and SandboxFleet/AsyncSandboxFleet support auth_token_file."""
    server, target, recorder, _ = await _start_auth_server()
    tok_file = tmp_path / "driver-tok"
    tok_file.write_text("  tok-1 \n", encoding="utf-8")
    injected = Client(target, auth_token="")
    try:
        # Keyword-only auth_token_file on SubstrateBackendDriver.
        with pytest.raises(TypeError):
            SubstrateBackendDriver(target, "ate-env", "c2", None, tok_file)  # type: ignore[misc]

        # Conflict check runs before unwrapping or type-checking either argument (with or without client).
        for kwargs in ({}, {"client": injected}):
            for tok, file_arg in (
                ("tok", tok_file),
                (SecretStr(""), tok_file),
                (123, b"/bad"),
                (b"tok", 456),
            ):
                with pytest.raises(ValueError, match="auth_token.*auth_token_file"):
                    SubstrateBackendDriver(
                        target, auth_token=tok, auth_token_file=file_arg, **kwargs  # type: ignore[arg-type]
                    )

        # Invalid auth_token_file types raise TypeError; "" raises ValueError (with or without client).
        for kwargs in ({}, {"client": injected}):
            for _, bad in _invalid_auth_token_files():
                with pytest.raises(TypeError, match="auth_token_file"):
                    SubstrateBackendDriver(target, auth_token_file=bad, **kwargs)  # type: ignore[arg-type]
            for empty in ("", _StrPathLike("")):
                with pytest.raises(ValueError, match="auth_token_file"):
                    SubstrateBackendDriver(target, auth_token_file=empty, **kwargs)

        # With client=None, missing or invalid file fails eagerly at construction before channel creation.
        with monkeypatch.context() as mp:
            _forbid_channel_creation(mp)
            with pytest.raises(ValueError, match=r"^ate_env_rl: reading auth_token_file "):
                SubstrateBackendDriver(target, auth_token_file=tmp_path / "missing")

        # With client=None and auth_token_file=None, ambient SUBSTRATE_ENV_AUTH_TOKEN_FILE is NOT read eagerly.
        with monkeypatch.context() as mp:
            mp.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tmp_path / "missing-ambient"))
            lazy_drv = SubstrateBackendDriver(target)
            assert lazy_drv.auth_token is None
            assert lazy_drv.auth_token_file is None

        # With client provided, auth_token_file (including str subclasses) is normalized to str and NOT read.
        drv_injected = SubstrateBackendDriver(
            target, auth_token_file=_FalsyStr(str(tmp_path / "missing")), client=injected
        )
        assert drv_injected.auth_token is None
        assert drv_injected.auth_token_file == str(tmp_path / "missing")
        assert type(drv_injected.auth_token_file) is str

        # Valid file overrides both env vars and reloads on atomic replace for main and renewal clients.
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "env-tok")
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tmp_path / "missing-env"))
        driver = SubstrateBackendDriver(target, auth_token_file=tok_file)
        assert driver.auth_token is None
        assert driver.auth_token_file == str(tok_file)
        assert type(driver.auth_token_file) is str
        try:
            recorder.seen.clear()
            await driver.client.server_info()
            assert recorder.seen == [
                ("/ateenv.v1alpha.EnvironmentService/GetServerInfo", ["Bearer tok-1"])
            ]

            renewal = driver._new_renewal_client()
            try:
                recorder.seen.clear()
                await renewal.server_info()
                assert recorder.seen == [
                    ("/ateenv.v1alpha.EnvironmentService/GetServerInfo", ["Bearer tok-1"])
                ]

                _replace_file_atomic(tok_file, "tok-2\n")
                recorder.seen.clear()
                await driver.client.server_info()
                await renewal.server_info()
                assert recorder.seen == [
                    ("/ateenv.v1alpha.EnvironmentService/GetServerInfo", ["Bearer tok-2"]),
                    ("/ateenv.v1alpha.EnvironmentService/GetServerInfo", ["Bearer tok-2"]),
                ]
            finally:
                await renewal.close()
        finally:
            await driver.close_async()

        # SandboxFleet and AsyncSandboxFleet forward auth_token_file from FleetConfig and reload.
        _replace_file_atomic(tok_file, "fleet-tok-1\n")
        cfg = FleetConfig(endpoint=target, auth_token_file=tok_file)
        fleet = SandboxFleet(cfg)
        assert isinstance(fleet.backend, SubstrateBackendDriver)
        assert fleet.backend.auth_token is None
        assert fleet.backend.auth_token_file == str(tok_file)
        try:
            recorder.seen.clear()
            await fleet.backend.client.server_info()
            assert recorder.seen == [
                ("/ateenv.v1alpha.EnvironmentService/GetServerInfo", ["Bearer fleet-tok-1"])
            ]
        finally:
            await fleet.backend.close_async()

        async_fleet = AsyncSandboxFleet(cfg)
        assert isinstance(async_fleet.backend, SubstrateBackendDriver)
        assert async_fleet.backend.auth_token is None
        assert async_fleet.backend.auth_token_file == str(tok_file)
        try:
            _replace_file_atomic(tok_file, "fleet-tok-2\n")
            recorder.seen.clear()
            await async_fleet.backend.client.server_info()
            assert recorder.seen == [
                ("/ateenv.v1alpha.EnvironmentService/GetServerInfo", ["Bearer fleet-tok-2"])
            ]
        finally:
            await async_fleet.close_async()

        # FleetConfig(auth_token="") (SecretStr("")) passes "" to SubstrateBackendDriver and opts out of env.
        opt_out_cfg = FleetConfig(endpoint=target, auth_token="")
        for fleet_obj in (SandboxFleet(opt_out_cfg), AsyncSandboxFleet(opt_out_cfg)):
            backend = fleet_obj.backend
            assert isinstance(backend, SubstrateBackendDriver)
            assert backend.auth_token == ""
            assert backend.auth_token_file is None
            try:
                recorder.seen.clear()
                await backend.client.server_info()
                assert recorder.seen == [
                    ("/ateenv.v1alpha.EnvironmentService/GetServerInfo", [])
                ]
            finally:
                await backend.close_async()
    finally:
        await injected.close()
        await server.stop(None)


async def test_ca54_reap_helpers_auth_token_file_and_reload(tmp_path, monkeypatch):
    """CA-54: Reap, orphan-reap, and verify helpers forward auth_token_file and reload between RPCs."""
    server, target, recorder, _ = await _start_auth_server(environment_store=True)
    tok_file = tmp_path / "reap-tok"
    tok_file.write_text("  reap-tok-1 \r\n", encoding="utf-8")
    seed_client = Client(target, auth_token="seed-tok")
    try:
        async def _seed(env_id: str, run_id: str, owner: str = "owner-1") -> None:
            await seed_client.create(
                env_id,
                labels={FLEET_RUN_ID_LABEL: run_id, FLEET_OWNER_LABEL: owner},
            )

        # Explicit auth_token_file overrides both env vars (even when env file is missing).
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "env-tok")
        monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN_FILE", str(tmp_path / "missing-env"))

        # Async helpers: send trimmed token on every RPC (Path and str inputs).
        await _seed("env-r1", "run-1")
        recorder.seen.clear()
        rep = await reap_by_label_async(target, "run-1", auth_token_file=tok_file)
        assert rep.deleted == ("env-r1",)
        methods = {m for m, _ in recorder.seen}
        assert "/ateenv.v1alpha.EnvironmentService/GetServerInfo" in methods
        assert "/ateenv.v1alpha.EnvironmentService/ListEnvironments" in methods
        assert "/ateenv.v1alpha.EnvironmentService/DeleteEnvironment" in methods
        assert all(vals == ["Bearer reap-tok-1"] for _, vals in recorder.seen), recorder.seen

        recorder.seen.clear()
        ver = await verify_by_label_async(target, "run-1", auth_token_file=str(tok_file))
        assert ver.checked == 0
        assert recorder.seen and all(vals == ["Bearer reap-tok-1"] for _, vals in recorder.seen)

        await _seed("env-o1", "orphan-run")
        recorder.seen.clear()
        orep = await reap_orphans_async(
            target, alive_runs=["live-run"], min_age_s=0.0, auth_token_file=tok_file
        )
        assert orep.deleted == ("env-o1",)
        assert recorder.seen and all(vals == ["Bearer reap-tok-1"] for _, vals in recorder.seen)

        # Sync wrappers forward auth_token_file the same way.
        await _seed("env-r2", "run-2")
        recorder.seen.clear()
        srep = await asyncio.to_thread(reap_by_label, target, "run-2", auth_token_file=tok_file)
        assert srep.deleted == ("env-r2",)
        assert recorder.seen and all(vals == ["Bearer reap-tok-1"] for _, vals in recorder.seen)

        recorder.seen.clear()
        sver = await asyncio.to_thread(
            verify_by_label, target, "run-2", auth_token_file=str(tok_file)
        )
        assert sver.checked == 0
        assert recorder.seen and all(vals == ["Bearer reap-tok-1"] for _, vals in recorder.seen)

        await _seed("env-o2", "orphan-run-2")
        recorder.seen.clear()
        sorep = await asyncio.to_thread(
            reap_orphans,
            target,
            alive_runs=["live-run"],
            min_age_s=0.0,
            auth_token_file=tok_file,
        )
        assert sorep.deleted == ("env-o2",)
        assert recorder.seen and all(vals == ["Bearer reap-tok-1"] for _, vals in recorder.seen)

        # Atomic replace between RPCs reloads on DeleteEnvironment in reap_by_label_async.
        await _seed("env-rot-1", "run-rot")
        _replace_file_atomic(tok_file, "rot-a\n")

        def _rotate_after_list(method: str) -> None:
            if method == "/ateenv.v1alpha.EnvironmentService/ListEnvironments":
                _replace_file_atomic(tok_file, "rot-b\n")

        recorder.seen.clear()
        recorder.on_call = _rotate_after_list
        try:
            rot_rep = await reap_by_label_async(target, "run-rot", auth_token_file=tok_file)
        finally:
            recorder.on_call = None
        assert rot_rep.deleted == ("env-rot-1",)
        by_method = dict(recorder.seen)
        assert by_method["/ateenv.v1alpha.EnvironmentService/GetServerInfo"] == ["Bearer rot-a"]
        assert by_method["/ateenv.v1alpha.EnvironmentService/ListEnvironments"] == ["Bearer rot-a"]
        assert by_method["/ateenv.v1alpha.EnvironmentService/DeleteEnvironment"] == ["Bearer rot-b"]

        # Atomic replace between RPCs reloads on DeleteEnvironment in reap_orphans_async.
        await _seed("env-rot-2", "orphan-rot")
        _replace_file_atomic(tok_file, "orphan-a\n")

        def _rotate_orphan_after_list(method: str) -> None:
            if method == "/ateenv.v1alpha.EnvironmentService/ListEnvironments":
                _replace_file_atomic(tok_file, "orphan-b\n")

        recorder.seen.clear()
        recorder.on_call = _rotate_orphan_after_list
        try:
            orot_rep = await reap_orphans_async(
                target, alive_runs=["live-run"], min_age_s=0.0, auth_token_file=tok_file
            )
        finally:
            recorder.on_call = None
        assert orot_rep.deleted == ("env-rot-2",)
        by_method = dict(recorder.seen)
        assert by_method["/ateenv.v1alpha.EnvironmentService/ListEnvironments"] == ["Bearer orphan-a"]
        assert by_method["/ateenv.v1alpha.EnvironmentService/DeleteEnvironment"] == ["Bearer orphan-b"]

        # Atomic replace between verify_by_label_async polls reloads on the next ListEnvironments.
        _replace_file_atomic(tok_file, "poll-1\n")
        now = [0.0]

        async def _fake_sleep(dt: float) -> None:
            now[0] += dt
            _replace_file_atomic(tok_file, "poll-2\n")

        recorder.seen.clear()
        vrep = await verify_by_label_async(
            target,
            "run-clean",
            auth_token_file=tok_file,
            settle_s=1.0,
            poll_s=1.0,
            _clock=lambda: now[0],
            _sleep=_fake_sleep,
        )
        assert vrep.checked == 0
        list_auths = [
            vals for m, vals in recorder.seen if m == "/ateenv.v1alpha.EnvironmentService/ListEnvironments"
        ]
        assert list_auths == [["Bearer poll-1"], ["Bearer poll-2"]]
    finally:
        await seed_client.close()
        await server.stop(None)


async def test_ca54_reap_helpers_auth_token_file_errors(tmp_path, monkeypatch):
    """CA-54: Reap and verify auth_token_file validation, existing-Client rejection, and reload failures."""
    server, target, recorder, _ = await _start_auth_server(environment_store=True)
    tok_file = tmp_path / "reap-err-tok"
    tok_file.write_text("good-tok\n", encoding="utf-8")
    seed_client = Client(target, auth_token="seed-tok")
    try:
        async def _seed(env_id: str, run_id: str, owner: str = "owner-1") -> None:
            await seed_client.create(
                env_id,
                labels={FLEET_RUN_ID_LABEL: run_id, FLEET_OWNER_LABEL: owner},
            )

        # Keyword-only auth_token_file enforcement on all six helpers.
        with pytest.raises(TypeError):
            await reap_by_label_async(target, "run-1", tok_file)  # type: ignore[misc]
        with pytest.raises(TypeError):
            reap_by_label(target, "run-1", tok_file)  # type: ignore[misc]
        with pytest.raises(TypeError):
            await reap_orphans_async(target, tok_file)  # type: ignore[misc]
        with pytest.raises(TypeError):
            reap_orphans(target, tok_file)  # type: ignore[misc]
        with pytest.raises(TypeError):
            await verify_by_label_async(target, "run-1", tok_file)  # type: ignore[misc]
        with pytest.raises(TypeError):
            verify_by_label(target, "run-1", tok_file)  # type: ignore[misc]

        # Async helpers reject any non-None auth_token_file (or both) with an existing Client before any RPC.
        recorder.seen.clear()
        for kwargs in (
            {"auth_token_file": tok_file},
            {"auth_token_file": ""},
            {"auth_token_file": 123},
            {"auth_token": "tok", "auth_token_file": tok_file},
        ):
            for call in (
                lambda kw=kwargs: reap_by_label_async(seed_client, "run-1", **kw),
                lambda kw=kwargs: verify_by_label_async(seed_client, "run-1", **kw),
                lambda kw=kwargs: reap_orphans_async(seed_client, alive_runs=["live"], **kw),
            ):
                with pytest.raises(ValidationError, match="existing Client"):
                    await call()
        assert recorder.seen == []

        # Sync helpers still reject Client via _validate_sync_endpoint.
        for call, async_name in (
            (lambda: reap_by_label(seed_client, "run-1", auth_token_file=tok_file), "reap_by_label_async"),  # type: ignore[arg-type]
            (lambda: verify_by_label(seed_client, "run-1", auth_token_file=tok_file), "verify_by_label_async"),  # type: ignore[arg-type]
            (lambda: reap_orphans(seed_client, alive_runs=["live"], auth_token_file=tok_file), "reap_orphans_async"),  # type: ignore[arg-type]
        ):
            with pytest.raises(ValidationError, match=async_name):
                call()

        # Reload failure during GetServerInfo raises ValueError out of the helper before any RPC.
        file_client = Client(target, auth_token_file=tok_file)
        try:
            tok_file.unlink()
            recorder.seen.clear()
            for call in (
                lambda: reap_by_label_async(file_client, "run-1"),
                lambda: reap_orphans_async(file_client, alive_runs=["live"]),
                lambda: verify_by_label_async(file_client, "run-1"),
            ):
                with pytest.raises(ValueError, match="reading auth_token_file"):
                    await call()
            assert recorder.seen == []
        finally:
            await file_client.close()

        # Reload failure during ListEnvironments raises ValueError out of the helper.
        _replace_file_atomic(tok_file, "before-list\n")

        def _break_after_server_info(method: str) -> None:
            if method == "/ateenv.v1alpha.EnvironmentService/GetServerInfo":
                _replace_file_atomic(tok_file, "   \n")

        recorder.on_call = _break_after_server_info
        try:
            with pytest.raises(ValueError, match="is empty"):
                await reap_by_label_async(target, "run-1", auth_token_file=tok_file)
            _replace_file_atomic(tok_file, "before-list\n")
            with pytest.raises(ValueError, match="is empty"):
                await reap_orphans_async(target, alive_runs=["live"], auth_token_file=tok_file)
            _replace_file_atomic(tok_file, "before-list\n")
            with pytest.raises(ValueError, match="is empty"):
                await verify_by_label_async(target, "run-1", auth_token_file=tok_file)
        finally:
            recorder.on_call = None

        # Reload failure during verify_by_label polling raises ValueError out of the helper.
        _replace_file_atomic(tok_file, "poll-ok\n")
        now = [0.0]

        async def _break_on_sleep(dt: float) -> None:
            now[0] += dt
            tok_file.unlink()

        with pytest.raises(ValueError, match="reading auth_token_file"):
            await verify_by_label_async(
                target,
                "run-clean",
                auth_token_file=tok_file,
                settle_s=1.0,
                poll_s=1.0,
                _clock=lambda: now[0],
                _sleep=_break_on_sleep,
            )

        # Reload failure during DeleteEnvironment is recorded in ReapReport.failed by _delete_matched
        # without sending DeleteEnvironment RPCs (for both reap_by_label and reap_orphans).
        await _seed("env-del-fail", "run-del-fail")
        _replace_file_atomic(tok_file, "before-del\n")

        def _break_after_list(method: str) -> None:
            if method == "/ateenv.v1alpha.EnvironmentService/ListEnvironments":
                _replace_file_atomic(tok_file, "   \n")

        recorder.seen.clear()
        recorder.on_call = _break_after_list
        try:
            fail_rep = await reap_by_label_async(target, "run-del-fail", auth_token_file=tok_file)
        finally:
            recorder.on_call = None
        assert fail_rep.matched == ("env-del-fail",)
        assert fail_rep.deleted == ()
        assert "env-del-fail" in fail_rep.failed
        assert "ValueError" in fail_rep.failed["env-del-fail"]
        assert not any(m.endswith("/DeleteEnvironment") for m, _ in recorder.seen)

        _replace_file_atomic(tok_file, "before-orphan-del\n")
        recorder.seen.clear()
        recorder.on_call = _break_after_list
        try:
            orphan_fail = await reap_orphans_async(
                target, alive_runs=["live"], min_age_s=0.0, auth_token_file=tok_file
            )
        finally:
            recorder.on_call = None
        assert "env-del-fail" in orphan_fail.failed
        assert "ValueError" in orphan_fail.failed["env-del-fail"]
        assert not any(m.endswith("/DeleteEnvironment") for m, _ in recorder.seen)

        # With a target string, conflicts, bad types, and empty/invalid files fail before channel
        # creation, RPC, or settle_s sleep.
        _replace_file_atomic(tok_file, "good-tok\n")
        _forbid_channel_creation(monkeypatch)
        recorder.seen.clear()
        sleep_called = False

        async def _forbid_sleep(dt: float) -> None:
            nonlocal sleep_called
            sleep_called = True
            raise AssertionError("settle_s sleep must not run on invalid auth_token_file")

        for tok, file_arg in (
            ("tok", tok_file),
            ("", tok_file),
            (SecretStr(""), tok_file),
            (123, tok_file),
            ("tok", 123),
        ):
            for call in (
                lambda t=tok, f=file_arg: reap_by_label_async(target, "run-1", auth_token=t, auth_token_file=f),  # type: ignore[arg-type]
                lambda t=tok, f=file_arg: reap_orphans_async(target, alive_runs=["live"], auth_token=t, auth_token_file=f),  # type: ignore[arg-type]
                lambda t=tok, f=file_arg: verify_by_label_async(target, "run-1", auth_token=t, auth_token_file=f, settle_s=5.0, _sleep=_forbid_sleep),  # type: ignore[arg-type]
                lambda t=tok, f=file_arg: asyncio.to_thread(reap_by_label, target, "run-1", auth_token=t, auth_token_file=f),  # type: ignore[arg-type]
                lambda t=tok, f=file_arg: asyncio.to_thread(reap_orphans, target, alive_runs=["live"], auth_token=t, auth_token_file=f),  # type: ignore[arg-type]
                lambda t=tok, f=file_arg: asyncio.to_thread(verify_by_label, target, "run-1", auth_token=t, auth_token_file=f, settle_s=5.0),  # type: ignore[arg-type]
            ):
                with pytest.raises(ValueError, match="auth_token.*auth_token_file"):
                    await call()

        for _, bad in _invalid_auth_token_files():
            for call in (
                lambda b=bad: reap_by_label_async(target, "run-1", auth_token_file=b),  # type: ignore[arg-type]
                lambda b=bad: reap_orphans_async(target, alive_runs=["live"], auth_token_file=b),  # type: ignore[arg-type]
                lambda b=bad: verify_by_label_async(target, "run-1", auth_token_file=b, settle_s=5.0, _sleep=_forbid_sleep),  # type: ignore[arg-type]
                lambda b=bad: asyncio.to_thread(reap_by_label, target, "run-1", auth_token_file=b),  # type: ignore[arg-type]
                lambda b=bad: asyncio.to_thread(reap_orphans, target, alive_runs=["live"], auth_token_file=b),  # type: ignore[arg-type]
                lambda b=bad: asyncio.to_thread(verify_by_label, target, "run-1", auth_token_file=b, settle_s=5.0),  # type: ignore[arg-type]
            ):
                with pytest.raises(TypeError, match="auth_token_file"):
                    await call()

        bad_file = tmp_path / "empty-file"
        bad_file.write_text("   \n", encoding="utf-8")
        for invalid_path in ("", tmp_path / "does-not-exist", bad_file):
            for call in (
                lambda p=invalid_path: reap_by_label_async(target, "run-1", auth_token_file=p),
                lambda p=invalid_path: reap_orphans_async(target, alive_runs=["live"], auth_token_file=p),
                lambda p=invalid_path: verify_by_label_async(target, "run-1", auth_token_file=p, settle_s=5.0, _sleep=_forbid_sleep),
                lambda p=invalid_path: asyncio.to_thread(reap_by_label, target, "run-1", auth_token_file=p),
                lambda p=invalid_path: asyncio.to_thread(reap_orphans, target, alive_runs=["live"], auth_token_file=p),
                lambda p=invalid_path: asyncio.to_thread(verify_by_label, target, "run-1", auth_token_file=p, settle_s=5.0),
            ):
                with pytest.raises(ValueError, match="auth_token_file"):
                    await call()

        assert not sleep_called
        assert recorder.seen == []
    finally:
        await seed_client.close()
        await server.stop(None)
