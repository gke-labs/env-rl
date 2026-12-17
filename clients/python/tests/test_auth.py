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

"""Bearer token files, precedence, and SecretStr handling for ate_env_rl (CA-15, CA-51)."""

from __future__ import annotations

import asyncio
import os
import re
from pathlib import Path

import grpc
import grpc.aio
import pytest

from ate_env_rl import (
    Client,
    FleetConfig,
    reap_by_label,
    reap_by_label_async,
    reap_orphans,
    reap_orphans_async,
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

    async def intercept_service(self, continuation, handler_call_details):
        vals = [
            v
            for k, v in (handler_call_details.invocation_metadata or ())
            if k == "authorization"
        ]
        self.seen.append((handler_call_details.method, vals))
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
