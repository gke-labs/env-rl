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

"""Unit tests for OpenHands attach sub-phase profiling and fast-attach controls (OH-43..OH-45)."""

from __future__ import annotations

import datetime
import json
import logging
import os
import re
import stat
import time
from types import SimpleNamespace

import httpx
import pytest
from ate_env_rl import NotFoundError

import ate_env_openhands.workspace as wsmod
from ate_env_openhands import AteEnvWorkspace

from .fakes import FakeAteEnv, serve
from .test_workspace import make

_EXPECTED_PHASES = (
    "get_or_create",
    "set_host",
    "wait_for_health",
    "record_initial_identity",
    "check_session_key",
    "ensure_working_dir",
    "check_versions",
)


def test_oh43_attach_timings_and_trace_record(stack, tmp_path, monkeypatch):
    """OH-43: attach_timings records all sub-phases and writes a v1 JSONL attach record."""
    api_url, state = stack
    trace_dir = tmp_path / "attach_traces"
    sdk_trace_dir = tmp_path / "sdk_traces"
    monkeypatch.setenv("ATE_ENV_ATTACH_TRACE_DIR", str(trace_dir))
    monkeypatch.setenv("ATE_ENV_TRACE_DIR", str(sdk_trace_dir))
    monkeypatch.setenv("ATE_BENCH_RUN_ID", "run-pr1")
    monkeypatch.setenv("ATE_BENCH_JOB_NAME", "trellis-stage1")

    expected_keys = set(_EXPECTED_PHASES) | {"total_s"}

    with make(api_url, state, tmp_path) as ws:
        timings = ws.attach_timings
        assert set(timings) == expected_keys
        assert all(v >= 0.0 for v in timings.values())
        assert timings["total_s"] >= timings["wait_for_health"]
        # Returned dict is a copy rather than internal state.
        timings["total_s"] = -1.0
        assert ws.attach_timings["total_s"] >= 0.0

    files = list(trace_dir.glob("openhands-attach-*.jsonl"))
    assert len(files) == 1
    assert stat.S_IMODE(files[0].stat().st_mode) == 0o600
    assert not sdk_trace_dir.exists(), (
        "attach sidecar must not write into ATE_ENV_TRACE_DIR"
    )
    lines = [
        json.loads(line) for line in files[0].read_text().splitlines() if line.strip()
    ]
    assert len(lines) == 1
    rec = lines[0]
    assert rec["schema_version"] == "v1"
    assert rec["record_type"] == "openhands_attach"
    assert rec["op"] == "attach"
    assert rec["ok"] is True
    assert rec["run_id"] == "run-pr1"
    assert rec["job"] == "trellis-stage1"
    assert rec["dur_ms"] >= 0.0
    assert rec["tags"]["mode"] == "create"
    assert rec["tags"]["skip_ensure_working_dir"] == "false"
    assert rec["tags"]["skip_version_check"] == "false"
    for phase in _EXPECTED_PHASES:
        val = rec["tags"][f"phase_{phase}_ms"]
        assert isinstance(val, str) and re.fullmatch(r"\d+\.\d{3}", val), (phase, val)
    assert "phase_total_s_ms" not in rec["tags"]

    # Unset and whitespace-only ATE_ENV_ATTACH_TRACE_DIR emit nothing and create no "   " dir.
    monkeypatch.chdir(tmp_path)
    for val in (None, "   "):
        if val is None:
            monkeypatch.delenv("ATE_ENV_ATTACH_TRACE_DIR", raising=False)
        else:
            monkeypatch.setenv("ATE_ENV_ATTACH_TRACE_DIR", val)
        with make(api_url, state, tmp_path):
            pass
    assert not (tmp_path / "   ").exists()
    assert len(files[0].read_text().splitlines()) == 1


def test_oh43_attach_trace_records_failure_and_ts_before_cleanup(
    no_finalizer, tmp_path, monkeypatch
):
    """OH-43: failed start cleans up, emits ok=False, and captures ts before slow cleanup()."""
    trace_dir = tmp_path / "attach_traces"
    monkeypatch.setenv("ATE_ENV_ATTACH_TRACE_DIR", str(trace_dir))

    cleanup_finished_ts: list[str] = []
    real_cleanup = AteEnvWorkspace.cleanup

    def slow_cleanup(self):
        time.sleep(0.05)
        real_cleanup(self)
        cleanup_finished_ts.append(
            datetime.datetime.now(datetime.UTC).isoformat().replace("+00:00", "Z")
        )

    monkeypatch.setattr(AteEnvWorkspace, "cleanup", slow_cleanup)

    with serve(FakeAteEnv()) as (api_url, state):
        with pytest.raises(RuntimeError, match="did not answer /health") as exc_info:
            make(api_url, state, tmp_path, health_check_timeout=0.3)
        assert state.deletes == [state.creates[0]["id"]]

    files = list(trace_dir.glob("openhands-attach-*.jsonl"))
    assert len(files) == 1
    rec = json.loads(files[0].read_text().splitlines()[-1])
    assert rec["op"] == "attach"
    assert rec["ok"] is False
    assert rec["err"] == f"{type(exc_info.value).__name__} (wait_for_health)"
    assert "phase_get_or_create_ms" in rec["tags"]
    assert "phase_wait_for_health_ms" in rec["tags"]
    assert cleanup_finished_ts and (
        datetime.datetime.fromisoformat(rec["ts"])
        < datetime.datetime.fromisoformat(cleanup_finished_ts[0])
    )


def test_oh43_attach_mode_recorded_for_valid_and_failed_attach(
    stack, tmp_path, monkeypatch
):
    """OH-43: env_id attach sets mode=attach on both successful and failed get()."""
    api_url, state = stack
    trace_dir = tmp_path / "attach_traces"
    monkeypatch.setenv("ATE_ENV_ATTACH_TRACE_DIR", str(trace_dir))

    with make(api_url, state, tmp_path) as created:
        with AteEnvWorkspace(
            env_id=created.env_id,
            api_url=api_url,
            proxy_url=state.proxy_url,
            api_key=created.api_key,
            working_dir=str(tmp_path / "work"),
            health_check_timeout=30,
        ):
            pass

    with pytest.raises(NotFoundError):
        AteEnvWorkspace(
            env_id="missing-env",
            api_url=api_url,
            proxy_url=state.proxy_url,
            working_dir=str(tmp_path / "work"),
            health_check_timeout=30,
        )

    files = list(trace_dir.glob("openhands-attach-*.jsonl"))
    records = [
        json.loads(line) for line in files[0].read_text().splitlines() if line.strip()
    ]
    assert [r["tags"]["mode"] for r in records] == ["create", "attach", "attach"]
    assert records[1]["ok"] is True
    assert records[2]["ok"] is False
    assert records[2]["env"] == "missing-env"


def test_oh43_attach_trace_dir_overlap_rejected_before_create(
    stack, tmp_path, monkeypatch
):
    """OH-43: ATE_ENV_ATTACH_TRACE_DIR equal, nested, parent, or symlinked to ATE_ENV_TRACE_DIR fails fast."""
    api_url, state = stack
    traces_root = tmp_path / "traces_root"
    sdk_dir = traces_root / "job1"
    sdk_dir.mkdir(parents=True)
    nested = sdk_dir / "attach"
    link = tmp_path / "link_to_sdk"
    link.symlink_to(sdk_dir)

    monkeypatch.setenv("ATE_ENV_TRACE_DIR", str(sdk_dir))
    for bad_dir in (sdk_dir, nested, traces_root, link):
        monkeypatch.setenv("ATE_ENV_ATTACH_TRACE_DIR", str(bad_dir))
        with pytest.raises(ValueError, match="ATE_ENV_ATTACH_TRACE_DIR"):
            make(api_url, state, tmp_path)

    assert state.creates == []
    assert list(traces_root.rglob("openhands-attach-*.jsonl")) == []

    # Relative ATE_ENV_ATTACH_TRACE_DIR is resolved before create so a concurrent chdir
    # into ATE_ENV_TRACE_DIR cannot redirect the write into ATE_ENV_TRACE_DIR.
    outside = tmp_path / "outside_cwd"
    outside.mkdir()
    monkeypatch.chdir(outside)
    monkeypatch.setenv("ATE_ENV_ATTACH_TRACE_DIR", "att")
    real_wait = AteEnvWorkspace._wait_for_health

    def chdir_during_wait(self, *, timeout, strict=False):
        os.chdir(sdk_dir)
        return real_wait(self, timeout=timeout, strict=strict)

    monkeypatch.setattr(AteEnvWorkspace, "_wait_for_health", chdir_during_wait)
    with make(api_url, state, tmp_path):
        pass
    assert list((outside / "att").glob("openhands-attach-*.jsonl"))
    assert list(sdk_dir.rglob("openhands-attach-*.jsonl")) == []


def test_oh43_attach_trace_redacts_secrets_and_truncates_err(
    no_finalizer, tmp_path, monkeypatch
):
    """OH-43: disk err records only exception class and failing phase; _redact_trace_err masks secrets."""
    trace_dir = tmp_path / "attach_traces"
    monkeypatch.setenv("ATE_ENV_ATTACH_TRACE_DIR", str(trace_dir))

    # 1. api_key with newline and both quotes causes h11 LocalProtocolError; secret must not leak.
    with serve(FakeAteEnv()) as (api_url, state):
        with pytest.raises(RuntimeError) as exc_info:
            make(
                api_url,
                state,
                tmp_path,
                api_key="a'b\"SECRET_TAIL\n",
                health_check_timeout=0.2,
            )
        assert "LocalProtocolError" in str(exc_info.value)
        assert "SECRET_TAIL" not in str(exc_info.value)
        assert state.deletes == [state.creates[0]["id"]]
        rec1_type = type(exc_info.value).__name__

    # 2. api_token with trailing space and both quotes causes h11 LocalProtocolError; secret must not leak.
    with serve(FakeAteEnv(api_token="a'b\"TOK_TAIL ")) as (api_url, state):
        with pytest.raises(RuntimeError) as exc_info:
            make(
                api_url,
                state,
                tmp_path,
                api_token="a'b\"TOK_TAIL ",
                health_check_timeout=0.2,
            )
        assert "LocalProtocolError" in str(exc_info.value)
        assert "TOK_TAIL" not in str(exc_info.value)
        assert state.deletes == [state.creates[0]["id"]]
        rec2_type = type(exc_info.value).__name__

    # 3. Direct helper redacts explicit secrets (including inner spaces), echoed 401 Bearer tokens,
    #    port capabilities, skips whitespace-only secrets, handles surrogates, and truncates > 4 KiB.
    cap_url = "https://ate-env-capability:v1.9999999999.deadbeef@proxy.example/v1"
    huge = "x" * 6000
    redacted = wsmod._redact_trace_err(
        f"HTTP 401: invalid Bearer ECHOED_TOKEN_999 key=MY_API_KEY tok=MY_TOKEN at {cap_url} detail={huge}",
        secrets_to_redact=("MY_API_KEY\n", "MY_TOKEN ", "   "),
    )
    assert "ECHOED_TOKEN_999" not in redacted
    assert "MY_API_KEY" not in redacted
    assert "MY_TOKEN" not in redacted
    assert "deadbeef" not in redacted
    assert " " in redacted  # whitespace-only secret did not clobber spaces
    assert wsmod._redact_trace_err("a    b", ("    ",)) == "a    b"
    assert len(redacted.encode("utf-8")) <= wsmod._ATTACH_TRACE_MAX_ERR_BYTES
    assert redacted.endswith("...[truncated]")
    # Capabilities are redacted BEFORE explicit secrets so 4+-char secrets cannot split them.
    assert "deadbeef" not in wsmod._redact_trace_err(
        cap_url, secrets_to_redact=("ate-env",)
    )
    import base64

    b64_cap = base64.b64encode(b"ate-env-capability:v1.99999.deadbeef").decode("ascii")
    assert "OnYx" in b64_cap and "LmRlYWRiZWVm" in b64_cap
    assert "LmRlYWRiZWVm" not in wsmod._redact_trace_err(
        f"Authorization: Basic {b64_cap}", secrets_to_redact=("OnYx",)
    )
    # _ILLEGAL_HEADER_VALUE_RE is linear on unclosed backslash runs, truncated 1025-byte 500s,
    # 302 Invalid IPv6 address strings, and odd-backslash escapes (no ReDoS, no false ***).
    unclosed_inputs = (
        "Illegal header value b'" + "\\" * 40,
        'Illegal header value b"' + "\\" * 40,
        "Illegal header value b'" + "\\a" * 30,
        'Illegal header value b"' + "\\a" * 30,
        "Invalid IPv6 address: Illegal header value b'" + "\\" * 40,
        "Illegal header value b'\\\\\\'",
    )
    t_redos = time.monotonic()
    for sample in unclosed_inputs:
        assert wsmod._redact_trace_err(sample) == sample
        detail = wsmod._response_detail(
            httpx.Response(500, text=sample), secrets_to_redact=()
        )
        assert sample in detail and "***" not in detail
    truncated_body = "Illegal header value b'" + "a" * 1001 + "'"
    assert len(truncated_body) == 1025
    trunc_detail = wsmod._response_detail(
        httpx.Response(500, text=truncated_body), secrets_to_redact=()
    )
    assert "***" not in trunc_detail
    assert time.monotonic() - t_redos < 0.5
    bearer_spaced = wsmod._redact_trace_err(
        "HTTP 401: Bearer PART1 PART2", secrets_to_redact=("PART1 PART2",)
    )
    assert bearer_spaced == "HTTP 401: Bearer ***"
    # Short secrets (< _MIN_SECRET_REDACT_LEN) do not mangle diagnostic text, while >= 4 chars redact.
    assert (
        wsmod._redact_trace_err(
            "connection refused", secrets_to_redact=("e", "ab", "con")
        )
        == "connection refused"
    )
    assert (
        wsmod._redact_trace_err("bad abcd value", secrets_to_redact=("abcd",))
        == "bad *** value"
    )
    surrogate_safe = wsmod._redact_trace_err("diagnostic: \udcff")
    assert surrogate_safe.encode("utf-8") == b"diagnostic: ?"

    # 3b. 502 response body echoing api_key and api_token (including a secret crossing the 200-char
    #     truncation boundary at index 190) is redacted from RuntimeError before truncation.
    with serve(FakeAteEnv(api_token="BODY_TOK_502")) as (api_url, state):
        pad = "p" * 168
        body_transport = httpx.MockTransport(
            lambda req: httpx.Response(
                502,
                text=f"upstream BODY_TOK_502 {pad}BODY_KEY_502",
            )
        )
        real_httpx_client = httpx.Client

        def _client_with_502(*args, **kwargs):
            kwargs.pop("verify", None)
            return real_httpx_client(transport=body_transport)

        with monkeypatch.context() as mp:
            mp.setattr(wsmod.httpx, "Client", _client_with_502)
            with pytest.raises(RuntimeError) as body_exc:
                make(
                    api_url,
                    state,
                    tmp_path,
                    api_key="BODY_KEY_502",
                    api_token="BODY_TOK_502",
                    health_check_timeout=0.1,
                )
        assert "BODY_KEY" not in str(body_exc.value)
        assert "BODY_TOK" not in str(body_exc.value)
        assert "***" in str(body_exc.value)
        assert "HTTP 502" in str(body_exc.value)
        assert state.deletes == [state.creates[0]["id"]]

    # 4. Broken api_token_file during failure does not raise in finally and does not leak secret.
    tok_file = tmp_path / "tok.txt"
    tok_file.write_text("FILE_SECRET_42\n")
    with serve(FakeAteEnv(api_token="FILE_SECRET_42")) as (api_url, state):

        def _break_file_and_fail(self, *, timeout, strict=False):
            tok_file.unlink()
            raise RuntimeError("boom with FILE_SECRET_42")

        with monkeypatch.context() as mp:
            mp.setattr(AteEnvWorkspace, "_wait_for_health", _break_file_and_fail)
            with pytest.raises(RuntimeError, match="boom"):
                make(api_url, state, tmp_path, api_token_file=str(tok_file))
        # Cleanup attempted delete, which could not authenticate after tok_file was unlinked.
        assert state.deletes == []

    # 4b. Unlinking api_token_file inside httpx.Client.get still redacts the sent token from
    #     headers in the resulting ConnectError diagnostic (deterministic fake clock).
    tok_file_hdr = tmp_path / "tok_hdr.txt"
    tok_file_hdr.write_text("FILE_TOK_SENT_99\n")
    with serve(FakeAteEnv(api_token="FILE_TOK_SENT_99")) as (api_url, state):
        hdr_clock = [100.0]
        seen_auth: list[str | None] = []

        def _unlink_and_connect_err(self_client, url, *args, **kwargs):
            seen_auth.append((kwargs.get("headers") or {}).get("X-Env-Authorization"))
            if tok_file_hdr.exists():
                tok_file_hdr.unlink()
            hdr_clock[0] += 10.0
            raise httpx.ConnectError("dial failed with FILE_TOK_SENT_99")

        with monkeypatch.context() as mp:
            mp.setattr(
                wsmod,
                "time",
                SimpleNamespace(
                    time=time.time,
                    monotonic=lambda: hdr_clock[0],
                    sleep=lambda s: hdr_clock.__setitem__(0, hdr_clock[0] + s),
                ),
            )
            mp.setattr(wsmod.httpx.Client, "get", _unlink_and_connect_err)
            with pytest.raises(wsmod.HealthTimeoutError) as hdr_exc:
                make(
                    api_url,
                    state,
                    tmp_path,
                    api_token_file=str(tok_file_hdr),
                    health_check_timeout=1.0,
                )
        assert seen_auth == ["Bearer FILE_TOK_SENT_99"]
        assert "FILE_TOK_SENT_99" not in str(hdr_exc.value)
        assert "ConnectError" in str(hdr_exc.value)

    # 5. 401 echoing both configured api_key and api_token never writes either secret to disk.
    with serve(FakeAteEnv(api_token="EXPECTED_TOKEN_77")) as (api_url, state):

        def _echo_both_401(self, *, timeout, strict=False):
            raise PermissionError(
                "HTTP 401: rejected Bearer ECHO_TOK_88 and api_key ECHO_KEY_99"
            )

        with monkeypatch.context() as mp:
            mp.setattr(AteEnvWorkspace, "_wait_for_health", _echo_both_401)
            with pytest.raises(PermissionError, match="401"):
                make(
                    api_url,
                    state,
                    tmp_path,
                    api_token="ECHO_TOK_88",
                    api_key="ECHO_KEY_99",
                )
        assert state.deletes == [state.creates[0]["id"]]

    files = list(trace_dir.glob("openhands-attach-*.jsonl"))
    content = files[0].read_text()
    assert "SECRET_TAIL" not in content
    assert "TOK_TAIL" not in content
    assert "FILE_SECRET_42" not in content
    assert "ECHO_TOK_88" not in content
    assert "ECHO_KEY_99" not in content
    records = [json.loads(line) for line in content.splitlines() if line.strip()]
    assert [r["err"] for r in records] == [
        f"{rec1_type} (wait_for_health)",
        f"{rec2_type} (wait_for_health)",
        f"{type(body_exc.value).__name__} (wait_for_health)",
        "RuntimeError (wait_for_health)",
        f"{type(hdr_exc.value).__name__} (wait_for_health)",
        "PermissionError (wait_for_health)",
    ]


def test_oh43_attach_trace_warning_short_write_and_symlink(
    stack, tmp_path, monkeypatch, caplog
):
    """OH-43: trace write warns on OSError, refuses symlinks via O_NOFOLLOW, and handles short writes."""
    api_url, state = stack

    # 1. File in place of trace dir logs a warning naming the target path and does not fail start.
    not_a_dir = tmp_path / "regular_file"
    not_a_dir.write_text("blocker")
    monkeypatch.setenv("ATE_ENV_ATTACH_TRACE_DIR", str(not_a_dir))
    with caplog.at_level(logging.WARNING):
        with make(api_url, state, tmp_path) as ws:
            env_id = ws.env_id
    assert state.deletes[-1] == env_id
    assert any(
        "attach trace write skipped" in r.message and str(not_a_dir) in r.message
        for r in caplog.records
    )

    # 2. Symlink at trace file path is refused via O_NOFOLLOW and target stays untouched.
    trace_dir = tmp_path / "symlink_traces"
    trace_dir.mkdir()
    victim = tmp_path / "victim.txt"
    victim.write_text("untouched")
    target = trace_dir / f"openhands-attach-{os.getpid()}.jsonl"
    target.symlink_to(victim)
    monkeypatch.setenv("ATE_ENV_ATTACH_TRACE_DIR", str(trace_dir))
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        with make(api_url, state, tmp_path):
            pass
    assert victim.read_text() == "untouched"
    assert any(
        "attach trace write skipped" in r.message and str(target) in r.message
        for r in caplog.records
    )

    # 3. Pre-existing FIFO at target path fails non-blocking with a warning instead of hanging.
    if hasattr(os, "mkfifo"):
        fifo_dir = tmp_path / "fifo_traces"
        fifo_dir.mkdir()
        fifo_target = fifo_dir / f"openhands-attach-{os.getpid()}.jsonl"
        os.mkfifo(fifo_target)
        monkeypatch.setenv("ATE_ENV_ATTACH_TRACE_DIR", str(fifo_dir))
        caplog.clear()
        t0 = time.monotonic()
        with caplog.at_level(logging.WARNING):
            with make(api_url, state, tmp_path):
                pass
        assert time.monotonic() - t0 < 5.0
        assert any(
            "attach trace write skipped" in r.message and str(fifo_target) in r.message
            for r in caplog.records
        )

    # 4. Short os.write calls loop until the full JSONL line is written.
    short_dir = tmp_path / "short_write_traces"
    monkeypatch.setenv("ATE_ENV_ATTACH_TRACE_DIR", str(short_dir))
    real_write = os.write
    write_calls = 0

    def short_write(fd, data):
        nonlocal write_calls
        write_calls += 1
        return real_write(fd, data[:7])

    monkeypatch.setattr(wsmod.os, "write", short_write)
    with make(api_url, state, tmp_path):
        pass
    assert write_calls > 1
    out_file = short_dir / f"openhands-attach-{os.getpid()}.jsonl"
    rec = json.loads(out_file.read_text().strip())
    assert rec["ok"] is True


def test_oh43_attach_trace_records_base_exception(
    no_finalizer, stack, tmp_path, monkeypatch
):
    """OH-43: BaseException (KeyboardInterrupt) cleans up and records ok=False with non-zero dur_ms."""
    api_url, state = stack
    trace_dir = tmp_path / "interrupt_traces"
    monkeypatch.setenv("ATE_ENV_ATTACH_TRACE_DIR", str(trace_dir))

    def _interrupt(self, *, timeout, strict=False):
        time.sleep(0.01)
        raise KeyboardInterrupt("user cancel")

    monkeypatch.setattr(AteEnvWorkspace, "_wait_for_health", _interrupt)

    with pytest.raises(KeyboardInterrupt, match="user cancel"):
        make(api_url, state, tmp_path)

    assert state.deletes == [state.creates[0]["id"]]
    files = list(trace_dir.glob("openhands-attach-*.jsonl"))
    rec = json.loads(files[0].read_text().strip())
    assert rec["ok"] is False
    assert rec["dur_ms"] > 0.0
    assert rec["err"] == "KeyboardInterrupt (wait_for_health)"
    assert "phase_wait_for_health_ms" in rec["tags"]


def test_oh44_wait_for_health_uses_adaptive_backoff_and_pooled_client(
    stack, tmp_path, monkeypatch
):
    """OH-44: _wait_for_health uses adaptive backoff (including cap), closes client on exit, and honors Retry-After."""
    api_url, state = stack
    state.unhealthy_polls = 6

    sleeps: list[float] = []
    real_wait = AteEnvWorkspace._wait_for_health

    def scoped_wait(self, *, timeout, strict=False):
        with monkeypatch.context() as mp:
            mp.setattr(
                wsmod,
                "time",
                SimpleNamespace(
                    monotonic=time.monotonic, sleep=lambda s: sleeps.append(s)
                ),
            )
            return real_wait(self, timeout=timeout, strict=strict)

    monkeypatch.setattr(AteEnvWorkspace, "_wait_for_health", scoped_wait)

    created_clients: list[dict[str, object]] = []
    real_client = httpx.Client

    class _TrackingClient(real_client):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self._rec = {"health_gets": 0, "client": self}
            created_clients.append(self._rec)

        def get(self, url, *args, **kwargs):
            if str(url).endswith("/health"):
                self._rec["health_gets"] = int(self._rec["health_gets"]) + 1
            return super().get(url, *args, **kwargs)

    monkeypatch.setattr(wsmod.httpx, "Client", _TrackingClient)

    with make(api_url, state, tmp_path, health_check_timeout=30) as ws:
        # Direct _parse_retry_after checks: invalid/non-positive/non-finite/HTTP-date -> None;
        # valid numeric values pass through and cap at ATTACH_POLL_BACKOFF_S[-1].
        for bad_ra in ("", "0", "-1", "nan", "inf", "-inf", "Wed, 21 Oct 2015 07:28:00 GMT"):
            assert wsmod._parse_retry_after(
                httpx.Response(503, headers={"Retry-After": bad_ra})
            ) is None
        assert wsmod._parse_retry_after(
            httpx.Response(503, headers={"Retry-After": "0.001"})
        ) == pytest.approx(0.001)
        assert wsmod._parse_retry_after(
            httpx.Response(503, headers={"Retry-After": "10"})
        ) == pytest.approx(wsmod.ATTACH_POLL_BACKOFF_S[-1])

        # Fresh 503s with Retry-After 1 and 10 BEFORE backoff saturates must raise sleep to 1.0s.
        class _RetryAfterClient:
            def __init__(self, *args, **kwargs):
                self.is_closed = False
                self.cookies = httpx.Cookies()

            def __enter__(self):
                return self

            def __exit__(self, *args):
                self.is_closed = True

            def get(self, url, *args, **kwargs):
                return responses.pop(0)

        fresh_retry_sleeps: list[float] = []
        responses = [
            httpx.Response(503, headers={"Retry-After": "1"}),
            httpx.Response(503, headers={"Retry-After": "10"}),
            httpx.Response(200),
        ]
        with monkeypatch.context() as mp:
            mp.setattr(wsmod.httpx, "Client", _RetryAfterClient)
            mp.setattr(ws, "_raise_if_state_is_final", lambda *a, **kw: None)
            mp.setattr(
                wsmod,
                "time",
                SimpleNamespace(
                    monotonic=time.monotonic,
                    sleep=lambda s: fresh_retry_sleeps.append(s),
                ),
            )
            real_wait(ws, timeout=30.0)
        assert fresh_retry_sleeps == [1.0, 1.0]

        # 503 with sub-backoff or invalid Retry-After falls back to the backoff schedule.
        retry_sleeps: list[float] = []
        responses = [
            httpx.Response(503, headers={"Retry-After": "0.001"}),  # sub-backoff -> 0.05
            httpx.Response(503, headers={"Retry-After": "0"}),      # <= 0 -> 0.1
            httpx.Response(503, headers={"Retry-After": "-1"}),     # <= 0 -> 0.25
            httpx.Response(503, headers={"Retry-After": "nan"}),    # non-finite -> 0.5
            httpx.Response(503, headers={"Retry-After": "inf"}),    # non-finite -> 1.0
            httpx.Response(
                503, headers={"Retry-After": "Wed, 21 Oct 2015 07:28:00 GMT"}
            ),  # HTTP-date -> 1.0
            httpx.Response(200),
        ]
        with monkeypatch.context() as mp:
            mp.setattr(wsmod.httpx, "Client", _RetryAfterClient)
            mp.setattr(ws, "_raise_if_state_is_final", lambda *a, **kw: None)
            mp.setattr(
                wsmod,
                "time",
                SimpleNamespace(
                    monotonic=time.monotonic, sleep=lambda s: retry_sleeps.append(s)
                ),
            )
            real_wait(ws, timeout=30.0)
        assert retry_sleeps == [0.05, 0.1, 0.25, 0.5, 1.0, 1.0]

        # Clamp sleep_for to remaining deadline: timeout=0.02 (< backoff 0.05) without Retry-After,
        # and timeout=0.2 (> backoff 0.05, < Retry-After 1.0) with Retry-After: 1.
        for retry_hdr, timeout_s in ((None, 0.02), ("1", 0.2)):
            clamp_sleeps: list[float] = []
            now = [100.0]

            def fake_monotonic():
                return now[0]

            def fake_sleep(s):
                clamp_sleeps.append(s)
                now[0] += s

            class _Always503Client(_RetryAfterClient):
                def get(self, url, *args, **kwargs):
                    hdrs = {"Retry-After": retry_hdr} if retry_hdr is not None else {}
                    return httpx.Response(503, headers=hdrs)

            with monkeypatch.context() as mp:
                mp.setattr(wsmod.httpx, "Client", _Always503Client)
                mp.setattr(ws, "_raise_if_state_is_final", lambda *a, **kw: None)
                mp.setattr(
                    wsmod,
                    "time",
                    SimpleNamespace(monotonic=fake_monotonic, sleep=fake_sleep),
                )
                with pytest.raises(RuntimeError, match="did not answer /health"):
                    real_wait(ws, timeout=timeout_s)
            assert clamp_sleeps == [pytest.approx(timeout_s)]

        # Set-Cookie from a 503 poll is cleared and not sent back on subsequent polls.
        seen_cookie_headers: list[str | None] = []
        cookie_calls = [0]

        def _cookie_handler(req: httpx.Request) -> httpx.Response:
            seen_cookie_headers.append(req.headers.get("cookie"))
            cookie_calls[0] += 1
            if cookie_calls[0] == 1:
                return httpx.Response(503, headers={"Set-Cookie": "lb=replica-a; Path=/"})
            return httpx.Response(200)

        cookie_transport = httpx.MockTransport(_cookie_handler)
        with monkeypatch.context() as mp:
            mp.setattr(
                wsmod.httpx,
                "Client",
                lambda *a, **kw: real_client(transport=cookie_transport),
            )
            mp.setattr(ws, "_raise_if_state_is_final", lambda *a, **kw: None)
            mp.setattr(
                wsmod,
                "time",
                SimpleNamespace(monotonic=time.monotonic, sleep=lambda _s: None),
            )
            real_wait(ws, timeout=30.0)
        assert seen_cookie_headers == [None, None]

        # Set-Cookie on a response that fails mid-body (httpx.HTTPError after extract_cookies)
        # is also cleared before the next poll.
        class _FailingBodyStream(httpx.SyncByteStream):
            def __iter__(self):
                yield b"partial"
                raise httpx.ReadError("truncated body")

        midbody_cookie_headers: list[str | None] = []
        midbody_calls = [0]

        def _midbody_cookie_handler(req: httpx.Request) -> httpx.Response:
            midbody_cookie_headers.append(req.headers.get("cookie"))
            midbody_calls[0] += 1
            if midbody_calls[0] == 1:
                return httpx.Response(
                    503,
                    headers={"Set-Cookie": "lb=midbody; Path=/"},
                    stream=_FailingBodyStream(),
                )
            return httpx.Response(200)

        midbody_transport = httpx.MockTransport(_midbody_cookie_handler)
        with monkeypatch.context() as mp:
            mp.setattr(
                wsmod.httpx,
                "Client",
                lambda *a, **kw: real_client(transport=midbody_transport),
            )
            mp.setattr(ws, "_raise_if_state_is_final", lambda *a, **kw: None)
            mp.setattr(
                wsmod,
                "time",
                SimpleNamespace(monotonic=time.monotonic, sleep=lambda _s: None),
            )
            real_wait(ws, timeout=30.0)
        assert midbody_cookie_headers == [None, None]

    assert sleeps == [0.05, 0.1, 0.25, 0.5, 1.0, 1.0]
    health_clients = [c for c in created_clients if int(c["health_gets"]) > 0]
    assert len(health_clients) == 1
    assert health_clients[0]["health_gets"] == 7  # 6 unhealthy + 1 healthy
    assert health_clients[0]["client"].is_closed is True

    # Failing wait (401) still closes the pooled client.
    created_clients.clear()
    with serve(FakeAteEnv(api_token="expected-tok")) as (auth_url, auth_state):
        with pytest.raises(PermissionError):
            make(
                auth_url,
                auth_state,
                tmp_path,
                api_token="wrong-tok",
                health_check_timeout=5,
            )
    failed_health_clients = [c for c in created_clients if int(c["health_gets"]) > 0]
    assert len(failed_health_clients) == 1
    assert failed_health_clients[0]["client"].is_closed is True


def test_oh45_fast_attach_toggles_default_false_and_skip_steps(
    stack, tmp_path, monkeypatch
):
    """OH-45: skip_ensure_working_dir and skip_version_check default False and skip independently."""
    assert AteEnvWorkspace.model_fields["skip_ensure_working_dir"].default is False
    assert AteEnvWorkspace.model_fields["skip_version_check"].default is False

    api_url, state = stack
    called: list[str] = []

    def _record_ensure(self):
        called.append("ensure")

    def _record_versions(self):
        called.append("versions")

    monkeypatch.setattr(AteEnvWorkspace, "_ensure_working_dir", _record_ensure)
    monkeypatch.setattr(AteEnvWorkspace, "_check_versions", _record_versions)

    with make(
        api_url,
        state,
        tmp_path,
        skip_ensure_working_dir=True,
        skip_version_check=True,
    ) as ws:
        assert called == []
        assert ws.attach_timings["ensure_working_dir"] == 0.0
        assert ws.attach_timings["check_versions"] == 0.0

    called.clear()
    with make(
        api_url,
        state,
        tmp_path,
        skip_ensure_working_dir=True,
        skip_version_check=False,
    ) as ws:
        assert called == ["versions"]
        assert ws.attach_timings["ensure_working_dir"] == 0.0

    called.clear()
    with make(
        api_url,
        state,
        tmp_path,
        skip_ensure_working_dir=False,
        skip_version_check=True,
    ) as ws:
        assert called == ["ensure"]
        assert ws.attach_timings["check_versions"] == 0.0

    called.clear()
    with make(api_url, state, tmp_path):
        assert called == ["ensure", "versions"]
