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

"""Tests for ProbeEnvironment, Env.is_alive, SandboxLostError, lost_sandbox_error,
and fleet SDK liveness checks.

Covers AE-28, AE-29, AE-33, and FL-88 to FL-99.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import pickle
import threading
from datetime import timedelta
from unittest.mock import patch

import grpc
import pytest

import ate_env_rl
from ate_env_rl import (
    AsyncSandboxFleet,
    CommandExecutionError,
    CommandStartError,
    CommandTimeoutError,
    EnvironmentStatus,
    ExecResult,
    FailedPreconditionError,
    FleetConfig,
    GuestProbe,
    InfrastructureError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    ProbeResult,
    ProcessLostError,
    RpcError,
    SandboxFleet,
    SandboxHandle,
    SandboxLostError,
    SandboxProtocolError,
    SandboxStartError,
    SandboxUnavailableError,
    Task,
)
from ate_env_rl import errors as errors_mod
from ate_env_rl._gen.ateenv.v1alpha import env_pb2
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.errors import START_FAILURE_CRASHED, START_FAILURE_NO_CAPACITY
from ate_env_rl.loop_runner import LoopRunner
from ate_env_rl.runtime import substrate_env_client as runtime_mod
from ate_env_rl.runtime.base import RuntimeGuestHook
from ate_env_rl.runtime.substrate_env_client import (
    SubstrateEnvClientRuntime,
    lost_sandbox_error,
)

from . import fakes as fakes_mod
from .fakes import FakeProc

_IMG = "docker.io/library/python@sha256:" + "a" * 64

# ---------------------------------------------------------------------------
# AE-28: Client.probe and Env.probe
# ---------------------------------------------------------------------------


async def test_ae28_probe_result(fake_stack):
    """AE-28: Client.probe and Env.probe return status, crash_reason, guest, uid, and guest_boot_id."""
    client, fakes = fake_stack
    server = fakes.environments

    env = await client.create("p1")
    key = ("ate-env", "p1")
    want_uid = server.env_uids[key]
    want_boot = server.guest_boot_ids[key]

    res_client = await client.probe("p1")
    res_env = await env.probe()
    assert res_client == res_env
    assert res_env == ProbeResult(
        status=EnvironmentStatus.RUNNING,
        crash_reason="",
        guest=GuestProbe.REACHABLE,
        uid=want_uid,
        guest_boot_id=want_boot,
    )
    assert isinstance(hash(res_env), int)

    # Crashed environment returns crash_reason and NOT_PROBED with empty guest_boot_id.
    server.crash("p1", "restore failed: oom")
    crashed = await env.probe()
    assert crashed == ProbeResult(
        status=EnvironmentStatus.CRASHED,
        crash_reason="restore failed: oom",
        guest=GuestProbe.NOT_PROBED,
        uid=want_uid,
        guest_boot_id="",
    )

    # Explicit atespace targets that atespace.
    env_other = await client.create("p1", atespace="team-a")
    other_key = ("team-a", "p1")
    other_res = await env_other.probe()
    assert other_res.uid == server.env_uids[other_key]
    assert other_res.uid != want_uid
    assert await client.probe("p1", atespace="team-a") == other_res

    # Missing environment raises NotFoundError; missing id raises InvalidArgumentError.
    with pytest.raises(NotFoundError):
        await client.probe("absent")
    with pytest.raises(InvalidArgumentError):
        await client.probe("")


async def test_ae28_probe_timeout(fake_stack):
    """AE-28: probe accepts optional timeout (seconds or timedelta) checked like check_egress (EG-46)."""
    client, fakes = fake_stack
    server = fakes.environments
    env = await client.create("p-timeout")

    await client.probe("p-timeout")
    await env.probe(timeout=20)
    await env.probe(15)
    await client.probe("p-timeout", timeout=timedelta(seconds=30))
    await env.probe(timeout=timedelta(seconds=12))

    none_dl, s20, s15, td30, td12 = server.probe_deadlines
    assert none_dl is None
    assert 15 < s20 < 21
    assert 10 < s15 < 16
    assert 25 < td30 < 31
    assert 7 < td12 < 13

    bad_values = [
        ("5", TypeError),
        (True, TypeError),
        (-1, ValueError),
        (float("nan"), ValueError),
        (float("inf"), ValueError),
        (float("-inf"), ValueError),
        (10**400, ValueError),
        (3_153_600_001, ValueError),
        (timedelta.max, ValueError),
        (timedelta(seconds=-1), ValueError),
    ]
    calls_before = server.probe_calls
    for bad, exc_type in bad_values:
        with pytest.raises(exc_type, match="timeout"):
            await client.probe("p-timeout", timeout=bad)
        with pytest.raises(exc_type, match="timeout"):
            await env.probe(timeout=bad)
    assert server.probe_calls == calls_before


async def test_ae28_probe_unimplemented(fake_stack):
    """AE-28: a server without ProbeEnvironment raises RpcError with code UNIMPLEMENTED."""
    client, fakes = fake_stack
    fakes.environments.probe_unimplemented = True
    env = client.env("p-old")

    with pytest.raises(RpcError) as excinfo:
        await client.probe("p-old")
    assert excinfo.value.code == grpc.StatusCode.UNIMPLEMENTED

    with pytest.raises(RpcError) as excinfo:
        await env.probe()
    assert excinfo.value.code == grpc.StatusCode.UNIMPLEMENTED


# ---------------------------------------------------------------------------
# AE-29: Env identity tracking and Env.is_alive
# ---------------------------------------------------------------------------


async def test_ae29_is_alive_states(fake_stack):
    """AE-29: is_alive answers False for CRASHED, DELETING, NotFound, UNREACHABLE; True otherwise."""
    client, fakes = fake_stack
    server = fakes.environments

    alive_cases = [
        (env_pb2.ENVIRONMENT_STATUS_RUNNING, env_pb2.GUEST_PROBE_REACHABLE),
        (env_pb2.ENVIRONMENT_STATUS_RESUMING, env_pb2.GUEST_PROBE_NOT_PROBED),
        (env_pb2.ENVIRONMENT_STATUS_SUSPENDING, env_pb2.GUEST_PROBE_NOT_PROBED),
        (env_pb2.ENVIRONMENT_STATUS_SUSPENDED, env_pb2.GUEST_PROBE_NOT_PROBED),
        (env_pb2.ENVIRONMENT_STATUS_PAUSED, env_pb2.GUEST_PROBE_NOT_PROBED),
        (env_pb2.ENVIRONMENT_STATUS_UNSPECIFIED, env_pb2.GUEST_PROBE_NOT_PROBED),
        (env_pb2.ENVIRONMENT_STATUS_RUNNING, env_pb2.GUEST_PROBE_UNSPECIFIED),
    ]
    for i, (st, guest) in enumerate(alive_cases):
        env = await client.create(f"alive-{i}")
        key = ("ate-env", f"alive-{i}")
        server.environments[key].status = st
        server.probe_guest[key] = guest
        assert await env.is_alive() is True

    dead_cases = [
        (env_pb2.ENVIRONMENT_STATUS_CRASHED, env_pb2.GUEST_PROBE_NOT_PROBED),
        (env_pb2.ENVIRONMENT_STATUS_DELETING, env_pb2.GUEST_PROBE_NOT_PROBED),
        (env_pb2.ENVIRONMENT_STATUS_RUNNING, env_pb2.GUEST_PROBE_UNREACHABLE),
    ]
    for i, (st, guest) in enumerate(dead_cases):
        env = await client.create(f"dead-{i}")
        key = ("ate-env", f"dead-{i}")
        server.environments[key].status = st
        server.probe_guest[key] = guest
        assert await env.is_alive() is False

    # NotFound answers False.
    missing = client.env("does-not-exist")
    assert await missing.is_alive() is False

    # Valid explicit timeout (seconds or timedelta) reaches the gRPC deadline.
    env_dl = await client.create("alive-deadline")
    server.probe_deadlines.clear()
    assert await env_dl.is_alive(timeout=22.0) is True
    assert await env_dl.is_alive(timedelta(seconds=33)) is True
    dl_sec, dl_td = server.probe_deadlines
    assert 17 < dl_sec < 23
    assert 28 < dl_td < 34


async def test_ae29_is_alive_identity(fake_stack):
    """AE-29: is_alive tracks first non-empty uid and guest_boot_id, ignores empty, and is concurrency-safe."""
    client, fakes = fake_stack
    server = fakes.environments

    env = await client.create("ident-1")
    key = ("ate-env", "ident-1")

    # Initial probe while suspended records uid only (guest_boot_id is empty).
    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_SUSPENDED
    assert await env.is_alive() is True

    # Empty uid on a RUNNING probe while uid is kept must NOT latch guest_boot_id (AE-29).
    saved_uid = server.env_uids[key]
    saved_boot = server.guest_boot_ids[key]
    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_RUNNING
    server.env_uids[key] = ""
    server.guest_boot_ids[key] = "cccccccccccccccccccccccccccccccc"
    assert await env.is_alive() is True

    # Running probe with matching uid now latches saved_boot (not "cccc...").
    server.env_uids[key] = saved_uid
    server.guest_boot_ids[key] = saved_boot
    assert await env.is_alive() is True
    server.guest_boot_ids[key] = "cccccccccccccccccccccccccccccccc"
    assert await env.is_alive() is False
    server.guest_boot_ids[key] = saved_boot

    # Empty uid or empty guest_boot_id on either side is not compared.
    server.env_uids[key] = ""
    assert await env.is_alive() is True
    server.env_uids[key] = saved_uid
    server.guest_boot_ids[key] = ""
    assert await env.is_alive() is True
    server.guest_boot_ids[key] = saved_boot

    # Concurrent calls on one Env stay consistent (both seeded and cold-start).
    results = await asyncio.gather(*(env.is_alive() for _ in range(10)))
    assert all(results)

    cold_env = await client.create("ident-cold-concurrent")
    cold_results = await asyncio.gather(
        cold_env.probe(),
        *(cold_env.is_alive() for _ in range(8)),
    )
    assert cold_results[0].uid == server.env_uids[("ate-env", "ident-cold-concurrent")]
    assert all(cold_results[1:])

    # Cold boot changes guest_boot_id -> is_alive is False.
    server.guest_boot_ids[key] = "ffffffffffffffffffffffffffffffff"
    assert await env.is_alive() is False

    # Restoring boot ID but changing UID (delete + recreate) -> is_alive is False.
    server.guest_boot_ids[key] = saved_boot
    await client.delete("ident-1")
    await client.create("ident-1")
    server.guest_boot_ids[key] = saved_boot
    assert server.env_uids[key] != saved_uid
    assert await env.is_alive() is False

    # Boot-only mismatch before any uid latches: empty uid latches guest_boot_id,
    # and a different guest_boot_id with empty uid returns False.
    env_boot_only = await client.create("ident-boot-only")
    boot_only_key = ("ate-env", "ident-boot-only")
    server.env_uids[boot_only_key] = ""
    server.guest_boot_ids[boot_only_key] = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    assert await env_boot_only.is_alive() is True
    server.guest_boot_ids[boot_only_key] = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    assert await env_boot_only.is_alive() is False

    # Replacement after SUSPENDED: initial SUSPENDED probe records uid only
    # (empty guest_boot_id); a RUNNING probe on a replacement sandbox returns
    # False and must NOT record the replacement's guest_boot_id.
    env_susp = await client.create("ident-repl-after-suspend")
    susp_key = ("ate-env", "ident-repl-after-suspend")
    orig_susp_uid = server.env_uids[susp_key]
    orig_susp_boot = server.guest_boot_ids[susp_key]
    server.environments[susp_key].status = env_pb2.ENVIRONMENT_STATUS_SUSPENDED
    assert await env_susp.is_alive() is True

    await client.delete("ident-repl-after-suspend")
    await client.create("ident-repl-after-suspend")
    repl_boot = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    server.guest_boot_ids[susp_key] = repl_boot
    assert server.env_uids[susp_key] != orig_susp_uid
    assert await env_susp.is_alive() is False

    # Original uid with orig_susp_boot still succeeds (repl_boot was not recorded),
    # and now records orig_susp_boot so repl_boot mismatches afterward.
    server.env_uids[susp_key] = orig_susp_uid
    server.guest_boot_ids[susp_key] = orig_susp_boot
    assert await env_susp.is_alive() is True
    server.guest_boot_ids[susp_key] = repl_boot
    assert await env_susp.is_alive() is False


async def test_ae29_probe_records_identity(fake_stack):
    """AE-29: Env.probe records the first non-empty uid and guest_boot_id for subsequent is_alive."""
    client, fakes = fake_stack
    server = fakes.environments

    env = await client.create("probe-rec")
    key = ("ate-env", "probe-rec")

    # Empty initial identity leaves both unset.
    orig_uid = server.env_uids[key]
    orig_boot = server.guest_boot_ids[key]
    server.env_uids[key] = ""
    server.guest_boot_ids[key] = ""
    await env.probe()

    # First non-empty uid and boot ID are recorded by probe().
    server.env_uids[key] = orig_uid
    server.guest_boot_ids[key] = orig_boot
    first = await env.probe()
    assert first.uid == orig_uid and first.guest_boot_id == orig_boot

    # Later probe with a different boot ID does NOT overwrite the kept boot ID.
    server.guest_boot_ids[key] = "99999999999999999999999999999999"
    second = await env.probe()
    assert second.guest_boot_id == "99999999999999999999999999999999"
    assert await env.is_alive() is False

    # Same for uid: once kept, a different uid fails is_alive even if probe() saw it first.
    env2 = await client.create("probe-rec-uid")
    key2 = ("ate-env", "probe-rec-uid")
    await env2.probe()
    server.env_uids[key2] = "uid-replaced"
    await env2.probe()
    assert await env2.is_alive() is False


async def test_ae29_is_alive_probe_error_raises(fake_stack):
    """AE-29: probe failures other than NotFound are raised by is_alive and never answered as False."""
    client, fakes = fake_stack
    server = fakes.environments
    env = await client.create("err-env")

    for code, exc_type in (
        (grpc.StatusCode.UNAVAILABLE, RpcError),
        (grpc.StatusCode.DEADLINE_EXCEEDED, RpcError),
        (grpc.StatusCode.UNIMPLEMENTED, RpcError),
        (grpc.StatusCode.INTERNAL, RpcError),
        (grpc.StatusCode.PERMISSION_DENIED, PermissionDeniedError),
        (grpc.StatusCode.INVALID_ARGUMENT, InvalidArgumentError),
    ):
        server.probe_fail = (code, f"injected {code.name}")
        with pytest.raises(exc_type):
            await env.is_alive()

    server.probe_fail = None
    calls_before = server.probe_calls
    with pytest.raises(ValueError, match="timeout"):
        await env.is_alive(timeout=-1)
    with pytest.raises(ValueError, match="timeout"):
        await env.is_alive(timeout=float("inf"))
    with pytest.raises(ValueError, match="timeout"):
        await env.is_alive(timeout=10**400)
    with pytest.raises(ValueError, match="timeout"):
        await env.is_alive(timeout=1e12)
    with pytest.raises(TypeError, match="timeout"):
        await env.is_alive(timeout="bad")
    assert server.probe_calls == calls_before


async def test_ae29_guest_reached_tracking(fake_stack):
    """AE-29 / FL-97 / FL-98: Env._guest_reached latches on REACHABLE only when uid matches or is unset."""
    client, fakes = fake_stack
    server = fakes.environments

    env = await client.create("guest-reached-1")
    key = ("ate-env", "guest-reached-1")
    orig_uid = server.env_uids[key]
    assert env._guest_reached is False

    # Suspended/NOT_PROBED latches uid without setting _guest_reached.
    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_SUSPENDED
    assert await env.is_alive() is True
    assert env._uid == orig_uid
    assert env._guest_reached is False

    # UNREACHABLE and UNSPECIFIED leave _guest_reached False.
    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_RUNNING
    server.probe_guest[key] = env_pb2.GUEST_PROBE_UNREACHABLE
    assert await env.is_alive() is False
    assert env._guest_reached is False
    server.probe_guest[key] = env_pb2.GUEST_PROBE_UNSPECIFIED
    assert await env.is_alive() is True
    assert env._guest_reached is False

    # REACHABLE with empty uid or mismatched uid must NOT set _guest_reached while uid is kept.
    server.probe_guest[key] = env_pb2.GUEST_PROBE_REACHABLE
    server.env_uids[key] = ""
    assert await env.is_alive() is True
    assert env._guest_reached is False

    server.env_uids[key] = "uid-replacement"
    assert await env.is_alive() is False
    assert env._guest_reached is False

    # _identity_mismatch is read-only and never modifies latched state.
    assert env._identity_mismatch("uid-replacement", "boot-other") == (True, False)
    assert env._uid == orig_uid
    assert env._guest_boot_id == ""
    assert env._guest_reached is False

    # Matching uid with REACHABLE sets _guest_reached even with empty guest_boot_id (FL-97 older guest).
    server.env_uids[key] = orig_uid
    server.guest_boot_ids[key] = ""
    await env.probe()
    assert env._guest_boot_id == ""
    assert env._guest_reached is True

    # _guest_reached stays True across later NOT_PROBED, mismatched uid, and probe errors.
    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_SUSPENDED
    await env.probe()
    assert env._guest_reached is True
    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_RUNNING
    server.env_uids[key] = "uid-replacement-after-reach"
    assert await env.is_alive() is False
    assert env._guest_reached is True
    server.env_uids[key] = orig_uid
    server.probe_fail = (grpc.StatusCode.UNAVAILABLE, "transient")
    with pytest.raises(RpcError):
        await env.probe()
    server.probe_fail = None
    assert env._guest_reached is True

    # When no uid is kept yet, REACHABLE with empty uid sets _guest_reached (FL-97).
    env_no_uid = await client.create("guest-reached-no-uid")
    no_uid_key = ("ate-env", "guest-reached-no-uid")
    server.env_uids[no_uid_key] = ""
    server.guest_boot_ids[no_uid_key] = ""
    assert await env_no_uid.is_alive() is True
    assert env_no_uid._uid == ""
    assert env_no_uid._guest_reached is True


# ---------------------------------------------------------------------------
# FL-88: SandboxLostError
# ---------------------------------------------------------------------------


def test_fl88_sandbox_lost_error_fields():
    """FL-88: SandboxLostError subclasses SandboxUnavailableError with retryable=True, reason, crash_reason, status."""
    assert issubclass(SandboxLostError, SandboxUnavailableError)
    assert issubclass(SandboxLostError, InfrastructureError)

    for reason in ("crashed", "deleted", "unreachable", "replaced", "restarted"):
        err = SandboxLostError(
            f"sandbox lost: {reason}",
            sandbox_id="sb-1",
            status="grpc UNAVAILABLE",
            reason=reason,
            crash_reason="oom" if reason == "crashed" else "",
        )
        assert err.retryable is True
        assert err.sandbox_id == "sb-1"
        assert err.status == "grpc UNAVAILABLE"
        assert err.reason == reason
        assert err.crash_reason == ("oom" if reason == "crashed" else "")
        assert str(err) == f"sandbox lost: {reason}"

    minimal = SandboxLostError("lost", reason="deleted")
    assert minimal.retryable is True
    assert minimal.status is None
    assert minimal.sandbox_id is None
    assert minimal.crash_reason == ""


def test_fl88_sandbox_lost_error_pickles():
    """FL-88: SandboxLostError survives a pickle round trip with all fields."""
    err = SandboxLostError(
        "sandbox sb-9 crashed: oom",
        sandbox_id="sb-9",
        status="grpc UNAVAILABLE",
        retryable=False,
        reason="crashed",
        crash_reason="oom",
    )
    for proto in range(pickle.HIGHEST_PROTOCOL + 1):
        roundtripped = pickle.loads(pickle.dumps(err, protocol=proto))
        assert type(roundtripped) is SandboxLostError
        assert str(roundtripped) == str(err)
        assert roundtripped.sandbox_id == "sb-9"
        assert roundtripped.status == "grpc UNAVAILABLE"
        assert roundtripped.retryable is False
        assert roundtripped.reason == "crashed"
        assert roundtripped.crash_reason == "oom"


def test_fl88_sandbox_lost_error_exports():
    """FL-88: ate_env_rl and ate_env_rl.errors export SandboxLostError."""
    assert "SandboxLostError" in ate_env_rl.__all__
    assert "SandboxLostError" in errors_mod.__all__
    assert ate_env_rl.SandboxLostError is SandboxLostError
    assert errors_mod.SandboxLostError is SandboxLostError


# ---------------------------------------------------------------------------
# AE-33: async lost_sandbox_error(env, cause=None, timeout=10.0)
# ---------------------------------------------------------------------------


async def test_ae33_lost_sandbox_error_by_reason(fake_stack):
    """AE-33: lost_sandbox_error returns SandboxLostError for each FL-92 reason."""
    client, fakes = fake_stack
    server = fakes.environments

    # crashed (with crash_reason)
    env_crashed = await client.create("ae33-crashed")
    server.crash("ae33-crashed", "exit code 137")
    err = await lost_sandbox_error(env_crashed)
    assert isinstance(err, SandboxLostError)
    assert err.sandbox_id == "ae33-crashed"
    assert err.reason == "crashed"
    assert err.crash_reason == "exit code 137"
    assert err.status is None
    assert err.retryable is True

    # deleted via DELETING status
    env_deleting = await client.create("ae33-deleting")
    server.environments[("ate-env", "ae33-deleting")].status = env_pb2.ENVIRONMENT_STATUS_DELETING
    err = await lost_sandbox_error(env_deleting)
    assert isinstance(err, SandboxLostError)
    assert err.sandbox_id == "ae33-deleting"
    assert err.reason == "deleted"
    assert err.crash_reason == ""

    # deleted via NotFound
    env_gone = client.env("ae33-gone")
    err = await lost_sandbox_error(env_gone)
    assert isinstance(err, SandboxLostError)
    assert err.sandbox_id == "ae33-gone"
    assert err.reason == "deleted"
    assert err.crash_reason == ""

    # unreachable (RUNNING + GUEST_PROBE_UNREACHABLE)
    env_unreach = await client.create("ae33-unreach")
    server.probe_guest[("ate-env", "ae33-unreach")] = env_pb2.GUEST_PROBE_UNREACHABLE
    err = await lost_sandbox_error(env_unreach)
    assert isinstance(err, SandboxLostError)
    assert err.sandbox_id == "ae33-unreach"
    assert err.reason == "unreachable"
    assert err.crash_reason == ""

    # replaced (uid changed from kept identity), including when the replacement
    # actor is CRASHED or DELETING: reports "replaced" with empty crash_reason.
    env_rep = await client.create("ae33-replaced")
    await env_rep.probe()
    await client.delete("ae33-replaced")
    await client.create("ae33-replaced")
    err = await lost_sandbox_error(env_rep)
    assert isinstance(err, SandboxLostError)
    assert err.sandbox_id == "ae33-replaced"
    assert err.reason == "replaced"
    assert err.crash_reason == ""

    server.crash("ae33-replaced", "replacement actor crashed")
    err_rep_crashed = await lost_sandbox_error(env_rep)
    assert isinstance(err_rep_crashed, SandboxLostError)
    assert err_rep_crashed.reason == "replaced"
    assert err_rep_crashed.crash_reason == ""

    server.environments[("ate-env", "ae33-replaced")].status = env_pb2.ENVIRONMENT_STATUS_DELETING
    err_rep_deleting = await lost_sandbox_error(env_rep)
    assert isinstance(err_rep_deleting, SandboxLostError)
    assert err_rep_deleting.reason == "replaced"
    assert err_rep_deleting.crash_reason == ""

    # restarted (guest_boot_id changed from kept identity, same uid)
    env_rst = await client.create("ae33-restarted")
    await env_rst.probe()
    server.guest_boot_ids[("ate-env", "ae33-restarted")] = "deadbeefdeadbeefdeadbeefdeadbeef"
    err = await lost_sandbox_error(env_rst)
    assert isinstance(err, SandboxLostError)
    assert err.sandbox_id == "ae33-restarted"
    assert err.reason == "restarted"
    assert err.crash_reason == ""

    # Precedence pairs from FL-92: CRASHED over restarted, DELETING over restarted,
    # and restarted over unreachable.
    env_prio = await client.create("ae33-prio")
    prio_key = ("ate-env", "ae33-prio")
    first_prio = await env_prio.probe()
    new_boot = "11112222333344445555666677778888"

    async def _probe_with(
        status: EnvironmentStatus,
        guest: GuestProbe,
        *,
        crash_reason: str = "",
        boot_id: str = new_boot,
    ) -> ProbeResult:
        return ProbeResult(
            status=status,
            crash_reason=crash_reason,
            guest=guest,
            uid=first_prio.uid,
            guest_boot_id=boot_id,
        )

    orig_probe = env_prio.probe
    try:
        env_prio.probe = lambda timeout=None: _probe_with(  # type: ignore[method-assign]
            EnvironmentStatus.CRASHED,
            GuestProbe.NOT_PROBED,
            crash_reason="oom killed",
        )
        err_crashed_over_rst = await lost_sandbox_error(env_prio)
        assert isinstance(err_crashed_over_rst, SandboxLostError)
        assert err_crashed_over_rst.reason == "crashed"
        assert err_crashed_over_rst.crash_reason == "oom killed"

        env_prio.probe = lambda timeout=None: _probe_with(  # type: ignore[method-assign]
            EnvironmentStatus.DELETING,
            GuestProbe.NOT_PROBED,
        )
        err_del_over_rst = await lost_sandbox_error(env_prio)
        assert isinstance(err_del_over_rst, SandboxLostError)
        assert err_del_over_rst.reason == "deleted"
        assert err_del_over_rst.crash_reason == ""

        env_prio.probe = lambda timeout=None: _probe_with(  # type: ignore[method-assign]
            EnvironmentStatus.RUNNING,
            GuestProbe.UNREACHABLE,
        )
        err_rst_over_unreach = await lost_sandbox_error(env_prio)
        assert isinstance(err_rst_over_unreach, SandboxLostError)
        assert err_rst_over_unreach.reason == "restarted"
        assert err_rst_over_unreach.crash_reason == ""
    finally:
        env_prio.probe = orig_probe  # type: ignore[method-assign]
        assert server.env_uids[prio_key] == first_prio.uid

    # Default timeout is 10.0 s, and explicit non-default timeout is forwarded.
    assert any(dl is not None and 5 < dl <= 10.5 for dl in server.probe_deadlines)
    server.probe_deadlines.clear()
    await lost_sandbox_error(env_rst, timeout=25.0)
    await lost_sandbox_error(env_rst, timeout=timedelta(seconds=35))
    dl_sec, dl_td = server.probe_deadlines
    assert 20 < dl_sec < 26
    assert 30 < dl_td < 36


async def test_ae33_returns_none_when_alive_or_probe_fails(fake_stack):
    """AE-33: lost_sandbox_error returns None when the sandbox is alive or when the probe fails."""
    client, fakes = fake_stack
    server = fakes.environments

    env = await client.create("ae33-alive")
    assert await lost_sandbox_error(env) is None

    # Suspended and paused are alive.
    key = ("ate-env", "ae33-alive")
    for st in (
        env_pb2.ENVIRONMENT_STATUS_SUSPENDED,
        env_pb2.ENVIRONMENT_STATUS_PAUSED,
        env_pb2.ENVIRONMENT_STATUS_RESUMING,
        env_pb2.ENVIRONMENT_STATUS_SUSPENDING,
        env_pb2.ENVIRONMENT_STATUS_UNSPECIFIED,
    ):
        server.environments[key].status = st
        assert await lost_sandbox_error(env) is None

    # Transient probe failures return None (AE-33).
    server.environments[key].status = env_pb2.ENVIRONMENT_STATUS_RUNNING
    for code in (
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.DEADLINE_EXCEEDED,
        grpc.StatusCode.RESOURCE_EXHAUSTED,
        grpc.StatusCode.ABORTED,
        grpc.StatusCode.INTERNAL,
    ):
        server.probe_fail = (code, f"fail {code.name}")
        assert await lost_sandbox_error(env) is None
    server.probe_fail = None

    # Local TimeoutError and asyncio.TimeoutError also return None (AE-33).
    orig_probe = env.probe

    for exc in (TimeoutError("local probe timeout"), asyncio.TimeoutError("async probe timeout")):

        async def _raise_timeout(timeout=None, _exc=exc):
            raise _exc

        env.probe = _raise_timeout  # type: ignore[method-assign]
        try:
            assert await lost_sandbox_error(env) is None
        finally:
            env.probe = orig_probe  # type: ignore[method-assign]


async def test_ae33_permanent_probe_error_is_raised(fake_stack):
    """AE-33: permanent client errors from the probe are raised unchanged."""
    client, fakes = fake_stack
    server = fakes.environments
    env = await client.create("ae33-perm-err")

    cases = [
        (grpc.StatusCode.PERMISSION_DENIED, PermissionDeniedError),
        (grpc.StatusCode.FAILED_PRECONDITION, FailedPreconditionError),
        (grpc.StatusCode.INVALID_ARGUMENT, InvalidArgumentError),
    ]
    for code, exc_type in cases:
        server.probe_fail = (code, f"permanent {code.name}")
        with pytest.raises(exc_type):
            await lost_sandbox_error(env)

    server.probe_fail = (grpc.StatusCode.UNAUTHENTICATED, "bad token")
    with pytest.raises(RpcError) as excinfo:
        await lost_sandbox_error(env)
    assert excinfo.value.code == grpc.StatusCode.UNAUTHENTICATED
    server.probe_fail = None


async def test_ae33_unimplemented_and_cancel_are_raised(fake_stack):
    """AE-33: UNIMPLEMENTED, task cancellation, and bad timeout values are raised."""
    client, fakes = fake_stack
    server = fakes.environments
    env = await client.create("ae33-raise")

    # Bad timeout is raised before any RPC.
    calls_before = server.probe_calls
    with pytest.raises(ValueError, match="timeout"):
        await lost_sandbox_error(env, timeout=-1.0)
    with pytest.raises(ValueError, match="timeout"):
        await lost_sandbox_error(env, timeout=float("nan"))
    # An infinite timeout and one above 100 years are refused too. Before,
    # grpc failed the call with DEADLINE_EXCEEDED and lost_sandbox_error
    # returned None with no probe.
    with pytest.raises(ValueError, match="timeout"):
        await lost_sandbox_error(env, timeout=float("inf"))
    with pytest.raises(ValueError, match="timeout"):
        await lost_sandbox_error(env, timeout=10**400)
    with pytest.raises(ValueError, match="timeout"):
        await lost_sandbox_error(env, timeout=1e12)
    with pytest.raises(ValueError, match="timeout"):
        await lost_sandbox_error(env, timeout=timedelta.max)
    with pytest.raises(TypeError, match="timeout"):
        await lost_sandbox_error(env, timeout="10")
    assert server.probe_calls == calls_before

    # UNIMPLEMENTED raises client's RpcError.
    server.probe_unimplemented = True
    with pytest.raises(RpcError) as excinfo:
        await lost_sandbox_error(env)
    assert excinfo.value.code == grpc.StatusCode.UNIMPLEMENTED
    server.probe_unimplemented = False

    # Task cancellation raises asyncio.CancelledError.
    server.probe_delay_s = 5.0
    task = asyncio.create_task(lost_sandbox_error(env, timeout=10.0))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    server.probe_delay_s = 0.0


async def test_ae33_copies_status_of_cause(fake_stack):
    """AE-33: lost_sandbox_error copies cause.status when cause is an InfrastructureError."""
    client, fakes = fake_stack
    server = fakes.environments

    env = await client.create("ae33-cause")
    server.crash("ae33-cause", "oom")

    infra = SandboxUnavailableError("conn reset", sandbox_id="ae33-cause", status="grpc UNAVAILABLE")
    err = await lost_sandbox_error(env, cause=infra)
    assert isinstance(err, SandboxLostError)
    assert err.status == "grpc UNAVAILABLE"
    assert err.reason == "crashed"
    assert err.crash_reason == "oom"

    start_err = SandboxStartError(
        "crashed while waking",
        sandbox_id="ae33-cause",
        status="grpc FAILED_PRECONDITION",
        reason="crashed",
    )
    err2 = await lost_sandbox_error(env, cause=start_err)
    assert isinstance(err2, SandboxLostError)
    assert err2.status == "grpc FAILED_PRECONDITION"

    # Non-InfrastructureError cause leaves status as None.
    err3 = await lost_sandbox_error(env, cause=RuntimeError("other"))
    assert isinstance(err3, SandboxLostError)
    assert err3.status is None

    # Also copies status on NotFound -> deleted.
    missing = client.env("ae33-cause-gone")
    err4 = await lost_sandbox_error(missing, cause=infra)
    assert isinstance(err4, SandboxLostError)
    assert err4.reason == "deleted"
    assert err4.status == "grpc UNAVAILABLE"


async def test_ae33_runtime_uses_shared_call(fake_stack, monkeypatch):
    """AE-33: SubstrateEnvClientRuntime uses lost_sandbox_error for FL-92 and to fill crash_reason in FL-93."""
    client, fakes = fake_stack
    await client.create("ae33-rt")
    rt = SubstrateEnvClientRuntime(client=client, env_id="ae33-rt")

    seen: list[tuple[object, object, object]] = []
    real_fn = runtime_mod.lost_sandbox_error

    async def spy_lost(env, cause=None, timeout=10.0):
        seen.append((env, cause, timeout))
        return await real_fn(env, cause=cause, timeout=timeout)

    monkeypatch.setattr(runtime_mod, "lost_sandbox_error", spy_lost)

    # FL-92 path: SandboxUnavailableError triggers shared lost_sandbox_error.
    fakes.environments.crash("ae33-rt", "oom-killed")
    fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "guest unreachable", "")
    with pytest.raises(SandboxLostError) as exc_fl92:
        await rt.exec_async("echo hi")
    assert exc_fl92.value.reason == "crashed"
    assert exc_fl92.value.crash_reason == "oom-killed"
    assert isinstance(exc_fl92.value.__cause__, SandboxUnavailableError)
    assert len(seen) == 1
    assert seen[0][0] is rt.env
    assert isinstance(seen[0][1], SandboxUnavailableError)
    assert seen[0][2] == 10.0

    # FL-93 path: crashed SandboxStartError triggers shared lost_sandbox_error to fill crash_reason.
    fakes.environments.crash("ae33-rt", "restore failed: bad snapshot")
    fakes.processes.start_failure = (
        grpc.StatusCode.FAILED_PRECONDITION,
        "crashed while waking",
        START_FAILURE_CRASHED,
    )
    with pytest.raises(SandboxLostError) as exc_fl93:
        await rt.exec_async("echo hi")
    assert exc_fl93.value.reason == "crashed"
    assert exc_fl93.value.crash_reason == "restore failed: bad snapshot"
    assert isinstance(exc_fl93.value.__cause__, SandboxStartError)
    assert len(seen) == 2
    assert seen[1][0] is rt.env
    assert isinstance(seen[1][1], SandboxStartError)
    assert seen[1][2] == 10.0
    fakes.processes.start_failure = None


# ---------------------------------------------------------------------------
# FL-89: SandboxHandle.is_alive / is_alive_async and RuntimeGuestHook defaults
# ---------------------------------------------------------------------------


class _MinimalRuntime(RuntimeGuestHook):
    """Runtime subclass that does not override is_alive / is_alive_async."""

    def __init__(self) -> None:
        self.exec_calls = 0

    def exec(self, command, cwd="", env=None, timeout_s=120.0):
        self.exec_calls += 1
        return ExecResult(exit_code=0, stdout="", stderr="")

    def stream_process(self, argv, cwd="", env=None):
        return iter(())

    def write_file(self, path, content):
        return None

    def read_file_bytes(self, path):
        return b""


class _SpyRuntime(_MinimalRuntime):
    def __init__(self, answer: bool = True) -> None:
        super().__init__()
        self.answer = answer
        self.sync_timeouts: list[object] = []
        self.async_timeouts: list[object] = []

    def is_alive(self, timeout=None) -> bool:
        self.sync_timeouts.append(timeout)
        return self.answer

    async def is_alive_async(self, timeout=None) -> bool:
        self.async_timeouts.append(timeout)
        return self.answer


def test_fl89_handle_is_alive_returns_runtime_answer():
    """FL-89: SandboxHandle.is_alive delegates to runtime.is_alive, forwards timeout, runs no command."""
    rt = _SpyRuntime(answer=True)
    h = SandboxHandle(
        sandbox_id="sb-1",
        endpoint="mock://sb-1",
        task=Task(id="t1", image=_IMG),
        run_id="r1",
        backend=MockBackendDriver(),
        runtime=rt,
    )
    res_default = h.is_alive()
    assert res_default is True
    assert type(res_default) is bool

    assert h.is_alive(5.0) is True
    assert h.is_alive(timeout=timedelta(seconds=7)) is True

    rt.answer = False
    res_dead = h.is_alive(timeout=2.5)
    assert res_dead is False
    assert type(res_dead) is bool
    assert rt.sync_timeouts == [None, 5.0, timedelta(seconds=7), 2.5]
    assert rt.exec_calls == 0


async def test_fl89_handle_is_alive_async():
    """FL-89: SandboxHandle.is_alive_async delegates to runtime.is_alive_async, forwards timeout, runs no command."""
    rt = _SpyRuntime(answer=True)
    h = SandboxHandle(
        sandbox_id="sb-2",
        endpoint="mock://sb-2",
        task=Task(id="t2", image=_IMG),
        run_id="r1",
        backend=MockBackendDriver(),
        runtime=rt,
    )
    res_default = await h.is_alive_async()
    assert res_default is True
    assert type(res_default) is bool

    assert await h.is_alive_async(4.0) is True
    assert await h.is_alive_async(timeout=timedelta(seconds=9)) is True

    rt.answer = False
    res_dead = await h.is_alive_async(timeout=1.5)
    assert res_dead is False
    assert type(res_dead) is bool
    assert rt.async_timeouts == [None, 4.0, timedelta(seconds=9), 1.5]
    assert rt.exec_calls == 0


async def test_fl89_is_alive_false_after_release_makes_no_call():
    """FL-89: is_alive and is_alive_async return False with no call once release or recycle has begun or succeeded."""
    # 1. After release has succeeded.
    rt1 = _SpyRuntime(answer=True)
    h1 = SandboxHandle(
        sandbox_id="sb-rel",
        endpoint="mock://sb-rel",
        task=Task(id="t-rel", image=_IMG),
        run_id="r1",
        backend=MockBackendDriver(),
        runtime=rt1,
    )
    h1.release()
    assert h1.is_alive() is False
    assert await h1.is_alive_async() is False
    assert rt1.sync_timeouts == []
    assert rt1.async_timeouts == []

    # 2. After recycle has succeeded.
    rt2 = _SpyRuntime(answer=True)
    h2 = SandboxHandle(
        sandbox_id="sb-rec",
        endpoint="mock://sb-rec",
        task=Task(id="t-rec", image=_IMG),
        run_id="r1",
        backend=MockBackendDriver(),
        runtime=rt2,
    )
    h2.recycle()
    assert h2.is_alive() is False
    assert await h2.is_alive_async() is False
    assert rt2.sync_timeouts == []
    assert rt2.async_timeouts == []

    # 3. While release has begun (in-flight).
    entered = threading.Event()
    proceed = threading.Event()

    class _SlowBackend(MockBackendDriver):
        def release(self, instance_id: str, recycle: bool = False) -> None:
            entered.set()
            proceed.wait(timeout=5.0)
            super().release(instance_id, recycle=recycle)

    rt3 = _SpyRuntime(answer=True)
    h3 = SandboxHandle(
        sandbox_id="sb-inflight",
        endpoint="mock://sb-inflight",
        task=Task(id="t-in", image=_IMG),
        run_id="r1",
        backend=_SlowBackend(),
        runtime=rt3,
    )
    t = threading.Thread(target=h3.recycle)
    t.start()
    try:
        assert entered.wait(timeout=5.0)
        assert h3.is_alive() is False
        assert await h3.is_alive_async() is False
        assert rt3.sync_timeouts == []
        assert rt3.async_timeouts == []
    finally:
        proceed.set()
        t.join(timeout=5.0)

    # 4. After a failed release or recycle (_end_release(ok=False)), is_alive calls the runtime again.
    class _FailOnceBackend(MockBackendDriver):
        def __init__(self) -> None:
            super().__init__()
            self.calls = 0

        def release(self, instance_id: str, recycle: bool = False) -> None:
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("backend release failed")
            super().release(instance_id, recycle=recycle)

    for use_recycle in (False, True):
        backend = _FailOnceBackend()
        rt_fail = _SpyRuntime(answer=True)
        h_fail = SandboxHandle(
            sandbox_id="sb-fail-rel",
            endpoint="mock://sb-fail-rel",
            task=Task(id="t-fail", image=_IMG),
            run_id="r1",
            backend=backend,
            runtime=rt_fail,
        )
        with pytest.raises(RuntimeError, match="backend release failed"):
            h_fail.recycle() if use_recycle else h_fail.release()
        assert h_fail.is_alive(timeout=2.0) is True
        assert await h_fail.is_alive_async(timeout=3.0) is True
        assert rt_fail.sync_timeouts == [2.0]
        assert rt_fail.async_timeouts == [3.0]
        # Retrying release/recycle succeeds and then suppresses further probes.
        h_fail.recycle() if use_recycle else h_fail.release()
        assert backend.calls == 2
        assert h_fail.is_alive() is False
        assert await h_fail.is_alive_async() is False
        assert rt_fail.sync_timeouts == [2.0]
        assert rt_fail.async_timeouts == [3.0]


async def test_fl89_runtime_default_is_alive():
    """FL-89: RuntimeGuestHook.is_alive defaults to True and is_alive_async runs is_alive in a worker thread."""
    rt = _MinimalRuntime()
    assert rt.is_alive() is True
    assert rt.is_alive(timeout=5.0) is True
    assert await rt.is_alive_async() is True
    assert rt.exec_calls == 0

    loop_thread_id = threading.get_ident()
    seen: list[tuple[int, object]] = []

    class _SyncOnlyRuntime(_MinimalRuntime):
        def is_alive(self, timeout=None) -> bool:
            seen.append((threading.get_ident(), timeout))
            return False

    sync_only = _SyncOnlyRuntime()
    assert await sync_only.is_alive_async(timeout=3.5) is False
    assert len(seen) == 1
    assert seen[0][0] != loop_thread_id
    assert seen[0][1] == 3.5


# ---------------------------------------------------------------------------
# FL-90: SubstrateEnvClientRuntime.is_alive / is_alive_async
# ---------------------------------------------------------------------------


async def test_fl90_runtime_is_alive_uses_env(fake_stack, monkeypatch):
    """FL-90: SubstrateEnvClientRuntime.is_alive_async delegates to Env.is_alive."""
    client, fakes = fake_stack
    await client.create("fl90-env")
    rt = SubstrateEnvClientRuntime(client=client, env_id="fl90-env")

    assert await rt.is_alive_async() is True

    # Spy on Env.is_alive to confirm delegation and timeout forwarding.
    calls: list[object] = []
    real_is_alive = rt.env.is_alive

    async def spy_is_alive(timeout=None):
        calls.append(timeout)
        return await real_is_alive(timeout=timeout)

    monkeypatch.setattr(rt.env, "is_alive", spy_is_alive)
    assert await rt.is_alive_async(timeout=12.0) is True
    fakes.environments.crash("fl90-env", "boom")
    assert await rt.is_alive_async(timeout=timedelta(seconds=8)) is False
    assert calls == [12.0, timedelta(seconds=8)]

    # Missing environment returns False.
    missing_rt = SubstrateEnvClientRuntime(client=client, env_id="fl90-missing")
    assert await missing_rt.is_alive_async() is False


async def test_fl90_runtime_is_alive_sync_uses_loop_runner(fake_stack, monkeypatch):
    """FL-90: SubstrateEnvClientRuntime.is_alive runs is_alive_async through LoopRunner, never asyncio.run."""
    client, fakes = fake_stack
    await client.create("fl90-sync")

    def _forbid_asyncio_run(*args, **kwargs):
        raise AssertionError("asyncio.run must never be called")

    monkeypatch.setattr(asyncio, "run", _forbid_asyncio_run)

    runner = LoopRunner(name="fl90-test-runner")
    run_calls: list[str] = []
    orig_run = runner.run

    def spy_run(coro):
        run_calls.append(coro.__qualname__)
        return orig_run(coro)

    monkeypatch.setattr(runner, "run", spy_run)

    def _run_sync() -> None:
        rt = SubstrateEnvClientRuntime(
            "fl90-sync",
            endpoint=client.endpoint,
            loop_runner=runner,
        )
        try:
            assert rt.is_alive(timeout=15.0) is True
            fakes.environments.crash("fl90-sync", "oom")
            assert rt.is_alive() is False
        finally:
            rt.close()

    try:
        await asyncio.to_thread(_run_sync)
    finally:
        runner.stop()

    assert sum(1 for name in run_calls if "is_alive_async" in name) == 2


async def test_fl90_runtime_is_alive_false_when_closed(fake_stack):
    """FL-90: on a closed SubstrateEnvClientRuntime, is_alive and is_alive_async return False with no call."""
    client, fakes = fake_stack
    await client.create("fl90-closed")
    rt_async = SubstrateEnvClientRuntime(client=client, env_id="fl90-closed")
    await rt_async.close_async()
    calls_before = fakes.environments.probe_calls
    assert await rt_async.is_alive_async() is False
    assert rt_async.is_alive() is False
    assert fakes.environments.probe_calls == calls_before
    assert rt_async._loop_runner is None

    rt_sync = SubstrateEnvClientRuntime("fl90-closed", endpoint=client.endpoint)
    await asyncio.to_thread(rt_sync.close)
    calls_before = fakes.environments.probe_calls
    assert await asyncio.to_thread(rt_sync.is_alive) is False
    assert await rt_sync.is_alive_async() is False
    assert fakes.environments.probe_calls == calls_before
    assert rt_sync._loop_runner is None


async def test_fl90_runtime_is_alive_maps_probe_errors(fake_stack):
    """FL-90: probe failures other than NotFound raise the runtime's mapped InfrastructureError."""
    client, fakes = fake_stack
    await client.create("fl90-err")
    rt = SubstrateEnvClientRuntime(client=client, env_id="fl90-err")

    cases = [
        (grpc.StatusCode.UNAVAILABLE, SandboxUnavailableError, "grpc UNAVAILABLE", True),
        (grpc.StatusCode.DEADLINE_EXCEEDED, SandboxUnavailableError, "grpc DEADLINE_EXCEEDED", True),
        (grpc.StatusCode.INTERNAL, SandboxUnavailableError, "grpc INTERNAL", True),
        (grpc.StatusCode.UNIMPLEMENTED, SandboxProtocolError, "grpc UNIMPLEMENTED", False),
        (grpc.StatusCode.PERMISSION_DENIED, SandboxProtocolError, None, False),
        (grpc.StatusCode.INVALID_ARGUMENT, SandboxProtocolError, None, False),
        (grpc.StatusCode.FAILED_PRECONDITION, SandboxProtocolError, None, False),
    ]
    try:
        for code, expected_cls, expected_status, expected_retryable in cases:
            fakes.environments.probe_fail = (code, f"fail {code.name}")
            with pytest.raises(expected_cls) as exc_info:
                await rt.is_alive_async()
            assert exc_info.value.sandbox_id == "fl90-err"
            assert exc_info.value.retryable is expected_retryable
            if expected_status is not None:
                assert exc_info.value.status == expected_status

        # Sync path maps the same way.
        def _check_sync() -> None:
            rt_sync = SubstrateEnvClientRuntime("fl90-err", endpoint=client.endpoint)
            try:
                fakes.environments.probe_fail = (grpc.StatusCode.UNAVAILABLE, "api down")
                with pytest.raises(SandboxUnavailableError) as exc_sync:
                    rt_sync.is_alive()
                assert exc_sync.value.sandbox_id == "fl90-err"
                assert exc_sync.value.status == "grpc UNAVAILABLE"
            finally:
                rt_sync.close()

        await asyncio.to_thread(_check_sync)
    finally:
        fakes.environments.probe_fail = None

    # Invalid timeout raises before any RPC, not wrapped in InfrastructureError.
    calls_before = fakes.environments.probe_calls
    with pytest.raises(ValueError, match="timeout"):
        await rt.is_alive_async(timeout=-1)
    with pytest.raises(TypeError, match="timeout"):
        await rt.is_alive_async(timeout="bad")
    assert fakes.environments.probe_calls == calls_before


# ---------------------------------------------------------------------------
# FL-91: Probe at acquire in SandboxFleet and AsyncSandboxFleet
# ---------------------------------------------------------------------------


async def test_fl91_acquire_records_identity(fake_stack):
    """FL-91: SandboxFleet.acquire probes once with 10 s deadline and records uid and guest_boot_id."""
    client, fakes = fake_stack

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            fakes.environments.probe_deadlines.clear()
            fakes.environments.probe_calls = 0
            h = fleet.acquire(Task(id="fl91-t1", image=_IMG))
            assert fakes.environments.probe_calls == 1
            assert len(fakes.environments.probe_deadlines) == 1
            dl = fakes.environments.probe_deadlines[0]
            assert dl is not None and 5.0 < dl <= 10.5

            key = ("ate-env", h.sandbox_id)
            assert h.runtime.env._uid == fakes.environments.env_uids[key]
            assert h.runtime.env._guest_boot_id == fakes.environments.guest_boot_ids[key]
            assert h.is_alive() is True

            # Cold boot (new guest_boot_id) is detected by is_alive().
            fakes.environments.guest_boot_ids[key] = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            assert h.is_alive() is False
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl91_acquire_probe_does_not_wake(fake_stack):
    """FL-91: acquire probe on a suspended warm-pool sandbox records uid without waking it."""
    client, fakes = fake_stack

    # Sync SandboxFleet with a warm pool (actors are SUSPENDED).
    def _run_sync() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            fleet.warm_image(_IMG, replicas=1, wait=True)
            fakes.environments.probe_calls = 0
            h = fleet.acquire(Task(id="fl91-warm-sync", image=_IMG))
            key = ("ate-env", h.sandbox_id)
            assert fakes.environments.probe_calls == 1
            assert fakes.environments.environments[key].status == env_pb2.ENVIRONMENT_STATUS_SUSPENDED
            assert h.runtime.env._uid == fakes.environments.env_uids[key]
            assert h.runtime.env._guest_boot_id == ""
            assert h.is_alive() is True
            assert fakes.environments.environments[key].status == env_pb2.ENVIRONMENT_STATUS_SUSPENDED
        finally:
            fleet.close()

    await asyncio.to_thread(_run_sync)

    # AsyncSandboxFleet with a warm pool.
    afleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
    )
    try:
        await afleet.warm_image(_IMG, replicas=1, wait=True)
        fakes.environments.probe_calls = 0
        ah = await afleet.acquire(Task(id="fl91-warm-async", image=_IMG))
        key = ("ate-env", ah.sandbox_id)
        assert fakes.environments.probe_calls == 1
        assert fakes.environments.environments[key].status == env_pb2.ENVIRONMENT_STATUS_SUSPENDED
        assert ah.runtime.env._uid == fakes.environments.env_uids[key]
        assert ah.runtime.env._guest_boot_id == ""
        assert await ah.is_alive_async() is True
        assert fakes.environments.environments[key].status == env_pb2.ENVIRONMENT_STATUS_SUSPENDED
    finally:
        await afleet.teardown()
        await afleet.close_async()


async def test_fl91_acquire_probe_failure_is_swallowed(fake_stack):
    """FL-91: a probe failure at acquire does not fail acquire and leaves identity unset."""
    client, fakes = fake_stack
    fakes.environments.probe_fail = (grpc.StatusCode.UNAVAILABLE, "probe backend down")
    try:
        def _run_sync() -> None:
            fleet = SandboxFleet(
                FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
            )
            try:
                h = fleet.acquire(Task(id="fl91-fail-sync", image=_IMG))
                assert h.runtime.env._uid == ""
                assert h.runtime.env._guest_boot_id == ""
            finally:
                fleet.close()

        await asyncio.to_thread(_run_sync)

        afleet = AsyncSandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            ah = await afleet.acquire(Task(id="fl91-fail-async", image=_IMG))
            assert ah.runtime.env._uid == ""
            assert ah.runtime.env._guest_boot_id == ""
        finally:
            await afleet.teardown()
            await afleet.close_async()
    finally:
        fakes.environments.probe_fail = None


async def test_fl91_async_acquire_records_identity(fake_stack):
    """FL-91: AsyncSandboxFleet.acquire probes once with 10 s deadline and records uid and guest_boot_id."""
    client, fakes = fake_stack
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
    )
    try:
        fakes.environments.probe_deadlines.clear()
        fakes.environments.probe_calls = 0
        h = await fleet.acquire(Task(id="fl91-async-t1", image=_IMG))
        assert fakes.environments.probe_calls == 1
        dl = fakes.environments.probe_deadlines[0]
        assert dl is not None and 5.0 < dl <= 10.5

        key = ("ate-env", h.sandbox_id)
        assert h.runtime.env._uid == fakes.environments.env_uids[key]
        assert h.runtime.env._guest_boot_id == fakes.environments.guest_boot_ids[key]
        assert await h.is_alive_async() is True

        # Replacement (new uid) is detected by is_alive_async().
        fakes.environments.env_uids[key] = "uid-replaced-async"
        assert await h.is_alive_async() is False
    finally:
        await fleet.teardown()
        await fleet.close_async()


# ---------------------------------------------------------------------------
# FL-97, FL-98, FL-99: Fill probes, concurrent singleflight, Unimplemented stop
# ---------------------------------------------------------------------------


def _wake_on_guest_traffic(fakes, monkeypatch) -> None:
    """Mirror real ate-env-api: first guest call wakes a SUSPENDED environment to RUNNING."""
    orig_require_env = fakes_mod._require_env

    async def _require_and_wake(context):
        env_id, atespace = await orig_require_env(context)
        env = fakes.environments.environments.get((atespace, env_id))
        if env is not None and env.status == env_pb2.ENVIRONMENT_STATUS_SUSPENDED:
            env.status = env_pb2.ENVIRONMENT_STATUS_RUNNING
        return env_id, atespace

    monkeypatch.setattr(fakes_mod, "_require_env", _require_and_wake)


async def test_fl97_first_guest_call_fills_boot_id(fake_stack, monkeypatch):
    """FL-97: after a suspended acquire, the first successful guest call sends one 10 s fill probe to record boot ID."""
    client, fakes = fake_stack
    _wake_on_guest_traffic(fakes, monkeypatch)

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            fleet.warm_image(_IMG, replicas=4, wait=True)

            # 1. exec wakes sandbox -> 1 fill probe with 10 s deadline -> no further fill probes.
            h1 = fleet.acquire(Task(id="fl97-exec", image=_IMG))
            key1 = ("ate-env", h1.sandbox_id)
            assert h1.runtime.env._guest_boot_id == ""
            fakes.environments.probe_calls = 0
            fakes.environments.probe_deadlines.clear()

            h1.exec("echo hi")
            assert fakes.environments.probe_calls == 1
            dl = fakes.environments.probe_deadlines[0]
            assert dl is not None and 5.0 < dl <= 10.5
            assert h1.runtime.env._guest_boot_id == fakes.environments.guest_boot_ids[key1]

            # Subsequent guest calls send no fill probe.
            h1.exec("echo two")
            h1.write_file("/a.txt", b"hello")
            assert h1.read_file_bytes("/a.txt") == b"hello"
            assert fakes.environments.probe_calls == 1

            # Cold boot is now detected by is_alive().
            fakes.environments.guest_boot_ids[key1] = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
            assert h1.is_alive() is False

            # 2. write_file as first guest call also fills boot ID.
            h2 = fleet.acquire(Task(id="fl97-write", image=_IMG))
            key2 = ("ate-env", h2.sandbox_id)
            assert h2.runtime.env._guest_boot_id == ""
            fakes.environments.probe_calls = 0
            h2.write_file("/b.txt", b"data")
            assert fakes.environments.probe_calls == 1
            assert h2.runtime.env._guest_boot_id == fakes.environments.guest_boot_ids[key2]
            assert h2.read_file_bytes("/b.txt") == b"data"
            assert fakes.environments.probe_calls == 1

            # 3. read_file_bytes as first guest call also fills boot ID.
            h_read = fleet.acquire(Task(id="fl97-read", image=_IMG))
            key_read = ("ate-env", h_read.sandbox_id)
            assert h_read.runtime.env._guest_boot_id == ""
            fakes.filesystem.files["/preseeded.txt"] = b"seed"
            fakes.environments.probe_calls = 0
            fakes.environments.probe_deadlines.clear()
            assert h_read.read_file_bytes("/preseeded.txt") == b"seed"
            assert fakes.environments.probe_calls == 1
            dl_read = fakes.environments.probe_deadlines[0]
            assert dl_read is not None and 5.0 < dl_read <= 10.5
            assert h_read.runtime.env._guest_boot_id == fakes.environments.guest_boot_ids[key_read]
            assert h_read.read_file_bytes("/preseeded.txt") == b"seed"
            assert fakes.environments.probe_calls == 1

            # 4. is_alive() answering GUEST_PROBE_REACHABLE stops later fill probes.
            h3 = fleet.acquire(Task(id="fl97-is-alive", image=_IMG))
            key3 = ("ate-env", h3.sandbox_id)
            fakes.environments.environments[key3].status = env_pb2.ENVIRONMENT_STATUS_RUNNING
            fakes.environments.probe_calls = 0
            assert h3.is_alive() is True
            assert fakes.environments.probe_calls == 1
            assert h3.runtime.env._guest_boot_id == fakes.environments.guest_boot_ids[key3]
            h3.exec("echo after-is-alive")
            assert fakes.environments.probe_calls == 1
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl97_fill_probe_failure_is_swallowed(fake_stack, monkeypatch):
    """FL-97: a failed fill probe does not fail the guest call, and later calls retry until GUEST_PROBE_REACHABLE."""
    client, fakes = fake_stack
    _wake_on_guest_traffic(fakes, monkeypatch)

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            fleet.warm_image(_IMG, replicas=1, wait=True)
            h = fleet.acquire(Task(id="fl97-fail", image=_IMG))
            key = ("ate-env", h.sandbox_id)
            assert h.runtime.env._guest_boot_id == ""

            # First guest call succeeds even while probe fails.
            fakes.environments.probe_calls = 0
            fakes.environments.probe_fail = (grpc.StatusCode.UNAVAILABLE, "probe timeout")
            res = h.exec("echo ok")
            assert res.ok
            assert fakes.environments.probe_calls == 1
            assert h.runtime.env._guest_boot_id == ""

            # Next guest call retries fill probe once probe recovers, then stops.
            fakes.environments.probe_fail = None
            h.write_file("/ok.txt", b"yes")
            assert fakes.environments.probe_calls == 2
            assert h.runtime.env._guest_boot_id == fakes.environments.guest_boot_ids[key]

            assert h.read_file_bytes("/ok.txt") == b"yes"
            assert fakes.environments.probe_calls == 2
        finally:
            fakes.environments.probe_fail = None
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl97_older_guest_stops_fill_probes(fake_stack, monkeypatch):
    """FL-97: GUEST_PROBE_REACHABLE with an empty guest_boot_id (older guest) stops further fill probes."""
    client, fakes = fake_stack
    _wake_on_guest_traffic(fakes, monkeypatch)

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            fleet.warm_image(_IMG, replicas=2, wait=True)

            # Case 1: fill probe receives GUEST_PROBE_REACHABLE with empty boot ID.
            h1 = fleet.acquire(Task(id="fl97-old-1", image=_IMG))
            key1 = ("ate-env", h1.sandbox_id)
            fakes.environments.guest_boot_ids[key1] = ""
            fakes.environments.probe_calls = 0

            h1.exec("echo one")
            assert fakes.environments.probe_calls == 1
            assert h1.runtime.env._guest_boot_id == ""

            h1.exec("echo two")
            h1.write_file("/old.txt", b"1")
            assert fakes.environments.probe_calls == 1

            # Case 2: is_alive receives GUEST_PROBE_REACHABLE with empty boot ID before first guest call.
            h2 = fleet.acquire(Task(id="fl97-old-2", image=_IMG))
            key2 = ("ate-env", h2.sandbox_id)
            fakes.environments.guest_boot_ids[key2] = ""
            fakes.environments.environments[key2].status = env_pb2.ENVIRONMENT_STATUS_RUNNING
            fakes.environments.probe_calls = 0

            assert h2.is_alive() is True
            assert fakes.environments.probe_calls == 1
            h2.exec("echo after")
            assert fakes.environments.probe_calls == 1
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl97_async_first_guest_call_fills_boot_id(fake_stack, monkeypatch):
    """FL-97: AsyncSandboxFleet fills guest_boot_id on first successful guest call and stops after REACHABLE."""
    client, fakes = fake_stack
    _wake_on_guest_traffic(fakes, monkeypatch)

    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
    )
    try:
        await fleet.warm_image(_IMG, replicas=3, wait=True)
        h = await fleet.acquire(Task(id="fl97-async-1", image=_IMG))
        key = ("ate-env", h.sandbox_id)
        assert h.runtime.env._guest_boot_id == ""

        fakes.environments.probe_calls = 0
        fakes.environments.probe_deadlines.clear()
        await h.exec_async("echo wake")
        assert fakes.environments.probe_calls == 1
        dl = fakes.environments.probe_deadlines[0]
        assert dl is not None and 5.0 < dl <= 10.5
        assert h.runtime.env._guest_boot_id == fakes.environments.guest_boot_ids[key]

        await h.write_file_async("/x", b"hi")
        assert await h.read_file_bytes_async("/x") == b"hi"
        assert fakes.environments.probe_calls == 1

        # read_file_bytes_async as first guest call also fills boot ID.
        h_read = await fleet.acquire(Task(id="fl97-async-read", image=_IMG))
        key_read = ("ate-env", h_read.sandbox_id)
        assert h_read.runtime.env._guest_boot_id == ""
        fakes.filesystem.files["/preseeded-async.txt"] = b"async-seed"
        fakes.environments.probe_calls = 0
        fakes.environments.probe_deadlines.clear()
        assert await h_read.read_file_bytes_async("/preseeded-async.txt") == b"async-seed"
        assert fakes.environments.probe_calls == 1
        dl_read = fakes.environments.probe_deadlines[0]
        assert dl_read is not None and 5.0 < dl_read <= 10.5
        assert h_read.runtime.env._guest_boot_id == fakes.environments.guest_boot_ids[key_read]
        assert await h_read.read_file_bytes_async("/preseeded-async.txt") == b"async-seed"
        assert fakes.environments.probe_calls == 1

        # is_alive_async answering GUEST_PROBE_REACHABLE also prevents later fill probes.
        h2 = await fleet.acquire(Task(id="fl97-async-2", image=_IMG))
        key2 = ("ate-env", h2.sandbox_id)
        fakes.environments.guest_boot_ids[key2] = ""
        fakes.environments.environments[key2].status = env_pb2.ENVIRONMENT_STATUS_RUNNING
        fakes.environments.probe_calls = 0
        assert await h2.is_alive_async() is True
        assert fakes.environments.probe_calls == 1
        await h2.exec_async("echo done")
        assert fakes.environments.probe_calls == 1
    finally:
        await fleet.teardown()
        await fleet.close_async()


async def test_fl98_concurrent_calls_send_one_probe(fake_stack, monkeypatch):
    """FL-98: concurrent sync guest calls on one SubstrateEnvClientRuntime send one fill probe between them."""
    client, fakes = fake_stack
    _wake_on_guest_traffic(fakes, monkeypatch)

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            fleet.warm_image(_IMG, replicas=2, wait=True)

            # 1. Concurrent succeeding calls with a slow fill probe send exactly 1 probe.
            h = fleet.acquire(Task(id="fl98-sync", image=_IMG))
            key = ("ate-env", h.sandbox_id)
            fakes.environments.probe_calls = 0
            fakes.environments.probe_delay_s = 0.08
            barrier = threading.Barrier(5)

            def _call(i: int) -> None:
                barrier.wait(timeout=5.0)
                if i % 2 == 0:
                    assert h.exec(f"echo {i}").ok
                else:
                    h.write_file(f"/f-{i}", b"x")

            with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:
                futs = [ex.submit(_call, i) for i in range(5)]
                for fut in futs:
                    fut.result(timeout=10.0)

            assert fakes.environments.probe_calls == 1
            assert h.runtime.env._guest_boot_id == fakes.environments.guest_boot_ids[key]

            # 2. Even when the fill probe fails, concurrent calls share the one probe.
            h2 = fleet.acquire(Task(id="fl98-sync-fail", image=_IMG))
            fakes.environments.probe_calls = 0
            fakes.environments.probe_fail = (grpc.StatusCode.UNAVAILABLE, "transient")
            barrier2 = threading.Barrier(4)

            def _call_fail(i: int) -> None:
                barrier2.wait(timeout=5.0)
                assert h2.exec(f"echo fail-{i}").ok

            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
                futs = [ex.submit(_call_fail, i) for i in range(4)]
                for fut in futs:
                    fut.result(timeout=10.0)

            assert fakes.environments.probe_calls == 1
        finally:
            fakes.environments.probe_delay_s = 0.0
            fakes.environments.probe_fail = None
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl98_async_concurrent_calls_send_one_probe(fake_stack, monkeypatch):
    """FL-98: concurrent async guest calls on one SubstrateEnvClientRuntime send one fill probe between them."""
    client, fakes = fake_stack
    _wake_on_guest_traffic(fakes, monkeypatch)

    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
    )
    try:
        await fleet.warm_image(_IMG, replicas=1, wait=True)
        h = await fleet.acquire(Task(id="fl98-async", image=_IMG))
        key = ("ate-env", h.sandbox_id)

        fakes.environments.probe_calls = 0
        fakes.environments.probe_delay_s = 0.08
        await asyncio.gather(
            h.exec_async("echo 1"),
            h.exec_async("echo 2"),
            h.write_file_async("/a", b"1"),
            h.write_file_async("/b", b"2"),
            h.exec_async("echo 3"),
        )
        assert fakes.environments.probe_calls == 1
        assert h.runtime.env._guest_boot_id == fakes.environments.guest_boot_ids[key]
    finally:
        fakes.environments.probe_delay_s = 0.0
        await fleet.teardown()
        await fleet.close_async()


async def test_fl99_unimplemented_stops_own_probes(fake_stack, monkeypatch):
    """FL-99: Unimplemented on FL-91, FL-97, FL-92, or FL-93 stops automatic probes; explicit is_alive still probes."""
    client, fakes = fake_stack
    _wake_on_guest_traffic(fakes, monkeypatch)

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            # 1. Unimplemented at acquire (FL-91) stops FL-97, FL-92, FL-93 probes.
            fakes.environments.probe_unimplemented = True
            fakes.environments.probe_calls = 0
            h1 = fleet.acquire(Task(id="fl99-acq", image=_IMG))
            assert fakes.environments.probe_calls == 1

            h1.exec("echo hi")
            h1.write_file("/a", b"x")
            fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "lost", "")
            with pytest.raises(SandboxUnavailableError) as exc_u:
                h1.exec("echo fail")
            assert type(exc_u.value) is SandboxUnavailableError
            fakes.processes.start_failure = (
                grpc.StatusCode.FAILED_PRECONDITION,
                "crashed",
                START_FAILURE_CRASHED,
            )
            with pytest.raises(SandboxLostError) as exc_c:
                h1.exec("echo crash")
            assert exc_c.value.reason == "crashed"
            assert exc_c.value.crash_reason == ""
            fakes.processes.start_failure = None
            assert fakes.environments.probe_calls == 1

            # Explicit is_alive still probes!
            with pytest.raises(SandboxProtocolError) as exc_alive:
                h1.is_alive()
            assert exc_alive.value.status == "grpc UNIMPLEMENTED"
            assert fakes.environments.probe_calls == 2

            # 2. Unimplemented at FL-97 fill probe stops subsequent own probes.
            fakes.environments.probe_unimplemented = False
            fleet.warm_image(_IMG, replicas=1, wait=True)
            h2 = fleet.acquire(Task(id="fl99-fill", image=_IMG))
            fakes.environments.probe_unimplemented = True
            fakes.environments.probe_calls = 0
            h2.exec("echo fill")
            assert fakes.environments.probe_calls == 1
            h2.exec("echo next")
            assert fakes.environments.probe_calls == 1

            # 3. Unimplemented at FL-92 stops FL-92 and FL-93 probes.
            fakes.environments.probe_unimplemented = False
            h3 = fleet.acquire(Task(id="fl99-fl92", image=_IMG))
            fakes.environments.probe_unimplemented = True
            fakes.environments.probe_calls = 0
            fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "down", "")
            with pytest.raises(SandboxUnavailableError):
                h3.exec("echo 1")
            assert fakes.environments.probe_calls == 1
            with pytest.raises(SandboxUnavailableError):
                h3.exec("echo 2")
            assert fakes.environments.probe_calls == 1
            fakes.processes.start_failure = None

            # 4. Unimplemented at FL-93 stops subsequent probes.
            fakes.environments.probe_unimplemented = False
            h4 = fleet.acquire(Task(id="fl99-fl93", image=_IMG))
            fakes.environments.probe_unimplemented = True
            fakes.environments.probe_calls = 0
            fakes.processes.start_failure = (
                grpc.StatusCode.FAILED_PRECONDITION,
                "crashed",
                START_FAILURE_CRASHED,
            )
            with pytest.raises(SandboxLostError):
                h4.exec("echo c1")
            assert fakes.environments.probe_calls == 1
            with pytest.raises(SandboxLostError):
                h4.exec("echo c2")
            assert fakes.environments.probe_calls == 1
            fakes.processes.start_failure = None

            # Explicit is_alive still probes.
            with pytest.raises(SandboxProtocolError):
                h4.is_alive()
            assert fakes.environments.probe_calls == 2
        finally:
            fakes.environments.probe_unimplemented = False
            fakes.processes.start_failure = None
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl99_async_unimplemented_stops_own_probes(fake_stack, monkeypatch):
    """FL-99: AsyncSandboxFleet stops automatic probes after Unimplemented while is_alive_async still probes."""
    client, fakes = fake_stack
    _wake_on_guest_traffic(fakes, monkeypatch)

    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
    )
    try:
        # Unimplemented at acquire stops FL-97, FL-92, FL-93 probes.
        fakes.environments.probe_unimplemented = True
        fakes.environments.probe_calls = 0
        h = await fleet.acquire(Task(id="fl99-async", image=_IMG))
        assert fakes.environments.probe_calls == 1

        await h.exec_async("echo hi")
        await h.write_file_async("/a", b"x")
        fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "lost", "")
        with pytest.raises(SandboxUnavailableError) as exc_u:
            await h.exec_async("echo fail")
        assert type(exc_u.value) is SandboxUnavailableError
        fakes.processes.start_failure = (
            grpc.StatusCode.FAILED_PRECONDITION,
            "crashed",
            START_FAILURE_CRASHED,
        )
        with pytest.raises(SandboxLostError) as exc_c:
            await h.exec_async("echo crash")
        assert exc_c.value.reason == "crashed"
        assert exc_c.value.crash_reason == ""
        fakes.processes.start_failure = None
        assert fakes.environments.probe_calls == 1

        # Explicit is_alive_async still probes.
        with pytest.raises(SandboxProtocolError) as exc_alive:
            await h.is_alive_async()
        assert exc_alive.value.status == "grpc UNIMPLEMENTED"
        assert fakes.environments.probe_calls == 2

        # Unimplemented at FL-92 on a second handle stops further probes.
        fakes.environments.probe_unimplemented = False
        h2 = await fleet.acquire(Task(id="fl99-async-2", image=_IMG))
        fakes.environments.probe_unimplemented = True
        fakes.environments.probe_calls = 0
        fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "down", "")
        with pytest.raises(SandboxUnavailableError):
            await h2.exec_async("echo 1")
        assert fakes.environments.probe_calls == 1
        with pytest.raises(SandboxUnavailableError):
            await h2.exec_async("echo 2")
        assert fakes.environments.probe_calls == 1
        fakes.processes.start_failure = None
        with pytest.raises(SandboxProtocolError):
            await h2.is_alive_async()
        assert fakes.environments.probe_calls == 2
    finally:
        fakes.environments.probe_unimplemented = False
        fakes.processes.start_failure = None
        await fleet.teardown()
        await fleet.close_async()


# ---------------------------------------------------------------------------
# FL-92: Probe after failed guest call
# ---------------------------------------------------------------------------


async def test_fl92_unavailable_becomes_lost_by_reason(fake_stack):
    """FL-92: SandboxUnavailableError on sync guest calls probes (10 s) and raises SandboxLostError by reason."""
    client, fakes = fake_stack

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            # 1. crashed (exec)
            h_crash = fleet.acquire(Task(id="fl92-crash", image=_IMG))
            fakes.environments.crash(h_crash.sandbox_id, "oom killer")
            fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "conn reset", "")
            fakes.environments.probe_deadlines.clear()
            fakes.environments.probe_calls = 0
            with pytest.raises(SandboxLostError) as exc_crash:
                h_crash.exec("echo hi")
            assert exc_crash.value.reason == "crashed"
            assert exc_crash.value.crash_reason == "oom killer"
            assert exc_crash.value.status == "grpc UNAVAILABLE"
            assert exc_crash.value.sandbox_id == h_crash.sandbox_id
            assert isinstance(exc_crash.value.__cause__, SandboxUnavailableError)
            assert fakes.environments.probe_calls == 1
            dl = fakes.environments.probe_deadlines[0]
            assert dl is not None and 5.0 < dl <= 10.5
            fakes.processes.start_failure = None

            # 2. deleted via DELETING (write_file)
            h_del = fleet.acquire(Task(id="fl92-deleting", image=_IMG))
            fakes.environments.environments[("ate-env", h_del.sandbox_id)].status = (
                env_pb2.ENVIRONMENT_STATUS_DELETING
            )
            fakes.filesystem.start_failure = (grpc.StatusCode.UNAVAILABLE, "broken pipe", "")
            with pytest.raises(SandboxLostError) as exc_del:
                h_del.write_file("/a.txt", b"x")
            assert exc_del.value.reason == "deleted"
            assert exc_del.value.crash_reason == ""
            assert exc_del.value.status == "grpc UNAVAILABLE"
            assert isinstance(exc_del.value.__cause__, SandboxUnavailableError)
            fakes.filesystem.start_failure = None

            # 3. deleted via NotFound (read_file_bytes)
            h_nf = fleet.acquire(Task(id="fl92-nf", image=_IMG))
            fakes.environments.environments.pop(("ate-env", h_nf.sandbox_id))
            fakes.filesystem.start_failure = (
                grpc.StatusCode.NOT_FOUND,
                f'environment "{h_nf.sandbox_id}" not found',
                "",
            )
            with pytest.raises(SandboxLostError) as exc_nf:
                h_nf.read_file_bytes("/a.txt")
            assert exc_nf.value.reason == "deleted"
            assert exc_nf.value.crash_reason == ""
            assert isinstance(exc_nf.value.__cause__, SandboxUnavailableError)
            fakes.filesystem.start_failure = None

            # 4. unreachable (RUNNING + GUEST_PROBE_UNREACHABLE) via initialize with a script
            h_unreach = fleet.acquire(Task(id="fl92-unreach", image=_IMG))
            fakes.environments.probe_guest[("ate-env", h_unreach.sandbox_id)] = (
                env_pb2.GUEST_PROBE_UNREACHABLE
            )
            fakes.processes.start_failure = (grpc.StatusCode.DEADLINE_EXCEEDED, "wake timeout", "")
            with pytest.raises(SandboxLostError) as exc_unreach:
                h_unreach.initialize("echo setup")
            assert exc_unreach.value.reason == "unreachable"
            assert exc_unreach.value.status == "grpc DEADLINE_EXCEEDED"
            assert isinstance(exc_unreach.value.__cause__, SandboxUnavailableError)
            fakes.processes.start_failure = None

            # 5. replaced (different uid)
            h_rep = fleet.acquire(Task(id="fl92-replaced", image=_IMG))
            fakes.environments.env_uids[("ate-env", h_rep.sandbox_id)] = "uid-new-instance"
            fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "reset", "")
            with pytest.raises(SandboxLostError) as exc_rep:
                h_rep.exec("echo hi")
            assert exc_rep.value.reason == "replaced"
            assert exc_rep.value.crash_reason == ""
            assert isinstance(exc_rep.value.__cause__, SandboxUnavailableError)
            fakes.processes.start_failure = None

            # 6. restarted (different guest_boot_id, same uid)
            h_rst = fleet.acquire(Task(id="fl92-restarted", image=_IMG))
            fakes.environments.guest_boot_ids[("ate-env", h_rst.sandbox_id)] = (
                "cccccccccccccccccccccccccccccccc"
            )
            fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "reset", "")
            with pytest.raises(SandboxLostError) as exc_rst:
                h_rst.exec("echo hi")
            assert exc_rst.value.reason == "restarted"
            assert exc_rst.value.crash_reason == ""
            assert isinstance(exc_rst.value.__cause__, SandboxUnavailableError)
            fakes.processes.start_failure = None
        finally:
            fakes.processes.start_failure = None
            fakes.filesystem.start_failure = None
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl92_probe_failure_keeps_first_error(fake_stack):
    """FL-92: when the failure probe fails, the original SandboxUnavailableError is raised unchanged."""
    client, fakes = fake_stack

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            h = fleet.acquire(Task(id="fl92-pfail", image=_IMG))
            fakes.environments.probe_fail = (grpc.StatusCode.UNAVAILABLE, "probe failed")
            fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "original failure", "")
            fakes.environments.probe_calls = 0

            with pytest.raises(SandboxUnavailableError) as exc_info:
                h.exec("echo hi")
            assert type(exc_info.value) is SandboxUnavailableError
            assert "original failure" in str(exc_info.value)
            assert exc_info.value.status == "grpc UNAVAILABLE"
            assert fakes.environments.probe_calls == 1

            # Permanent client errors re-raised by lost_sandbox_error (AE-33) also keep the first error.
            fakes.environments.probe_fail = (grpc.StatusCode.PERMISSION_DENIED, "probe denied")
            fakes.environments.probe_calls = 0
            with pytest.raises(SandboxUnavailableError) as exc_perm:
                h.exec("echo hi")
            assert type(exc_perm.value) is SandboxUnavailableError
            assert "original failure" in str(exc_perm.value)
            assert fakes.environments.probe_calls == 1
        finally:
            fakes.environments.probe_fail = None
            fakes.processes.start_failure = None
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl92_alive_probe_keeps_first_error(fake_stack):
    """FL-92: when the failure probe shows the sandbox alive, the original SandboxUnavailableError is raised unchanged."""
    client, fakes = fake_stack

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            h = fleet.acquire(Task(id="fl92-alive", image=_IMG))
            fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "transient hiccup", "")
            fakes.environments.probe_calls = 0

            with pytest.raises(SandboxUnavailableError) as exc_info:
                h.exec("echo hi")
            assert type(exc_info.value) is SandboxUnavailableError
            assert "transient hiccup" in str(exc_info.value)
            assert exc_info.value.status == "grpc UNAVAILABLE"
            assert fakes.environments.probe_calls == 1
        finally:
            fakes.processes.start_failure = None
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl92_other_errors_send_no_probe(fake_stack):
    """FL-92: SandboxProtocolError, CommandStartError, non-crashed SandboxStartError, and command failures send no probe."""
    client, fakes = fake_stack

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            h = fleet.acquire(Task(id="fl92-other", image=_IMG))
            fakes.environments.probe_calls = 0

            # SandboxProtocolError (empty path -> InvalidArgumentError -> SandboxProtocolError)
            with pytest.raises(SandboxProtocolError):
                h.write_file("", b"x")

            # CommandStartError (guest NotFound for missing executable)
            with patch.object(
                h.runtime.env, "shell", side_effect=NotFoundError("executable not found")
            ):
                with pytest.raises(CommandStartError):
                    h.exec("missing-cmd")

            # SandboxStartError with reason != "crashed" (no-capacity and None)
            fakes.processes.start_failure = (
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                "no capacity",
                START_FAILURE_NO_CAPACITY,
            )
            with pytest.raises(SandboxStartError) as exc_nc:
                h.exec("echo hi")
            assert exc_nc.value.reason == START_FAILURE_NO_CAPACITY
            fakes.processes.start_failure = None

            with patch.object(
                h.runtime.env, "shell", side_effect=SandboxStartError("wake failed", reason=None)
            ):
                with pytest.raises(SandboxStartError):
                    h.exec("echo hi")

            # Command's own failure: non-zero exit and timeout.
            fakes.processes.next_procs.append(
                FakeProc(exit_code=2, chunks=[("stderr", b"boom")])
            )
            with pytest.raises(CommandExecutionError):
                h.exec("false", check=True)

            fakes.processes.next_procs.append(FakeProc(signal=9, timed_out=True))
            with pytest.raises(CommandTimeoutError):
                h.exec("sleep 10", timeout_s=10, check=True)

            # Missing guest file (FileNotFoundError) sends no probe.
            with pytest.raises(FileNotFoundError):
                h.read_file_bytes("/no-such-file")

            # initialize without a script sends no probe.
            assert h.initialize(None).ok

            assert fakes.environments.probe_calls == 0
        finally:
            fakes.processes.start_failure = None
            fleet.close()

    await asyncio.to_thread(_run)

    # Even on a brand-new unprobed SubstrateEnvClientRuntime, a command's own failure sends no probe.
    await client.create("fl92-unprobed")
    rt = SubstrateEnvClientRuntime(client=client, env_id="fl92-unprobed")
    fakes.environments.probe_calls = 0
    fakes.processes.next_procs.append(FakeProc(exit_code=1))
    res = await rt.exec_async("false")
    assert res.exit_code == 1
    fakes.processes.next_procs.append(FakeProc(signal=9, timed_out=True))
    res_to = await rt.exec_async("sleep 10", timeout_s=10)
    assert res_to.timed_out is True
    assert fakes.environments.probe_calls == 0


async def test_fl92_process_lost_probes_for_lost_sandbox(fake_stack):
    """FL-92: sync guest calls hitting ProcessLostError probe once and raise SandboxLostError only when lost."""
    client, fakes = fake_stack
    not_found_proc = {"end": {"code": grpc.StatusCode.NOT_FOUND.value[0], "message": "process proc-1 not found"}}

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            # 1. exec (shell) -> guest restarted -> SandboxLostError('restarted') from ProcessLostError.
            h1 = fleet.acquire(Task(id="fl92-pl-rst", image=_IMG))
            fakes.environments.guest_boot_ids[("ate-env", h1.sandbox_id)] = (
                "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
            )
            fakes.processes.output_script = [dict(not_found_proc)]
            fakes.environments.probe_calls = 0
            fakes.environments.probe_deadlines.clear()
            with pytest.raises(SandboxLostError) as exc1:
                h1.exec("echo hi")
            assert exc1.value.reason == "restarted"
            assert exc1.value.sandbox_id == h1.sandbox_id
            assert exc1.value.status == "grpc NOT_FOUND"
            assert isinstance(exc1.value.__cause__, ProcessLostError)
            assert fakes.environments.probe_calls == 1
            dl = fakes.environments.probe_deadlines[0]
            assert dl is not None and 5.0 < dl <= 10.5

            # 2. exec (argv list) -> sandbox crashed -> SandboxLostError('crashed').
            h2 = fleet.acquire(Task(id="fl92-pl-argv", image=_IMG))
            fakes.environments.crash(h2.sandbox_id, "oom-killed")
            fakes.processes.output_script = [dict(not_found_proc)]
            fakes.environments.probe_calls = 0
            with pytest.raises(SandboxLostError) as exc2:
                h2.exec(["echo", "hi"])
            assert exc2.value.reason == "crashed"
            assert exc2.value.crash_reason == "oom-killed"
            assert isinstance(exc2.value.__cause__, ProcessLostError)
            assert fakes.environments.probe_calls == 1

            # 3. initialize with a script -> guest restarted -> SandboxLostError('restarted').
            h3 = fleet.acquire(Task(id="fl92-pl-init", image=_IMG))
            fakes.environments.guest_boot_ids[("ate-env", h3.sandbox_id)] = (
                "ffffffffffffffffffffffffffffffff"
            )
            fakes.processes.output_script = [dict(not_found_proc)]
            fakes.environments.probe_calls = 0
            with pytest.raises(SandboxLostError) as exc3:
                h3.initialize("echo setup")
            assert exc3.value.reason == "restarted"
            assert isinstance(exc3.value.__cause__, ProcessLostError)
            assert fakes.environments.probe_calls == 1

            # 4. Alive probe (same identity) keeps ProcessLostError unchanged.
            h4 = fleet.acquire(Task(id="fl92-pl-alive", image=_IMG))
            fakes.processes.output_script = [dict(not_found_proc)]
            fakes.environments.probe_calls = 0
            with pytest.raises(ProcessLostError) as exc4:
                h4.exec("echo hi")
            assert exc4.value.retryable is True
            assert exc4.value.sandbox_id == h4.sandbox_id
            assert fakes.environments.probe_calls == 1

            # 5. Failed probe keeps ProcessLostError unchanged.
            fakes.environments.probe_fail = (grpc.StatusCode.UNAVAILABLE, "probe down")
            fakes.processes.output_script = [dict(not_found_proc)]
            fakes.environments.probe_calls = 0
            with pytest.raises(ProcessLostError):
                h4.exec("echo hi")
            assert fakes.environments.probe_calls == 1
            fakes.environments.probe_fail = None

            # 6. write_file and read_file_bytes handle ProcessLostError before NotFoundError.
            err_wf = ProcessLostError("lost", sandbox_id=h4.sandbox_id, status="grpc NOT_FOUND")
            with patch.object(h4.runtime.env, "write_file", side_effect=err_wf):
                fakes.environments.probe_calls = 0
                with pytest.raises(ProcessLostError) as exc_wf:
                    h4.write_file("/a", b"1")
                assert exc_wf.value is err_wf
                assert fakes.environments.probe_calls == 1
            err_rf = ProcessLostError("lost", sandbox_id=h4.sandbox_id, status="grpc NOT_FOUND")
            with patch.object(h4.runtime.env, "read_file_bytes", side_effect=err_rf):
                fakes.environments.probe_calls = 0
                with pytest.raises(ProcessLostError) as exc_rf:
                    h4.read_file_bytes("/a")
                assert exc_rf.value is err_rf
                assert fakes.environments.probe_calls == 1
            fakes.environments.guest_boot_ids[("ate-env", h4.sandbox_id)] = (
                "12341234123412341234123412341234"
            )
            with patch.object(h4.runtime.env, "write_file", side_effect=err_wf):
                with pytest.raises(SandboxLostError) as exc_wf_lost:
                    h4.write_file("/a", b"1")
                assert exc_wf_lost.value.reason == "restarted"
            with patch.object(h4.runtime.env, "read_file_bytes", side_effect=err_rf):
                with pytest.raises(SandboxLostError) as exc_rf_lost:
                    h4.read_file_bytes("/a")
                assert exc_rf_lost.value.reason == "restarted"
        finally:
            fakes.processes.output_script = []
            fakes.environments.probe_fail = None
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl92_check_egress_excluded(fake_stack):
    """FL-92/FL-93/FL-97: check_egress and check_egress_async keep raw client errors and send no probes."""
    client, fakes = fake_stack

    def _run_sync() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            fleet.warm_image(_IMG, replicas=1, wait=True)
            h = fleet.acquire(Task(id="fl92-eg-sync", image=_IMG))
            assert h.runtime.env._guest_boot_id == ""
            fakes.environments.probe_calls = 0

            # Successful check_egress sends no fill probe (FL-97).
            assert len(h.check_egress(["example.com"])) == 1
            assert fakes.environments.probe_calls == 0

            # UNAVAILABLE stays raw RpcError (not SandboxLostError) with no probe.
            fakes.environments.egress_start_failure = (grpc.StatusCode.UNAVAILABLE, "egress down", "")
            with pytest.raises(RpcError) as exc_unavail:
                h.check_egress(["example.com"])
            assert exc_unavail.value.code == grpc.StatusCode.UNAVAILABLE
            assert fakes.environments.probe_calls == 0

            # Crashed SandboxStartError stays SandboxStartError (not SandboxLostError) with no probe.
            fakes.environments.egress_start_failure = (
                grpc.StatusCode.FAILED_PRECONDITION,
                "crashed",
                START_FAILURE_CRASHED,
            )
            with pytest.raises(SandboxStartError) as exc_crash:
                h.check_egress(["example.com"])
            assert type(exc_crash.value) is SandboxStartError
            assert exc_crash.value.reason == START_FAILURE_CRASHED
            assert exc_crash.value.sandbox_id == h.sandbox_id
            assert fakes.environments.probe_calls == 0
            fakes.environments.egress_start_failure = None

            # Deleted environment raises raw NotFoundError with no probe.
            fakes.environments.environments.pop(("ate-env", h.sandbox_id), None)
            with pytest.raises(NotFoundError):
                h.check_egress(["example.com"])
            assert fakes.environments.probe_calls == 0
        finally:
            fakes.environments.egress_start_failure = None
            fleet.close()

    await asyncio.to_thread(_run_sync)

    fleet_async = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
    )
    try:
        await fleet_async.warm_image(_IMG, replicas=1, wait=True)
        ha = await fleet_async.acquire(Task(id="fl92-eg-async", image=_IMG))
        assert ha.runtime.env._guest_boot_id == ""
        fakes.environments.probe_calls = 0

        assert len(await ha.check_egress_async(["example.com"])) == 1
        assert fakes.environments.probe_calls == 0

        fakes.environments.egress_start_failure = (grpc.StatusCode.UNAVAILABLE, "egress down", "")
        with pytest.raises(RpcError):
            await ha.check_egress_async(["example.com"])
        assert fakes.environments.probe_calls == 0

        fakes.environments.egress_start_failure = (
            grpc.StatusCode.FAILED_PRECONDITION,
            "crashed",
            START_FAILURE_CRASHED,
        )
        with pytest.raises(SandboxStartError) as exc_ac:
            await ha.check_egress_async(["example.com"])
        assert type(exc_ac.value) is SandboxStartError
        assert exc_ac.value.reason == START_FAILURE_CRASHED
        assert fakes.environments.probe_calls == 0
        fakes.environments.egress_start_failure = None

        fakes.environments.environments.pop(("ate-env", ha.sandbox_id), None)
        with pytest.raises(NotFoundError):
            await ha.check_egress_async(["example.com"])
        assert fakes.environments.probe_calls == 0
    finally:
        fakes.environments.egress_start_failure = None
        await fleet_async.teardown()
        await fleet_async.close_async()


async def test_fl92_async_process_lost_probes_for_lost_sandbox(fake_stack):
    """FL-92: async guest calls hitting ProcessLostError probe once and raise SandboxLostError only when lost."""
    client, fakes = fake_stack
    not_found_proc = {"end": {"code": grpc.StatusCode.NOT_FOUND.value[0], "message": "process proc-1 not found"}}
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
    )
    try:
        # 1. exec_async (shell) -> restarted -> SandboxLostError('restarted') from ProcessLostError.
        h1 = await fleet.acquire(Task(id="fl92-apl-rst", image=_IMG))
        fakes.environments.guest_boot_ids[("ate-env", h1.sandbox_id)] = (
            "56785678567856785678567856785678"
        )
        fakes.processes.output_script = [dict(not_found_proc)]
        fakes.environments.probe_calls = 0
        fakes.environments.probe_deadlines.clear()
        with pytest.raises(SandboxLostError) as exc1:
            await h1.exec_async("echo hi")
        assert exc1.value.reason == "restarted"
        assert exc1.value.status == "grpc NOT_FOUND"
        assert isinstance(exc1.value.__cause__, ProcessLostError)
        assert fakes.environments.probe_calls == 1
        dl = fakes.environments.probe_deadlines[0]
        assert dl is not None and 5.0 < dl <= 10.5

        # 2. exec_async (argv list) -> crashed -> SandboxLostError('crashed').
        h2 = await fleet.acquire(Task(id="fl92-apl-argv", image=_IMG))
        fakes.environments.crash(h2.sandbox_id, "oom-killed")
        fakes.processes.output_script = [dict(not_found_proc)]
        with pytest.raises(SandboxLostError) as exc2:
            await h2.exec_async(["echo", "hi"])
        assert exc2.value.reason == "crashed"
        assert isinstance(exc2.value.__cause__, ProcessLostError)

        # 3. Alive probe and failed probe keep ProcessLostError unchanged.
        h3 = await fleet.acquire(Task(id="fl92-apl-alive", image=_IMG))
        fakes.processes.output_script = [dict(not_found_proc)]
        fakes.environments.probe_calls = 0
        with pytest.raises(ProcessLostError) as exc3:
            await h3.exec_async("echo hi")
        assert exc3.value.retryable is True
        assert fakes.environments.probe_calls == 1

        fakes.environments.probe_fail = (grpc.StatusCode.UNAVAILABLE, "probe down")
        fakes.processes.output_script = [dict(not_found_proc)]
        with pytest.raises(ProcessLostError):
            await h3.exec_async("echo hi")
        fakes.environments.probe_fail = None

        # 4. write_file_async and read_file_bytes_async handle ProcessLostError before NotFoundError.
        err_wf = ProcessLostError("lost", sandbox_id=h3.sandbox_id, status="grpc NOT_FOUND")
        with patch.object(h3.runtime.env, "write_file", side_effect=err_wf):
            with pytest.raises(ProcessLostError) as exc_wf:
                await h3.write_file_async("/a", b"1")
            assert exc_wf.value is err_wf
        err_rf = ProcessLostError("lost", sandbox_id=h3.sandbox_id, status="grpc NOT_FOUND")
        with patch.object(h3.runtime.env, "read_file_bytes", side_effect=err_rf):
            with pytest.raises(ProcessLostError) as exc_rf:
                await h3.read_file_bytes_async("/a")
            assert exc_rf.value is err_rf
        fakes.environments.guest_boot_ids[("ate-env", h3.sandbox_id)] = (
            "9abc9abc9abc9abc9abc9abc9abc9abc"
        )
        with patch.object(h3.runtime.env, "write_file", side_effect=err_wf):
            with pytest.raises(SandboxLostError) as exc_wf_lost:
                await h3.write_file_async("/a", b"1")
            assert exc_wf_lost.value.reason == "restarted"
        with patch.object(h3.runtime.env, "read_file_bytes", side_effect=err_rf):
            with pytest.raises(SandboxLostError) as exc_rf_lost:
                await h3.read_file_bytes_async("/a")
            assert exc_rf_lost.value.reason == "restarted"
    finally:
        fakes.processes.output_script = []
        fakes.environments.probe_fail = None
        await fleet.teardown()
        await fleet.close_async()


async def test_fl92_async_unavailable_becomes_lost(fake_stack):
    """FL-92: async guest calls hitting SandboxUnavailableError probe and raise SandboxLostError from it."""
    client, fakes = fake_stack
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
    )
    try:
        # exec_async -> crashed
        h1 = await fleet.acquire(Task(id="fl92-a-crash", image=_IMG))
        fakes.environments.crash(h1.sandbox_id, "segfault")
        fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "gone", "")
        with pytest.raises(SandboxLostError) as exc1:
            await h1.exec_async("echo hi")
        assert exc1.value.reason == "crashed"
        assert exc1.value.crash_reason == "segfault"
        assert exc1.value.status == "grpc UNAVAILABLE"
        assert isinstance(exc1.value.__cause__, SandboxUnavailableError)
        fakes.processes.start_failure = None

        # write_file_async -> unreachable
        h2 = await fleet.acquire(Task(id="fl92-a-unreach", image=_IMG))
        fakes.environments.probe_guest[("ate-env", h2.sandbox_id)] = (
            env_pb2.GUEST_PROBE_UNREACHABLE
        )
        fakes.filesystem.start_failure = (grpc.StatusCode.UNAVAILABLE, "reset", "")
        with pytest.raises(SandboxLostError) as exc2:
            await h2.write_file_async("/x", b"1")
        assert exc2.value.reason == "unreachable"
        assert isinstance(exc2.value.__cause__, SandboxUnavailableError)
        fakes.filesystem.start_failure = None

        # read_file_bytes_async -> restarted
        h3 = await fleet.acquire(Task(id="fl92-a-rst", image=_IMG))
        fakes.environments.guest_boot_ids[("ate-env", h3.sandbox_id)] = (
            "dddddddddddddddddddddddddddddddd"
        )
        fakes.filesystem.start_failure = (grpc.StatusCode.UNAVAILABLE, "reset", "")
        with pytest.raises(SandboxLostError) as exc3:
            await h3.read_file_bytes_async("/x")
        assert exc3.value.reason == "restarted"
        assert isinstance(exc3.value.__cause__, SandboxUnavailableError)
        fakes.filesystem.start_failure = None

        # Alive probe keeps SandboxUnavailableError unchanged.
        h4 = await fleet.acquire(Task(id="fl92-a-alive", image=_IMG))
        fakes.processes.start_failure = (grpc.StatusCode.UNAVAILABLE, "blip", "")
        with pytest.raises(SandboxUnavailableError) as exc4:
            await h4.exec_async("echo hi")
        assert type(exc4.value) is SandboxUnavailableError
        fakes.processes.start_failure = None
    finally:
        fakes.processes.start_failure = None
        fakes.filesystem.start_failure = None
        await fleet.teardown()
        await fleet.close_async()


# ---------------------------------------------------------------------------
# FL-93: Crashed SandboxStartError becomes SandboxLostError on a handle
# ---------------------------------------------------------------------------


async def test_fl93_crashed_start_error_becomes_lost(fake_stack):
    """FL-93: crashed SandboxStartError on sync guest calls raises SandboxLostError('crashed') with crash_reason."""
    client, fakes = fake_stack

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            for op in ("exec", "write_file", "read_file_bytes", "initialize"):
                h = fleet.acquire(Task(id=f"fl93-{op}", image=_IMG))
                fakes.environments.crash(h.sandbox_id, f"crash-detail-{op}")
                failure = (
                    grpc.StatusCode.FAILED_PRECONDITION,
                    f"env {h.sandbox_id} crashed while waking",
                    START_FAILURE_CRASHED,
                )
                fakes.processes.start_failure = failure
                fakes.filesystem.start_failure = failure
                fakes.environments.probe_deadlines.clear()
                fakes.environments.probe_calls = 0

                with pytest.raises(SandboxLostError) as exc_info:
                    if op == "exec":
                        h.exec("echo hi")
                    elif op == "write_file":
                        h.write_file("/a.txt", b"data")
                    elif op == "read_file_bytes":
                        h.read_file_bytes("/a.txt")
                    else:
                        h.initialize("echo init")

                err = exc_info.value
                assert err.reason == "crashed"
                assert err.crash_reason == f"crash-detail-{op}"
                assert err.sandbox_id == h.sandbox_id
                assert err.status == "grpc FAILED_PRECONDITION"
                assert err.retryable is True
                assert isinstance(err.__cause__, SandboxStartError)
                assert err.__cause__.reason == START_FAILURE_CRASHED
                assert fakes.environments.probe_calls == 1
                dl = fakes.environments.probe_deadlines[0]
                assert dl is not None and 5.0 < dl <= 10.5
        finally:
            fakes.processes.start_failure = None
            fakes.filesystem.start_failure = None
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl93_crash_reason_empty_when_probe_fails(fake_stack):
    """FL-93: when the crash-reason probe fails, SandboxLostError('crashed') is still raised with empty crash_reason."""
    client, fakes = fake_stack

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        try:
            h = fleet.acquire(Task(id="fl93-pfail", image=_IMG))
            fakes.environments.crash(h.sandbox_id, "should not be read")
            fakes.environments.probe_fail = (grpc.StatusCode.UNAVAILABLE, "probe unavailable")
            fakes.processes.start_failure = (
                grpc.StatusCode.FAILED_PRECONDITION,
                "env crashed while waking",
                START_FAILURE_CRASHED,
            )
            fakes.environments.probe_calls = 0

            with pytest.raises(SandboxLostError) as exc_info:
                h.exec("echo hi")
            err = exc_info.value
            assert err.reason == "crashed"
            assert err.crash_reason == ""
            assert err.sandbox_id == h.sandbox_id
            assert err.status == "grpc FAILED_PRECONDITION"
            assert isinstance(err.__cause__, SandboxStartError)
            assert fakes.environments.probe_calls == 1
        finally:
            fakes.environments.probe_fail = None
            fakes.processes.start_failure = None
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl93_env_still_raises_start_error(fake_stack, monkeypatch):
    """FL-93: Env, Client, and acquire still raise SandboxStartError (not SandboxLostError)."""
    client, fakes = fake_stack
    env = await client.create("fl93-direct")
    failure = (
        grpc.StatusCode.FAILED_PRECONDITION,
        "crashed while waking",
        START_FAILURE_CRASHED,
    )
    fakes.processes.start_failure = failure
    fakes.filesystem.start_failure = failure
    fakes.environments.egress_start_failure = failure
    try:
        with pytest.raises(SandboxStartError) as e_shell:
            await env.shell("true")
        assert e_shell.value.reason == START_FAILURE_CRASHED

        with pytest.raises(SandboxStartError) as e_read:
            await env.read_file_bytes("/x")
        assert e_read.value.reason == START_FAILURE_CRASHED

        with pytest.raises(SandboxStartError) as e_write:
            await env.write_file("/x", b"1")
        assert e_write.value.reason == START_FAILURE_CRASHED

        with pytest.raises(SandboxStartError) as e_egress:
            await client.check_egress("fl93-direct", ["example.com"])
        assert e_egress.value.reason == START_FAILURE_CRASHED
    finally:
        fakes.processes.start_failure = None
        fakes.filesystem.start_failure = None
        fakes.environments.egress_start_failure = None

    # Acquire failure still raises SandboxStartError, never SandboxLostError.
    afleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
    )
    try:
        async def _fail_create(*args, **kwargs):
            raise SandboxStartError("failed to start", reason=START_FAILURE_CRASHED)

        monkeypatch.setattr(afleet.backend.client, "create", _fail_create)
        with pytest.raises(SandboxStartError) as e_acq:
            await afleet.acquire(Task(id="fl93-acq", image=_IMG))
        assert not isinstance(e_acq.value, SandboxLostError)
    finally:
        await afleet.close_async()


async def test_fl93_async_crashed_start_error_becomes_lost(fake_stack):
    """FL-93: crashed SandboxStartError on async guest calls raises SandboxLostError('crashed') with crash_reason."""
    client, fakes = fake_stack
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
    )
    try:
        for op in ("exec_async", "write_file_async", "read_file_bytes_async"):
            h = await fleet.acquire(Task(id=f"fl93-a-{op}", image=_IMG))
            fakes.environments.crash(h.sandbox_id, f"async-crash-{op}")
            failure = (
                grpc.StatusCode.FAILED_PRECONDITION,
                "crashed",
                START_FAILURE_CRASHED,
            )
            fakes.processes.start_failure = failure
            fakes.filesystem.start_failure = failure
            fakes.environments.probe_calls = 0

            with pytest.raises(SandboxLostError) as exc_info:
                if op == "exec_async":
                    await h.exec_async("echo hi")
                elif op == "write_file_async":
                    await h.write_file_async("/a", b"1")
                else:
                    await h.read_file_bytes_async("/a")

            err = exc_info.value
            assert err.reason == "crashed"
            assert err.crash_reason == f"async-crash-{op}"
            assert err.sandbox_id == h.sandbox_id
            assert isinstance(err.__cause__, SandboxStartError)
            assert fakes.environments.probe_calls == 1
    finally:
        fakes.processes.start_failure = None
        fakes.filesystem.start_failure = None
        await fleet.teardown()
        await fleet.close_async()


# ---------------------------------------------------------------------------
# FL-95: Recycle after is_alive returns False
# ---------------------------------------------------------------------------


async def test_fl95_recycle_deletes_after_is_alive_false(
    fake_stack, lifecycle_rpc_spy, phase_recorder
):
    """FL-95: after handle.is_alive() returns False, recycle deletes instead of pooling."""
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy

    def _run() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        phases = phase_recorder(fleet._obs)
        try:
            # 1. Via fleet.recycle: replaced sandbox is still RUNNING (suspend would succeed) -> must delete.
            h1 = fleet.acquire(Task(id="fl95-fleet", image=_IMG))
            fakes.environments.env_uids[("ate-env", h1.sandbox_id)] = "uid-replaced-1"
            assert h1.is_alive() is False

            suspends.clear()
            deletes.clear()
            phases.clear()
            fleet.recycle(h1)
            assert phases == ["release"]
            assert suspends == []
            assert deletes == [h1.sandbox_id]
            assert ("ate-env", h1.sandbox_id) not in fakes.environments.environments
            assert fleet.pool_size(_IMG) == 0

            # 2. Via handle.recycle.
            h2 = fleet.acquire(Task(id="fl95-handle", image=_IMG))
            fakes.environments.guest_boot_ids[("ate-env", h2.sandbox_id)] = (
                "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
            )
            assert h2.is_alive() is False

            suspends.clear()
            deletes.clear()
            h2.recycle()
            assert suspends == []
            assert deletes == [h2.sandbox_id]
            assert ("ate-env", h2.sandbox_id) not in fakes.environments.environments
            assert fleet.pool_size(_IMG) == 0
        finally:
            fleet.close()

    await asyncio.to_thread(_run)


async def test_fl95_mark_survives_later_is_alive_true(
    fake_stack, lifecycle_rpc_spy, phase_recorder
):
    """FL-95: the lost mark from is_alive() False stays sticky even when a later is_alive() returns True."""
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy

    def _run_sync() -> None:
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
        )
        phases = phase_recorder(fleet._obs)
        try:
            h = fleet.acquire(Task(id="fl95-sticky-sync", image=_IMG))
            key = ("ate-env", h.sandbox_id)
            fakes.environments.probe_guest[key] = env_pb2.GUEST_PROBE_UNREACHABLE
            assert h.is_alive() is False

            # Guest answers again -> is_alive() is now True, but the mark stays!
            fakes.environments.probe_guest[key] = env_pb2.GUEST_PROBE_REACHABLE
            assert h.is_alive() is True

            suspends.clear()
            deletes.clear()
            phases.clear()
            fleet.recycle(h)
            assert phases == ["release"]
            assert suspends == []
            assert deletes == [h.sandbox_id]
            assert fleet.pool_size(_IMG) == 0
        finally:
            fleet.close()

    await asyncio.to_thread(_run_sync)

    # Async sticky check.
    afleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
    )
    aphases = phase_recorder(afleet.observer)
    try:
        ah = await afleet.acquire(Task(id="fl95-sticky-async", image=_IMG))
        key = ("ate-env", ah.sandbox_id)
        fakes.environments.probe_guest[key] = env_pb2.GUEST_PROBE_UNREACHABLE
        assert await ah.is_alive_async() is False

        fakes.environments.probe_guest[key] = env_pb2.GUEST_PROBE_REACHABLE
        assert await ah.is_alive_async() is True

        suspends.clear()
        deletes.clear()
        aphases.clear()
        await afleet.recycle(ah)
        assert aphases == ["release"]
        assert suspends == []
        assert deletes == [ah.sandbox_id]
        assert afleet.pool_size(_IMG) == 0
    finally:
        await afleet.teardown()
        await afleet.close_async()


async def test_fl95_async_recycle_deletes_after_is_alive_false(
    fake_stack, lifecycle_rpc_spy, phase_recorder
):
    """FL-95: after handle.is_alive_async() returns False, async recycle deletes instead of pooling."""
    client, fakes = fake_stack
    suspends, deletes = lifecycle_rpc_spy
    fleet = AsyncSandboxFleet(
        FleetConfig(backend="substrate", endpoint=client.endpoint, template="default-template")
    )
    phases = phase_recorder(fleet.observer)
    try:
        # 1. Via async_fleet.recycle.
        h1 = await fleet.acquire(Task(id="fl95-a-fleet", image=_IMG))
        fakes.environments.env_uids[("ate-env", h1.sandbox_id)] = "uid-replaced-async-1"
        assert await h1.is_alive_async() is False

        suspends.clear()
        deletes.clear()
        phases.clear()
        await fleet.recycle(h1)
        assert phases == ["release"]
        assert suspends == []
        assert deletes == [h1.sandbox_id]
        assert ("ate-env", h1.sandbox_id) not in fakes.environments.environments
        assert fleet.pool_size(_IMG) == 0

        # 2. Via handle.recycle_async.
        h2 = await fleet.acquire(Task(id="fl95-a-handle", image=_IMG))
        fakes.environments.guest_boot_ids[("ate-env", h2.sandbox_id)] = (
            "ffffffffffffffffffffffffffffffff"
        )
        assert await h2.is_alive_async() is False

        suspends.clear()
        deletes.clear()
        await h2.recycle_async()
        assert suspends == []
        assert deletes == [h2.sandbox_id]
        assert ("ate-env", h2.sandbox_id) not in fakes.environments.environments
        assert fleet.pool_size(_IMG) == 0
    finally:
        await fleet.teardown()
        await fleet.close_async()


# ---------------------------------------------------------------------------
# FL-96: MockBackendDriver.lose and .replace
# ---------------------------------------------------------------------------


async def test_fl96_mock_lost_sandbox():
    """FL-96: MockBackendDriver.lose makes is_alive False and guest calls raise SandboxLostError('unreachable')."""
    driver = MockBackendDriver()
    fleet = SandboxFleet(driver=driver)
    try:
        h_lost = fleet.acquire(Task(id="m-lost", image=_IMG))
        h_ok = fleet.acquire(Task(id="m-ok", image=_IMG))
        h_lost.write_file("/keep.txt", b"before")
        assert h_lost.is_alive() is True
        assert h_ok.is_alive() is True

        driver.lose(h_lost.sandbox_id)
        assert h_lost.is_alive() is False
        assert await h_lost.is_alive_async() is False
        assert h_ok.is_alive() is True

        for sync_call in (
            lambda: h_lost.exec("echo hi"),
            lambda: h_lost.write_file("/a.txt", b"x"),
            lambda: h_lost.read_file_bytes("/keep.txt"),
        ):
            with pytest.raises(SandboxLostError) as exc_info:
                sync_call()
            assert exc_info.value.reason == "unreachable"
            assert exc_info.value.sandbox_id == h_lost.sandbox_id
            assert exc_info.value.retryable is True

        for async_call in (
            lambda: h_lost.exec_async("echo hi"),
            lambda: h_lost.write_file_async("/a.txt", b"x"),
            lambda: h_lost.read_file_bytes_async("/keep.txt"),
        ):
            with pytest.raises(SandboxLostError) as exc_info:
                await async_call()
            assert exc_info.value.reason == "unreachable"
            assert exc_info.value.sandbox_id == h_lost.sandbox_id

        # Sibling mock sandbox is unaffected.
        assert h_ok.exec("echo ok").ok
    finally:
        fleet.close()


async def test_fl96_mock_replaced_sandbox():
    """FL-96: MockBackendDriver.replace keeps guest calls succeeding while is_alive returns False."""
    driver = MockBackendDriver()
    fleet = SandboxFleet(driver=driver)
    try:
        h = fleet.acquire(Task(id="m-rep", image=_IMG))
        h.write_file("/f.txt", b"v1")
        assert h.is_alive() is True

        driver.replace(h.sandbox_id)
        assert h.is_alive() is False
        assert await h.is_alive_async() is False

        # All sync and async guest calls still succeed.
        assert h.exec("echo hi").ok
        h.write_file("/f.txt", b"v2")
        assert h.read_file_bytes("/f.txt") == b"v2"
        assert (await h.exec_async("echo hi")).ok
        await h.write_file_async("/f.txt", b"v3")
        assert await h.read_file_bytes_async("/f.txt") == b"v3"
    finally:
        fleet.close()


def test_fl96_mock_unknown_or_released_sandbox():
    """FL-96: MockBackendDriver.lose and .replace raise KeyError for unknown or released sandbox_ids."""
    driver = MockBackendDriver()
    fleet = SandboxFleet(driver=driver)
    try:
        with pytest.raises(KeyError):
            driver.lose("does-not-exist")
        with pytest.raises(KeyError):
            driver.replace("does-not-exist")

        h = fleet.acquire(Task(id="m-rel", image=_IMG))
        sid = h.sandbox_id
        fleet.release(h)

        with pytest.raises(KeyError):
            driver.lose(sid)
        with pytest.raises(KeyError):
            driver.replace(sid)

        h2 = fleet.acquire(Task(id="m-reap", image=_IMG))
        sid2 = h2.sandbox_id
        fleet.teardown()

        with pytest.raises(KeyError):
            driver.lose(sid2)
        with pytest.raises(KeyError):
            driver.replace(sid2)

        # A sandbox released with recycle=True stays held by the driver.
        h3 = fleet.acquire(Task(id="m-recycle", image=_IMG))
        sid3 = h3.sandbox_id
        fleet.recycle(h3)
        driver.lose(sid3)
        driver.replace(sid3)
        driver.release(sid3, recycle=False)
        with pytest.raises(KeyError):
            driver.lose(sid3)
        with pytest.raises(KeyError):
            driver.replace(sid3)
    finally:
        fleet.close()


async def test_fl96_async_mock_lost_and_replaced():
    """FL-96: AsyncSandboxFleet with MockBackendDriver supports lose, replace, and KeyError on release."""
    driver = MockBackendDriver()
    fleet = AsyncSandboxFleet(driver=driver)
    try:
        h_lost = await fleet.acquire(Task(id="am-lost", image=_IMG))
        h_rep = await fleet.acquire(Task(id="am-rep", image=_IMG))
        await h_lost.write_file_async("/a", b"1")
        await h_rep.write_file_async("/b", b"2")

        driver.lose(h_lost.sandbox_id)
        assert await h_lost.is_alive_async() is False
        for coro_fn in (
            lambda: h_lost.exec_async("echo hi"),
            lambda: h_lost.write_file_async("/a", b"x"),
            lambda: h_lost.read_file_bytes_async("/a"),
        ):
            with pytest.raises(SandboxLostError) as exc_info:
                await coro_fn()
            assert exc_info.value.reason == "unreachable"
            assert exc_info.value.sandbox_id == h_lost.sandbox_id

        driver.replace(h_rep.sandbox_id)
        assert await h_rep.is_alive_async() is False
        assert (await h_rep.exec_async("echo ok")).ok
        await h_rep.write_file_async("/b", b"3")
        assert await h_rep.read_file_bytes_async("/b") == b"3"

        lost_id = h_lost.sandbox_id
        await fleet.release(h_lost)
        with pytest.raises(KeyError):
            driver.lose(lost_id)
        with pytest.raises(KeyError):
            driver.replace(lost_id)
    finally:
        await fleet.teardown()
        await fleet.close_async()
