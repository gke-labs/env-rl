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

"""Tests for group T (E2B-51 to E2B-63): timeout and set_timeout on time_to_live."""

from __future__ import annotations

import asyncio
import datetime
import inspect
import os
import signal
import threading
import warnings

import grpc
import pytest
from ate_env_rl import EnvironmentStatus
from e2b import (
    AuthenticationException,
    InvalidArgumentException,
    SandboxException,
    SandboxNotFoundException,
    TimeoutException,
)

from ate_env_e2b import AsyncSandbox, Sandbox, TimeoutNotEnforcedWarning, _core

from .conftest import TOKEN, Ate


def _create(ate: Ate, **kwargs) -> Sandbox:
    return Sandbox.create(sandbox_url=ate.url, **kwargs)


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC)


# --- E2B-51 ---


def test_e2b51_create_without_timeout_has_no_deadline(ate: Ate):
    """E2B-51: create() without timeout sends no time_to_live and skips GetServerInfo."""
    sb = _create(ate)
    assert ate.state.create_ttls == [None]
    assert ate.state.server_info_calls == 0
    assert ate.state.ttl_sets == []
    assert ate.state.envs[sb.sandbox_id]["expire_time"] is None
    assert sb.get_info().end_at == datetime.datetime.max.replace(tzinfo=datetime.UTC)

    # Same on a server without time_to_live.
    ate.state.features = ["rootfs_image", "egress_policy", "egress_policy_wait"]
    _core._features.clear()
    sb2 = _create(ate)
    assert ate.state.create_ttls == [None, None]
    assert ate.state.server_info_calls == 0
    assert ate.state.envs[sb2.sandbox_id]["expire_time"] is None


# --- E2B-52 ---


def test_e2b52_create_timeout_sets_the_time_to_live(ate: Ate):
    """E2B-52: create(timeout=T) sends time_to_live in CreateEnvironment, no plan cap."""
    sb = _create(ate, timeout=90_000)  # above E2B's 1 h and 24 h limits
    assert ate.state.create_ttls == [90_000.0]
    assert ate.state.ttl_sets == []
    info = sb.get_info()
    assert info.end_at == info.started_at + datetime.timedelta(seconds=90_000)


def test_e2b52_a_timeout_shorter_than_the_start_is_in_the_error(ate: Ate, monkeypatch):
    """E2B-52: late step failure with env gone names timeout; early or refused create does not."""
    now_t = [100.0]
    monkeypatch.setattr(_core, "_monotonic", lambda: now_t[0])

    # 1) Env disappears before /health after T seconds.
    def drop_before_health(_method, path, env_id):
        if path == "/health":
            now_t[0] += 12.0
            ate.state.envs.pop(env_id, None)

    ate.state.on_proxy = drop_before_health
    with pytest.raises(SandboxNotFoundException, match=r"timeout of 10 s counts from the create"):
        _create(ate, timeout=10)

    # 2) Env disappears before /init after T seconds.
    def drop_before_init(_method, path, env_id):
        if path == "/init":
            now_t[0] += 12.0
            ate.state.envs.pop(env_id, None)

    ate.state.on_proxy = drop_before_init
    with pytest.raises(SandboxException, match=r"timeout of 10 s counts from the create"):
        _create(ate, timeout=10, envs={"K": "V"})

    # 3) Env disappears before process start (/process.Process/Start) after T seconds.
    def drop_before_start(_method, path, env_id):
        if path == "/process.Process/Start":
            now_t[0] += 12.0
            ate.state.envs.pop(env_id, None)

    ate.state.on_proxy = drop_before_start
    with pytest.raises(SandboxException, match=r"timeout of 10 s counts from the create"):
        _create(ate, timeout=10)

    # 4) Env disappears BEFORE T seconds -> no timeout text, even if discard() takes > T s.
    def drop_early(_method, path, env_id):
        if path == "/health":
            now_t[0] += 2.0
            ate.state.envs.pop(env_id, None)

    real_discard = _core.discard

    async def slow_discard(settings, env_id, error, rpc=None):
        now_t[0] += 20.0
        return await real_discard(settings, env_id, error, rpc)

    monkeypatch.setattr(_core, "discard", slow_discard)
    ate.state.on_proxy = drop_early
    with pytest.raises(SandboxNotFoundException) as exc_early:
        _create(ate, timeout=10)
    assert "counts from the create" not in str(exc_early.value)
    monkeypatch.setattr(_core, "discard", real_discard)

    # 5) CreateEnvironment itself refuses after T seconds -> no timeout text (both
    #    INVALID_ARGUMENT and NOT_FOUND, so the ``created`` guard is exercised).
    ate.state.on_proxy = None

    def slow_monotonic():
        now_t[0] += 15.0
        return now_t[0]

    monkeypatch.setattr(_core, "_monotonic", slow_monotonic)
    for code, detail, exc_type in (
        (grpc.StatusCode.INVALID_ARGUMENT, "bad template", InvalidArgumentException),
        (grpc.StatusCode.NOT_FOUND, "template missing", SandboxNotFoundException),
    ):
        ate.state.create_error = (code, detail)
        with pytest.raises(exc_type) as exc_refused:
            _create(ate, timeout=10)
        assert "counts from the create" not in str(exc_refused.value)
    ate.state.create_error = None

    # 6) Step after CreateEnvironment fails after T seconds while env STILL EXISTS -> no timeout text.
    monkeypatch.setattr(_core, "_monotonic", lambda: now_t[0])
    ate.state.init_status = 500
    ate.state.on_proxy = lambda _m, path, _eid: (
        now_t.__setitem__(0, now_t[0] + 12.0) if path == "/init" else None
    )
    with pytest.raises(SandboxException, match="refused /init") as exc_still_there:
        _create(ate, timeout=10, envs={"K": "V"})
    assert "counts from the create" not in str(exc_still_there.value)
    ate.state.init_status = None
    ate.state.on_proxy = None


# --- E2B-53 ---


def test_e2b53_set_timeout_moves_the_deadline(ate: Ate, monkeypatch):
    """E2B-53: set_timeout moves deadline earlier/later, instance/class, paused/crashed, failure, auth."""
    sb = _create(ate, timeout=600)
    gets_before = len(ate.state.get_calls)
    before = _now()
    assert sb.set_timeout(120) is None
    assert len(ate.state.get_calls) == gets_before  # set_timeout reads no status
    assert ate.state.ttl_sets[-1] == (sb.sandbox_id, "ate-env", 120.0)
    end1 = sb.get_info().end_at
    assert before + datetime.timedelta(seconds=115) <= end1 <= _now() + datetime.timedelta(seconds=125)

    # Class form moves deadline later without calling GetEnvironment.
    gets_before = len(ate.state.get_calls)
    assert Sandbox.set_timeout(sb.sandbox_id, 1800, sandbox_url=ate.url) is None
    assert len(ate.state.get_calls) == gets_before
    assert ate.state.ttl_sets[-1] == (sb.sandbox_id, "ate-env", 1800.0)
    assert sb.get_info().end_at > end1

    # Paused sandbox stays paused and gets the new deadline.
    assert sb.pause() is True
    assert sb.set_timeout(300) is None
    assert ate.state.status(sb.sandbox_id) is EnvironmentStatus.SUSPENDED
    assert ate.state.envs[sb.sandbox_id]["expire_time"] is not None

    # CRASHED sandbox still accepts set_timeout (no status read).
    sb_crashed = _create(ate, timeout=600)
    ate.state.set_status(sb_crashed.sandbox_id, EnvironmentStatus.CRASHED)
    gets_before = len(ate.state.get_calls)
    assert sb_crashed.set_timeout(120) is None
    assert len(ate.state.get_calls) == gets_before
    assert ate.state.ttl_sets[-1] == (sb_crashed.sandbox_id, "ate-env", 120.0)

    # Call that fails raises SandboxException.
    ate.state.ttl_set_errors.append((grpc.StatusCode.UNAVAILABLE, "store busy", False))
    with pytest.raises(SandboxException, match="store busy"):
        sb.set_timeout(400)

    # Wrong token raises AuthenticationException.
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", "wrong-" + TOKEN)
    with pytest.raises(AuthenticationException):
        Sandbox.set_timeout(sb.sandbox_id, 400, sandbox_url=ate.url)
    monkeypatch.setenv("SUBSTRATE_ENV_AUTH_TOKEN", TOKEN)

    # Gone sandbox raises SandboxNotFoundException.
    assert sb.kill() is True
    with pytest.raises(SandboxNotFoundException):
        sb.set_timeout(60)


# --- E2B-54 ---


def test_e2b54_pause_removes_the_deadline_then_suspends(ate: Ate):
    """E2B-54: pause clears deadline then suspends (with/without deadline, beta_pause, CRASHED)."""
    sb = _create(ate, timeout=600)
    seen_expire_at_suspend: list[datetime.datetime | None] = []
    ate.state.on_suspend = lambda eid: seen_expire_at_suspend.append(
        ate.state.envs[eid]["expire_time"]
    )
    assert sb.pause() is True
    ate.state.on_suspend = None
    assert seen_expire_at_suspend == [None]  # deadline removed BEFORE SuspendEnvironment
    assert ate.state.ttl_sets == [(sb.sandbox_id, "ate-env", 0.0)]
    assert ate.state.suspends == [(sb.sandbox_id, 0)]
    assert ate.state.envs[sb.sandbox_id]["expire_time"] is None

    # Running sandbox without a deadline still calls SetEnvironmentTimeToLive(0).
    sb2 = _create(ate)
    assert sb2.beta_pause() is True
    assert ate.state.ttl_sets[-1] == (sb2.sandbox_id, "ate-env", 0.0)
    assert ate.state.suspends[-1] == (sb2.sandbox_id, 0)

    # Class form on running sandbox.
    sb3 = _create(ate, timeout=300)
    assert Sandbox.pause(sb3.sandbox_id, sandbox_url=ate.url) is True
    assert ate.state.ttl_sets[-1] == (sb3.sandbox_id, "ate-env", 0.0)

    # CRASHED sandbox raises and calls NO SetEnvironmentTimeToLive.
    sb4 = _create(ate, timeout=300)
    ate.state.set_status(sb4.sandbox_id, EnvironmentStatus.CRASHED)
    ttl_before = len(ate.state.ttl_sets)
    with pytest.raises(SandboxException, match="crashed"):
        sb4.pause()
    assert len(ate.state.ttl_sets) == ttl_before


def test_e2b54_a_failed_removal_stops_the_pause(ate: Ate):
    """E2B-54: failed removal stops pause, names old deadline + repair; NotFound/no-deadline add none."""
    sb = _create(ate, timeout=600)
    old_dl = ate.state.envs[sb.sandbox_id]["expire_time"].isoformat()

    # 1) Server refuses before applying.
    ate.state.ttl_set_errors.append((grpc.StatusCode.UNAVAILABLE, "k8s down", False))
    with pytest.raises(SandboxException, match=r"can run with no deadline") as exc1:
        sb.pause()
    assert old_dl in str(exc1.value) and "set_timeout" in str(exc1.value)
    assert ate.state.suspends == []

    # 2) Answer lost after server applied the removal.
    ate.state.ttl_set_errors.append((grpc.StatusCode.UNAVAILABLE, "connection reset", True))
    with pytest.raises(SandboxException, match=r"can run with no deadline") as exc2:
        sb.pause()
    assert old_dl in str(exc2.value) and "set_timeout" in str(exc2.value)
    assert ate.state.envs[sb.sandbox_id]["expire_time"] is None
    assert ate.state.suspends == []

    # 3) Removal ends at request_timeout.
    sb.set_timeout(600)
    old_dl3 = ate.state.envs[sb.sandbox_id]["expire_time"].isoformat()
    ate.state.delays["SetEnvironmentTimeToLive"] = 0.5
    with pytest.raises(TimeoutException, match=r"can run with no deadline") as exc3:
        sb.pause(request_timeout=0.1)
    assert old_dl3 in str(exc3.value) and "set_timeout" in str(exc3.value)
    assert ate.state.suspends == []
    ate.state.delays.clear()

    # 4) Caller cancels during removal (AsyncSandbox).
    async def cancel_removal():
        asb = await AsyncSandbox.create(sandbox_url=ate.url, timeout=600)
        dl_iso = ate.state.envs[asb.sandbox_id]["expire_time"].isoformat()
        ev = threading.Event()
        ate.state.entered["SetEnvironmentTimeToLive"] = ev
        ate.state.delays["SetEnvironmentTimeToLive"] = 1.0
        task = asyncio.create_task(asb.pause())
        await asyncio.to_thread(ev.wait, 5.0)
        assert ev.is_set()
        task.cancel()
        with pytest.raises(asyncio.CancelledError) as exc_c:
            await task
        notes = " ".join(getattr(exc_c.value, "__notes__", ()))
        assert "can run with no deadline" in notes and dl_iso in notes and "set_timeout" in notes
        assert all(eid != asb.sandbox_id for eid, _ in ate.state.suspends)

    asyncio.run(cancel_removal())
    ate.state.entered.clear()
    ate.state.delays.clear()

    # 5) Sandbox gone (NotFound) during removal -> adds nothing to error.
    sb_gone = _create(ate, timeout=600)
    ate.state.ttl_set_errors.append((grpc.StatusCode.NOT_FOUND, "gone", False))
    with pytest.raises(SandboxNotFoundException) as exc_nf:
        sb_gone.pause()
    assert "can run with no deadline" not in str(exc_nf.value)

    # 6) Read showed no deadline -> adds nothing to error.
    sb_none = _create(ate)
    ate.state.ttl_set_errors.append((grpc.StatusCode.UNAVAILABLE, "k8s down", False))
    with pytest.raises(SandboxException) as exc_none:
        sb_none.pause()
    assert "can run with no deadline" not in str(exc_none.value)


def test_e2b54_pause_of_a_paused_sandbox_removes_its_deadline(ate: Ate):
    """E2B-54 (D1): pause on already paused clears deadline, no suspend, returns False."""
    sb = _create(ate, timeout=600)
    assert sb.pause() is True
    sb.set_timeout(300)
    assert ate.state.envs[sb.sandbox_id]["expire_time"] is not None
    suspends_before = len(ate.state.suspends)

    # Removal fails -> raises with paused + deadline + pause() note.
    old_dl = ate.state.envs[sb.sandbox_id]["expire_time"].isoformat()
    ate.state.ttl_set_errors.append((grpc.StatusCode.UNAVAILABLE, "busy", False))
    with pytest.raises(SandboxException, match=r"is paused and its deadline") as exc:
        sb.pause()
    assert old_dl in str(exc.value) and "pause()" in str(exc.value)
    assert len(ate.state.suspends) == suspends_before

    # NotFound on paused removal adds nothing.
    ate.state.ttl_set_errors.append((grpc.StatusCode.NOT_FOUND, "gone", False))
    with pytest.raises(SandboxNotFoundException) as exc_nf:
        sb.pause()
    assert "is paused" not in str(exc_nf.value)

    # Succeeding second pause removes the deadline and returns False without suspending.
    assert sb.pause() is False
    assert ate.state.envs[sb.sandbox_id]["expire_time"] is None
    assert len(ate.state.suspends) == suspends_before


# --- E2B-55 ---


def test_e2b55_a_failed_suspend_restores_the_deadline(ate: Ate):
    """E2B-55 (D2): failed suspend restores in non-paused non-DELETING statuses and edge cases."""
    for status_after in (
        EnvironmentStatus.RUNNING,
        EnvironmentStatus.RESUMING,
        EnvironmentStatus.UNSPECIFIED,
        EnvironmentStatus.CRASHED,
    ):
        sb = _create(ate, timeout=600)
        old_dl = ate.state.envs[sb.sandbox_id]["expire_time"]
        ate.state.on_suspend = lambda eid, st=status_after: ate.state.set_status(eid, st)
        ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "suspend boom"))
        with pytest.raises(SandboxException, match="suspend boom") as exc:
            sb.pause()
        assert "can run with no deadline" not in str(exc.value)
        assert ate.state.ttl_sets[-2] == (sb.sandbox_id, "ate-env", 0.0)
        restored_s = ate.state.ttl_sets[-1][2]
        assert 595.0 < restored_s <= 600.0
        assert abs((ate.state.envs[sb.sandbox_id]["expire_time"] - old_dl).total_seconds()) < 2.0
    ate.state.on_suspend = None

    # 0) SuspendEnvironment itself returns NOT_FOUND -> no second GetEnvironment, no restore write.
    sb0 = _create(ate, timeout=600)
    gets_before = len(ate.state.get_calls)
    ttl_before = len(ate.state.ttl_sets)
    ate.state.suspend_errors.append((grpc.StatusCode.NOT_FOUND, "gone during suspend"))
    with pytest.raises(SandboxNotFoundException) as exc0:
        sb0.pause()
    assert "can run with no deadline" not in str(exc0.value)
    assert len(ate.state.get_calls) == gets_before + 1
    assert len(ate.state.ttl_sets) == ttl_before + 1

    # 1) < 1 s left (both past deadline and positive sub-second) -> writes 1 s and adds text.
    for delta_s in (-5.0, 0.3):
        sb = _create(ate, timeout=600)
        ate.state.envs[sb.sandbox_id]["expire_time"] = _now() + datetime.timedelta(seconds=delta_s)
        ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "suspend boom"))
        with pytest.raises(SandboxException, match=r"expires in 1 s") as exc_1s:
            sb.pause()
        assert "passed or has less than 1 s left" in str(exc_1s.value)
        assert ate.state.ttl_sets[-1][2] == 1.0

    # 1b) Fractional remainder > 1 s is passed unrounded (sub-second precision preserved).
    sb_frac = _create(ate, timeout=600)
    ate.state.envs[sb_frac.sandbox_id]["expire_time"] = _now() + datetime.timedelta(seconds=10.8)
    ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "suspend boom"))
    with pytest.raises(SandboxException, match="suspend boom"):
        sb_frac.pause()
    restored_frac = ate.state.ttl_sets[-1][2]
    assert 10.05 < restored_frac < 10.85

    # 2) Second read still shows old deadline (stale informer behind removal) -> still restores.
    sb2 = _create(ate, timeout=600)
    old_dl2 = ate.state.envs[sb2.sandbox_id]["expire_time"]
    read_count = [0]

    def stale_old(_eid, _env):
        read_count[0] += 1
        return {"expire_time": old_dl2} if read_count[0] == 2 else None

    ate.state.on_get = stale_old
    ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "suspend boom"))
    with pytest.raises(SandboxException, match="suspend boom") as exc_stale:
        sb2.pause()
    assert "did not restore" not in str(exc_stale.value)
    assert 595.0 < ate.state.ttl_sets[-1][2] <= 600.0
    ate.state.on_get = None

    # 3) Second read shows ANOTHER deadline -> writes none and adds note.
    sb3 = _create(ate, timeout=600)
    other_dl = _now() + datetime.timedelta(seconds=1200)
    ate.state.on_suspend = lambda eid: ate.state.envs[eid].__setitem__("expire_time", other_dl)
    ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "suspend boom"))
    ttl_before = len(ate.state.ttl_sets)
    with pytest.raises(SandboxException, match=r"did not restore the old deadline") as exc_other:
        sb3.pause()
    assert "get_info" in str(exc_other.value)
    assert len(ate.state.ttl_sets) == ttl_before + 1  # only the removal, no restore write
    ate.state.on_suspend = None

    # 4) Paused state with another deadline -> status checked FIRST, writes none, paused note.
    sb4 = _create(ate, timeout=600)

    def become_paused_with_dl(eid):
        ate.state.set_status(eid, EnvironmentStatus.SUSPENDING)
        ate.state.envs[eid]["expire_time"] = other_dl

    ate.state.on_suspend = become_paused_with_dl
    ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "suspend boom"))
    ttl_before = len(ate.state.ttl_sets)
    with pytest.raises(SandboxException, match=r"in state SUSPENDING and pause\(\) removed"):
        sb4.pause()
    assert len(ate.state.ttl_sets) == ttl_before + 1
    ate.state.on_suspend = None

    # 5) DELETING -> writes none, adds nothing.
    sb5 = _create(ate, timeout=600)
    ate.state.on_suspend = lambda eid: ate.state.set_status(eid, EnvironmentStatus.DELETING)
    ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "suspend boom"))
    ttl_before = len(ate.state.ttl_sets)
    with pytest.raises(SandboxException) as exc_del:
        sb5.pause()
    assert str(exc_del.value).endswith("suspend boom")
    assert len(ate.state.ttl_sets) == ttl_before + 1
    ate.state.on_suspend = None

    # 6) Sandbox gone (NotFound on second read) -> writes none, adds nothing.
    sb6 = _create(ate, timeout=600)
    ate.state.on_suspend = lambda eid: ate.state.envs.pop(eid, None)
    ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "suspend boom"))
    ttl_before = len(ate.state.ttl_sets)
    with pytest.raises(SandboxException) as exc_gone:
        sb6.pause()
    assert str(exc_gone.value).endswith("suspend boom")
    assert len(ate.state.ttl_sets) == ttl_before + 1
    ate.state.on_suspend = None

    # 7) No deadline before pause -> no second read, no restore write.
    sb7 = _create(ate)
    gets_before = len(ate.state.get_calls)
    ttl_before = len(ate.state.ttl_sets)
    ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "suspend boom"))
    with pytest.raises(SandboxException, match="suspend boom"):
        sb7.pause()
    assert len(ate.state.get_calls) == gets_before + 1  # only the initial read
    assert len(ate.state.ttl_sets) == ttl_before + 1  # only the removal


def test_e2b55_the_restore_has_time_of_its_own(ate: Ate):
    """E2B-55: restore gets its own 30 s budget after suspend request_timeout or cancellation."""
    # 1) Suspend ends at request_timeout (generous 1.5 s margin so Get + remove never race).
    sb = _create(ate, timeout=600)
    ev_susp = threading.Event()
    ate.state.entered["SuspendEnvironment"] = ev_susp
    ate.state.delays["SuspendEnvironment"] = 4.0
    with pytest.raises(TimeoutException):
        sb.pause(request_timeout=1.5)
    assert ev_susp.is_set()
    assert len(ate.state.ttl_sets) >= 2 and ate.state.ttl_sets[-1][2] > 590.0
    assert ate.state.envs[sb.sandbox_id]["expire_time"] is not None
    ate.state.entered.clear()
    ate.state.delays.clear()

    # 2) Caller cancels during suspend (AsyncSandbox).
    async def cancel_suspend():
        asb = await AsyncSandbox.create(sandbox_url=ate.url, timeout=600)
        ev = threading.Event()
        ate.state.entered["SuspendEnvironment"] = ev
        ate.state.delays["SuspendEnvironment"] = 1.0
        task = asyncio.create_task(asb.pause())
        await asyncio.to_thread(ev.wait, 5.0)
        assert ev.is_set()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert ate.state.envs[asb.sandbox_id]["expire_time"] is not None
        assert ate.state.ttl_sets[-1][2] > 590.0

    asyncio.run(cancel_suspend())
    ate.state.entered.clear()
    ate.state.delays.clear()


def test_e2b55_a_failed_restore_is_in_the_error(ate: Ate, monkeypatch):
    """E2B-55: failed second read, failed write, 30 s end, second cancel, and restore NotFound."""
    # 1) Failed second read.
    sb = _create(ate, timeout=600)
    old_dl = ate.state.envs[sb.sandbox_id]["expire_time"].isoformat()
    ate.state.on_suspend = lambda _eid: ate.state.get_errors.append(
        (grpc.StatusCode.UNAVAILABLE, "get boom")
    )
    ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "suspend boom"))
    with pytest.raises(SandboxException, match=r"can run with no deadline") as exc1:
        sb.pause()
    assert old_dl in str(exc1.value) and "set_timeout" in str(exc1.value)
    ate.state.on_suspend = None

    # 2) Failed restore write.
    sb2 = _create(ate, timeout=600)
    ate.state.on_suspend = lambda _eid: ate.state.ttl_set_errors.append(
        (grpc.StatusCode.UNAVAILABLE, "restore boom", False)
    )
    ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "suspend boom"))
    with pytest.raises(SandboxException, match=r"can run with no deadline") as exc2:
        sb2.pause()
    assert "set_timeout" in str(exc2.value)
    ate.state.on_suspend = None

    # 3) Restore 30 s budget ends.
    sb3 = _create(ate, timeout=600)
    monkeypatch.setattr(_core, "CLEANUP_TIMEOUT_S", 0.1)
    ate.state.on_suspend = lambda _eid: ate.state.delays.__setitem__("GetEnvironment", 0.5)
    ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "suspend boom"))
    with pytest.raises(SandboxException, match=r"can run with no deadline"):
        sb3.pause()
    ate.state.on_suspend = None
    ate.state.delays.clear()
    monkeypatch.setattr(_core, "CLEANUP_TIMEOUT_S", 30.0)

    # 4) Second cancel during restore in AsyncSandbox.
    async def second_cancel():
        asb = await AsyncSandbox.create(sandbox_url=ate.url, timeout=600)
        old_iso = ate.state.envs[asb.sandbox_id]["expire_time"].isoformat()
        ev_susp = threading.Event()
        ev_get2 = threading.Event()
        ate.state.entered["SuspendEnvironment"] = ev_susp
        ate.state.delays["SuspendEnvironment"] = 1.0
        gets = [0]

        def delay_second_get(_eid, _env):
            gets[0] += 1
            if gets[0] == 1:
                ate.state.delays["GetEnvironment"] = 1.0
                ate.state.entered["GetEnvironment"] = ev_get2
            return None

        ate.state.on_get = delay_second_get
        task = asyncio.create_task(asb.pause())
        await asyncio.to_thread(ev_susp.wait, 5.0)
        assert ev_susp.is_set()
        task.cancel()  # cancels suspend -> enters restore (blocked in GetEnvironment)
        await asyncio.to_thread(ev_get2.wait, 5.0)
        assert ev_get2.is_set()
        task.cancel()  # cancels restore
        with pytest.raises(asyncio.CancelledError) as exc_c:
            await task
        notes = " ".join(getattr(exc_c.value, "__notes__", ()))
        assert "can run with no deadline" in notes and old_iso in notes and "set_timeout" in notes

    asyncio.run(second_cancel())
    ate.state.on_get = None
    ate.state.entered.clear()
    ate.state.delays.clear()

    # 5) Restore write answers NotFound -> adds nothing.
    sb5 = _create(ate, timeout=600)
    ate.state.on_suspend = lambda _eid: ate.state.ttl_set_errors.append(
        (grpc.StatusCode.NOT_FOUND, "gone", False)
    )
    ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "suspend boom"))
    with pytest.raises(SandboxException) as exc5:
        sb5.pause()
    assert "can run with no deadline" not in str(exc5.value)
    ate.state.on_suspend = None

    # 6) Sync Sandbox.pause(): SIGINT during restore after failed suspend preserves the note.
    sb6 = _create(ate, timeout=600)
    old_dl6 = ate.state.envs[sb6.sandbox_id]["expire_time"].isoformat()
    ev_get2 = threading.Event()

    def arm_slow_restore(_eid):
        ate.state.delays["GetEnvironment"] = 1.0
        ate.state.entered["GetEnvironment"] = ev_get2

    ate.state.on_suspend = arm_slow_restore
    ate.state.suspend_errors.append((grpc.StatusCode.UNAVAILABLE, "suspend boom"))

    def send_sigint():
        if ev_get2.wait(5.0):
            os.kill(os.getpid(), signal.SIGINT)

    interrupter = threading.Thread(target=send_sigint, daemon=True)
    interrupter.start()
    with pytest.raises(KeyboardInterrupt) as exc6:
        sb6.pause()
    interrupter.join(timeout=5.0)
    notes6 = " ".join(getattr(exc6.value, "__notes__", ()))
    assert "can run with no deadline" in notes6 and old_dl6 in notes6 and "set_timeout" in notes6
    ate.state.on_suspend = None
    ate.state.entered.clear()
    ate.state.delays.clear()


# --- E2B-56 ---


def test_e2b56_connect_timeout_resumes_then_sets_the_deadline(ate: Ate):
    """E2B-56: connect(timeout=T2) on paused resumes then sets/extends; paused second read skips."""
    sb = _create(ate, timeout=600)
    assert sb.pause() is True
    ttl_before = len(ate.state.ttl_sets)
    t0 = _now()
    assert sb.connect(timeout=180) is sb
    t1 = _now()
    assert ate.state.ttl_sets[ttl_before:] == [(sb.sandbox_id, "ate-env", 180.0)]
    dl = ate.state.envs[sb.sandbox_id]["expire_time"]
    assert t0 + datetime.timedelta(seconds=179) <= dl <= t1 + datetime.timedelta(seconds=181)

    # Later deadline set while paused stays.
    assert sb.pause() is True
    sb.set_timeout(1200)
    later = ate.state.envs[sb.sandbox_id]["expire_time"]
    ttl_before = len(ate.state.ttl_sets)
    Sandbox.connect(sb.sandbox_id, timeout=180, sandbox_url=ate.url)
    assert len(ate.state.ttl_sets) == ttl_before
    assert ate.state.envs[sb.sandbox_id]["expire_time"] == later

    # Later deadline set during resume stays.
    assert sb.pause() is True
    during_dl = _now() + datetime.timedelta(seconds=1500)
    ate.state.on_proxy = lambda _m, path, eid: (
        ate.state.envs[eid].__setitem__("expire_time", during_dl) if path == "/health" else None
    )
    ttl_before = len(ate.state.ttl_sets)
    sb.connect(timeout=180)
    assert len(ate.state.ttl_sets) == ttl_before
    assert ate.state.envs[sb.sandbox_id]["expire_time"] == during_dl
    ate.state.on_proxy = None

    # Paused state in second read -> writes no deadline and returns.
    assert sb.pause() is True
    reads = [0]

    def paused_on_second_read(_eid, _env):
        reads[0] += 1
        return {"status": int(EnvironmentStatus.SUSPENDED)} if reads[0] == 2 else None

    ate.state.on_get = paused_on_second_read
    ttl_before = len(ate.state.ttl_sets)
    sb.connect(timeout=180)
    assert len(ate.state.ttl_sets) == ttl_before
    assert ate.state.envs[sb.sandbox_id]["expire_time"] is None
    ate.state.on_get = None


def test_e2b56_a_failed_resume_says_that_the_sandbox_can_wake(ate: Ate):
    """E2B-56: resume ending on request_timeout or cancel adds wake+set_timeout note when no deadline."""
    sb = _create(ate, timeout=600)
    assert sb.pause() is True
    ate.state.wake_503s = 100
    ttl_before = len(ate.state.ttl_sets)
    with pytest.raises(TimeoutException, match=r"can still wake and run with no deadline") as exc:
        sb.connect(timeout=180, request_timeout=0.15)
    assert "set_timeout" in str(exc.value)
    assert len(ate.state.ttl_sets) == ttl_before
    ate.state.wake_503s = 0

    # Cancellation in AsyncSandbox.
    async def cancel_wake():
        asb = await AsyncSandbox.create(sandbox_url=ate.url, timeout=600)
        assert await asb.pause() is True
        ev_wake = threading.Event()
        ate.state.entered["wake"] = ev_wake
        ate.state.wake_503s = 100
        task = asyncio.create_task(asb.connect(timeout=180))
        await asyncio.to_thread(ev_wake.wait, 5.0)
        assert ev_wake.is_set()
        task.cancel()
        with pytest.raises(asyncio.CancelledError) as exc_c:
            await task
        notes = " ".join(getattr(exc_c.value, "__notes__", ()))
        assert "can still wake and run with no deadline" in notes and "set_timeout" in notes

    asyncio.run(cancel_wake())
    ate.state.entered.clear()
    ate.state.wake_503s = 0

    # Paused sandbox that already carries a deadline omits the no-deadline note on wake timeout.
    sb.set_timeout(30)
    ate.state.wake_503s = 100
    with pytest.raises(TimeoutException) as exc_has_dl:
        sb.connect(timeout=180, request_timeout=0.15)
    assert "run with no deadline" not in str(exc_has_dl.value)
    ate.state.wake_503s = 0


def test_e2b56_the_write_after_the_resume_has_time_of_its_own(ate: Ate):
    """E2B-56 (D4): slow resume within request_timeout still completes slow post-resume write."""
    sb = _create(ate, timeout=600)
    assert sb.pause() is True
    ate.state.delays["/health"] = 0.2
    ate.state.delays["SetEnvironmentTimeToLive"] = 2.5
    # Total ~2.7 s > request_timeout=1.5 s, while Get + /health has a generous 1.5 s budget and post-resume gets 30 s.
    sb.connect(timeout=240, request_timeout=1.5)
    assert ate.state.envs[sb.sandbox_id]["expire_time"] is not None
    ate.state.delays.clear()


def test_e2b56_a_failed_write_after_the_resume_is_in_the_error(ate: Ate, monkeypatch):
    """E2B-56: post-resume failures (read, write, NotFound, 30s end, cancel, CRASHED, DELETING, gone)."""
    sb = _create(ate, timeout=600)

    # 1) Failed second read.
    assert sb.pause() is True
    ate.state.on_proxy = lambda _m, path, _eid: (
        ate.state.get_errors.append((grpc.StatusCode.UNAVAILABLE, "read boom"))
        if path == "/health"
        else None
    )
    with pytest.raises(SandboxException, match=r"is resumed and can run without the new deadline") as e1:
        sb.connect(timeout=180)
    assert "set_timeout" in str(e1.value)
    ate.state.on_proxy = None

    # 2) Failed write.
    assert sb.pause() is True
    ate.state.ttl_set_errors.append((grpc.StatusCode.UNAVAILABLE, "write boom", False))
    with pytest.raises(SandboxException, match=r"is resumed and can run without the new deadline") as e2:
        sb.connect(timeout=180)
    assert "set_timeout" in str(e2.value)

    # 3) Write answers NotFound -> adds nothing.
    assert sb.pause() is True
    ate.state.ttl_set_errors.append((grpc.StatusCode.NOT_FOUND, "gone", False))
    with pytest.raises(SandboxNotFoundException) as e3:
        sb.connect(timeout=180)
    assert "is resumed" not in str(e3.value)

    # 4) 30 s budget ends -> TimeoutException naming it + resumed + set_timeout.
    assert sb.pause() is True
    monkeypatch.setattr(_core, "CLEANUP_TIMEOUT_S", 0.1)
    ate.state.delays["SetEnvironmentTimeToLive"] = 0.4
    with pytest.raises(TimeoutException, match=r"post-resume deadline read and write") as e4:
        sb.connect(timeout=180)
    assert "is resumed" in str(e4.value) and "set_timeout" in str(e4.value)
    ate.state.delays.clear()
    monkeypatch.setattr(_core, "CLEANUP_TIMEOUT_S", 30.0)

    # 5) Cancellation during post-resume write (AsyncSandbox).
    async def cancel_post_resume():
        asb = await AsyncSandbox.create(sandbox_url=ate.url, timeout=600)
        assert await asb.pause() is True
        ev_ttl = threading.Event()
        ate.state.entered["SetEnvironmentTimeToLive"] = ev_ttl
        ate.state.delays["SetEnvironmentTimeToLive"] = 1.0
        task = asyncio.create_task(asb.connect(timeout=180))
        await asyncio.to_thread(ev_ttl.wait, 5.0)
        assert ev_ttl.is_set()
        task.cancel()
        with pytest.raises(asyncio.CancelledError) as exc_c:
            await task
        notes = " ".join(getattr(exc_c.value, "__notes__", ()))
        assert "is resumed and can run without the new deadline" in notes and "set_timeout" in notes

    asyncio.run(cancel_post_resume())
    ate.state.entered.clear()
    ate.state.delays.clear()

    # 6) CRASHED in second read -> reaches _apply_post_resume_deadline, raises SandboxException, adds nothing.
    assert sb.pause() is True
    reads = [0]
    ate.state.on_get = lambda _eid, _env: (
        reads.__setitem__(0, reads[0] + 1)
        or ({"status": int(EnvironmentStatus.CRASHED)} if reads[0] == 2 else None)
    )
    gets_before = len(ate.state.get_calls)
    with pytest.raises(SandboxException, match="crashed") as e6:
        sb.connect(timeout=180)
    assert len(ate.state.get_calls) == gets_before + 2
    assert "is resumed" not in str(e6.value)
    ate.state.on_get = None

    # 7) DELETING in second read -> reaches _apply_post_resume_deadline, raises SandboxNotFoundException, adds nothing.
    assert sb.pause() is True
    reads = [0]
    ate.state.on_get = lambda _eid, _env: (
        reads.__setitem__(0, reads[0] + 1)
        or ({"status": int(EnvironmentStatus.DELETING)} if reads[0] == 2 else None)
    )
    gets_before = len(ate.state.get_calls)
    with pytest.raises(SandboxNotFoundException) as e7:
        sb.connect(timeout=180)
    assert len(ate.state.get_calls) == gets_before + 2
    assert "is resumed" not in str(e7.value)
    ate.state.on_get = None

    # 8) Sandbox gone (NotFound) in second read -> reaches _apply_post_resume_deadline, adds nothing.
    assert sb.pause() is True
    ate.state.on_proxy = lambda _m, path, _eid: (
        ate.state.get_errors.append((grpc.StatusCode.NOT_FOUND, "gone after wake"))
        if path == "/health"
        else None
    )
    gets_before = len(ate.state.get_calls)
    with pytest.raises(SandboxNotFoundException) as e8:
        sb.connect(timeout=180)
    assert len(ate.state.get_calls) == gets_before + 2
    assert "is resumed" not in str(e8.value)
    ate.state.on_proxy = None


# --- E2B-57 ---


def test_e2b57_connect_timeout_only_extends_a_running_sandbox(ate: Ate):
    """E2B-57: running connect(timeout=T2) extends before envd wait, keeps later, leaves none alone."""
    sb = _create(ate, timeout=100)
    # Verify SetEnvironmentTimeToLive already ran before /health arrives at envd.
    ttl_before = len(ate.state.ttl_sets)
    seen_ttls_at_health: list[list[tuple[str, str, float]]] = []
    ate.state.on_proxy = lambda _m, path, _eid: (
        seen_ttls_at_health.append(list(ate.state.ttl_sets[ttl_before:]))
        if path == "/health"
        else None
    )
    sb.connect(timeout=300)
    assert seen_ttls_at_health == [[(sb.sandbox_id, "ate-env", 300.0)]]
    ate.state.on_proxy = None

    # Later deadline stays (no write).
    ttl_before = len(ate.state.ttl_sets)
    sb.connect(timeout=60)
    assert len(ate.state.ttl_sets) == ttl_before

    # Running sandbox without deadline keeps none.
    sb_none = _create(ate)
    ttl_before = len(ate.state.ttl_sets)
    sb_none.connect(timeout=120)
    assert len(ate.state.ttl_sets) == ttl_before
    assert ate.state.envs[sb_none.sandbox_id]["expire_time"] is None

    # Move that fails raises and skips envd wait.
    ate.state.ttl_set_errors.append((grpc.StatusCode.UNAVAILABLE, "store boom", False))
    reqs_before = len(ate.state.requests)
    with pytest.raises(SandboxException, match="store boom"):
        sb.connect(timeout=600)
    assert len(ate.state.requests) == reqs_before


# --- E2B-58 ---


def test_e2b58_connect_restores_the_timeout_of_create(ate: Ate):
    """E2B-58: connect() on creator object restores max(T, 300), unaffected by set_timeout/connect/pause."""
    # T below 300 s -> 300 s floor.
    sb_small = _create(ate, timeout=60)
    assert sb_small.pause() is True
    sb_small.connect()
    assert ate.state.ttl_sets[-1] == (sb_small.sandbox_id, "ate-env", 300.0)

    # T above 300 s -> T; unchanged after set_timeout, connect(timeout=T2) and pause().
    # While still running, connect() without timeout uses E2B-59's 300 s floor (not create's 900 s).
    sb_big = _create(ate, timeout=900)
    sb_big.set_timeout(120)
    sb_big.connect()
    assert ate.state.ttl_sets[-1] == (sb_big.sandbox_id, "ate-env", 300.0)
    sb_big.connect(timeout=180)
    assert sb_big.pause() is True
    sb_big.connect()
    assert ate.state.ttl_sets[-1] == (sb_big.sandbox_id, "ate-env", 900.0)

    # Later deadline stays.
    assert sb_big.pause() is True
    sb_big.set_timeout(1800)
    ttl_before = len(ate.state.ttl_sets)
    sb_big.connect()
    assert len(ate.state.ttl_sets) == ttl_before

    # Another object (Sandbox.connect(id)) knows no T -> E2B-59 leaves paused sandbox without deadline alone.
    assert sb_big.pause() is True
    ttl_before = len(ate.state.ttl_sets)
    other = Sandbox.connect(sb_big.sandbox_id, sandbox_url=ate.url)
    assert len(ate.state.ttl_sets) == ttl_before
    assert ate.state.envs[other.sandbox_id]["expire_time"] is None


# --- E2B-59 ---


def test_e2b59_connect_without_timeout_extends_a_deadline_to_300_s(ate: Ate):
    """E2B-59: connect() extends <300 s deadlines to 300 s; skips GetServerInfo & post-resume when none."""
    # Running sandbox < 300 s extends to 300 s before envd wait.
    sb = _create(ate, timeout=60)
    other = Sandbox.connect(sb.sandbox_id, sandbox_url=ate.url)
    assert ate.state.ttl_sets[-1] == (sb.sandbox_id, "ate-env", 300.0)

    # Running sandbox >= 300 s stays.
    other.set_timeout(600)
    ttl_before = len(ate.state.ttl_sets)
    other.connect()
    assert len(ate.state.ttl_sets) == ttl_before

    # Running sandbox without deadline keeps none and skips GetServerInfo.
    sb_none = _create(ate)
    _core._features.clear()
    si_before = ate.state.server_info_calls
    gets_before = len(ate.state.get_calls)
    sb_none.connect()
    assert ate.state.server_info_calls == si_before
    assert len(ate.state.get_calls) == gets_before + 1

    # Paused sandbox without deadline (non-creator): skips GetServerInfo and makes NO post-resume read.
    ate.state.set_status(sb_none.sandbox_id, EnvironmentStatus.SUSPENDED)
    _core._features.clear()
    si_before = ate.state.server_info_calls
    gets_before = len(ate.state.get_calls)
    Sandbox.connect(sb_none.sandbox_id, sandbox_url=ate.url)
    assert ate.state.server_info_calls == si_before
    assert len(ate.state.get_calls) == gets_before + 1
    assert ate.state.envs[sb_none.sandbox_id]["expire_time"] is None

    # Paused sandbox whose deadline was removed during resume -> second read sees None -> writes none.
    sb_p = _create(ate)
    assert sb_p.pause() is True
    sb_p.set_timeout(600)  # >= 300 so no pre-resume write
    ate.state.on_proxy = lambda _m, path, eid: (
        ate.state.envs[eid].__setitem__("expire_time", None) if path == "/health" else None
    )
    ttl_before = len(ate.state.ttl_sets)
    Sandbox.connect(sb_p.sandbox_id, sandbox_url=ate.url)
    assert len(ate.state.ttl_sets) == ttl_before
    ate.state.on_proxy = None

    # Paused non-creator sandbox with deadline shortened below 300 s during resume extends to 300 s after resume.
    assert sb_p.pause() is True
    sb_p.set_timeout(600)
    ate.state.on_proxy = lambda _m, path, eid: (
        ate.state.envs[eid].__setitem__(
            "expire_time", _now() + datetime.timedelta(seconds=60)
        )
        if path == "/health"
        else None
    )
    ttl_before = len(ate.state.ttl_sets)
    Sandbox.connect(sb_p.sandbox_id, sandbox_url=ate.url)
    assert ate.state.ttl_sets[ttl_before:] == [(sb_p.sandbox_id, "ate-env", 300.0)]
    ate.state.on_proxy = None

    # Paused non-creator sandbox whose post-resume SetEnvironmentTimeToLive fails raises E2B-56 error text.
    assert sb_p.pause() is True
    sb_p.set_timeout(600)
    ate.state.on_proxy = lambda _m, path, eid: (
        (
            ate.state.envs[eid].__setitem__(
                "expire_time", _now() + datetime.timedelta(seconds=60)
            ),
            ate.state.ttl_set_errors.append((grpc.StatusCode.UNAVAILABLE, "post-write boom", False)),
        )
        if path == "/health"
        else None
    )
    with pytest.raises(SandboxException, match=r"is resumed and can run without the new deadline"):
        Sandbox.connect(sb_p.sandbox_id, sandbox_url=ate.url)
    ate.state.on_proxy = None

    # Move that fails on running sandbox raises.
    sb.set_timeout(60)
    ate.state.ttl_set_errors.append((grpc.StatusCode.UNAVAILABLE, "run boom", False))
    with pytest.raises(SandboxException, match="run boom"):
        Sandbox.connect(sb.sandbox_id, sandbox_url=ate.url)

    # Post-resume second read that fails on paused sandbox with deadline -> E2B-56 error text.
    assert sb.pause() is True
    sb.set_timeout(600)
    ate.state.on_proxy = lambda _m, path, _eid: (
        ate.state.get_errors.append((grpc.StatusCode.UNAVAILABLE, "read2 boom"))
        if path == "/health"
        else None
    )
    with pytest.raises(SandboxException, match=r"is resumed and can run without the new deadline"):
        Sandbox.connect(sb.sandbox_id, sandbox_url=ate.url)
    ate.state.on_proxy = None


# --- E2B-60 ---


def test_e2b60_connect_extends_a_deadline_before_the_resume(ate: Ate):
    """E2B-60: paused sandbox with shorter deadline extends BEFORE wake; failure does not resume."""
    sb = _create(ate, timeout=600)
    assert sb.pause() is True
    sb.set_timeout(30)  # shorter than 180 and 300

    # Pre-resume move fails -> raises and does NOT resume.
    ate.state.ttl_set_errors.append((grpc.StatusCode.UNAVAILABLE, "pre-resume boom", False))
    reqs_before = len(ate.state.requests)
    with pytest.raises(SandboxException, match="pre-resume boom"):
        sb.connect(timeout=180)
    assert len(ate.state.requests) == reqs_before
    assert ate.state.status(sb.sandbox_id) is EnvironmentStatus.SUSPENDED

    # Succeeds: extends before wake (180s), then wakes.
    ttl_before = len(ate.state.ttl_sets)
    seen_ttls_at_health: list[list[tuple[str, str, float]]] = []
    ate.state.on_proxy = lambda _m, path, _eid: (
        seen_ttls_at_health.append(list(ate.state.ttl_sets[ttl_before:]))
        if path == "/health"
        else None
    )
    sb.connect(timeout=180)
    assert seen_ttls_at_health == [[(sb.sandbox_id, "ate-env", 180.0)]]
    ate.state.on_proxy = None

    # Also applies to connect() without timeout (E2B-58 and E2B-59), verified BEFORE /health.
    for call, expected_s in (
        (lambda: sb.connect(), 600.0),  # E2B-58: creator restores create timeout
        (lambda: Sandbox.connect(sb.sandbox_id, sandbox_url=ate.url), 300.0),  # E2B-59: 300 s floor
    ):
        assert sb.pause() is True
        sb.set_timeout(30)
        ttl_before = len(ate.state.ttl_sets)
        seen_ttls_at_health = []
        ate.state.on_proxy = lambda _m, path, _eid, tb=ttl_before, seen=seen_ttls_at_health: (
            seen.append(list(ate.state.ttl_sets[tb:])) if path == "/health" else None
        )
        call()
        assert seen_ttls_at_health == [[(sb.sandbox_id, "ate-env", expected_s)]]
        ate.state.on_proxy = None


# --- E2B-61 ---


def test_e2b61_get_info_reports_the_deadline_and_the_start(ate: Ate):
    """E2B-61: get_info reports expire_time/datetime.max UTC and create_time/Unix epoch."""
    sb = _create(ate, timeout=300)
    info = sb.get_info()
    assert info.started_at == ate.state.envs[sb.sandbox_id]["create_time"]
    assert info.end_at == ate.state.envs[sb.sandbox_id]["expire_time"]

    # Class form on sandbox without deadline and without create_time.
    sb_none = _create(ate)
    ate.state.envs[sb_none.sandbox_id]["create_time"] = None
    info_none = Sandbox.get_info(sb_none.sandbox_id, sandbox_url=ate.url)
    assert info_none.started_at == datetime.datetime.fromtimestamp(0, datetime.UTC)
    assert info_none.end_at == datetime.datetime.max.replace(tzinfo=datetime.UTC)


# --- E2B-62 ---


@pytest.mark.parametrize("bad", [0, -1, -100, True, False, 1.0, 1.5, "60", 2_147_483_648])
def test_e2b62_a_timeout_that_is_not_a_positive_int_is_refused(ate: Ate, bad):
    """E2B-62: invalid timeout values raise InvalidArgumentException before any RPC."""
    sb = _create(ate)
    before = (
        len(ate.state.creates),
        len(ate.state.ttl_sets),
        len(ate.state.get_calls),
        len(ate.state.requests),
        ate.state.server_info_calls,
    )
    for call in (
        lambda: _create(ate, timeout=bad),
        lambda: sb.connect(timeout=bad),
        lambda: Sandbox.connect(sb.sandbox_id, timeout=bad, sandbox_url=ate.url),
        lambda: sb.set_timeout(bad),
        lambda: Sandbox.set_timeout(sb.sandbox_id, bad, sandbox_url=ate.url),
    ):
        with pytest.raises(InvalidArgumentException):
            call()
    # set_timeout(None) is also refused.
    with pytest.raises(InvalidArgumentException):
        sb.set_timeout(None)
    with pytest.raises(InvalidArgumentException):
        Sandbox.set_timeout(sb.sandbox_id, None, sandbox_url=ate.url)
    assert (
        len(ate.state.creates),
        len(ate.state.ttl_sets),
        len(ate.state.get_calls),
        len(ate.state.requests),
        ate.state.server_info_calls,
    ) == before

    # Boundary values 1 and 2_147_483_647 are accepted, and refusal also holds without time_to_live.
    if bad == 0 and type(bad) is int:
        assert sb.set_timeout(1) is None
        assert sb.set_timeout(2_147_483_647) is None
        ate.state.features = ["rootfs_image"]
        _core._features.clear()
        si_before = ate.state.server_info_calls
        with pytest.raises(InvalidArgumentException):
            _create(ate, timeout=0)
        with pytest.raises(InvalidArgumentException):
            sb.set_timeout(0)
        assert ate.state.server_info_calls == si_before


def test_e2b62_a_timeout_of_none_is_a_call_without_timeout(ate: Ate):
    """E2B-62: create(timeout=None) and connect(timeout=None) act as calls without timeout."""
    sb = _create(ate, timeout=None)
    assert ate.state.create_ttls == [None]
    assert ate.state.server_info_calls == 0
    sb.connect(timeout=None)
    assert ate.state.server_info_calls == 0
    assert ate.state.ttl_sets == []


# --- E2B-63 ---


def test_e2b63_without_the_time_to_live_a_timeout_warns(ate: Ate):
    """E2B-63: without time_to_live, warns at caller line before RPC; -W error changes nothing; gather."""
    for features in (["rootfs_image", "egress_policy", "egress_policy_wait"], None):
        ate.state.features = features
        _core._features.clear()
        si_before = ate.state.server_info_calls

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            line_c = inspect.currentframe().f_lineno + 1
            sb = Sandbox.create(sandbox_url=ate.url, timeout=60)
            line_conn = inspect.currentframe().f_lineno + 1
            sb.connect(timeout=60)
            line_set = inspect.currentframe().f_lineno + 1
            assert sb.set_timeout(60) is None
        assert [w.category for w in caught] == [TimeoutNotEnforcedWarning] * 3
        assert [(w.filename, w.lineno) for w in caught] == [
            (__file__, line_c),
            (__file__, line_conn),
            (__file__, line_set),
        ]
        assert ate.state.server_info_calls == si_before + 1
        assert ate.state.create_ttls[-1] is None
        assert ate.state.ttl_sets == []

        # pause() and connect() without timeout call no SetEnvironmentTimeToLive.
        assert sb.pause() is True
        sb.connect()
        assert ate.state.ttl_sets == []

        # Warning turned into error creates, resumes, and changes nothing.
        assert sb.pause() is True
        creates_before = len(ate.state.creates)
        reqs_before = len(ate.state.requests)
        with warnings.catch_warnings():
            warnings.simplefilter("error", TimeoutNotEnforcedWarning)
            with pytest.raises(TimeoutNotEnforcedWarning):
                _create(ate, timeout=60)
            with pytest.raises(TimeoutNotEnforcedWarning):
                sb.connect(timeout=60)
            with pytest.raises(TimeoutNotEnforcedWarning):
                sb.set_timeout(60)
        assert len(ate.state.creates) == creates_before
        assert len(ate.state.requests) == reqs_before
        assert ate.state.status(sb.sandbox_id) is EnvironmentStatus.SUSPENDED

    # Module-scoped warning filter matches caller's dotted module name.
    with warnings.catch_warnings(record=True) as filtered:
        warnings.simplefilter("always")
        warnings.filterwarnings("ignore", category=TimeoutNotEnforcedWarning, module=f"^{__name__}$")
        Sandbox.create(sandbox_url=ate.url, timeout=60)
    assert filtered == []

    # Two concurrent AsyncSandbox calls in asyncio.gather share one GetServerInfo and warn at caller line.
    ate.state.features = ["rootfs_image"]
    _core._features.clear()
    si_before = ate.state.server_info_calls

    async def two_in_gather():
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            line_g = inspect.currentframe().f_lineno + 1
            s1, s2 = await asyncio.gather(AsyncSandbox.create(sandbox_url=ate.url, timeout=60), AsyncSandbox.create(sandbox_url=ate.url, timeout=90))
        return caught, line_g, s1, s2

    caught, line_g, _s1, _s2 = asyncio.run(two_in_gather())
    assert [w.category for w in caught] == [TimeoutNotEnforcedWarning] * 2
    assert [(w.filename, w.lineno) for w in caught] == [(__file__, line_g), (__file__, line_g)]
    assert ate.state.server_info_calls == si_before + 1


def test_e2b63_a_failed_read_of_the_features_changes_nothing(ate: Ate):
    """E2B-63: non-UNIMPLEMENTED GetServerInfo error raises, changes nothing, and retries next call."""
    ate.state.server_info_failures = 1
    _core._features.clear()
    with pytest.raises(SandboxException, match="restarting"):
        _create(ate, timeout=60)
    assert ate.state.creates == []
    assert ate.state.server_info_calls == 1

    # Next call reads GetServerInfo again and succeeds.
    sb = _create(ate, timeout=60)
    assert ate.state.server_info_calls == 2
    assert ate.state.create_ttls == [60.0]

    # Failed read on pause() does not suspend.
    ate.state.server_info_failures = 1
    _core._features.clear()
    with pytest.raises(SandboxException, match="restarting"):
        sb.pause()
    assert ate.state.suspends == []
    assert ate.state.ttl_sets == []
