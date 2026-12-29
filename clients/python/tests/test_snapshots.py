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

"""Tests for the low-level Python snapshot and fork_with_snapshot API (SN-14, SN-17)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import grpc
import pytest
from google.protobuf.duration_pb2 import Duration

import ate_env_rl
from ate_env_rl import (
    Env,
    FailedPreconditionError,
    ForkResult,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    RpcError,
    SnapshotInfo,
    SnapshotOrigin,
    SnapshotPage,
    SnapshotStatus,
    Template,
    TracerConfig,
)
from ate_env_rl._gen.ateenv.v1alpha import env_pb2
from ate_env_rl.telemetry import tracing


async def test_sn14_python_client_snapshot_crud(fake_stack):
    """SN-14: public exports, create/get/list/delete, paging, clamping, timeouts, unknown enums."""
    for name in (
        "SnapshotStatus",
        "SnapshotOrigin",
        "SnapshotInfo",
        "SnapshotPage",
        "ForkResult",
    ):
        assert name in ate_env_rl.__all__
        assert hasattr(ate_env_rl, name)

    client, fakes = fake_stack
    await client.create("src", atespace="team-a", template_name="custom", template_atespace="team-a")

    # Invalid timeout fails before any RPC.
    with pytest.raises(ValueError):
        await client.create_snapshot("snap-1", "src", atespace="team-a", timeout=-1)
    assert fakes.environments.snapshot_deadlines == []

    snap = await client.create_snapshot(
        "snap-1", "src", atespace="team-a", timeout=timedelta(seconds=30)
    )
    assert isinstance(snap, SnapshotInfo)
    assert snap.id == "snap-1"
    assert snap.atespace == "team-a"
    assert snap.source_environment_id == "src"
    assert snap.template == Template(name="custom", atespace="team-a")
    assert snap.template_uid == "uid-custom"
    assert snap.status is SnapshotStatus.READY
    assert snap.origin is SnapshotOrigin.USER
    assert snap.create_time is not None and snap.create_time.tzinfo == timezone.utc
    assert snap.expire_time is None
    assert snap.labels == {}
    assert isinstance(hash(snap), int)
    assert fakes.environments.snapshot_deadlines[-1] is not None

    got = await client.get_snapshot("snap-1", atespace="team-a", timeout=10)
    assert got == snap
    assert fakes.environments.snapshot_deadlines[-1] is not None

    # Unknown enum values map to UNSPECIFIED; expire_time and labels round-trip.
    future_pb = env_pb2.Snapshot(
        id="snap-future",
        atespace="team-a",
        source_environment_id="src",
        template_uid="uid-gone",
        status=99,
        origin=77,
        labels={"run": "r1"},
    )
    exp = datetime(2030, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    future_pb.expire_time.FromDatetime(exp)
    fakes.environments.snapshots[("team-a", "snap-future")] = future_pb
    future = await client.get_snapshot("snap-future", atespace="team-a")
    assert future.status is SnapshotStatus.UNSPECIFIED
    assert future.origin is SnapshotOrigin.UNSPECIFIED
    assert future.template is None
    assert future.create_time is None
    assert future.expire_time == exp
    assert future.labels == {"run": "r1"}
    assert isinstance(hash(future), int)

    # Seed an internal fork tag and a golden tag; verify filtering and paging.
    fakes.environments.snapshots[("team-a", "fork-0001")] = env_pb2.Snapshot(
        id="fork-0001",
        atespace="team-a",
        source_environment_id="src",
        status=env_pb2.SNAPSHOT_STATUS_READY,
        origin=env_pb2.SNAPSHOT_ORIGIN_FORK,
    )
    fakes.environments.snapshots[("team-a", "golden-1")] = env_pb2.Snapshot(
        id="golden-1",
        atespace="team-a",
        source_environment_id="golden-1",
        template_uid="golden-1",
    )
    fakes.environments.golden_snapshots.add(("team-a", "golden-1"))

    page = await client.list_snapshots(atespace="team-a", page_size=2**40, timeout=15)
    assert isinstance(page, SnapshotPage)
    assert [s.id for s in page.snapshots] == ["snap-1", "snap-future"]
    assert page.next_page_token == ""
    assert fakes.environments.snapshot_list_page_sizes[-1] == 2**31 - 1

    with pytest.raises(InvalidArgumentError):
        await client.list_snapshots(atespace="team-a", page_size=-(2**40))
    assert fakes.environments.snapshot_list_page_sizes[-1] == -(2**31)

    collected: list[str] = []
    token = ""
    while True:
        p = await client.list_snapshots(
            atespace="team-a", page_size=2, page_token=token, include_internal=True
        )
        collected.extend(s.id for s in p.snapshots)
        token = p.next_page_token
        if not token:
            break
    assert collected == ["fork-0001", "snap-1", "snap-future"]

    # Delete refuses while borrowed unless force=True.
    await client.create("clone", atespace="team-a", source_snapshot="snap-1")
    with pytest.raises(FailedPreconditionError, match="clone"):
        await client.delete_snapshot("snap-1", atespace="team-a")
    assert fakes.environments.last_delete_snapshot_request.force is False

    await client.delete_snapshot("snap-1", atespace="team-a", force=True, timeout=20)
    assert fakes.environments.last_delete_snapshot_request.force is True
    assert fakes.environments.snapshot_deadlines[-1] is not None
    with pytest.raises(NotFoundError):
        await client.get_snapshot("snap-1", atespace="team-a")

    await client.delete_snapshot("snap-future", atespace="team-a")


async def test_sn14_python_client_create_and_fork_from_snapshot(fake_stack):
    """SN-14: create(source_snapshot=), fork backward compatibility, and fork_with_snapshot."""
    client, fakes = fake_stack
    await client.create("src", template_name="custom", template_atespace="ate-env")
    assert fakes.environments.last_create_request.source_snapshot == ""

    await client.create_snapshot("snap-1", "src")

    clone = await client.create("clone-1", source_snapshot="snap-1")
    assert isinstance(clone, Env)
    assert clone.id == "clone-1"
    assert fakes.environments.last_create_request.source_snapshot == "snap-1"
    assert not fakes.environments.last_create_request.HasField("template")
    assert (await clone.info()).template == Template(name="custom", atespace="ate-env")

    # Empty strings for template_name, template_atespace, and rootfs_image count as unset.
    clone_empty = await client.create(
        "clone-empty",
        source_snapshot="snap-1",
        template_name="",
        template_atespace="",
        rootfs_image="",
    )
    assert clone_empty.id == "clone-empty"
    assert not fakes.environments.last_create_request.HasField("template")

    with pytest.raises(InvalidArgumentError):
        await client.create("bad", source_snapshot="snap-1", template_name="custom")
    with pytest.raises(InvalidArgumentError):
        await client.create(
            "bad", source_snapshot="snap-1", rootfs_image="example.com/x@sha256:" + "a" * 64
        )
    with pytest.raises(NotFoundError):
        await client.create("bad", source_snapshot="missing")

    # Backward-compatible Client.fork returns list[Env].
    legacy = await client.fork("src", 2, id_prefix="leg")
    assert isinstance(legacy, list)
    assert [e.id for e in legacy] == ["leg-0", "leg-1"]
    assert fakes.environments.last_fork_request.source_snapshot == ""
    assert fakes.environments.last_fork_request.snapshot_id == ""

    # Fork from source_snapshot and fork with snapshot_id.
    from_snap = await client.fork(count=2, source_snapshot="snap-1", id_prefix="fs")
    assert isinstance(from_snap, list)
    assert [e.id for e in from_snap] == ["fs-0", "fs-1"]
    assert fakes.environments.last_fork_request.id == ""
    assert fakes.environments.last_fork_request.source_snapshot == "snap-1"

    named = await client.fork_with_snapshot("src", 2, id_prefix="nm", snapshot_id="snap-2")
    assert isinstance(named, ForkResult)
    assert named.source_tag == "snap-2"
    assert [e.id for e in named.environments] == ["nm-0", "nm-1"]
    assert (await client.get_snapshot("snap-2")).origin is SnapshotOrigin.USER

    reused = await client.fork_with_snapshot(
        count=1, source_snapshot="snap-2", ids=["reused-0"]
    )
    assert reused.source_tag == "snap-2"
    assert [e.id for e in reused.environments] == ["reused-0"]

    with pytest.raises(InvalidArgumentError):
        await client.fork("src", 1, source_snapshot="snap-1")
    with pytest.raises(InvalidArgumentError):
        await client.fork(count=1, source_snapshot="snap-1", snapshot_id="snap-3")
    with pytest.raises(InvalidArgumentError):
        await client.fork("src", 0, snapshot_id="snap-1")
    with pytest.raises(InvalidArgumentError):
        await client.fork("Bad_ID", 1, ids=["c-0"], snapshot_id="snap-1")

    # Default-named forks get distinct IDs across calls.
    default_a = await client.fork(count=1, source_snapshot="snap-1")
    default_b = await client.fork(count=1, source_snapshot="snap-1")
    assert default_a[0].id != default_b[0].id

    # Snapshotting a RUNNING clone promotes its snapshot and drops it as a borrower.
    await client.create_snapshot("parent-snap", "src")
    await client.create("run-clone", source_snapshot="parent-snap")
    assert (
        fakes.environments.environments[("ate-env", "run-clone")].status
        == env_pb2.ENVIRONMENT_STATUS_RUNNING
    )
    with pytest.raises(FailedPreconditionError, match="run-clone"):
        await client.delete_snapshot("parent-snap")
    await client.create_snapshot("child-snap", "run-clone")
    await client.delete_snapshot("parent-snap")

    fakes.environments.snapshots[("ate-env", "pending")] = env_pb2.Snapshot(
        id="pending",
        atespace="ate-env",
        status=env_pb2.SNAPSHOT_STATUS_PENDING,
        template=env_pb2.Template(name="custom", atespace="ate-env"),
    )
    with pytest.raises(FailedPreconditionError):
        await client.fork_with_snapshot(count=1, source_snapshot="pending")


async def test_sn14_python_env_snapshot_and_fork_with_snapshot(fake_stack):
    """SN-14: Env.snapshot, Env.fork(snapshot_id=), and Env.fork_with_snapshot."""
    client, fakes = fake_stack
    env = await client.create("src", atespace="team-b")

    snap = await env.snapshot("env-snap", timeout=12)
    assert snap.id == "env-snap"
    assert snap.atespace == "team-b"
    assert snap.source_environment_id == "src"
    assert snap.origin is SnapshotOrigin.USER
    assert fakes.environments.snapshot_deadlines[-1] is not None

    copies = await env.fork(1, id_prefix="ef", snapshot_id="env-fork-snap")
    assert isinstance(copies, list)
    assert [c.id for c in copies] == ["ef-0"]
    assert copies[0].atespace == "team-b"
    assert (await client.get_snapshot("env-fork-snap", atespace="team-b")).origin is SnapshotOrigin.USER

    res = await env.fork_with_snapshot(
        2, id_prefix="ew", worker_selector={"pool": "p1"}, snapshot_id="env-fork-snap-2"
    )
    assert isinstance(res, ForkResult)
    assert res.source_tag == "env-fork-snap-2"
    assert [(c.atespace, c.id) for c in res.environments] == [("team-b", "ew-0"), ("team-b", "ew-1")]
    assert dict(fakes.environments.last_fork_request.worker_selector) == {"pool": "p1"}

    ephem = await env.fork_with_snapshot(1, id_prefix="ep")
    assert ephem.source_tag.startswith("fork-")


async def _assert_snapshot_errors(client, fakes, atespace: str) -> None:
    """Verify map_rpc_error across snapshot RPCs without requiring tracing."""
    with pytest.raises(InvalidArgumentError):
        await client.create_snapshot("snap-2", "", atespace=atespace)

    await client.create_snapshot("snap-2", "src", atespace=atespace)
    with pytest.raises(RpcError) as exc:
        await client.create_snapshot("snap-2", "src", atespace=atespace)
    assert exc.value.code is grpc.StatusCode.ALREADY_EXISTS

    with pytest.raises(NotFoundError):
        await client.get_snapshot("missing", atespace=atespace)

    fakes.environments.golden_snapshots.add((atespace, "golden"))
    with pytest.raises(FailedPreconditionError):
        await client.delete_snapshot("golden", atespace=atespace, force=True)

    fakes.environments.snapshot_fail = (grpc.StatusCode.PERMISSION_DENIED, "denied")
    with pytest.raises(PermissionDeniedError):
        await client.list_snapshots(atespace=atespace)

    fakes.environments.snapshot_fail = (grpc.StatusCode.UNIMPLEMENTED, "old server")
    for call in (
        lambda: client.create_snapshot("s", "src"),
        lambda: client.get_snapshot("s"),
        lambda: client.list_snapshots(),
        lambda: client.delete_snapshot("s"),
    ):
        with pytest.raises(RpcError) as exc:
            await call()
        assert exc.value.code is grpc.StatusCode.UNIMPLEMENTED


async def test_sn14_python_snapshot_errors(fake_stack):
    """SN-14: map_rpc_error mapping runs without the optional tracing extra."""
    client, fakes = fake_stack
    await client.create("src", atespace="t-space")
    await _assert_snapshot_errors(client, fakes, "t-space")


async def test_sn14_python_snapshot_errors_and_spans(fake_stack, spans, monkeypatch):
    """SN-14: map_rpc_error mapping and RPC span attributes (ate.* and rpc.*)."""
    monkeypatch.setattr(tracing, "_RPC_SEMCONV_MODE", tracing._SEMCONV_NEW)
    client, fakes = fake_stack
    client.tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))
    await client.create("src", atespace="t-space")
    spans.clear()

    await client.create_snapshot("snap-1", "src", atespace="t-space")
    await client.get_snapshot("snap-1", atespace="t-space")
    await client.list_snapshots(atespace="t-space")
    await client.fork_with_snapshot(count=1, source_snapshot="snap-1", atespace="t-space", id_prefix="f")
    await client.delete_snapshot("snap-1", atespace="t-space", force=True)

    by_name = {s.name: dict(s.attributes) for s in spans.get_finished_spans()}
    for op, method, want_actor in (
        ("create_snapshot", "CreateSnapshot", "src"),
        ("get_snapshot", "GetSnapshot", None),
        ("list_snapshots", "ListSnapshots", None),
        ("fork_environment", "ForkEnvironment", None),
        ("delete_snapshot", "DeleteSnapshot", None),
    ):
        attrs = by_name[f"ate_env_client.{op}"]
        assert attrs["ate.atespace"] == "t-space"
        if want_actor is None:
            assert "ate.actor.name" not in attrs
        else:
            assert attrs["ate.actor.name"] == want_actor
        expected_rpc = tracing.rpc_attrs(
            "ateenv.v1alpha.EnvironmentService", method, client._target
        )
        for k, v in expected_rpc.items():
            assert attrs[k] == v

    # Empty atespace omits ate.atespace on snapshot and fork_with_snapshot spans.
    await client.create("def-src")
    spans.clear()
    await client.create_snapshot("def-snap", "def-src", atespace="")
    await client.get_snapshot("def-snap", atespace="")
    await client.list_snapshots(atespace="")
    await client.fork_with_snapshot(count=1, source_snapshot="def-snap", atespace="", id_prefix="df")
    await client.delete_snapshot("def-snap", atespace="", force=True)
    empty_by_name = {s.name: dict(s.attributes) for s in spans.get_finished_spans()}
    for op in (
        "create_snapshot",
        "get_snapshot",
        "list_snapshots",
        "fork_environment",
        "delete_snapshot",
    ):
        assert "ate.atespace" not in empty_by_name[f"ate_env_client.{op}"]

    # Empty source_environment_id omits ate.actor.name and maps INVALID_ARGUMENT.
    spans.clear()
    with pytest.raises(InvalidArgumentError):
        await client.create_snapshot("snap-2", "", atespace="t-space")
    err_attrs = dict(spans.get_finished_spans()[-1].attributes)
    assert "ate.actor.name" not in err_attrs

    await _assert_snapshot_errors(client, fakes, "t-space")


async def test_sn17_python_client_snapshot_labels_and_ttl(fake_stack):
    """SN-17: snapshot labels, label_selector paging, TTLs, fork TTL, and validation."""
    client, fakes = fake_stack
    src = await client.create("src", atespace="team-a")
    fakes.environments.template_uids["team-a"] = {"tmpl-uid-1"}

    # Store off: snapshot_policy omitted; zero/None/empty omit wire fields.
    assert "snapshot_policy" not in (await client.server_info()).features
    plain = await client.create_snapshot(
        "plain", "src", atespace="team-a", time_to_live=0, labels={}
    )
    assert plain.expire_time is None and plain.labels == {}
    assert not fakes.environments.last_create_snapshot_request.HasField("time_to_live")
    assert dict(fakes.environments.last_create_snapshot_request.labels) == {}

    await client.fork(
        "src", 1, atespace="team-a", id_prefix="fz", snapshot_id="plain-fork",
        snapshot_time_to_live=0,
    )
    assert not fakes.environments.last_fork_request.HasField("snapshot_time_to_live")

    # Store-off ordering: template UID is InvalidArgument before FailedPrecondition.
    with pytest.raises(InvalidArgumentError):
        await client.create_snapshot(
            "tmpl-uid-1", "src", atespace="team-a", labels={"run": "r1"}
        )
    with pytest.raises(FailedPreconditionError):
        await client.create_snapshot("plain", "src", atespace="team-a", labels={"run": "r1"})
    with pytest.raises(FailedPreconditionError):
        await client.create_snapshot("plain", "src", atespace="team-a", time_to_live=60)
    with pytest.raises(FailedPreconditionError):
        await client.list_snapshots(atespace="team-a", label_selector={"run": "r1"})
    with pytest.raises(FailedPreconditionError):
        await client.fork(
            "src", 1, atespace="team-a", snapshot_id="plain", snapshot_time_to_live=60
        )
    with pytest.raises(FailedPreconditionError):
        await client.set_snapshot_time_to_live("plain", None, atespace="team-a")

    # Store on: snapshot_policy advertised.
    fakes.environments.environment_store = True
    assert "snapshot_policy" in (await client.server_info()).features

    # Client-side validation rejects bool, NaN, inf, overflow, magnitudes below
    # 1 microsecond, and bad timeout before any RPC.
    before_calls = len(fakes.environments.snapshot_deadlines)
    fakes.environments.last_fork_request = None
    for bad_bool in (True, False):
        with pytest.raises(TypeError):
            await client.create_snapshot("b", "src", atespace="team-a", time_to_live=bad_bool)
        with pytest.raises(TypeError):
            await client.set_snapshot_time_to_live("plain", bad_bool, atespace="team-a")
        with pytest.raises(TypeError):
            await client.fork(
                "src", 1, atespace="team-a", snapshot_id="b", snapshot_time_to_live=bad_bool
            )
    for bad_val in (
        float("nan"),
        float("inf"),
        float("-inf"),
        1e-7,
        -1e-7,
        0.6e-6,
        -0.6e-6,
        0.999e-6,
        -0.999e-6,
        1e20,
        10**30,
    ):
        with pytest.raises(ValueError):
            await client.create_snapshot("b", "src", atespace="team-a", time_to_live=bad_val)
        with pytest.raises(ValueError):
            await client.set_snapshot_time_to_live("plain", bad_val, atespace="team-a")
        with pytest.raises(ValueError):
            await client.fork_with_snapshot(
                "src", 1, atespace="team-a", snapshot_id="b", snapshot_time_to_live=bad_val
            )
    with pytest.raises(ValueError):
        await client.set_snapshot_time_to_live("plain", 60, atespace="team-a", timeout=-1)
    assert len(fakes.environments.snapshot_deadlines) == before_calls
    assert fakes.environments.last_fork_request is None

    # Exact 1 microsecond succeeds; -1 microsecond reaches the server.
    one_us = await client.create_snapshot("one-us", "src", atespace="team-a", time_to_live=1e-6)
    assert one_us.create_time is not None and one_us.expire_time is not None
    assert one_us.expire_time - one_us.create_time == timedelta(microseconds=1)
    assert fakes.environments.last_create_snapshot_request.time_to_live.nanos == 1000
    await client.set_snapshot_time_to_live("one-us", 1e-6, atespace="team-a")
    assert fakes.environments.last_set_snapshot_ttl_request.time_to_live.nanos == 1000
    with pytest.raises(InvalidArgumentError):
        await client.create_snapshot("neg-us", "src", atespace="team-a", time_to_live=-1e-6)
    with pytest.raises(InvalidArgumentError):
        await client.set_snapshot_time_to_live("one-us", -1e-6, atespace="team-a")
    with pytest.raises(InvalidArgumentError):
        await client.fork(
            "src", 1, atespace="team-a", snapshot_id="neg-us", snapshot_time_to_live=-1e-6
        )

    # Negative durations and invalid fork combinations reach the server as InvalidArgumentError.
    with pytest.raises(InvalidArgumentError):
        await client.create_snapshot("neg", "src", atespace="team-a", time_to_live=-5)
    with pytest.raises(InvalidArgumentError):
        await client.set_snapshot_time_to_live("plain", timedelta(seconds=-1), atespace="team-a")
    with pytest.raises(InvalidArgumentError):
        await client.fork(
            "src", 1, atespace="team-a", snapshot_id="neg", snapshot_time_to_live=-1
        )
    for ttl in (0, 60):
        with pytest.raises(InvalidArgumentError):
            await client.fork(
                count=1, atespace="team-a", source_snapshot="plain", snapshot_time_to_live=ttl
            )
        assert fakes.environments.last_fork_request.HasField("snapshot_time_to_live")
        with pytest.raises(InvalidArgumentError):
            await client.fork("src", 1, atespace="team-a", snapshot_time_to_live=ttl)
        assert fakes.environments.last_fork_request.HasField("snapshot_time_to_live")
        with pytest.raises(InvalidArgumentError):
            await client.fork(
                count=1,
                atespace="team-a",
                source_snapshot="plain",
                snapshot_id="both",
                snapshot_time_to_live=ttl,
            )
        assert fakes.environments.last_fork_request.HasField("snapshot_time_to_live")

    # Raw gRPC Duration checks on the fake: invalid nanos/signs and sub-microsecond preservation.
    for bad_dur in (
        Duration(seconds=0, nanos=1_000_000_000),
        Duration(seconds=0, nanos=-1_000_000_000),
        Duration(seconds=1, nanos=-1),
        Duration(seconds=-1, nanos=1),
    ):
        with pytest.raises(grpc.RpcError) as raw_exc:
            await client._environments.CreateSnapshot(
                env_pb2.CreateSnapshotRequest(
                    id="raw-bad",
                    atespace="team-a",
                    source_environment_id="src",
                    time_to_live=bad_dur,
                )
            )
        assert raw_exc.value.code() is grpc.StatusCode.INVALID_ARGUMENT
    raw_500 = await client._environments.CreateSnapshot(
        env_pb2.CreateSnapshotRequest(
            id="raw-500ns",
            atespace="team-a",
            source_environment_id="src",
            time_to_live=Duration(seconds=0, nanos=500),
        )
    )
    assert raw_500.snapshot.HasField("expire_time")
    assert (
        raw_500.snapshot.expire_time.ToNanoseconds()
        - raw_500.snapshot.create_time.ToNanoseconds()
        == 500
    )
    raw_set = await client._environments.SetSnapshotTimeToLive(
        env_pb2.SetSnapshotTimeToLiveRequest(
            id="raw-500ns", atespace="team-a", time_to_live=Duration(seconds=0, nanos=500)
        )
    )
    assert raw_set.snapshot.HasField("expire_time")

    # Create with labels and TTL via Client.create_snapshot and Env.snapshot.
    snap_b = await client.create_snapshot(
        "snap-b",
        "src",
        atespace="team-a",
        time_to_live=timedelta(minutes=30),
        labels={"run": "r1", "empty": "", "note": "a,b=c"},
        timeout=15,
    )
    assert snap_b.labels == {"run": "r1", "empty": "", "note": "a,b=c"}
    assert snap_b.create_time is not None and snap_b.expire_time is not None
    assert snap_b.expire_time - snap_b.create_time == timedelta(minutes=30)

    snap_a = await src.snapshot(
        "snap-a", time_to_live=120.5, labels={"run": "r1"}, timeout=10
    )
    assert snap_a.labels == {"run": "r1"}
    assert snap_a.create_time is not None and snap_a.expire_time is not None
    assert snap_a.expire_time - snap_a.create_time == timedelta(seconds=120.5)

    # Seed labeled fork-*, golden, and published snapshots; verify selector paging.
    fakes.environments.snapshots[("team-a", "fork-labeled")] = env_pb2.Snapshot(
        id="fork-labeled",
        atespace="team-a",
        status=env_pb2.SNAPSHOT_STATUS_READY,
        origin=env_pb2.SNAPSHOT_ORIGIN_FORK,
        labels={"run": "r1"},
    )
    fakes.environments.snapshots[("team-a", "pub-1")] = env_pb2.Snapshot(
        id="pub-1", atespace="team-a", labels={"run": "r1"}
    )
    fakes.environments.published_snapshots.add(("team-a", "pub-1"))
    fakes.environments.snapshots[("team-a", "golden-1")] = env_pb2.Snapshot(
        id="golden-1", atespace="team-a", labels={"run": "r1"}
    )
    fakes.environments.golden_snapshots.add(("team-a", "golden-1"))

    p1 = await client.list_snapshots(
        atespace="team-a", label_selector={"run": "r1"}, page_size=1
    )
    # fork-labeled is skipped before slicing; golden-1 and pub-1 are taken and omitted.
    assert [s.id for s in p1.snapshots] == []
    assert p1.next_page_token == "golden-1"
    assert dict(fakes.environments.last_list_snapshots_request.label_selector) == {"run": "r1"}

    p2 = await client.list_snapshots(
        atespace="team-a", label_selector={"run": "r1"}, page_size=1, page_token=p1.next_page_token
    )
    assert [s.id for s in p2.snapshots] == []
    assert p2.next_page_token == "pub-1"

    seen: list[str] = []
    token = p2.next_page_token
    while token:
        p = await client.list_snapshots(
            atespace="team-a", label_selector={"run": "r1"}, page_size=1, page_token=token
        )
        seen.extend(s.id for s in p.snapshots)
        token = p.next_page_token
    assert seen == ["snap-a", "snap-b"]

    with_fork = await client.list_snapshots(
        atespace="team-a", label_selector={"run": "r1"}, include_internal=True
    )
    assert [s.id for s in with_fork.snapshots] == ["fork-labeled", "snap-a", "snap-b"]

    empty_only = await client.list_snapshots(
        atespace="team-a", label_selector={"run": "r1", "empty": ""}
    )
    assert [s.id for s in empty_only.snapshots] == ["snap-b"]

    with pytest.raises(InvalidArgumentError):
        await client.list_snapshots(
            atespace="team-a", label_selector={"run": "r1"}, page_token="Bad_Token"
        )

    # SetSnapshotTimeToLive sets, clears with 0 and None, keeps labels, and forwards timeout.
    before = datetime.now(timezone.utc)
    updated = await client.set_snapshot_time_to_live(
        "snap-a", timedelta(hours=2), atespace="team-a", timeout=20
    )
    assert updated.expire_time is not None and updated.expire_time >= before + timedelta(hours=2)
    assert updated.labels == {"run": "r1"}
    assert fakes.environments.snapshot_deadlines[-1] is not None

    for clear_val in (0, None):
        cleared = await client.set_snapshot_time_to_live("snap-a", clear_val, atespace="team-a")
        assert cleared.expire_time is None
        assert cleared.labels == {"run": "r1"}
        assert fakes.environments.last_set_snapshot_ttl_request.time_to_live.ToTimedelta() == timedelta(0)

    # Fork and fork_with_snapshot on Client and Env with snapshot_time_to_live.
    await client.fork(
        "src", 1, atespace="team-a", id_prefix="cf", snapshot_id="cf-snap",
        snapshot_time_to_live=300,
    )
    res = await client.fork_with_snapshot(
        "src", 1, atespace="team-a", id_prefix="cw", snapshot_id="cw-snap",
        snapshot_time_to_live=timedelta(minutes=10),
    )
    assert res.source_tag == "cw-snap"
    await src.fork(1, id_prefix="ef", snapshot_id="ef-snap", snapshot_time_to_live=600)
    eres = await src.fork_with_snapshot(
        1, id_prefix="ew", snapshot_id="ew-snap", snapshot_time_to_live=timedelta(minutes=15)
    )
    assert eres.source_tag == "ew-snap"
    for sid, want in (
        ("cf-snap", timedelta(seconds=300)),
        ("cw-snap", timedelta(minutes=10)),
        ("ef-snap", timedelta(seconds=600)),
        ("ew-snap", timedelta(minutes=15)),
    ):
        info = await client.get_snapshot(sid, atespace="team-a")
        assert info.create_time is not None and info.expire_time is not None
        assert info.expire_time - info.create_time == want

    # Error mapping: missing, golden, published, deleting, and UNIMPLEMENTED.
    with pytest.raises(NotFoundError):
        await client.set_snapshot_time_to_live("missing", 60, atespace="team-a")
    with pytest.raises(FailedPreconditionError, match="deadline"):
        await client.set_snapshot_time_to_live("golden-1", 60, atespace="team-a")
    with pytest.raises(FailedPreconditionError, match="deadline"):
        await client.set_snapshot_time_to_live("pub-1", 60, atespace="team-a")
    fakes.environments.snapshots[("team-a", "snap-b")].status = env_pb2.SNAPSHOT_STATUS_DELETING
    with pytest.raises(FailedPreconditionError):
        await client.set_snapshot_time_to_live("snap-b", 60, atespace="team-a")

    fakes.environments.snapshot_fail = (grpc.StatusCode.UNIMPLEMENTED, "old server")
    with pytest.raises(RpcError) as exc:
        await client.set_snapshot_time_to_live("snap-a", 60, atespace="team-a")
    assert exc.value.code is grpc.StatusCode.UNIMPLEMENTED


async def test_sn17_python_snapshot_ttl_spans(fake_stack, spans, monkeypatch):
    """SN-17: set_snapshot_time_to_live emits RPC span attributes and omits empty atespace."""
    monkeypatch.setattr(tracing, "_RPC_SEMCONV_MODE", tracing._SEMCONV_NEW)
    client, fakes = fake_stack
    fakes.environments.environment_store = True
    client.tracer = tracing.tracer_from_config(TracerConfig(enable_tracing=True))

    await client.create("src", atespace="t-space")
    await client.create_snapshot("snap-1", "src", atespace="t-space")
    spans.clear()
    await client.set_snapshot_time_to_live("snap-1", 60, atespace="t-space")
    finished = spans.get_finished_spans()
    assert len(finished) == 1
    assert finished[0].name == "ate_env_client.set_snapshot_time_to_live"
    attrs = dict(finished[0].attributes)
    assert attrs["ate.atespace"] == "t-space"
    assert "ate.actor.name" not in attrs
    expected_rpc = tracing.rpc_attrs(
        "ateenv.v1alpha.EnvironmentService", "SetSnapshotTimeToLive", client._target
    )
    for k, v in expected_rpc.items():
        assert attrs[k] == v

    await client.create("def-src")
    await client.create_snapshot("def-snap", "def-src")
    spans.clear()
    await client.set_snapshot_time_to_live("def-snap", 0, atespace="")
    empty_attrs = dict(spans.get_finished_spans()[-1].attributes)
    assert "ate.atespace" not in empty_attrs
