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

from __future__ import annotations

import collections
import dataclasses
import threading
import time
import uuid
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

import grpc

from .._preflight_checks import PullTarget
from ..client import DEFAULT_ATESPACE, _snapshot_ttl_timedelta
from ..config import (
    _DNS1123_LABEL,
    _MAX_LABEL_KEY_BYTES,
    _MAX_LABEL_VALUE_BYTES,
    _MAX_SERVER_LABELS,
    FLEET_OWNER_LABEL,
    FLEET_RUN_ID_LABEL,
    validate_time_to_live_s,
)
from ..errors import (
    FailedPreconditionError,
    InvalidArgumentError,
    NotFoundError,
    PreflightError,
    RpcError,
    SandboxStartError,
)
from ..telemetry import metrics
from ..telemetry.trace_recorder import current_slot_wait_s, is_measure_mode
from ..types import (
    EgressPolicy,
    EnvironmentSpec,
    EnvironmentStatus,
    PreflightCheck,
    RawSandboxInstance,
    SnapshotInfo,
    SnapshotOrigin,
    SnapshotPage,
    SnapshotStatus,
    TeardownReport,
    Template,
    _egress_policy_key,
)
from .base import (
    _SNAPSHOT_POOL_TAG,
    BackendDriver,
    _validate_source_snapshot,
    record_reap_targets,
    settle_reap_targets,
)

_MAX_INT64 = (1 << 63) - 1
_MAX_FORK_COUNT = 64


def _copy_snapshot(info: SnapshotInfo) -> SnapshotInfo:
    return dataclasses.replace(info, labels=dict(info.labels))


def _is_snapshot_pool_key(key: Any) -> bool:
    return isinstance(key, tuple) and len(key) == 3 and key[0] is _SNAPSHOT_POOL_TAG


def _validate_mock_labels(
    field_name: str, labels: Mapping[str, str] | None
) -> dict[str, str]:
    if labels is None:
        return {}
    if not isinstance(labels, Mapping):
        raise InvalidArgumentError(
            f"{field_name} must be a mapping, got {type(labels).__name__}"
        )
    if len(labels) > _MAX_SERVER_LABELS:
        raise InvalidArgumentError(
            f"{field_name} has {len(labels)} entries; at most {_MAX_SERVER_LABELS} are allowed"
        )
    out: dict[str, str] = {}
    for key, value in labels.items():
        if not isinstance(key, str) or not key:
            raise InvalidArgumentError(f"{field_name} key must be a non-empty str")
        try:
            key_bytes = key.encode("utf-8")
        except UnicodeEncodeError as e:
            raise InvalidArgumentError(f"{field_name} key must be valid UTF-8: {e}") from e
        if len(key_bytes) > _MAX_LABEL_KEY_BYTES or any(
            b < 0x20 or b > 0x7E for b in key_bytes
        ):
            raise InvalidArgumentError(
                f"{field_name} key {key!r} must be 1..{_MAX_LABEL_KEY_BYTES} printable ASCII bytes"
            )
        if not isinstance(value, str):
            raise InvalidArgumentError(f"{field_name}[{key!r}] value must be a str")
        try:
            val_bytes = value.encode("utf-8")
        except UnicodeEncodeError as e:
            raise InvalidArgumentError(
                f"{field_name}[{key!r}] value must be valid UTF-8: {e}"
            ) from e
        if len(val_bytes) > _MAX_LABEL_VALUE_BYTES:
            raise InvalidArgumentError(
                f"{field_name}[{key!r}] exceeds {_MAX_LABEL_VALUE_BYTES} UTF-8 bytes"
            )
        out[key] = value
    return out


def _validate_mock_ttl_delta(field_name: str, delta: timedelta) -> int:
    ttl_ns = (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000
    if ttl_ns < 0:
        raise InvalidArgumentError(f"{field_name} {delta} is negative")
    if ttl_ns > _MAX_INT64:
        raise InvalidArgumentError(f"{field_name} exceeds maximum duration")
    return ttl_ns


def _validate_new_mock_snapshot_id(field_name: str, name: Any) -> None:
    if not isinstance(name, str) or not name or not _DNS1123_LABEL.fullmatch(name):
        raise InvalidArgumentError(f"{field_name} must be a DNS label")
    if name.startswith("fork-"):
        raise InvalidArgumentError(f'{field_name} "{name}" uses the reserved fork- prefix')


class MockBackendDriver(BackendDriver):
    """In-memory mock backend driver for hermetic unit testing and PoC simulation."""

    backend_name = "mock"

    def __init__(
        self,
        fail_preflight: bool = False,
        fail_acquire: bool = False,
        *,
        time_to_live_s: float | None = None,
        fail_pull: bool = False,
        atespace: str = DEFAULT_ATESPACE,
    ):
        self.fail_preflight = fail_preflight
        self.fail_acquire = fail_acquire
        self.fail_pull = fail_pull
        self.atespace = atespace
        self._time_to_live_s = validate_time_to_live_s(time_to_live_s, allow_none=True)
        self._lock = threading.RLock()
        self.templates: dict[str, EnvironmentSpec] = {}
        # Keyed by template, (template, image), (template, image, policy key),
        # or (_SNAPSHOT_POOL_TAG, source_snapshot, policy key).
        self.warm_pools: dict[Any, int] = collections.defaultdict(int)
        self.warm_pool_labels: dict[Any, dict[str, str]] = {}
        self.warm_pool_ttls: dict[Any, float] = {}
        self.instances: dict[str, RawSandboxInstance] = {}
        self.reaped_runs: set[str] = set()
        # run id -> the instances its reaps targeted and no verify has read as
        # gone (verify_teardown), for the last REAP_TARGET_RUNS runs.
        self.reap_targets: dict[str, list[str]] = {}
        self._environment_labels: dict[str, str] | None = None
        # Per-sandbox liveness override ("lost" or "replaced"), set by lose() / replace() (FL-96).
        self._liveness: dict[str, str] = {}
        # In-memory snapshot store and borrower tracking (FL-80 to FL-84, FL-86).
        self.snapshots: dict[str, SnapshotInfo] = {}
        self.snapshot_borrowers: dict[str, set[str]] = {}
        self._snapshot_warm_borrowers: dict[Any, list[str]] = {}
        self._pooled_snapshot_instances: set[str] = set()
        self._fork_tag_seq = 0
        self._fork_id_seq = 0

    def check_labels(self) -> None:
        return None

    def configure_labels(self, run_id: str, owner: str, labels: Mapping[str, str]) -> None:
        self._environment_labels = {
            **labels,
            FLEET_RUN_ID_LABEL: run_id,
            FLEET_OWNER_LABEL: owner,
        }

    @property
    def time_to_live_s(self) -> float | None:
        return self._time_to_live_s

    def check_time_to_live(self) -> None:
        return None

    def configure_time_to_live(self, time_to_live_s: float) -> None:
        validated = validate_time_to_live_s(time_to_live_s, allow_none=False)
        if self._time_to_live_s == validated:
            return
        if self.instances or any(v > 0 for v in self.warm_pools.values()):
            if self._time_to_live_s is None:
                raise PreflightError(
                    "Cannot enable time_to_live on a MockBackendDriver that already "
                    "owns environments created without a TTL; configure time_to_live_s before "
                    "creating or warming environments, or use a dedicated driver."
                )
            raise PreflightError(
                f"Cannot change time_to_live_s from {self._time_to_live_s:g}s to {validated:g}s "
                "on a MockBackendDriver that already owns live or pooled environments; "
                "use a dedicated driver per TTL."
            )
        self._time_to_live_s = validated

    def preflight_checks(self, images: Sequence[str]) -> list[PreflightCheck]:
        """The mock serves every image and has room: each check is ok."""
        checks = [PreflightCheck(f"image:{image}", "ok", "mock") for image in images]
        return [*checks, PreflightCheck("placement", "ok", "mock")]

    def preflight_pull_checks(self, targets: Sequence[PullTarget]) -> list[PreflightCheck]:
        """Optional pull-check hook for ``preflight_report(check_pull=True)`` (FL-108)."""
        if self.fail_pull:
            return [
                PreflightCheck(t.name, "failed", f"mock pull check failed for {t.image}")
                for t in targets
            ]
        return [
            PreflightCheck(
                t.name,
                "ok",
                f"mock probed {t.image} (note: an already-cached digest on the node skips the registry)",
            )
            for t in targets
        ]

    def preflight(self) -> None:
        if self.fail_preflight:
            raise RuntimeError("Mock preflight failed: cluster unreachable")

    def ensure_template(self, env: EnvironmentSpec) -> str:
        tid = env.template_key()
        self.templates[tid] = env
        return tid

    def warm_pool(
        self,
        template_id: str,
        replicas: int,
        wait: bool = True,
        run_id: str | None = None,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
        source_snapshot: str | None = None,
    ) -> None:
        self._set_pool(
            template_id, rootfs_image, replicas, egress_policy, source_snapshot=source_snapshot
        )

    def resize_pool(
        self,
        template_id: str,
        replicas: int,
        wait: bool = True,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
        source_snapshot: str | None = None,
    ) -> None:
        self._set_pool(
            template_id, rootfs_image, replicas, egress_policy, source_snapshot=source_snapshot
        )

    @staticmethod
    def _key(
        template_id: str,
        rootfs_image: str | None,
        egress_policy: EgressPolicy | None,
        source_snapshot: str | None = None,
    ) -> Any:
        policy_key = _egress_policy_key(egress_policy)
        if source_snapshot is not None:
            return (_SNAPSHOT_POOL_TAG, source_snapshot, policy_key)
        if policy_key is not None:
            return (template_id, rootfs_image, policy_key)
        return template_id if rootfs_image is None else (template_id, rootfs_image)

    def _drop_snapshot_borrower_locked(self, env_id: str) -> None:
        for borrowers in self.snapshot_borrowers.values():
            borrowers.discard(env_id)

    def _evict_snapshot_warm_slot_locked(self, slot_id: str) -> None:
        if not slot_id:
            return
        self._drop_snapshot_borrower_locked(slot_id)
        if slot_id in self._pooled_snapshot_instances:
            self._pooled_snapshot_instances.discard(slot_id)
            self.instances.pop(slot_id, None)
            self._liveness.pop(slot_id, None)

    def _resolve_ready_snapshot_locked(self, name: str) -> SnapshotInfo:
        if not _DNS1123_LABEL.fullmatch(name):
            raise InvalidArgumentError(f"source_snapshot {name!r} is not a DNS label")
        snap = self.snapshots.get(name)
        if snap is None:
            raise NotFoundError(f'snapshot "{name}" not found')
        if snap.status != SnapshotStatus.READY:
            raise FailedPreconditionError(
                f'snapshot "{name}" is not ready (status {snap.status.name})'
            )
        return snap

    def _set_pool(
        self,
        template_id: str,
        rootfs_image: str | None,
        replicas: int,
        egress_policy: EgressPolicy | None = None,
        *,
        source_snapshot: str | None = None,
    ) -> None:
        """Set the pool's size and move the observer's warm count by the
        delta, up or down, so the gauge and the run report follow a shrink."""
        _validate_source_snapshot(source_snapshot)
        if source_snapshot is not None:
            replicas = max(0, replicas)
        key = self._key(template_id, rootfs_image, egress_policy, source_snapshot=source_snapshot)
        with self._lock:
            delta = replicas - self.warm_pools.get(key, 0)
            if source_snapshot is not None:
                if delta > 0:
                    try:
                        self._resolve_ready_snapshot_locked(source_snapshot)
                    except (InvalidArgumentError, NotFoundError, FailedPreconditionError) as e:
                        raise SandboxStartError(
                            f"Snapshot '{source_snapshot}' invalid or does not exist: {e}"
                        ) from e
                    warm_ids = self._snapshot_warm_borrowers.setdefault(key, [])
                    borrowers = self.snapshot_borrowers.setdefault(source_snapshot, set())
                    for _ in range(delta):
                        warm_id = f"mock-warm-{uuid.uuid4().hex[:10]}"
                        warm_ids.append(warm_id)
                        borrowers.add(warm_id)
                elif delta < 0:
                    warm_ids = self._snapshot_warm_borrowers.get(key, [])
                    for _ in range(-delta):
                        if not warm_ids:
                            break
                        warm_id = warm_ids.pop()
                        self._evict_snapshot_warm_slot_locked(warm_id)
                    if replicas <= 0:
                        self._snapshot_warm_borrowers.pop(key, None)
            if replicas > 0 and self._time_to_live_s is not None:
                self.warm_pool_ttls[key] = self._time_to_live_s
            elif replicas <= 0:
                self.warm_pool_ttls.pop(key, None)
            if isinstance(key, tuple) and len(key) == 3:
                self.warm_pools[key] = replicas
                if replicas > 0 and self._environment_labels is not None:
                    self.warm_pool_labels[key] = dict(self._environment_labels)
                elif replicas <= 0:
                    self.warm_pool_labels.pop(key, None)
            else:
                self.warm_pools[template_id] = replicas
                if replicas > 0 and self._environment_labels is not None:
                    self.warm_pool_labels[template_id] = dict(self._environment_labels)
                elif replicas <= 0:
                    self.warm_pool_labels.pop(template_id, None)
                if rootfs_image is not None:
                    self.warm_pools[(template_id, rootfs_image)] = replicas
                    if replicas > 0 and self._environment_labels is not None:
                        self.warm_pool_labels[(template_id, rootfs_image)] = dict(
                            self._environment_labels
                        )
                    elif replicas <= 0:
                        self.warm_pool_labels.pop((template_id, rootfs_image), None)
        if delta > 0:
            self._observe("warm_add", delta)
        elif delta < 0:
            self._observe("warm_remove", -delta)

    def unwarm_pool(
        self,
        template_id: str,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
        source_snapshot: str | None = None,
    ) -> None:
        _validate_source_snapshot(source_snapshot)
        key = self._key(template_id, rootfs_image, egress_policy, source_snapshot=source_snapshot)
        with self._lock:
            removed = self.warm_pools.get(key, 0)
            self.warm_pool_ttls.pop(key, None)
            for warm_id in self._snapshot_warm_borrowers.pop(key, ()):
                self._evict_snapshot_warm_slot_locked(warm_id)
            if isinstance(key, tuple) and len(key) == 3:
                self.warm_pools.pop(key, None)
                self.warm_pool_labels.pop(key, None)
            else:
                self.warm_pools[template_id] = 0
                self.warm_pool_labels.pop(template_id, None)
                if rootfs_image is not None:
                    self.warm_pools.pop((template_id, rootfs_image), None)
                    self.warm_pool_labels.pop((template_id, rootfs_image), None)
        self._observe("warm_remove", removed)

    def pool_size(
        self,
        template_id: str,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
        source_snapshot: str | None = None,
    ) -> int | None:
        _validate_source_snapshot(source_snapshot)
        key = self._key(template_id, rootfs_image, egress_policy, source_snapshot=source_snapshot)
        with self._lock:
            return self.warm_pools.get(key, 0)

    def acquire(
        self,
        template_id: str,
        run_id: str,
        timeout_s: float = 180.0,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
        source_snapshot: str | None = None,
    ) -> RawSandboxInstance:
        _validate_source_snapshot(source_snapshot)
        start = time.monotonic()
        slot_wait_s = current_slot_wait_s.get() or 0.0
        if self.fail_acquire:
            self._observe("claim", "error")
            metrics.observe_subphase("slot_wait", slot_wait_s, status="error", source="mock")
            metrics.observe_subphase(
                "wire_claim", time.monotonic() - start, status="error", source="mock"
            )
            if is_measure_mode():
                metrics.observe("acquire", time.monotonic() - start, status="error")
            raise SandboxStartError("Mock acquire failed: capacity exhausted")

        warm_removed = False
        snap_err: Exception | None = None
        with self._lock:
            if source_snapshot is not None:
                key = self._key("", None, egress_policy, source_snapshot=source_snapshot)
                warm_count = self.warm_pools.get(key, 0)
                if warm_count > 0:
                    self.warm_pools[key] = warm_count - 1
                    warm_removed = True
                    warm_ids = self._snapshot_warm_borrowers.get(key)
                    popped = warm_ids.pop() if warm_ids else ""
                    add_borrower = bool(popped) and popped in self.snapshot_borrowers.get(
                        source_snapshot, ()
                    )
                    self._evict_snapshot_warm_slot_locked(popped)
                    claim_source = "warm_pool"
                    recyclable = True
                    snap = self.snapshots.get(source_snapshot)
                    tmpl_name = snap.template.name if snap and snap.template else "default-template"
                else:
                    try:
                        snap = self._resolve_ready_snapshot_locked(source_snapshot)
                    except (InvalidArgumentError, NotFoundError, FailedPreconditionError) as e:
                        snap_err = e
                    else:
                        claim_source = "mock"
                        recyclable = False
                        tmpl_name = snap.template.name if snap.template else "default-template"
                        add_borrower = True
                if snap_err is None:
                    inst_id = f"mock-sb-{uuid.uuid4().hex[:8]}"
                    metadata: dict[str, Any] = {
                        "created_at": time.time(),
                        "template": tmpl_name,
                        "claim_source": claim_source,
                        "source_snapshot": source_snapshot,
                        "recyclable": recyclable,
                    }
                    if self._environment_labels is not None:
                        metadata["labels"] = dict(self._environment_labels)
                    if self._time_to_live_s is not None:
                        metadata["time_to_live_s"] = self._time_to_live_s
                    inst = RawSandboxInstance(
                        instance_id=inst_id,
                        endpoint=f"http://127.0.0.1:8000/{inst_id}",
                        template_id="",
                        run_id=run_id,
                        metadata=metadata,
                        rootfs_image=None,
                        egress_policy=egress_policy,
                        source_snapshot=source_snapshot,
                    )
                    self.instances[inst_id] = inst
                    if add_borrower:
                        self.snapshot_borrowers.setdefault(source_snapshot, set()).add(inst_id)
            else:
                if _egress_policy_key(egress_policy) is not None:
                    warm_count = self.warm_pools.get(
                        self._key(template_id, rootfs_image, egress_policy), 0
                    )
                else:
                    warm_count = self.warm_pools.get(
                        (template_id, rootfs_image) if rootfs_image is not None else template_id,
                        self.warm_pools.get(template_id, 0),
                    )
                claim_source = "warm_pool" if warm_count > 0 else "mock"
                inst_id = f"mock-sb-{uuid.uuid4().hex[:8]}"
                metadata = {
                    "created_at": time.time(),
                    "template": template_id,
                    "claim_source": claim_source,
                }
                if rootfs_image is not None:
                    metadata["rootfs_image"] = rootfs_image
                if self._environment_labels is not None:
                    metadata["labels"] = dict(self._environment_labels)
                if self._time_to_live_s is not None:
                    metadata["time_to_live_s"] = self._time_to_live_s
                inst = RawSandboxInstance(
                    instance_id=inst_id,
                    endpoint=f"http://127.0.0.1:8000/{inst_id}",
                    template_id=template_id,
                    run_id=run_id,
                    metadata=metadata,
                    rootfs_image=rootfs_image,
                    egress_policy=egress_policy,
                )
                self.instances[inst_id] = inst
        if snap_err is not None:
            self._observe("claim", "error")
            metrics.observe_subphase("slot_wait", slot_wait_s, status="error", source="mock")
            metrics.observe_subphase(
                "wire_claim", time.monotonic() - start, status="error", source="mock"
            )
            if is_measure_mode():
                metrics.observe("acquire", time.monotonic() - start, status="error")
            raise SandboxStartError(
                f"Snapshot '{source_snapshot}' invalid or does not exist: {snap_err}"
            ) from snap_err
        if warm_removed:
            self._observe("warm_remove", 1)
        self._observe("claim", "ok")
        dur = time.monotonic() - start
        metrics.observe_subphase("slot_wait", slot_wait_s, status="ok", source=claim_source)
        metrics.observe_subphase("wire_claim", dur, status="ok", source=claim_source)
        if is_measure_mode():
            metrics.observe("acquire", dur, status="ok")
        return inst

    def _store_snapshot_locked(
        self,
        name: str,
        source: RawSandboxInstance,
        origin: SnapshotOrigin,
        *,
        ttl_delta: timedelta | None = None,
        labels: dict[str, str] | None = None,
    ) -> SnapshotInfo:
        now = datetime.now(timezone.utc)
        expire_time: datetime | None = None
        if ttl_delta is not None and ttl_delta > timedelta(0):
            try:
                expire_time = now + ttl_delta
            except OverflowError as e:
                raise InvalidArgumentError("snapshot deadline is out of range") from e
        tmpl_name = str(source.metadata.get("template") or source.template_id or "default-template")
        info = SnapshotInfo(
            id=name,
            atespace=self.atespace,
            source_environment_id=source.instance_id,
            template=Template(name=tmpl_name, atespace=self.atespace),
            template_uid=f"uid-{tmpl_name}",
            status=SnapshotStatus.READY,
            origin=origin,
            create_time=now,
            expire_time=expire_time,
            labels=dict(labels or {}),
        )
        self.snapshots[name] = info
        self.snapshot_borrowers[name] = set()
        return info

    def create_snapshot(
        self,
        name: str,
        source_environment_id: str,
        *,
        time_to_live: float | timedelta | None = None,
        labels: Mapping[str, str] | None = None,
    ) -> SnapshotInfo:
        """Save ``source_environment_id`` as an in-memory snapshot (FL-80, FL-83)."""
        if (
            not isinstance(source_environment_id, str)
            or not source_environment_id
            or not _DNS1123_LABEL.fullmatch(source_environment_id)
        ):
            raise InvalidArgumentError("source_environment_id must be a DNS label")
        ttl_delta: timedelta | None = None
        if time_to_live is not None:
            ttl_delta = _snapshot_ttl_timedelta("time_to_live", time_to_live)
            _validate_mock_ttl_delta("time_to_live", ttl_delta)
        copied_labels = _validate_mock_labels("labels", labels)
        _validate_new_mock_snapshot_id("id", name)
        with self._lock:
            if name in self.snapshots:
                raise RpcError(
                    f'snapshot "{name}" already exists', grpc.StatusCode.ALREADY_EXISTS
                )
            source = self.instances.get(source_environment_id)
            if source is None:
                raise NotFoundError(f'environment "{source_environment_id}" not found')
            info = self._store_snapshot_locked(
                name,
                source,
                SnapshotOrigin.USER,
                ttl_delta=ttl_delta,
                labels=copied_labels,
            )
            self._drop_snapshot_borrower_locked(source_environment_id)
            return _copy_snapshot(info)

    def list_snapshots(
        self,
        *,
        label_selector: Mapping[str, str] | None = None,
        include_internal: bool = False,
        page_size: int = 0,
        page_token: str = "",
    ) -> SnapshotPage:
        """Return one page of in-memory snapshots (FL-83)."""
        if isinstance(page_size, bool) or not isinstance(page_size, int):
            raise InvalidArgumentError(
                f"page_size must be an int, got {type(page_size).__name__}"
            )
        if page_size < 0:
            raise InvalidArgumentError(f"page_size {page_size} is negative")
        if not isinstance(page_token, str):
            raise InvalidArgumentError(
                f"page_token must be a str, got {type(page_token).__name__}"
            )
        selector = _validate_mock_labels("label_selector", label_selector)
        limit = min(page_size or 100, 1000)
        with self._lock:
            if selector:
                if page_token and not _DNS1123_LABEL.fullmatch(page_token):
                    raise InvalidArgumentError(
                        f"page_token {page_token!r} is not a valid snapshot id"
                    )
                matched = sorted(
                    sid
                    for sid, snap in self.snapshots.items()
                    if (include_internal or not sid.startswith("fork-"))
                    and all(k in snap.labels and snap.labels[k] == v for k, v in selector.items())
                )
                if page_token:
                    matched = [sid for sid in matched if sid > page_token]
                page_ids = matched[:limit]
                next_token = page_ids[-1] if len(matched) > limit else ""
                return SnapshotPage(
                    snapshots=tuple(_copy_snapshot(self.snapshots[sid]) for sid in page_ids),
                    next_page_token=next_token,
                )
            ids = sorted(self.snapshots)
            start = 0
            if page_token:
                if (
                    len(page_token) > 20
                    or not page_token.isascii()
                    or not page_token.isdigit()
                    or int(page_token) > len(ids)
                ):
                    raise InvalidArgumentError("invalid page_token")
                start = int(page_token)
            end = start + limit
            kept = tuple(
                _copy_snapshot(self.snapshots[sid])
                for sid in ids[start:end]
                if include_internal or not sid.startswith("fork-")
            )
            return SnapshotPage(
                snapshots=kept,
                next_page_token=str(end) if end < len(ids) else "",
            )

    def delete_snapshot(self, name: str, *, force: bool = False) -> None:
        """Delete an in-memory snapshot with borrower checking (FL-83)."""
        if not isinstance(name, str) or not name or not _DNS1123_LABEL.fullmatch(name):
            raise InvalidArgumentError("id must be a DNS label")
        with self._lock:
            if name not in self.snapshots:
                raise NotFoundError(f'snapshot "{name}" not found')
            if not force:
                borrowers = sorted(self.snapshot_borrowers.get(name, ()))
                if borrowers:
                    raise FailedPreconditionError(
                        f'snapshot "{name}" is still borrowed by {", ".join(borrowers)}'
                    )
            del self.snapshots[name]
            self.snapshot_borrowers.pop(name, None)

    def fork(
        self,
        run_id: str,
        count: int = 0,
        *,
        source_environment_id: str | None = None,
        source_snapshot: str | None = None,
        ids: Sequence[str] | None = None,
        id_prefix: str | None = None,
        snapshot_id: str | None = None,
        snapshot_time_to_live: float | timedelta | None = None,
        worker_selector: Mapping[str, str] | None = None,
    ) -> tuple[list[RawSandboxInstance], str]:
        """Fork an in-memory environment or snapshot (FL-82, FL-83)."""
        try:
            for field_name, raw_val in (
                ("source_environment_id", source_environment_id),
                ("source_snapshot", source_snapshot),
                ("snapshot_id", snapshot_id),
                ("id_prefix", id_prefix),
            ):
                if raw_val is not None and not isinstance(raw_val, str):
                    raise InvalidArgumentError(
                        f"{field_name} must be a str or None, got {type(raw_val).__name__}"
                    )
            selector_input: dict[str, str] = {}
            if worker_selector is not None:
                if not isinstance(worker_selector, Mapping):
                    raise InvalidArgumentError(
                        "worker_selector must be a mapping or None, "
                        f"got {type(worker_selector).__name__}"
                    )
                selector_input = dict(worker_selector)
                if not all(
                    isinstance(k, str) and isinstance(v, str)
                    for k, v in selector_input.items()
                ):
                    raise InvalidArgumentError(
                        "worker_selector must map string keys to string values"
                    )
            src_id = source_environment_id or ""
            src_snap = source_snapshot or ""
            snap_id = snapshot_id or ""
            prefix = id_prefix or ""
            ttl_delta: timedelta | None = None
            has_snap_ttl = False
            if snapshot_time_to_live is not None:
                ttl_delta = _snapshot_ttl_timedelta(
                    "snapshot_time_to_live", snapshot_time_to_live
                )
                has_snap_ttl = ttl_delta != timedelta(0) or bool(src_snap) or not snap_id
            if not src_id and not src_snap:
                raise InvalidArgumentError("id or source_snapshot is required")
            if src_id and src_snap:
                raise InvalidArgumentError("id and source_snapshot are exclusive")
            if src_snap and snap_id:
                raise InvalidArgumentError("source_snapshot and snapshot_id are exclusive")
            if src_snap and has_snap_ttl:
                raise InvalidArgumentError(
                    "source_snapshot and snapshot_time_to_live are exclusive"
                )
            if not snap_id and has_snap_ttl:
                raise InvalidArgumentError("snapshot_time_to_live requires snapshot_id")
            if src_snap and not _DNS1123_LABEL.fullmatch(src_snap):
                raise InvalidArgumentError(f"source_snapshot {src_snap!r} is not a DNS label")
            if snap_id and not _DNS1123_LABEL.fullmatch(src_id):
                raise InvalidArgumentError("id must be a DNS label")
            if has_snap_ttl and ttl_delta is not None:
                _validate_mock_ttl_delta("snapshot_time_to_live", ttl_delta)
            if isinstance(count, bool) or not isinstance(count, int):
                raise InvalidArgumentError(
                    f"count must be an int, got {type(count).__name__}"
                )
            if ids is not None and (
                isinstance(ids, (str, bytes, bytearray, memoryview))
                or not isinstance(ids, Sequence)
            ):
                raise InvalidArgumentError("ids must be a sequence of strings")
            id_list: list[str] = []
            if ids is not None:
                for cid in ids:
                    if not isinstance(cid, str):
                        raise InvalidArgumentError(
                            f"ids elements must be str, got {type(cid).__name__}"
                        )
                    id_list.append(cid)
            effective_count = count if count != 0 else len(id_list)
            if not 1 <= effective_count <= _MAX_FORK_COUNT:
                raise InvalidArgumentError(
                    f"count {count} is outside 1 to {_MAX_FORK_COUNT}"
                )
            if id_list and (
                prefix
                or len(id_list) != effective_count
                or len(set(id_list)) != effective_count
            ):
                raise InvalidArgumentError("bad ids")
            if snap_id:
                _validate_new_mock_snapshot_id("snapshot_id", snap_id)

            with self._lock:
                base = src_id or src_snap
                if len(base) > 50:
                    base = base[:50].rstrip("-")
                if id_list:
                    copy_ids = id_list
                elif prefix:
                    copy_ids = [f"{prefix}-{i}" for i in range(effective_count)]
                else:
                    self._fork_id_seq += 1
                    copy_ids = [
                        f"{base}-{self._fork_id_seq:06x}-{i}" for i in range(effective_count)
                    ]
                for cid in copy_ids:
                    if not _DNS1123_LABEL.fullmatch(cid):
                        raise InvalidArgumentError(f"copy id {cid!r} is not a DNS label")

                if src_snap:
                    snap = self._resolve_ready_snapshot_locked(src_snap)
                    if any(cid in self.instances for cid in copy_ids):
                        raise RpcError("a copy exists", grpc.StatusCode.ALREADY_EXISTS)
                    tmpl_name = snap.template.name if snap.template else "default-template"
                    selector = dict(selector_input)
                    copy_egress: EgressPolicy | None = None
                    source_tag = src_snap
                else:
                    if snap_id and snap_id in self.snapshots:
                        raise RpcError(
                            f'snapshot "{snap_id}" already exists', grpc.StatusCode.ALREADY_EXISTS
                        )
                    source = self.instances.get(src_id)
                    if source is None:
                        raise NotFoundError(f'environment "{src_id}" not found')
                    if any(cid in self.instances for cid in copy_ids):
                        raise RpcError("a copy exists", grpc.StatusCode.ALREADY_EXISTS)
                    tmpl_name = str(
                        source.metadata.get("template") or source.template_id or "default-template"
                    )
                    selector = (
                        dict(selector_input)
                        if selector_input
                        else dict(source.metadata.get("worker_selector", {}))
                    )
                    copy_egress = source.egress_policy
                    if snap_id:
                        source_tag = snap_id
                        self._store_snapshot_locked(
                            source_tag,
                            source,
                            SnapshotOrigin.USER,
                            ttl_delta=ttl_delta if has_snap_ttl else None,
                        )
                    else:
                        self._fork_tag_seq += 1
                        source_tag = f"fork-{self._fork_tag_seq:016x}"
                        self._store_snapshot_locked(source_tag, source, SnapshotOrigin.FORK)
                    self._drop_snapshot_borrower_locked(src_id)

                copies: list[RawSandboxInstance] = []
                borrowers = self.snapshot_borrowers.setdefault(source_tag, set())
                for cid in copy_ids:
                    inst = RawSandboxInstance(
                        instance_id=cid,
                        endpoint=f"http://127.0.0.1:8000/{cid}",
                        template_id="",
                        run_id=run_id,
                        metadata={
                            "created_at": time.time(),
                            "template": tmpl_name,
                            "claim_source": "direct",
                            "source_snapshot": source_tag,
                            "recyclable": False,
                            "worker_selector": dict(selector),
                        },
                        rootfs_image=None,
                        egress_policy=copy_egress,
                        source_snapshot=source_tag,
                    )
                    self.instances[cid] = inst
                    borrowers.add(cid)
                    copies.append(inst)
        except BaseException as e:
            self._observe("claim", metrics.status_of(e))
            raise
        for _ in copies:
            self._observe("claim", "ok")
        return copies, source_tag

    def lose(self, sandbox_id: str) -> None:
        """Mark a held mock sandbox lost (FL-96): is_alive is False and guest calls raise SandboxLostError('unreachable')."""
        with self._lock:
            if sandbox_id not in self.instances:
                raise KeyError(sandbox_id)
            self._liveness[sandbox_id] = "lost"

    def replace(self, sandbox_id: str) -> None:
        """Mark a held mock sandbox replaced (FL-96): guest calls succeed and is_alive is False."""
        with self._lock:
            if sandbox_id not in self.instances:
                raise KeyError(sandbox_id)
            self._liveness[sandbox_id] = "replaced"

    def release(self, instance_id: str, recycle: bool = False) -> None:
        start = time.monotonic()
        warm_added = False
        warm_removed = False
        with self._lock:
            inst = self.instances.get(instance_id)
            if inst is not None:
                can_recycle = recycle and bool(inst.metadata.get("recyclable", True))
                if not can_recycle:
                    del self.instances[instance_id]
                    self._liveness.pop(instance_id, None)
                    if instance_id in self._pooled_snapshot_instances:
                        self._pooled_snapshot_instances.discard(instance_id)
                        if inst.source_snapshot is not None:
                            key = (
                                _SNAPSHOT_POOL_TAG,
                                inst.source_snapshot,
                                inst.egress_policy_key,
                            )
                            warm_ids = self._snapshot_warm_borrowers.get(key)
                            if warm_ids and instance_id in warm_ids:
                                warm_ids.remove(instance_id)
                                if not warm_ids:
                                    self._snapshot_warm_borrowers.pop(key, None)
                                if self.warm_pools.get(key, 0) > 0:
                                    self.warm_pools[key] -= 1
                                    if self.warm_pools[key] == 0:
                                        self.warm_pool_labels.pop(key, None)
                                        self.warm_pool_ttls.pop(key, None)
                                    warm_removed = True
                    self._drop_snapshot_borrower_locked(instance_id)
                elif (
                    inst.source_snapshot is not None
                    and instance_id not in self._pooled_snapshot_instances
                ):
                    key = (_SNAPSHOT_POOL_TAG, inst.source_snapshot, inst.egress_policy_key)
                    self.warm_pools[key] = self.warm_pools.get(key, 0) + 1
                    self._snapshot_warm_borrowers.setdefault(key, []).append(instance_id)
                    self._pooled_snapshot_instances.add(instance_id)
                    self._drop_snapshot_borrower_locked(instance_id)
                    warm_added = True
        if warm_added:
            self._observe("warm_add", 1)
        elif warm_removed:
            self._observe("warm_remove", 1)
        if is_measure_mode():
            metrics.observe("release", time.monotonic() - start, status="ok")

    def reap(self, run_id: str) -> int:
        warm_removed = 0
        with self._lock:
            self.reaped_runs.add(run_id)
            to_del = [iid for iid, inst in self.instances.items() if inst.run_id == run_id]
            record_reap_targets(self.reap_targets, run_id, to_del)
            for iid in to_del:
                del self.instances[iid]
                self._liveness.pop(iid, None)
                self._pooled_snapshot_instances.discard(iid)
                self._drop_snapshot_borrower_locked(iid)
            for key in [k for k in self.warm_pools if _is_snapshot_pool_key(k)]:
                warm_removed += self.warm_pools.pop(key, 0)
                self.warm_pool_labels.pop(key, None)
                self.warm_pool_ttls.pop(key, None)
                for warm_id in self._snapshot_warm_borrowers.pop(key, ()):
                    self._evict_snapshot_warm_slot_locked(warm_id)
            for warm_ids in self._snapshot_warm_borrowers.values():
                for warm_id in warm_ids:
                    self._evict_snapshot_warm_slot_locked(warm_id)
            self._snapshot_warm_borrowers.clear()
            for iid in list(self._pooled_snapshot_instances):
                self._evict_snapshot_warm_slot_locked(iid)
            self._pooled_snapshot_instances.clear()
        if warm_removed:
            self._observe("warm_remove", warm_removed)
        return len(to_del)

    def verify_teardown(self, run_id: str) -> TeardownReport:
        """The mock's instances that the reaps of run_id targeted and that
        still exist. The mock keeps no status: each counts as RUNNING. A
        surviving instance stays a target for the next verify."""
        with self._lock:
            targets = list(self.reap_targets.get(run_id, []))
            surviving = tuple(iid for iid in targets if iid in self.instances)
            settle_reap_targets(self.reap_targets, run_id, set(targets) - set(surviving))
        by_status = {EnvironmentStatus.RUNNING: len(surviving)} if surviving else {}
        return TeardownReport(checked=len(targets), surviving=surviving, by_status=by_status)

    def build_runtime(
        self, instance: RawSandboxInstance, data_plane: str = "mock"
    ) -> tuple[Any, Any | None]:
        from ..runtime.mock import MockRuntimeHook

        return MockRuntimeHook(
            sandbox_id=instance.instance_id,
            liveness_state=lambda: self._liveness.get(instance.instance_id),
        ), None
