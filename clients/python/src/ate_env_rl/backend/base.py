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

import inspect
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from datetime import timedelta
from typing import Any

from ..config import ValidationError
from ..types import (
    EgressPolicy,
    EnvironmentSpec,
    RawSandboxInstance,
    SnapshotInfo,
    SnapshotPage,
    TeardownReport,
)

# Sentinel first element for snapshot-keyed warm pools (FL-81, FL-86). It never
# equals any str template ID, so snapshot pools stay disjoint from image pools.
_SNAPSHOT_POOL_TAG = object()

# How many runs a driver keeps reap targets for, for verify_teardown (FL-18).
# A reap cannot tell whether a verify follows, so each one records; past this
# many runs the least recently reaped is dropped. A fleet verifies right after
# its reap, so the run it reads is the newest.
REAP_TARGET_RUNS = 64


def _validate_source_snapshot(source_snapshot: Any) -> str | None:
    """Validate an optional ``source_snapshot`` argument as a non-empty ``str``."""
    if source_snapshot is None:
        return None
    if not isinstance(source_snapshot, str) or not source_snapshot:
        raise ValidationError(
            f"source_snapshot must be a non-empty str or None, got {source_snapshot!r}"
        )
    return source_snapshot


def _accepts_kwarg(fn: Any, name: str) -> bool:
    """True when callable ``fn`` accepts keyword argument ``name`` or ``**kwargs``."""
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    param = sig.parameters.get(name)
    if param is not None and param.kind in (
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
        inspect.Parameter.KEYWORD_ONLY,
    ):
        return True
    return any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())


def record_reap_targets(store: dict[str, list[str]], run_id: str, targets: Sequence[str]) -> None:
    """Record a reap's targets for run_id in store, after the ones an earlier
    reap of the run recorded that no verify has read as gone. The caller holds
    the lock that guards store."""
    merged = list(dict.fromkeys([*store.pop(run_id, []), *targets]))
    if merged:
        store[run_id] = merged
    while len(store) > REAP_TARGET_RUNS:
        del store[next(iter(store))]


def settle_reap_targets(store: dict[str, list[str]], run_id: str, gone: set[str]) -> None:
    """Drop from run_id's targets in store the ones a verify read as gone. The
    rest stay for the next verify. The caller holds the lock that guards store."""
    left = [aid for aid in store.get(run_id, []) if aid not in gone]
    if left:
        store[run_id] = left
    else:
        store.pop(run_id, None)


class BackendDriver(ABC):
    """
    Control Plane (Backend Protocol) Interface.
    
    Governs fleet provisioning, template creation, warm-pool sizing,
    instance claims, snapshotting, and run isolation / reaping.

    ``observer`` (an ``ate_env_rl.observability.Observer``, set by the fleet)
    receives claim and warm-replica counts under the ``backend_name`` label.
    A driver belongs to one fleet; a second fleet on the same driver takes
    over its events (and logs a warning).
    """

    backend_name: str = "-"
    observer: Any = None

    def _observe(self, event: str, *args: Any) -> None:
        obs = self.observer
        if obs is not None:
            getattr(obs, event)(self.backend_name, *args)

    def check_time_to_live(self) -> None:
        """Verify that the backend and server support environment TTL."""
        raise NotImplementedError(f"{type(self).__name__} does not support time_to_live_s")

    def configure_time_to_live(self, time_to_live_s: float) -> None:
        """Enable TTL creation and background renewal on this driver."""
        raise NotImplementedError(f"{type(self).__name__} does not support time_to_live_s")

    def preflight_images(self, images: Sequence[str], **kwargs: Any) -> Any:
        """Put the images on the nodes their environments can land on before
        a run (``FleetConfig.preflight``); returns the coverage report, or
        None when the backend has nothing to warm. The Substrate driver
        implements it over ate-env-api's ``WarmImage``; the mock does not."""
        return None

    @abstractmethod
    def preflight(self) -> None:
        """Validate cluster connectivity, permissions, storage, and worker capacity."""

    @abstractmethod
    def ensure_template(self, env: EnvironmentSpec) -> str:
        """Ensure template/golden snapshot exists. Returns unique template ID."""

    @abstractmethod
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
        """Provision warm replicas (Ready pods in K8s or Paused Actors in Substrate).

        Each replica is created with ``egress_policy`` and joins the pool of
        its key (FL-22). When ``source_snapshot`` is set, replicas are created
        from that snapshot in a snapshot-keyed pool (FL-86). The fleet passes
        ``egress_policy`` and ``source_snapshot`` only when set.
        """

    @abstractmethod
    def unwarm_pool(
        self,
        template_id: str,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
        source_snapshot: str | None = None,
    ) -> None:
        """Scale down warm pool for the template or snapshot to 0."""

    def resize_pool(
        self,
        template_id: str,
        replicas: int,
        wait: bool = True,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
        source_snapshot: str | None = None,
    ) -> None:
        """Set the warm pool to exactly ``replicas``: grow by provisioning, shrink
        by deleting idle warm replicas, never touching claimed ones. Drivers
        that cannot shrink raise NotImplementedError; the fleet then falls back
        to warm_pool for growth and unwarm_pool for zero."""
        raise NotImplementedError

    def pool_size(
        self,
        template_id: str,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
        source_snapshot: str | None = None,
    ) -> int | None:
        """Idle warm replicas in the pool, or None when the driver cannot tell."""
        return None

    @abstractmethod
    def acquire(
        self,
        template_id: str,
        run_id: str,
        timeout_s: float = 180.0,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
        source_snapshot: str | None = None,
    ) -> RawSandboxInstance:
        """Instantly claim a sandbox instance from warm pool or golden.

        A warm claim takes a sandbox only from the pool of ``egress_policy``'s
        key (FL-23), and a create sends ``egress_policy`` when set (FL-20).
        When ``source_snapshot`` is set, the driver seeds the sandbox from that
        snapshot and omits ``template`` and ``rootfs_image`` (FL-81). The fleet
        passes ``egress_policy`` and ``source_snapshot`` only when set, so a
        driver without them keeps working for calls that omit them.
        """

    @abstractmethod
    def release(self, instance_id: str, recycle: bool = False) -> None:
        """Release or recycle instance."""

    @abstractmethod
    def reap(self, run_id: str) -> int:
        """Force delete all resources associated with a run_id."""

    def verify_teardown(self, run_id: str) -> TeardownReport:
        """Report which environments the reaps of run_id targeted and left (FL-18).

        A driver that cannot tell raises NotImplementedError.
        """
        raise NotImplementedError(f"{type(self).__name__} cannot verify a teardown")

    def build_runtime(
        self, instance: RawSandboxInstance, data_plane: str = "ate_env"
    ) -> tuple[Any, Any | None]:
        """Construct runtime guest hook and data plane coordinates for this sandbox."""
        raise NotImplementedError

    def check_labels(self) -> None:
        """Verify that the backend and server support environment labels (FL-64)."""
        raise NotImplementedError(f"{type(self).__name__} does not support label_environments")

    def configure_labels(self, run_id: str, owner: str, labels: Mapping[str, str]) -> None:
        """Configure server-side labels attached to environments created by this driver (FL-64)."""
        raise NotImplementedError(f"{type(self).__name__} does not support label_environments")

    def create_snapshot(
        self,
        name: str,
        source_environment_id: str,
        *,
        time_to_live: float | timedelta | None = None,
        labels: Mapping[str, str] | None = None,
    ) -> SnapshotInfo:
        """Save ``source_environment_id`` as named snapshot ``name`` (FL-80)."""
        raise NotImplementedError(f"{type(self).__name__} does not support snapshots")

    def list_snapshots(
        self,
        *,
        label_selector: Mapping[str, str] | None = None,
        include_internal: bool = False,
        page_size: int = 0,
        page_token: str = "",
    ) -> SnapshotPage:
        """Return one page of snapshots in the driver's atespace (FL-83)."""
        raise NotImplementedError(f"{type(self).__name__} does not support snapshots")

    def delete_snapshot(self, name: str, *, force: bool = False) -> None:
        """Delete snapshot ``name`` in the driver's atespace (FL-83)."""
        raise NotImplementedError(f"{type(self).__name__} does not support snapshots")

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
        """Fork an environment or snapshot and return ``(instances, source_tag)`` (FL-82)."""
        raise NotImplementedError(f"{type(self).__name__} does not support fork")
