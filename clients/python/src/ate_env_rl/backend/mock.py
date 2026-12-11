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
import time
import uuid
from collections.abc import Mapping, Sequence
from typing import Any

from ..config import FLEET_OWNER_LABEL, FLEET_RUN_ID_LABEL, validate_time_to_live_s
from ..errors import SandboxStartError
from ..telemetry import metrics
from ..telemetry.trace_recorder import current_slot_wait_s, is_measure_mode
from ..types import (
    EgressPolicy,
    EnvironmentSpec,
    EnvironmentStatus,
    PreflightCheck,
    RawSandboxInstance,
    TeardownReport,
    _egress_policy_key,
)
from .base import BackendDriver, record_reap_targets, settle_reap_targets


class MockBackendDriver(BackendDriver):
    """In-memory mock backend driver for hermetic unit testing and PoC simulation."""

    backend_name = "mock"

    def __init__(
        self,
        fail_preflight: bool = False,
        fail_acquire: bool = False,
        *,
        time_to_live_s: float | None = None,
    ):
        self.fail_preflight = fail_preflight
        self.fail_acquire = fail_acquire
        self._time_to_live_s = validate_time_to_live_s(time_to_live_s, allow_none=True)
        self.templates: dict[str, EnvironmentSpec] = {}
        # Keyed by template, (template, image), or (template, image, policy
        # key) for a pool with an egress policy.
        self.warm_pools: dict[Any, int] = collections.defaultdict(int)
        self.warm_pool_labels: dict[Any, dict[str, str]] = {}
        self.warm_pool_ttls: dict[Any, float] = {}
        self.instances: dict[str, RawSandboxInstance] = {}
        self.reaped_runs: set[str] = set()
        # run id -> the instances its reaps targeted and no verify has read as
        # gone (verify_teardown), for the last REAP_TARGET_RUNS runs.
        self.reap_targets: dict[str, list[str]] = {}
        self._environment_labels: dict[str, str] | None = None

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
        self._time_to_live_s = validate_time_to_live_s(time_to_live_s, allow_none=False)

    def preflight_checks(self, images: Sequence[str]) -> list[PreflightCheck]:
        """The mock serves every image and has room: each check is ok."""
        checks = [PreflightCheck(f"image:{image}", "ok", "mock") for image in images]
        return [*checks, PreflightCheck("placement", "ok", "mock")]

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
    ) -> None:
        self._set_pool(template_id, rootfs_image, replicas, egress_policy)

    def resize_pool(
        self,
        template_id: str,
        replicas: int,
        wait: bool = True,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
    ) -> None:
        self._set_pool(template_id, rootfs_image, replicas, egress_policy)

    @staticmethod
    def _key(template_id: str, rootfs_image: str | None, egress_policy: EgressPolicy | None) -> Any:
        policy_key = _egress_policy_key(egress_policy)
        if policy_key is not None:
            return (template_id, rootfs_image, policy_key)
        return template_id if rootfs_image is None else (template_id, rootfs_image)

    def _set_pool(
        self,
        template_id: str,
        rootfs_image: str | None,
        replicas: int,
        egress_policy: EgressPolicy | None = None,
    ) -> None:
        """Set the pool's size and move the observer's warm count by the
        delta, up or down, so the gauge and the run report follow a shrink."""
        key = self._key(template_id, rootfs_image, egress_policy)
        delta = replicas - self.warm_pools.get(key, 0)
        if delta > 0:
            self._observe("warm_add", delta)
        elif delta < 0:
            self._observe("warm_remove", -delta)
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
            return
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

    def unwarm_pool(
        self,
        template_id: str,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
    ) -> None:
        key = self._key(template_id, rootfs_image, egress_policy)
        self._observe("warm_remove", self.warm_pools.get(key, 0))
        self.warm_pool_ttls.pop(key, None)
        if isinstance(key, tuple) and len(key) == 3:
            self.warm_pools.pop(key, None)
            self.warm_pool_labels.pop(key, None)
            return
        self.warm_pools[template_id] = 0
        self.warm_pool_labels.pop(template_id, None)
        if rootfs_image is not None:
            self.warm_pools.pop((template_id, rootfs_image), None)
            self.warm_pool_labels.pop((template_id, rootfs_image), None)

    def pool_size(
        self,
        template_id: str,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
    ) -> int | None:
        return self.warm_pools.get(self._key(template_id, rootfs_image, egress_policy), 0)

    def acquire(
        self,
        template_id: str,
        run_id: str,
        timeout_s: float = 180.0,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
    ) -> RawSandboxInstance:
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

        if _egress_policy_key(egress_policy) is not None:
            warm_count = self.warm_pools.get(self._key(template_id, rootfs_image, egress_policy), 0)
        else:
            warm_count = self.warm_pools.get(
                (template_id, rootfs_image) if rootfs_image is not None else template_id,
                self.warm_pools.get(template_id, 0),
            )
        claim_source = "warm_pool" if warm_count > 0 else "mock"
        inst_id = f"mock-sb-{uuid.uuid4().hex[:8]}"
        metadata: dict[str, Any] = {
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
        self._observe("claim", "ok")
        dur = time.monotonic() - start
        metrics.observe_subphase("slot_wait", slot_wait_s, status="ok", source=claim_source)
        metrics.observe_subphase("wire_claim", dur, status="ok", source=claim_source)
        if is_measure_mode():
            metrics.observe("acquire", dur, status="ok")
        return inst

    def release(self, instance_id: str, recycle: bool = False) -> None:
        start = time.monotonic()
        if instance_id in self.instances:
            if not recycle:
                del self.instances[instance_id]
        if is_measure_mode():
            metrics.observe("release", time.monotonic() - start, status="ok")

    def reap(self, run_id: str) -> int:
        self.reaped_runs.add(run_id)
        to_del = [iid for iid, inst in self.instances.items() if inst.run_id == run_id]
        record_reap_targets(self.reap_targets, run_id, to_del)
        for iid in to_del:
            del self.instances[iid]
        return len(to_del)

    def verify_teardown(self, run_id: str) -> TeardownReport:
        """The mock's instances that the reaps of run_id targeted and that
        still exist. The mock keeps no status: each counts as RUNNING. A
        surviving instance stays a target for the next verify."""
        targets = list(self.reap_targets.get(run_id, []))
        surviving = tuple(iid for iid in targets if iid in self.instances)
        settle_reap_targets(self.reap_targets, run_id, set(targets) - set(surviving))
        by_status = {EnvironmentStatus.RUNNING: len(surviving)} if surviving else {}
        return TeardownReport(checked=len(targets), surviving=surviving, by_status=by_status)

    def build_runtime(
        self, instance: RawSandboxInstance, data_plane: str = "mock"
    ) -> tuple[Any, Any | None]:
        from ..runtime.mock import MockRuntimeHook

        return MockRuntimeHook(), None
