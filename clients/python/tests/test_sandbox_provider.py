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

"""Unit tests for ``ate_env_rl.adapters.sandbox_provider`` (TX-35..TX-42)."""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import functools
import logging
import pickle
import threading
import time
from collections.abc import Mapping
from types import SimpleNamespace
from typing import Any

import grpc
import pytest

import ate_env_rl.adapters as adapters_pkg
import ate_env_rl.adapters.sandbox_provider as sp_mod
from ate_env_rl import FleetConfig, SandboxFleet
from ate_env_rl.adapters.sandbox_provider import (
    CleanGradeTransition,
    ContainerSpec,
    Sandbox,
    SandboxProvider,
    SandboxSpec,
    SubstrateSandbox,
    SubstrateSandboxProvider,
    WarmupController,
    release_rollout_before_grade,
)
from ate_env_rl.async_fleet import AsyncSandboxFleet
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.backend.substrate import SubstrateBackendDriver
from ate_env_rl.errors import CommandExecutionError, SandboxLostError
from ate_env_rl.handle import SandboxHandle
from ate_env_rl.lookahead import LookaheadWarmer, WarmReport
from ate_env_rl.runtime.mock import MockRuntimeHook
from ate_env_rl.runtime.substrate_env_client import SubstrateEnvClientRuntime
from ate_env_rl.types import (
    EgressPolicy,
    EgressRule,
    ExecResult,
    HttpRule,
    HttpsRule,
    _egress_policy_key,
)

T = "default-template"
IMG_A = "repo/a@sha256:" + "1" * 64
IMG_B = "repo/b@sha256:" + "2" * 64
IMG_C = "repo/c@sha256:" + "3" * 64


class _PoolDriver(MockBackendDriver):
    """Pool-keyed MockBackendDriver matching Substrate's (template, image, policy) pools."""

    def __init__(self) -> None:
        super().__init__()
        self.pools: dict[tuple[Any, ...], int] = {}
        self.acquires: list[tuple[str | None, EgressPolicy | None]] = []
        self.closed = False
        self._mu = threading.Lock()

    @staticmethod
    def _pool(
        template_id: str,
        rootfs_image: str | None,
        egress_policy: EgressPolicy | None,
    ) -> tuple[Any, ...]:
        return (template_id, rootfs_image, _egress_policy_key(egress_policy))

    def warm_pool(
        self,
        template_id: str,
        replicas: int,
        wait: bool = True,
        run_id: str | None = None,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
    ) -> None:
        with self._mu:
            key = self._pool(template_id, rootfs_image, egress_policy)
            self.pools[key] = max(self.pools.get(key, 0), replicas)

    def unwarm_pool(
        self,
        template_id: str,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
    ) -> None:
        with self._mu:
            self.pools.pop(self._pool(template_id, rootfs_image, egress_policy), None)

    def pool_size(
        self,
        template_id: str,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
    ) -> int:
        with self._mu:
            return self.pools.get(
                self._pool(template_id, rootfs_image, egress_policy), 0
            )

    def resize_pool(
        self,
        template_id: str,
        replicas: int,
        wait: bool = True,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
    ) -> None:
        with self._mu:
            self.pools[self._pool(template_id, rootfs_image, egress_policy)] = replicas

    def acquire(
        self,
        template_id: str,
        run_id: str,
        timeout_s: float = 180.0,
        rootfs_image: str | None = None,
        egress_policy: EgressPolicy | None = None,
    ) -> Any:
        with self._mu:
            key = self._pool(template_id, rootfs_image, egress_policy)
            if self.pools.get(key, 0) > 0:
                self.pools[key] -= 1
            self.acquires.append((rootfs_image, _egress_policy_key(egress_policy)))
        return super().acquire(
            template_id,
            run_id,
            timeout_s,
            rootfs_image,
            egress_policy=egress_policy,
        )

    def idle(self, img: str, egress_policy: EgressPolicy | None = None) -> int:
        with self._mu:
            return self.pools.get(self._pool(T, img, egress_policy), 0)

    def close(self) -> None:
        self.closed = True


def _make_fleet(
    *,
    egress_policy: EgressPolicy | None = None,
    max_warmpool_replicas: int = 16,
    driver: _PoolDriver | None = None,
) -> tuple[SandboxFleet, _PoolDriver]:
    drv = driver or _PoolDriver()
    cfg = FleetConfig(
        backend="mock",
        template=T,
        egress_policy=egress_policy,
        max_warmpool_replicas=max_warmpool_replicas,
    )
    fleet = SandboxFleet(cfg, driver=drv)
    return fleet, drv


def _spec(
    task_id: str = "t1",
    image: str = IMG_A,
    network_mode: str = "public",
    *,
    workdir: str = "/testbed",
    env_vars: dict[str, str] | None = None,
    metadata: dict[str, Any] | None = None,
) -> SandboxSpec:
    return SandboxSpec(
        task_id=task_id,
        primary=ContainerSpec(name="agent-runtime", image=image),
        workdir=workdir,
        network_mode=network_mode,
        env_vars={"FOO": "bar"} if env_vars is None else env_vars,
        metadata={} if metadata is None else metadata,
    )


def test_tx35_protocols_specs_exports_and_immutability() -> None:
    """TX-35: Protocols, exports, frozen dataclasses, hashability, and env_vars isolation/redaction."""
    expected_exports = {
        "CleanGradeTransition",
        "ContainerSpec",
        "Sandbox",
        "SandboxProvider",
        "SandboxSpec",
        "SubstrateSandbox",
        "SubstrateSandboxProvider",
        "WarmupController",
        "release_rollout_before_grade",
        "sandbox_provider",
    }
    assert expected_exports.issubset(set(adapters_pkg.__all__))
    for name in expected_exports:
        assert hasattr(adapters_pkg, name)

    raw_env = {"SECRET_TOKEN": "super-secret-value"}
    raw_meta: dict[str, Any] = {"suite": "swebench", "tags": ["a"]}
    spec = _spec(env_vars=raw_env, metadata=raw_meta)

    assert dataclasses.is_dataclass(spec)
    assert dataclasses.is_dataclass(spec.primary)
    assert spec.primary.cpu_request is None
    assert spec.primary.mem_request is None
    assert spec.primary.cpu_limit is None
    assert spec.primary.mem_limit is None
    assert spec.primary.command is None

    # Frozen dataclasses cannot be mutated.
    with pytest.raises(dataclasses.FrozenInstanceError):
        spec.workdir = "/tmp"  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        spec.primary.image = IMG_B  # type: ignore[misc]
    transition = CleanGradeTransition("r1", "g1", True, 0.01, 0.02)
    with pytest.raises(dataclasses.FrozenInstanceError):
        transition.grade_sandbox_id = "g2"  # type: ignore[misc]

    # Unaliased dict copies, pickle/deepcopy/asdict/astuple-safe, hashable, env_vars omitted from repr.
    raw_env["SECRET_TOKEN"] = "mutated"
    raw_meta["suite"] = "changed"
    raw_meta["tags"].append("b")
    assert type(spec.env_vars) is dict
    assert type(spec.metadata) is dict
    assert spec.env_vars["SECRET_TOKEN"] == "super-secret-value"
    assert spec.metadata == {"suite": "swebench", "tags": ["a"]}
    assert isinstance(hash(spec), int)
    assert "super-secret-value" not in repr(spec)
    assert pickle.loads(pickle.dumps(spec)) == spec
    assert copy.deepcopy(spec) == spec
    as_dict = dataclasses.asdict(spec)
    assert as_dict["task_id"] == spec.task_id
    assert as_dict["metadata"] == {"suite": "swebench", "tags": ["a"]}
    assert dataclasses.astuple(spec)[0] == spec.task_id

    fleet, _ = _make_fleet()
    provider = SubstrateSandboxProvider(fleet)
    try:
        sbx = provider.acquire(spec)
        assert isinstance(provider, SandboxProvider)
        assert isinstance(provider, WarmupController)
        assert isinstance(sbx, Sandbox)
        assert isinstance(sbx, SubstrateSandbox)
        provider.release(sbx)
    finally:
        provider.close()


def test_tx36_constructor_and_spec_validation() -> None:
    """TX-36: Eager constructor validation, policy canonicalization, and full spec validation."""
    # Reject AsyncSandboxFleet.
    async_fleet = AsyncSandboxFleet(FleetConfig(backend="mock", template=T))
    with pytest.raises(TypeError, match="synchronous SandboxFleet"):
        SubstrateSandboxProvider(async_fleet)

    fleet, _ = _make_fleet()
    try:
        # Invalid keep_finished.
        for bad_kf in (-1, True, "1"):
            with pytest.raises(ValueError, match="keep_finished"):
                SubstrateSandboxProvider(fleet, keep_finished=bad_kf)  # type: ignore[arg-type]

        # Invalid rollout_egress_policy type and invalid two-protocol rule.
        with pytest.raises(TypeError, match="rollout_egress_policy"):
            SubstrateSandboxProvider(fleet, rollout_egress_policy=object())  # type: ignore[arg-type]
        bad_rule = EgressRule(
            http=HttpRule(hostnames=("pypi.org",)),
            https=HttpsRule(hostnames=("pypi.org",)),
        )
        with pytest.raises(ValueError):
            SubstrateSandboxProvider(
                fleet, rollout_egress_policy=EgressPolicy(rules=[bad_rule])
            )

        # Non-deny-all real EgressPolicy with an allow rule is rejected for grading.
        allow_rule = EgressRule(https=HttpsRule(hostnames=("pypi.org",)))
        with pytest.raises(ValueError, match="deny-all"):
            SubstrateSandboxProvider(
                fleet, grading_egress_policy=EgressPolicy(rules=[allow_rule])
            )
        with pytest.raises(TypeError, match="grading_egress_policy"):
            SubstrateSandboxProvider(fleet, grading_egress_policy=object())  # type: ignore[arg-type]
        # Canonical empty rules list equals EgressPolicy() and is accepted.
        p_empty_grading = SubstrateSandboxProvider(
            fleet, grading_egress_policy=EgressPolicy(rules=[])
        )
        assert p_empty_grading._grading_egress_policy == EgressPolicy()

        # Mutating caller's rollout_egress_policy.rules list after __init__ does not move policy.
        mutable_rules = [EgressRule(https=HttpsRule(hostnames=("pypi.org",)))]
        rollout_policy = EgressPolicy(rules=mutable_rules)
        provider = SubstrateSandboxProvider(fleet, rollout_egress_policy=rollout_policy)
        mutable_rules.append(EgressRule(https=HttpsRule(hostnames=("github.com",))))
        assert len(provider._rollout_egress_policy.rules) == 1  # type: ignore[union-attr]

        # Empty task_id, primary.name, primary.image rejected.
        with pytest.raises(ValueError, match="task_id"):
            provider.acquire(_spec(task_id=""))
        with pytest.raises(ValueError, match="name"):
            provider.acquire(
                SandboxSpec(task_id="t1", primary=ContainerSpec("", IMG_A))
            )
        with pytest.raises(ValueError, match="image"):
            provider.acquire(
                SandboxSpec(task_id="t1", primary=ContainerSpec("main", "  "))
            )

        # Sidecars rejected.
        bad_sidecar = dataclasses.replace(
            _spec(), sidecars=(ContainerSpec(name="eval", image=IMG_B),)
        )
        with pytest.raises(ValueError, match="sidecar"):
            provider.acquire(bad_sidecar)

        # Unknown and non-str network_mode rejected.
        with pytest.raises(ValueError, match="network_mode"):
            provider.acquire(_spec(network_mode="allowlist"))
        with pytest.raises(ValueError, match="network_mode"):
            provider.acquire(_spec(network_mode=None))  # type: ignore[arg-type]

        # Every resource/command override rejected with field name on acquire AND warm_step.
        override_cases = [
            ("cpu_request", {"cpu_request": "1"}),
            ("mem_request", {"mem_request": "2Gi"}),
            ("cpu_limit", {"cpu_limit": "2"}),
            ("mem_limit", {"mem_limit": "4Gi"}),
            ("command", {"command": ("sleep", "infinity")}),
        ]
        for field_name, kw in override_cases:
            bad = SandboxSpec(
                task_id="t1",
                primary=ContainerSpec(name="agent-runtime", image=IMG_A, **kw),
            )
            with pytest.raises(ValueError, match=field_name):
                provider.acquire(bad)
            with pytest.raises(ValueError, match=field_name):
                provider.warm_step(0, [bad])
    finally:
        fleet.close()


def test_tx37_real_fleet_separate_and_shared_deny_all_warmers() -> None:
    """TX-37: Real SandboxFleet + LookaheadWarmer separate pools and shared deny-all pool (FL-33)."""
    # 1. Distinct rollout policy (None -> fleet default None) vs deny-all grading pool.
    fleet, driver = _make_fleet()
    provider = SubstrateSandboxProvider(fleet, keep_finished=1)
    try:
        reports = provider.warm_step(
            0,
            [
                _spec("t1", IMG_A, "public"),
                _spec("t2", IMG_B, "  Deny_All "),
                _spec("t3", IMG_C, "CLOSED"),
            ],
            include_grading_pool=True,
            wait=True,
        )
        assert set(reports.keys()) == {"rollout", "grading"}
        assert driver.idle(IMG_A, None) == 1
        assert driver.idle(IMG_A, EgressPolicy()) == 1
        assert driver.idle(IMG_B, EgressPolicy()) == 1
        assert driver.idle(IMG_C, EgressPolicy()) == 1

        # Acquire verifies metadata & egress policy forwarding and aliases.
        sbx_pub = provider.acquire(_spec("t1", IMG_A, "public", metadata={"k": "v"}))
        sbx_deny = provider.acquire(_spec("t2", IMG_B, "deny_all"))
        sbx_closed = provider.acquire(_spec("t3", IMG_C, "closed"))
        sbx_none = provider.acquire(_spec("t4", IMG_A, "none"))
        assert sbx_pub.handle.task.metadata == {"k": "v"}
        assert driver.acquires == [
            (IMG_A, None),
            (IMG_B, EgressPolicy()),
            (IMG_C, EgressPolicy()),
            (IMG_A, EgressPolicy()),
        ]
        for s in (sbx_pub, sbx_deny, sbx_closed, sbx_none):
            provider.release(s)

        # keep_finished=1 retains step 0 until a second step finishes.
        assert provider._rollout_warmer.keep_finished == 1  # type: ignore[union-attr]
        assert provider._grading_warmer.keep_finished == 1  # type: ignore[union-attr]
        fin_reports = provider.finish_step(0)
        assert set(fin_reports.keys()) == {"rollout", "grading"}
        assert 0 not in provider._rollout_warmer._live  # type: ignore[union-attr]
        assert 0 not in provider._grading_warmer._live  # type: ignore[union-attr]
    finally:
        provider.close()
        assert driver.closed

    # 2. Shared deny-all pool when FleetConfig.egress_policy is EgressPolicy() (FL-33).
    fleet2, driver2 = _make_fleet(egress_policy=EgressPolicy())
    provider2 = SubstrateSandboxProvider(fleet2)
    try:
        rep_mixed = provider2.warm_step(
            0,
            [
                _spec("p1", IMG_A, "public"),
                _spec("p2", IMG_A, "public"),
                _spec("p3", IMG_A, "public"),
                _spec("g1", IMG_A, "deny-all"),
            ],
            wait=True,
        )
        assert list(rep_mixed.keys()) == ["shared"]
        assert provider2._rollout_warmer is None
        assert driver2.idle(IMG_A, EgressPolicy()) == 4
        provider2.finish_step(0)
        assert driver2.idle(IMG_A, EgressPolicy()) == 0

        # Two public specs with include_grading_pool=True warm 4 shared replicas; 2 acquires leave 2.
        rep_with_grading = provider2.warm_step(
            1,
            [_spec("p1", IMG_A, "public"), _spec("p2", IMG_A, "public")],
            include_grading_pool=True,
            wait=True,
        )
        assert list(rep_with_grading.keys()) == ["shared"]
        assert driver2.idle(IMG_A, EgressPolicy()) == 4
        s1 = provider2.acquire(_spec("p1", IMG_A, "public"))
        s2 = provider2.acquire(_spec("p2", IMG_A, "public"))
        assert driver2.idle(IMG_A, EgressPolicy()) == 2
        provider2.release(s1)
        provider2.release(s2)
        provider2.finish_step(1)
    finally:
        provider2.close()

    # 3. Shared deny-all pool for explicit rollout_egress_policy=EgressPolicy() and EgressPolicy(rules=[]).
    for policy in (EgressPolicy(), EgressPolicy(rules=[])):
        fleet3, driver3 = _make_fleet()
        provider3 = SubstrateSandboxProvider(fleet3, rollout_egress_policy=policy)
        try:
            rep = provider3.warm_step(
                0,
                [_spec("p1", IMG_A, "public"), _spec("g1", IMG_A, "deny-all")],
                wait=True,
            )
            assert list(rep.keys()) == ["shared"]
            assert driver3.idle(IMG_A, EgressPolicy()) == 2
            provider3.finish_step(0)
        finally:
            provider3.close()


def test_tx38_warmer_step_lifecycle_locking_and_close() -> None:
    """TX-38: Asymmetric/empty/lookahead/duplicate/non-int steps, concurrent warm_step, and close()."""
    fleet, driver = _make_fleet()
    provider = SubstrateSandboxProvider(fleet)
    try:
        # Step 0: both rollout and grading; then finish.
        provider.warm_step(
            0, [_spec("t0", IMG_A, "public")], include_grading_pool=True, wait=True
        )
        provider.finish_step(0)

        # Step 1 (asymmetric deny-all only) does not crash rollout warmer on finish.
        provider.warm_step(1, [_spec("t1", IMG_B, "deny-all")], wait=True)
        assert driver.idle(IMG_B, EgressPolicy()) == 1
        provider.finish_step(1)
        assert driver.idle(IMG_B, EgressPolicy()) == 0

        # Step 2 (asymmetric rollout only) does not crash grading warmer on finish.
        provider.warm_step(2, [_spec("t2", IMG_A, "public")], wait=True)
        provider.finish_step(2)

        # Step 3 (empty specs) succeeds and finishes cleanly.
        provider.warm_step(3, [], wait=True)
        provider.finish_step(3)

        # Lookahead: step 4 (rollout) + step 5 (deny-all only), finish 4 before 5.
        provider.warm_step(4, [_spec("t4", IMG_A, "public")], wait=True)
        provider.warm_step(5, [_spec("t5", IMG_B, "deny-all")], wait=True)
        # Duplicate live step_id rejected before mutating either warmer.
        with pytest.raises(ValueError, match="already added"):
            provider.warm_step(
                5, [_spec("t5", IMG_A, "public")], include_grading_pool=True
            )
        provider.finish_step(4)
        provider.finish_step(5)

        # With keep_finished=0, finished step_ids can be reused across epochs (matching LookaheadWarmer).
        provider.warm_step(5, [_spec("t5-reuse", IMG_A, "public")], wait=True)
        provider.finish_step(5)

        # Unknown step_id raises ValueError.
        with pytest.raises(ValueError, match="not live"):
            provider.finish_step(999)

        # Non-int / bool step_id rejected without mutating warmer state.
        for bad_step in ("6", True, 6.5):
            with pytest.raises(TypeError, match="step_id"):
                provider.warm_step(bad_step, [_spec("t6", IMG_A, "public")])  # type: ignore[arg-type]
            with pytest.raises(TypeError, match="step_id"):
                provider.finish_step(bad_step)  # type: ignore[arg-type]
        assert 6 not in provider._live_steps
    finally:
        provider.close()
        assert driver.closed

    # After close(), warm_step, finish_step, and acquire raise RuntimeError.
    with pytest.raises(RuntimeError, match="closed"):
        provider.warm_step(10, [_spec("t10", IMG_A, "public")])
    with pytest.raises(RuntimeError, match="closed"):
        provider.finish_step(10)
    with pytest.raises(RuntimeError, match="closed"):
        provider.acquire(_spec("t10", IMG_A, "public"))

    # Fresh-provider asymmetric lookahead (only rollout open on step 0, grading opens on step 1)
    # and keep_finished=1 aging across asymmetric/empty steps plus wait forwarding.
    wait_flags: list[bool] = []

    class _WaitRecordingDriver(_PoolDriver):
        def resize_pool(
            self,
            template_id: str,
            replicas: int,
            wait: bool = True,
            rootfs_image: str | None = None,
            egress_policy: EgressPolicy | None = None,
        ) -> None:
            wait_flags.append(wait)
            super().resize_pool(
                template_id,
                replicas,
                wait=wait,
                rootfs_image=rootfs_image,
                egress_policy=egress_policy,
            )

    fleet_kf, drv_kf = _make_fleet(driver=_WaitRecordingDriver())
    p_kf = SubstrateSandboxProvider(fleet_kf, keep_finished=1)
    try:
        # Step 0 opens only rollout warmer; step 1 opens grading warmer too; finish 0 must not crash grading.
        p_kf.warm_step(0, [_spec("f0", IMG_A, "public")], wait=False)
        assert wait_flags and wait_flags[-1] is False
        p_kf.warm_step(1, [_spec("f1", IMG_B, "deny-all")], wait=True)
        assert wait_flags[-1] is True
        p_kf.finish_step(0)
        assert drv_kf.idle(IMG_A, None) == 1  # retained by keep_finished=1
        with pytest.raises(ValueError, match="already added"):
            p_kf.warm_step(0, [_spec("f0-dup", IMG_A, "public")], wait=True)
        p_kf.finish_step(1)
        # Step 1 registered empty {} on rollout warmer, so finishing step 1 evicted step 0 from rollout.
        assert drv_kf.idle(IMG_A, None) == 0
        # After eviction from keep_finished=1 deque, step 0 can be reused; empty step 2 evicts step 1.
        p_kf.warm_step(2, [], wait=True)
        p_kf.finish_step(2)
        assert drv_kf.idle(IMG_B, EgressPolicy()) == 0
        p_kf.warm_step(0, [_spec("f0-again", IMG_A, "public")], wait=True)
        p_kf.finish_step(0)
        p_kf.close_warmers()
        # After close_warmers(), even a recently finished step can be added again.
        p_kf.warm_step(0, [_spec("f0-post-close", IMG_A, "public")], wait=True)
        p_kf.finish_step(0)

        # Out-of-order finish with keep_finished=1: warm 0 (public), warm 1 (deny-all), finish 1 then 0.
        # Grading still retains 1 even though provider deque evicted 1; reusing 1 must fail before mutating rollout.
        p_kf.close_warmers()
        p_kf.warm_step(0, [_spec("oo0", IMG_A, "public")], wait=True)
        p_kf.warm_step(1, [_spec("oo1", IMG_B, "deny-all")], wait=True)
        p_kf.finish_step(1)
        p_kf.finish_step(0)
        rollout_before = dict(p_kf._rollout_warmer.remaining())  # type: ignore[union-attr]
        with pytest.raises(ValueError, match="already added"):
            p_kf.warm_step(
                1,
                [_spec("oo1-dup", IMG_A, "public")],
                include_grading_pool=True,
                wait=True,
            )
        assert dict(p_kf._rollout_warmer.remaining()) == rollout_before  # type: ignore[union-attr]
        assert 1 not in p_kf._live_steps
        # Warming and finishing step 2 evicts 1 from grading as well, allowing step 1 reuse.
        p_kf.warm_step(2, [], wait=True)
        p_kf.finish_step(2)
        p_kf.warm_step(
            1,
            [_spec("oo1-reuse", IMG_A, "public")],
            include_grading_pool=True,
            wait=True,
        )
        p_kf.finish_step(1)
    finally:
        p_kf.close()

    # Rollback on warm_step() when rollout succeeds and grading fails before registering (keep_finished=0).
    class _FailGradingAddWarmer:
        finished_steps: list[int] = []

        def __init__(
            self, fleet: Any, *, egress_policy: Any = None, keep_finished: int = 0
        ) -> None:
            self.egress_policy = egress_policy
            self.fail_once = egress_policy is not None

        def add(
            self, step: int, counts: dict[str, int], *, wait: bool = False
        ) -> WarmReport:
            if self.fail_once:
                self.fail_once = False
                raise RuntimeError("grading add failed")
            return WarmReport(changes={})

        def finish(self, step: int) -> WarmReport:
            _FailGradingAddWarmer.finished_steps.append(step)
            return WarmReport(changes={})

        def close(self) -> WarmReport:
            return WarmReport(changes={})

    fleet_rb, _ = _make_fleet()
    p_rb = SubstrateSandboxProvider(fleet_rb, warmer_cls=_FailGradingAddWarmer)
    try:
        with pytest.raises(RuntimeError, match="grading add failed"):
            p_rb.warm_step(
                0, [_spec("rb0", IMG_A, "public")], include_grading_pool=True
            )
        assert _FailGradingAddWarmer.finished_steps == [0]
        assert 0 not in p_rb._live_steps
        # Retry succeeds cleanly after rollback.
        p_rb.warm_step(0, [_spec("rb0", IMG_A, "public")], include_grading_pool=True)
        p_rb.finish_step(0)
    finally:
        p_rb.close()

    # Consistent warmer state with LookaheadWarmer(fail_fast=True) on failing finish_step and warm_step.
    class _FlakyPoolDriver(_PoolDriver):
        def __init__(self) -> None:
            super().__init__()
            self.fail_policy: EgressPolicy | None = None
            self.fail_on_resize = False
            self.fail_on_unwarm = False

        def resize_pool(
            self,
            template_id: str,
            replicas: int,
            wait: bool = True,
            rootfs_image: str | None = None,
            egress_policy: EgressPolicy | None = None,
        ) -> None:
            if self.fail_on_resize and _egress_policy_key(
                egress_policy
            ) == _egress_policy_key(self.fail_policy):
                raise RuntimeError("resize_pool boom")
            super().resize_pool(
                template_id,
                replicas,
                wait=wait,
                rootfs_image=rootfs_image,
                egress_policy=egress_policy,
            )

        def unwarm_pool(
            self,
            template_id: str,
            rootfs_image: str | None = None,
            egress_policy: EgressPolicy | None = None,
        ) -> None:
            if self.fail_on_unwarm and _egress_policy_key(
                egress_policy
            ) == _egress_policy_key(self.fail_policy):
                raise RuntimeError("unwarm_pool boom")
            super().unwarm_pool(
                template_id,
                rootfs_image=rootfs_image,
                egress_policy=egress_policy,
            )

    fail_fast_warmer = functools.partial(LookaheadWarmer, fail_fast=True)

    # (a) Failing rollout.finish(0) still finishes grading(0) and re-raises first error.
    drv_ff1 = _FlakyPoolDriver()
    fleet_ff1, _ = _make_fleet(driver=drv_ff1)
    p_ff1 = SubstrateSandboxProvider(fleet_ff1, warmer_cls=fail_fast_warmer)
    try:
        p_ff1.warm_step(
            0, [_spec("ff0", IMG_A, "public")], include_grading_pool=True, wait=True
        )
        drv_ff1.fail_policy = None
        drv_ff1.fail_on_unwarm = True
        with pytest.raises(RuntimeError, match="unwarm_pool boom"):
            p_ff1.finish_step(0)
        assert drv_ff1.idle(IMG_A, EgressPolicy()) == 0
        assert 0 not in p_ff1._live_steps
    finally:
        drv_ff1.fail_on_unwarm = False
        p_ff1.close()

    # (b) Failing rollout.add(0) records step 0 live so finish_step(0) cleans it up.
    drv_ff2 = _FlakyPoolDriver()
    fleet_ff2, _ = _make_fleet(driver=drv_ff2)
    p_ff2 = SubstrateSandboxProvider(fleet_ff2, warmer_cls=fail_fast_warmer)
    try:
        drv_ff2.fail_policy = None
        drv_ff2.fail_on_resize = True
        with pytest.raises(RuntimeError, match="resize_pool boom"):
            p_ff2.warm_step(0, [_spec("ff0", IMG_A, "public")], wait=True)
        drv_ff2.fail_on_resize = False
        assert 0 in p_ff2._live_steps
        p_ff2.finish_step(0)
        assert 0 not in p_ff2._live_steps
    finally:
        p_ff2.close()

    # (c) Shared deny-all mode failing add(0) records step 0 live so finish_step(0) cleans it up.
    drv_ff3 = _FlakyPoolDriver()
    fleet_ff3, _ = _make_fleet(egress_policy=EgressPolicy(), driver=drv_ff3)
    p_ff3 = SubstrateSandboxProvider(fleet_ff3, warmer_cls=fail_fast_warmer)
    try:
        drv_ff3.fail_policy = EgressPolicy()
        drv_ff3.fail_on_resize = True
        with pytest.raises(RuntimeError, match="resize_pool boom"):
            p_ff3.warm_step(0, [_spec("ffs0", IMG_A, "public")], wait=True)
        drv_ff3.fail_on_resize = False
        assert p_ff3._live_steps[0] == ("shared",)
        p_ff3.finish_step(0)
        assert 0 not in p_ff3._live_steps
    finally:
        p_ff3.close()

    # (d) keep_finished=1: grading.add(1) fails -> step 0 is NOT evicted from rollout, and finish_step(1) cleans both.
    drv_ff4 = _FlakyPoolDriver()
    fleet_ff4, _ = _make_fleet(driver=drv_ff4)
    p_ff4 = SubstrateSandboxProvider(
        fleet_ff4, keep_finished=1, warmer_cls=fail_fast_warmer
    )
    try:
        p_ff4.warm_step(
            0, [_spec("kf0", IMG_A, "public")], include_grading_pool=True, wait=True
        )
        p_ff4.finish_step(0)
        assert drv_ff4.idle(IMG_A, None) == 1
        drv_ff4.fail_policy = EgressPolicy()
        drv_ff4.fail_on_resize = True
        with pytest.raises(RuntimeError, match="resize_pool boom"):
            p_ff4.warm_step(
                1, [_spec("kf1", IMG_B, "public")], include_grading_pool=True, wait=True
            )
        drv_ff4.fail_on_resize = False
        # Step 0 must remain retained on rollout (not evicted by premature rollback).
        assert drv_ff4.idle(IMG_A, None) == 1
        assert set(p_ff4._live_steps[1]) == {"rollout", "grading"}
        p_ff4.finish_step(1)
        assert 1 not in p_ff4._live_steps
    finally:
        p_ff4.close()

    # Non-blocking warmer I/O: acquire() and close() do not stall while warm_step() pauses in resize_pool(),
    # and late warm_step() cannot start grading resize_pool() or return success after close().
    in_resize = threading.Event()
    resume_resize = threading.Event()
    nb_events: list[tuple[str, Any]] = []

    class _PausedResizeDriver(_PoolDriver):
        def resize_pool(
            self,
            template_id: str,
            replicas: int,
            wait: bool = True,
            rootfs_image: str | None = None,
            egress_policy: EgressPolicy | None = None,
        ) -> None:
            nb_events.append(("resize", _egress_policy_key(egress_policy)))
            if not in_resize.is_set():
                in_resize.set()
                assert resume_resize.wait(timeout=5.0)
            super().resize_pool(
                template_id,
                replicas,
                wait=wait,
                rootfs_image=rootfs_image,
                egress_policy=egress_policy,
            )

        def close(self) -> None:
            nb_events.append(("close", None))
            super().close()

    fleet_nb, drv_nb = _make_fleet(driver=_PausedResizeDriver())
    p_nb = SubstrateSandboxProvider(fleet_nb)
    warm_err: list[BaseException] = []

    def _run_warm() -> None:
        try:
            p_nb.warm_step(
                0,
                [_spec("nb0", IMG_A, "public")],
                include_grading_pool=True,
                wait=False,
            )
        except BaseException as exc:
            warm_err.append(exc)

    th_warm = threading.Thread(target=_run_warm)
    th_warm.start()
    try:
        assert in_resize.wait(timeout=5.0)
        # acquire() starts and returns without waiting on resize_pool().
        sbx_nb = p_nb.acquire(_spec("nb-acq", IMG_B, "public"))
        p_nb.release(sbx_nb)
        # close() sets _closed=True and closes fleet BEFORE resize_pool() is unblocked.
        p_nb.close()
        assert p_nb._closed is True
        assert drv_nb.closed is True
        assert not resume_resize.is_set()
    finally:
        resume_resize.set()
        th_warm.join(timeout=5.0)
    assert len(warm_err) == 1 and isinstance(warm_err[0], RuntimeError)
    assert ("resize", EgressPolicy()) not in nb_events
    assert nb_events.count(("close", None)) >= 2
    assert p_nb._live_steps == {}
    assert drv_nb.idle(IMG_A, None) == 0
    assert drv_nb.idle(IMG_A, EgressPolicy()) == 0

    # close() during max_running_per_pool=1 with acquire_timeout_s=inf wakes worker and returns promptly.
    import ate_env_rl._pool_limiter as pool_limiter_mod

    drv_lim = _PoolDriver()
    fleet_lim = SandboxFleet(
        FleetConfig(
            backend="mock",
            template=T,
            max_running_per_pool=1,
            acquire_timeout_s=float("inf"),
        ),
        driver=drv_lim,
    )
    p_lim = SubstrateSandboxProvider(fleet_lim)
    held_sbx = p_lim.acquire(_spec("held", IMG_A, "public"))
    waiter_blocked = threading.Event()
    waiter_err: list[BaseException] = []
    orig_sync_wait = pool_limiter_mod._SyncWaiter.wait

    def _signal_sync_wait(self_w: Any, timeout: float | None) -> bool:
        waiter_blocked.set()
        return orig_sync_wait(self_w, timeout)

    pool_limiter_mod._SyncWaiter.wait = _signal_sync_wait  # type: ignore[method-assign]
    try:

        def _blocked_acquire() -> None:
            try:
                p_lim.acquire(_spec("waiter", IMG_A, "public"))
            except BaseException as exc:
                waiter_err.append(exc)

        th_lim = threading.Thread(target=_blocked_acquire)
        th_lim.start()
        assert waiter_blocked.wait(timeout=5.0)
        t0 = time.monotonic()
        p_lim.close()
        assert time.monotonic() - t0 < 1.0
        th_lim.join(timeout=5.0)
        assert not th_lim.is_alive()
        assert len(waiter_err) == 1
        assert drv_lim.closed is True
    finally:
        pool_limiter_mod._SyncWaiter.wait = orig_sync_wait  # type: ignore[method-assign]
    del held_sbx

    # Re-entrant close() on same thread during acquire(), worker-thread close() during
    # LookaheadWarmer resize_pool(), and same-thread close() inside custom warmer add() do not deadlock.
    class _ReentrantDriver(_PoolDriver):
        def __init__(self) -> None:
            super().__init__()
            self.provider_ref: SubstrateSandboxProvider | None = None
            self.trigger_on: str = ""

        def acquire(
            self,
            template_id: str,
            run_id: str,
            timeout_s: float = 180.0,
            rootfs_image: str | None = None,
            egress_policy: EgressPolicy | None = None,
        ) -> Any:
            if self.trigger_on == "acquire" and self.provider_ref is not None:
                self.trigger_on = ""
                self.provider_ref.close()
            return super().acquire(
                template_id,
                run_id,
                timeout_s,
                rootfs_image,
                egress_policy=egress_policy,
            )

        def resize_pool(
            self,
            template_id: str,
            replicas: int,
            wait: bool = True,
            rootfs_image: str | None = None,
            egress_policy: EgressPolicy | None = None,
        ) -> None:
            if self.trigger_on == "warm" and self.provider_ref is not None:
                self.trigger_on = ""
                self.provider_ref.close()
            super().resize_pool(
                template_id,
                replicas,
                wait=wait,
                rootfs_image=rootfs_image,
                egress_policy=egress_policy,
            )

    drv_re1 = _ReentrantDriver()
    fleet_re1, _ = _make_fleet(driver=drv_re1)
    p_re1 = SubstrateSandboxProvider(fleet_re1)
    drv_re1.provider_ref = p_re1
    drv_re1.trigger_on = "acquire"
    with pytest.raises(RuntimeError, match="closed"):
        p_re1.acquire(_spec("re-acq", IMG_A, "public"))
    assert drv_re1.closed is True

    drv_re2 = _ReentrantDriver()
    fleet_re2, _ = _make_fleet(driver=drv_re2)
    p_re2 = SubstrateSandboxProvider(fleet_re2)
    drv_re2.provider_ref = p_re2
    drv_re2.trigger_on = "warm"
    with pytest.raises(RuntimeError, match="closed"):
        p_re2.warm_step(0, [_spec("re-warm", IMG_A, "public")], wait=False)
    assert drv_re2.closed is True

    # True same-thread re-entrant close() from inside custom warmer add().
    same_thread_ids: list[int] = []

    class _SameThreadCloseWarmer(LookaheadWarmer):
        provider_ref: SubstrateSandboxProvider | None = None

        def add(
            self,
            step: int,
            counts: Mapping[str, int],
            *,
            wait: bool = False,
        ) -> Any:
            same_thread_ids.append(threading.get_ident())
            if self.provider_ref is not None:
                self.provider_ref.close()
            return super().add(step, counts, wait=wait)

    fleet_re3, drv_re3 = _make_fleet()
    p_re3 = SubstrateSandboxProvider(fleet_re3, warmer_cls=_SameThreadCloseWarmer)
    _SameThreadCloseWarmer.provider_ref = p_re3
    caller_tid = threading.get_ident()
    with pytest.raises(RuntimeError, match="closed"):
        p_re3.warm_step(0, [_spec("re-same", IMG_A, "public")], wait=False)
    assert same_thread_ids == [caller_tid]
    assert drv_re3.closed is True

    # Concurrent warm_step creates only one warmer per policy and tracks both steps.
    fleet_c, driver_c = _make_fleet()
    created: list[LookaheadWarmer] = []

    class _CountingWarmer(LookaheadWarmer):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            created.append(self)

    provider_c = SubstrateSandboxProvider(fleet_c, warmer_cls=_CountingWarmer)
    try:
        barrier = threading.Barrier(2)
        errors: list[BaseException] = []

        def _worker(step: int) -> None:
            try:
                barrier.wait(timeout=5.0)
                provider_c.warm_step(
                    step, [_spec(f"t{step}", IMG_A, "public")], wait=True
                )
            except BaseException as exc:
                errors.append(exc)

        t1 = threading.Thread(target=_worker, args=(0,))
        t2 = threading.Thread(target=_worker, args=(1,))
        t1.start()
        t2.start()
        t1.join(timeout=5.0)
        t2.join(timeout=5.0)
        assert not errors
        assert len(created) == 1
        assert driver_c.idle(IMG_A, None) == 2
        provider_c.finish_step(0)
        provider_c.finish_step(1)
    finally:
        provider_c.close()

    # Failing both warmers in close_warmers() and KeyboardInterrupt in close_warmers() still close all warmers and fleet.
    class _FailingWarmer:
        instances: list[_FailingWarmer] = []
        rollout_exc: BaseException = RuntimeError("rollout warmer close failed")
        grading_exc: BaseException | None = RuntimeError("grading warmer close failed")

        def __init__(
            self, fleet: Any, *, egress_policy: Any = None, keep_finished: int = 0
        ) -> None:
            self.egress_policy = egress_policy
            self.closed = False
            _FailingWarmer.instances.append(self)

        def add(
            self, step: int, counts: dict[str, int], *, wait: bool = False
        ) -> WarmReport:
            return WarmReport(changes={})

        def finish(self, step: int) -> WarmReport:
            return WarmReport(changes={})

        def close(self) -> WarmReport:
            self.closed = True
            if self.egress_policy is None:
                raise _FailingWarmer.rollout_exc
            if _FailingWarmer.grading_exc is not None:
                raise _FailingWarmer.grading_exc
            return WarmReport(changes={})

    class _DualErrorFleet:
        def __init__(self) -> None:
            self.close_called = False

        def acquire(self, task: Any) -> Any:
            raise NotImplementedError

        def release(self, handle: Any) -> None:
            pass

        def close(self) -> None:
            self.close_called = True
            raise RuntimeError("fleet close failed")

    _FailingWarmer.instances.clear()
    _FailingWarmer.rollout_exc = RuntimeError("rollout warmer close failed")
    _FailingWarmer.grading_exc = RuntimeError("grading warmer close failed")
    dual_fleet = _DualErrorFleet()
    p_dual = SubstrateSandboxProvider(dual_fleet, warmer_cls=_FailingWarmer)
    p_dual.warm_step(0, [_spec("t0", IMG_A, "public")], include_grading_pool=True)
    with pytest.raises(RuntimeError, match="rollout warmer close failed"):
        p_dual.close()
    assert len(_FailingWarmer.instances) == 2
    assert all(w.closed for w in _FailingWarmer.instances)
    assert dual_fleet.close_called

    # KeyboardInterrupt in first warmer still closes second warmer and calls fleet.close().
    _FailingWarmer.instances.clear()
    _FailingWarmer.rollout_exc = KeyboardInterrupt("ctrl-c")
    _FailingWarmer.grading_exc = None
    ki_fleet = _DualErrorFleet()
    p_ki = SubstrateSandboxProvider(ki_fleet, warmer_cls=_FailingWarmer)
    p_ki.warm_step(0, [_spec("t0", IMG_A, "public")], include_grading_pool=True)
    with pytest.raises(KeyboardInterrupt, match="ctrl-c"):
        p_ki.close()
    assert len(_FailingWarmer.instances) == 2
    assert all(w.closed for w in _FailingWarmer.instances)
    assert ki_fleet.close_called

    # Fleet missing close() raises AttributeError instead of silently succeeding.
    class _NoCloseFleet:
        def acquire(self, task: Any) -> Any:
            raise NotImplementedError

        def release(self, handle: Any) -> None:
            pass

    p_noclose = SubstrateSandboxProvider(_NoCloseFleet())
    with pytest.raises(AttributeError):
        p_noclose.close()

    # Concurrent acquire() racing with close() releases the late handle and re-closes the fleet without blocking close().
    in_acquire = threading.Event()
    resume_acquire = threading.Event()

    class _PausedAcquireDriver(_PoolDriver):
        def __init__(self) -> None:
            super().__init__()
            self.close_calls = 0

        def acquire(
            self,
            template_id: str,
            run_id: str,
            timeout_s: float = 180.0,
            rootfs_image: str | None = None,
            egress_policy: EgressPolicy | None = None,
        ) -> Any:
            in_acquire.set()
            resume_acquire.wait(timeout=5.0)
            return super().acquire(
                template_id,
                run_id,
                timeout_s,
                rootfs_image,
                egress_policy=egress_policy,
            )

        def close(self) -> None:
            self.close_calls += 1
            super().close()

    fleet_race, drv_race = _make_fleet(driver=_PausedAcquireDriver())
    released_handles: list[Any] = []
    orig_fleet_release = fleet_race.release

    def _spy_release(handle: Any) -> None:
        released_handles.append(handle)
        orig_fleet_release(handle)

    fleet_race.release = _spy_release  # type: ignore[method-assign]
    p_race = SubstrateSandboxProvider(fleet_race)
    acq_err: list[BaseException] = []

    def _run_acquire() -> None:
        try:
            p_race.acquire(_spec("t-race", IMG_A, "public"))
        except BaseException as exc:
            acq_err.append(exc)

    th_acq = threading.Thread(target=_run_acquire)
    th_acq.start()
    try:
        assert in_acquire.wait(timeout=5.0)
        # close() calls fleet.close() immediately and returns after bounded wait without hanging.
        t_cls = time.monotonic()
        p_race.close()
        assert time.monotonic() - t_cls < 0.5
        assert drv_race.close_calls >= 1
    finally:
        resume_acquire.set()
        th_acq.join(timeout=5.0)
    assert len(acq_err) == 1 and isinstance(acq_err[0], RuntimeError)
    assert len(released_handles) == 1
    assert drv_race.close_calls >= 2
    assert drv_race.closed is True
    assert len(fleet_race._active_handles) == 0


def test_tx39_sandbox_exec_copy_liveness_and_env_isolation() -> None:
    """TX-39: Real SandboxHandle exec/copy/is_alive/container/check=True/env_vars/closed guards."""
    exec_records: list[tuple[str, dict[str, Any]]] = []
    alive_timeouts: list[float | None] = []

    class _RecordingRuntime(MockRuntimeHook):
        def exec(
            self,
            command: str,
            timeout_s: float = 300.0,
            cwd: str | None = None,
            env: dict[str, str] | None = None,
        ) -> ExecResult:
            exec_records.append(
                (
                    command,
                    {
                        "timeout_s": timeout_s,
                        "cwd": cwd,
                        "env": dict(env) if env is not None else None,
                    },
                )
            )
            if "fail" in command:
                return ExecResult(
                    exit_code=1, stdout="", stderr="boom", duration_s=0.01
                )
            return ExecResult(exit_code=0, stdout="ok\n", stderr="", duration_s=0.01)

        def is_alive(self, timeout: float | None = None) -> bool:
            alive_timeouts.append(timeout)
            return True

    fleet, _ = _make_fleet()
    provider = SubstrateSandboxProvider(fleet)
    try:
        caller_env = {"KEY": "initial"}
        spec = _spec(workdir="/work", env_vars=caller_env)
        sbx = provider.acquire(spec)
        sbx.handle.runtime = _RecordingRuntime()

        # Spy on handle.exec to verify phase forwarding and distinct plain dict env copy.
        handle_exec_kwargs: list[dict[str, Any]] = []
        orig_handle_exec = sbx.handle.exec

        def _spy_handle_exec(cmd: str, **kwargs: Any) -> ExecResult:
            handle_exec_kwargs.append(kwargs)
            res_inner = orig_handle_exec(cmd, **kwargs)
            # Mutate the env dict passed to handle.exec; next exec must still see original env.
            if isinstance(kwargs.get("env"), dict):
                kwargs["env"]["KEY"] = "mutated-by-handle"
            return res_inner

        sbx.handle.exec = _spy_handle_exec  # type: ignore[method-assign]

        # Mutating caller_env or spec.env_vars after acquire must not affect exec.
        caller_env["KEY"] = "mutated"
        spec.env_vars["KEY"] = "mutated-spec"  # type: ignore[index]

        # exec forwards workdir, timeout_s, env_vars (as plain dict copy), primary container, phase, and default check=False.
        res = sbx.exec(
            "echo hi",
            timeout_s=42.0,
            workdir="/custom",
            container="agent-runtime",
            phase="grade",
        )
        assert res.exit_code == 0
        assert handle_exec_kwargs[-1]["phase"] == "grade"
        assert type(handle_exec_kwargs[-1]["env"]) is dict
        assert handle_exec_kwargs[-1]["env"] is not sbx._env_vars
        assert exec_records[-1] == (
            "echo hi",
            {"timeout_s": 42.0, "cwd": "/custom", "env": {"KEY": "initial"}},
        )

        # Default workdir comes from spec.workdir; default check=False returns exit_code=1, check=True raises,
        # and env remains unmutated from the previous handle.exec mutation.
        res_fail = sbx.exec("pytest fail")
        assert res_fail.exit_code == 1
        assert exec_records[-1][1]["cwd"] == "/work"
        assert exec_records[-1][1]["env"] == {"KEY": "initial"}
        with pytest.raises(CommandExecutionError):
            sbx.exec("pytest fail", check=True)

        # copy_to / copy_from via handle.read_file_bytes + primary container check.
        sbx.copy_to({"/tmp/p.diff": b"diff\n"}, container="agent-runtime")
        assert sbx.copy_from("/tmp/p.diff", container="agent-runtime") == b"diff\n"

        # is_alive forwards timeout.
        assert sbx.is_alive(timeout=1.5) is True
        assert alive_timeouts == [1.5]

        # Unsupported container and reset() raise.
        with pytest.raises(NotImplementedError):
            sbx.reset()
        for fn in (
            lambda: sbx.exec("ls", container="eval"),
            lambda: sbx.copy_to({"/tmp/x": b"1"}, container="eval"),
            lambda: sbx.copy_from("/tmp/x", container="eval"),
        ):
            with pytest.raises(ValueError, match="eval"):
                fn()

        # After close(), is_alive returns False and I/O raises RuntimeError.
        sbx.close()
        sbx.close()  # idempotent
        assert sbx.is_alive() is False
        with pytest.raises(RuntimeError, match="closed"):
            sbx.exec("ls")
        with pytest.raises(RuntimeError, match="closed"):
            sbx.copy_to({"/tmp/a": b"1"})
        with pytest.raises(RuntimeError, match="closed"):
            sbx.copy_from("/tmp/a")
    finally:
        provider.close()


async def test_tx40_release_locking_foreign_and_real_substrate_retry(
    fake_stack: Any,
) -> None:
    """TX-40: Synchronized close()/release(), foreign sandbox rejection, and real Substrate retry behavior."""
    # 1. Foreign provider and non-SubstrateSandbox rejection (prevents RecursionError).
    fleet_a, _ = _make_fleet()
    fleet_b, _ = _make_fleet()
    provider_a = SubstrateSandboxProvider(fleet_a)
    provider_b = SubstrateSandboxProvider(fleet_b)
    try:
        sbx_a = provider_a.acquire(_spec())
        with pytest.raises(ValueError, match="does not belong"):
            provider_b.release(sbx_a)

        class _RecursiveSandbox:
            sandbox_id = "custom-1"

            def close(self) -> None:
                provider_a.release(self)  # type: ignore[arg-type]

        with pytest.raises(TypeError, match="SubstrateSandbox"):
            provider_a.release(_RecursiveSandbox())  # type: ignore[arg-type]
        provider_a.release(sbx_a)
    finally:
        provider_a.close()
        provider_b.close()

    # 2. Two-thread concurrent close() during failing backend.release() waits and retries.
    entered_release = threading.Event()
    allow_fail = threading.Event()
    release_calls = 0

    class _BlockingFailDriver(_PoolDriver):
        def release(self, instance_id: str, recycle: bool = False) -> None:
            nonlocal release_calls
            release_calls += 1
            if release_calls == 1:
                entered_release.set()
                allow_fail.wait(timeout=5.0)
                raise RuntimeError("transient release failure")
            super().release(instance_id, recycle=recycle)

    fleet_r, _ = _make_fleet(driver=_BlockingFailDriver())
    provider_r = SubstrateSandboxProvider(fleet_r)
    try:
        sbx_r = provider_r.acquire(_spec())
        t1_err: list[BaseException] = []
        t2_err: list[BaseException] = []

        def _t1() -> None:
            try:
                provider_r.release(sbx_r)
            except BaseException as exc:
                t1_err.append(exc)

        def _t2() -> None:
            try:
                entered_release.wait(timeout=5.0)
                sbx_r.close()
            except BaseException as exc:
                t2_err.append(exc)

        th1 = threading.Thread(target=_t1)
        th2 = threading.Thread(target=_t2)
        th1.start()
        th2.start()
        assert entered_release.wait(timeout=5.0)
        # Allow thread 1 to fail; thread 2 must wait on the RLock and then succeed on retry.
        allow_fail.set()
        th1.join(timeout=5.0)
        th2.join(timeout=5.0)

        assert len(t1_err) == 1 and isinstance(t1_err[0], RuntimeError)
        assert not t2_err
        assert release_calls == 2
        assert sbx_r._closed is True
    finally:
        provider_r.close()

    # 3. Real SandboxHandle + SubstrateEnvClientRuntime + SubstrateBackendDriver.
    client, fakes = fake_stack
    created_env = await client.create(
        "env-real-release-retry", atespace="ate-env", template_name="tmpl"
    )

    def _run_real_substrate_release_checks() -> None:
        sb_driver = SubstrateBackendDriver(
            api_endpoint=client.endpoint, atespace="ate-env"
        )
        try:
            # When backend.release() raises, SandboxHandle closes SubstrateEnvClientRuntime
            # so is_alive() returns False and exec() raises RuntimeError, while wrapper remains open for retry.
            sync_rt = SubstrateEnvClientRuntime(
                endpoint=client.endpoint, env_id=created_env.id
            )

            class _FailOnceBackend(MockBackendDriver):
                def __init__(self) -> None:
                    super().__init__()
                    self.failed = False

                def release(self, instance_id: str, recycle: bool = False) -> None:
                    if not self.failed:
                        self.failed = True
                        raise RuntimeError("driver release error")

            handle = SandboxHandle(
                sandbox_id=created_env.id,
                endpoint=client.endpoint,
                task=None,  # type: ignore[arg-type]
                run_id="run-real-release-retry",
                backend=_FailOnceBackend(),
                runtime=sync_rt,
            )

            class _SingleHandleFleet:
                def acquire(self, task: Any) -> SandboxHandle:
                    return handle

                def release(self, h: SandboxHandle) -> None:
                    h.release()

                def close(self) -> None:
                    pass

            p_real = SubstrateSandboxProvider(_SingleHandleFleet())
            sbx_real = p_real.acquire(_spec())
            assert sbx_real.is_alive() is True
            with pytest.raises(RuntimeError, match="driver release error"):
                sbx_real.close()
            # Runtime was closed by SandboxHandle._release_sync even though release raised.
            assert sync_rt._closed is True
            assert sbx_real.is_alive() is False
            with pytest.raises(RuntimeError):
                sbx_real.exec("echo hi")
            assert sbx_real._closed is False
            sbx_real.close()
            assert sbx_real._closed is True

            # SubstrateBackendDriver.release_async catches client.delete() errors and defers cleanup to teardown/close.
            sb_fleet = SandboxFleet(
                FleetConfig(
                    backend="substrate",
                    endpoint=client.endpoint,
                    tenancy="ate-env",
                    template="tmpl",
                ),
                driver=sb_driver,
            )
            p_sb = SubstrateSandboxProvider(sb_fleet)
            sbx_sb = p_sb.acquire(_spec())
            sid = sbx_sb.sandbox_id
            fakes.environments.delete_fail_codes[sid] = (
                grpc.StatusCode.FAILED_PRECONDITION,
                "busy",
            )
            try:
                with sb_fleet._obs.run("tx40-deferred-delete") as run_report:
                    sbx_sb.close()
                    assert sbx_sb._closed is True
                    sbx_sb.close()  # idempotent
                assert run_report.release_errors == 1
                assert sid in sb_driver._owned_actors
                assert ("ate-env", sid) in fakes.environments.environments
                assert fakes.environments.deleted_call_ids.count(sid) == 1
            finally:
                fakes.environments.delete_fail_codes.pop(sid, None)
            p_sb.close()
            assert ("ate-env", sid) not in fakes.environments.environments
            assert sb_driver._loop_runner is None
        finally:
            sb_driver.close()

    await asyncio.to_thread(_run_real_substrate_release_checks)


def test_tx41_release_rollout_before_grade_validation_and_ordering() -> None:
    """TX-41: Validates grade_spec pre-release, waits for in-flight release, orders handle release."""
    # 1. Invalid grade_spec raises BEFORE releasing rollout_sandbox.
    fleet, driver = _make_fleet()
    provider = SubstrateSandboxProvider(fleet)
    try:
        rollout_sbx = provider.acquire(_spec("t1", IMG_A, "public"))
        with pytest.raises(ValueError, match="network_mode"):
            with release_rollout_before_grade(
                provider, rollout_sbx, _spec("t1", IMG_A, "allowlist")
            ):
                pass
        assert rollout_sbx._closed is False
        assert len(fleet._active_handles) == 1

        bad_grade = SandboxSpec(
            task_id="t1",
            primary=ContainerSpec(name="agent-runtime", image=IMG_A, cpu_request="4"),
        )
        with pytest.raises(ValueError, match="cpu_request"):
            with release_rollout_before_grade(provider, rollout_sbx, bad_grade):
                pass
        assert rollout_sbx._closed is False
        assert len(fleet._active_handles) == 1

        # Happy path: releases rollout before acquiring deny-all grade.
        with release_rollout_before_grade(
            provider, rollout_sbx, _spec("t1", IMG_A, "public")
        ) as (
            grade_sbx,
            transition,
        ):
            assert isinstance(transition, CleanGradeTransition)
            assert transition.rollout_released_before_grade_acquire is True
            assert transition.handle_release_s >= 0.0
            assert transition.grade_acquire_s >= 0.0
            assert transition.rollout_sandbox_id == rollout_sbx.sandbox_id
            assert transition.grade_sandbox_id == grade_sbx.sandbox_id
            assert grade_sbx.spec.network_mode == "deny-all"
            assert rollout_sbx._closed is True
            assert len(fleet._active_handles) == 1
            assert driver.acquires[-1] == (IMG_A, EgressPolicy())

        assert len(fleet._active_handles) == 0
    finally:
        provider.close()

    # 2. Two-thread test: release_rollout_before_grade waits for in-flight rollout release.
    release_started = threading.Event()
    finish_release = threading.Event()
    peak_active = {"n": 0}
    release_finished = {"done": False}
    acquired_after_release = {"ok": False}

    class _SlowReleaseDriver(_PoolDriver):
        def release(self, instance_id: str, recycle: bool = False) -> None:
            if not release_finished["done"]:
                release_started.set()
                finish_release.wait(timeout=5.0)
                super().release(instance_id, recycle=recycle)
                release_finished["done"] = True
                return
            super().release(instance_id, recycle=recycle)

        def acquire(
            self,
            template_id: str,
            run_id: str,
            timeout_s: float = 180.0,
            rootfs_image: str | None = None,
            egress_policy: EgressPolicy | None = None,
        ) -> Any:
            if release_started.is_set():
                acquired_after_release["ok"] = release_finished["done"]
            return super().acquire(
                template_id,
                run_id,
                timeout_s,
                rootfs_image,
                egress_policy=egress_policy,
            )

    fleet_w, _ = _make_fleet(driver=_SlowReleaseDriver())
    provider_w = SubstrateSandboxProvider(fleet_w)
    try:
        rollout = provider_w.acquire(_spec("t1", IMG_A, "public"))
        t2_errors: list[BaseException] = []

        def _t1() -> None:
            provider_w.release(rollout)

        def _t2() -> None:
            try:
                release_started.wait(timeout=5.0)
                with release_rollout_before_grade(
                    provider_w, rollout, _spec("t1", IMG_A, "public")
                ):
                    peak_active["n"] = max(
                        peak_active["n"], len(fleet_w._active_handles)
                    )
            except BaseException as exc:
                t2_errors.append(exc)

        th1 = threading.Thread(target=_t1)
        th2 = threading.Thread(target=_t2)
        th1.start()
        th2.start()
        assert release_started.wait(timeout=5.0)
        finish_release.set()
        th1.join(timeout=5.0)
        th2.join(timeout=5.0)

        assert not t2_errors
        assert acquired_after_release["ok"] is True
        assert peak_active["n"] == 1
        assert len(fleet_w._active_handles) == 0
    finally:
        provider_w.close()


def test_tx42_release_rollout_before_grade_error_cleanup_and_preservation(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """TX-42: Releases grade sandbox on exit, logs release failure without masking grading error, and re-raises on clean body."""
    # 1. Failing grade_sandbox.sandbox_id still releases grade_sandbox.
    released: list[Any] = []

    class _BadGradeIdSandbox:
        @property
        def sandbox_id(self) -> str:
            raise RuntimeError("sandbox_id lookup failed")

    class _GoodRolloutSandbox:
        sandbox_id = "rollout-1"

    class _CustomProvider:
        def __init__(self, *, grade_sbx: Any, fail_grade_release: bool = False) -> None:
            self._grade_sbx = grade_sbx
            self._fail_grade_release = fail_grade_release

        def acquire(self, spec: SandboxSpec) -> Any:
            return self._grade_sbx

        def release(self, sandbox: Any) -> None:
            released.append(sandbox)
            if self._fail_grade_release and sandbox is self._grade_sbx:
                raise RuntimeError("release exploded")

        def close(self) -> None:
            pass

    bad_grade = _BadGradeIdSandbox()
    p1 = _CustomProvider(grade_sbx=bad_grade)
    with pytest.raises(RuntimeError, match="sandbox_id lookup failed"):
        with release_rollout_before_grade(
            p1,
            _GoodRolloutSandbox(),
            _spec("t1", IMG_A, "public"),  # type: ignore[arg-type]
        ):
            pass
    assert bad_grade in released

    # 2. Grading raises SandboxLostError AND release raises RuntimeError -> SandboxLostError preserved.
    released.clear()

    class _GoodGradeSandbox:
        sandbox_id = "grade-1"

    good_grade = _GoodGradeSandbox()
    p2 = _CustomProvider(grade_sbx=good_grade, fail_grade_release=True)
    with caplog.at_level(logging.WARNING, logger=sp_mod.__name__):
        with pytest.raises(SandboxLostError, match="actor crashed"):
            with release_rollout_before_grade(
                p2,
                _GoodRolloutSandbox(),
                _spec("t1", IMG_A, "public"),  # type: ignore[arg-type]
            ):
                raise SandboxLostError(
                    "actor crashed", reason="crashed", retryable=True
                )
    assert good_grade in released
    assert any("Failed to release grading sandbox" in r.message for r in caplog.records)

    # 2b. Clean grading body + failing release re-raises the release error.
    released.clear()
    p2_clean = _CustomProvider(grade_sbx=good_grade, fail_grade_release=True)
    with pytest.raises(RuntimeError, match="release exploded"):
        with release_rollout_before_grade(
            p2_clean,
            _GoodRolloutSandbox(),
            _spec("t1", IMG_A, "public"),  # type: ignore[arg-type]
        ):
            pass
    assert good_grade in released

    # 3. KeyboardInterrupt during post-acquire timing still releases grade_sandbox.
    released.clear()
    ticks = iter([1.0, 2.0, 3.0, KeyboardInterrupt()])

    def _fake_monotonic() -> float:
        val = next(ticks)
        if isinstance(val, BaseException):
            raise val
        return val

    p3 = _CustomProvider(grade_sbx=good_grade)
    monkeypatch.setattr(sp_mod, "time", SimpleNamespace(monotonic=_fake_monotonic))
    with pytest.raises(KeyboardInterrupt):
        with release_rollout_before_grade(
            p3,
            _GoodRolloutSandbox(),
            _spec("t1", IMG_A, "public"),  # type: ignore[arg-type]
        ):
            pass
    assert good_grade in released


def test_tx35_acquire_deep_copies_nested_metadata():
    """TX-35/TX-37: acquire() deep-copies nested metadata so post-acquire mutations do not alias task.metadata."""
    captured_tasks: list[Any] = []
    fleet, _ = _make_fleet()
    orig_acquire = fleet.acquire

    def _capture_acquire(task: Any, *args: Any, **kwargs: Any) -> Any:
        captured_tasks.append(task)
        return orig_acquire(task, *args, **kwargs)

    fleet.acquire = _capture_acquire  # type: ignore[method-assign]
    provider = SubstrateSandboxProvider(fleet)
    try:
        spec = _spec("nested-meta", IMG_A, "public", metadata={"nested": ["a"]})
        sbx = provider.acquire(spec)
        spec.metadata["nested"].append("mutated")
        assert captured_tasks[0].metadata["nested"] == ["a"]
        provider.release(sbx)
    finally:
        provider.close()


def test_tx38_shared_mode_keep_finished_empty_step_and_wait_forwarding():
    """TX-38: shared deny-all mode forwards wait= and ages finished steps on empty warm_step()."""
    wait_calls: list[bool] = []

    class _WaitRecordingWarmer(LookaheadWarmer):
        def add(
            self,
            step: int,
            counts: Mapping[str, int],
            *,
            wait: bool = False,
        ) -> Any:
            wait_calls.append(wait)
            return super().add(step, counts, wait=wait)

    fleet, drv = _make_fleet(egress_policy=EgressPolicy())
    p = SubstrateSandboxProvider(
        fleet, keep_finished=1, warmer_cls=_WaitRecordingWarmer
    )
    try:
        p.warm_step(0, [_spec("sh0", IMG_A, "public")], wait=True)
        p.finish_step(0)
        assert drv.idle(IMG_A, EgressPolicy()) == 1
        # Empty step 1 still calls shared warmer.add(1, {}, wait=False), aging out finished step 0.
        p.warm_step(1, [], wait=False)
        assert wait_calls == [True, False]
        p.finish_step(1)
        assert drv.idle(IMG_A, EgressPolicy()) == 0
    finally:
        p.close()


def test_tx38_warmer_rollback_finish_consistency_and_shutdown_interrupts(caplog):
    """TX-38: error consistency on rollback/finish_step, KeyboardInterrupt re-close, and narrow lock window."""

    # 1. warm_step() rollback where rollout.finish(0) raises AFTER popping _live leaves 0 out of _live_steps.
    class _FailOnUnwarmDriver(_PoolDriver):
        def __init__(self) -> None:
            super().__init__()
            self.fail_on_unwarm_once = False

        def unwarm_pool(
            self,
            template_id: str,
            rootfs_image: str | None = None,
            egress_policy: EgressPolicy | None = None,
        ) -> None:
            if self.fail_on_unwarm_once:
                self.fail_on_unwarm_once = False
                raise RuntimeError("rollback unwarm boom")
            super().unwarm_pool(
                template_id, rootfs_image=rootfs_image, egress_policy=egress_policy
            )

    class _GradingAddFailsEarlyWarmer(LookaheadWarmer):
        fail_grading = True

        def add(
            self,
            step: int,
            counts: Mapping[str, int],
            *,
            wait: bool = False,
        ) -> Any:
            if self.fail_grading and self.egress_policy == EgressPolicy():
                raise RuntimeError("grading add boom before _live")
            return super().add(step, counts, wait=wait)

    def _fail_fast_warmer(fleet_arg: Any, **kw: Any) -> LookaheadWarmer:
        return _GradingAddFailsEarlyWarmer(fleet_arg, fail_fast=True, **kw)

    drv1 = _FailOnUnwarmDriver()
    drv1.fail_on_unwarm_once = True
    fleet1, _ = _make_fleet(driver=drv1)
    p1 = SubstrateSandboxProvider(fleet1, warmer_cls=_fail_fast_warmer)
    try:
        with pytest.raises(RuntimeError, match="grading add boom before _live"):
            p1.warm_step(
                0,
                [_spec("rb0", IMG_A, "public")],
                include_grading_pool=True,
                wait=True,
            )
        # LookaheadWarmer popped step 0 from _live before _apply_sync() raised; provider matches it.
        assert 0 not in p1._live_steps
        assert p1._rollout_warmer is not None and 0 not in p1._rollout_warmer._live
        _GradingAddFailsEarlyWarmer.fail_grading = False
        # Step 0 can now be re-added cleanly without false ValueError.
        p1.warm_step(
            0, [_spec("rb0", IMG_A, "public")], include_grading_pool=True, wait=True
        )
        p1.finish_step(0)
    finally:
        _GradingAddFailsEarlyWarmer.fail_grading = True
        p1.close()

    # 2. finish_step(0) interrupted BEFORE _live.pop(0) keeps 0 in _live_steps so retry succeeds.
    fleet2, drv2 = _make_fleet()
    p2 = SubstrateSandboxProvider(fleet2)
    try:
        p2.warm_step(0, [_spec("fi0", IMG_A, "public")], wait=True)
        orig_acq_count = fleet2.acquired_count
        interrupted = [False]

        def _interrupt_once(*args: Any, **kwargs: Any) -> int:
            if not interrupted[0]:
                interrupted[0] = True
                raise KeyboardInterrupt("cancel during observe_claims")
            return orig_acq_count(*args, **kwargs)

        fleet2.acquired_count = _interrupt_once  # type: ignore[method-assign]
        with pytest.raises(KeyboardInterrupt, match="cancel during observe_claims"):
            p2.finish_step(0)
        assert 0 in p2._live_steps
        assert p2._rollout_warmer is not None and 0 in p2._rollout_warmer._live
        # Retry finishes cleanly and unwarmes the pool.
        p2.finish_step(0)
        assert 0 not in p2._live_steps
        assert drv2.idle(IMG_A, None) == 0
    finally:
        p2.close()

    # 3. close() mid-finish_step() aborts remaining warmer and re-closes fleet.
    in_finish = threading.Event()
    resume_finish = threading.Event()
    close_count = [0]

    class _FinishRaceDriver(_PoolDriver):
        def unwarm_pool(
            self,
            template_id: str,
            rootfs_image: str | None = None,
            egress_policy: EgressPolicy | None = None,
        ) -> None:
            if not in_finish.is_set():
                in_finish.set()
                assert resume_finish.wait(timeout=5.0)
            super().unwarm_pool(
                template_id, rootfs_image=rootfs_image, egress_policy=egress_policy
            )

        def close(self) -> None:
            close_count[0] += 1
            super().close()

    fleet3, _ = _make_fleet(driver=_FinishRaceDriver())
    p3 = SubstrateSandboxProvider(fleet3)
    p3.warm_step(
        0, [_spec("mf0", IMG_A, "public")], include_grading_pool=True, wait=True
    )
    grading_finish_calls = [0]
    assert p3._grading_warmer is not None
    orig_grading_finish = p3._grading_warmer.finish

    def _spy_grading_finish(step: int) -> Any:
        grading_finish_calls[0] += 1
        return orig_grading_finish(step)

    p3._grading_warmer.finish = _spy_grading_finish  # type: ignore[method-assign]
    finish_err: list[BaseException] = []

    def _run_finish() -> None:
        try:
            p3.finish_step(0)
        except BaseException as exc:
            finish_err.append(exc)

    th_fin = threading.Thread(target=_run_finish)
    th_fin.start()
    try:
        assert in_finish.wait(timeout=5.0)
        p3.close()
    finally:
        resume_finish.set()
        th_fin.join(timeout=5.0)
    assert len(finish_err) == 1 and isinstance(finish_err[0], RuntimeError)
    assert grading_finish_calls[0] == 0
    assert close_count[0] >= 2

    # 4. KeyboardInterrupt in deferred _close_warmers_locked() still re-closes fleet.
    closes_4 = [0]

    class _KIFleet:
        config = None

        def close(self) -> None:
            closes_4[0] += 1

    class _KIWarmer:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def close(self) -> Any:
            raise KeyboardInterrupt("warmer close interrupted")

    p4 = SubstrateSandboxProvider(_KIFleet(), warmer_cls=_KIWarmer)
    p4._rollout_warmer = _KIWarmer()
    p4._closed = True
    p4._deferred_warmer_close = True
    with pytest.raises(KeyboardInterrupt, match="warmer close interrupted"):
        with p4._warmer_lock:
            p4._finalize_warmer_op_locked(exc_propagating=False)
    assert closes_4[0] == 1

    # 5. KeyboardInterrupt in late fleet.release() still re-closes fleet.
    closes_5 = [0]

    class _LateReleaseKIFleet:
        config = None

        def acquire(self, task: Any) -> Any:
            p5._closed = True
            p5._fleet_closed = True
            return SimpleNamespace(sandbox_id="late-ki")

        def release(self, handle: Any) -> None:
            raise KeyboardInterrupt("release interrupted")

        def close(self) -> None:
            closes_5[0] += 1

    p5 = SubstrateSandboxProvider(_LateReleaseKIFleet())
    with pytest.raises(KeyboardInterrupt, match="release interrupted"):
        p5.acquire(_spec("late-ki", IMG_A, "public"))
    assert closes_5[0] == 1

    # 6. KeyboardInterrupt in _acquire_cv.wait() still runs need_reclose and logs displaced first_err.
    closes_6 = [0]

    class _WaitKIFleet:
        config = None

        def close(self) -> None:
            closes_6[0] += 1

    class _BoomWarmer:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def close(self) -> Any:
            raise RuntimeError("warmer-boom")

    p6 = SubstrateSandboxProvider(_WaitKIFleet(), warmer_cls=_BoomWarmer)
    p6._rollout_warmer = _BoomWarmer()
    p6._inflight_acquires[threading.get_ident() + 9999] = 1
    p6._reclose_needed = True

    class _FakeCV:
        def wait(self, timeout: float | None = None) -> bool:
            raise KeyboardInterrupt("wait interrupted")

        def notify_all(self) -> None:
            pass

    p6._acquire_cv = _FakeCV()  # type: ignore[assignment]
    with caplog.at_level(logging.WARNING, logger=sp_mod.__name__):
        with pytest.raises(KeyboardInterrupt, match="wait interrupted"):
            p6.close()
    assert closes_6[0] == 2
    assert p6._reclose_needed is False
    assert any("warmer-boom" in r.message for r in caplog.records)

    # 7. need_reclose in close() runs second fleet.close() when late acquire sets _reclose_needed.
    closes_7 = [0]

    class _RecloseFleet:
        config = None

        def close(self) -> None:
            closes_7[0] += 1
            if closes_7[0] == 1:
                p7._reclose_needed = True

    p7 = SubstrateSandboxProvider(_RecloseFleet())
    p7.close()
    assert closes_7[0] == 2

    # 8. Narrow lock-release window: close() runs right after _finalize_warmer_op_locked()
    #    before _warmer_lock releases -> _rollout_warmer is still closed to None.
    fleet8, _ = _make_fleet()
    p8 = SubstrateSandboxProvider(fleet8)
    orig_finalize = p8._finalize_warmer_op_locked
    after_finalize = threading.Event()
    resume_after_finalize = threading.Event()
    hooked = [False]

    def _paused_finalize(*, exc_propagating: bool, raise_if_closed: bool = True) -> None:
        orig_finalize(exc_propagating=exc_propagating, raise_if_closed=raise_if_closed)
        if not hooked[0]:
            hooked[0] = True
            after_finalize.set()
            assert resume_after_finalize.wait(timeout=5.0)

    p8._finalize_warmer_op_locked = _paused_finalize  # type: ignore[method-assign]
    warm8_err: list[BaseException] = []

    def _run_warm8() -> None:
        try:
            p8.warm_step(0, [_spec("win0", IMG_A, "public")], wait=False)
        except BaseException as exc:
            warm8_err.append(exc)

    th_w8 = threading.Thread(target=_run_warm8)
    th_w8.start()
    try:
        assert after_finalize.wait(timeout=5.0)
        p8.close()
    finally:
        resume_after_finalize.set()
        th_w8.join(timeout=5.0)
    assert p8._rollout_warmer is None
    assert p8._deferred_warmer_close is False
    assert len(warm8_err) == 1 and isinstance(warm8_err[0], RuntimeError)

    # 9. Same-thread nested provider.close() inside fleet.close() skips nested fleet.close(),
    #    sets _reclose_needed, runs outer re-close (max_depth == 1, calls == 2, _reclose_needed == False).
    nested_depth = [0]
    nested_max_depth = [0]
    nested_calls = [0]
    nested_triggered = [False]

    class _NestedCloseFleet:
        config = None

        def close(self) -> None:
            nested_depth[0] += 1
            nested_max_depth[0] = max(nested_max_depth[0], nested_depth[0])
            nested_calls[0] += 1
            try:
                if not nested_triggered[0]:
                    nested_triggered[0] = True
                    p9.close()
            finally:
                nested_depth[0] -= 1

    p9 = SubstrateSandboxProvider(_NestedCloseFleet())
    p9.close()
    assert nested_max_depth[0] == 1
    assert nested_calls[0] == 2
    assert p9._reclose_needed is False

    # 10. Competing threads calling provider.close() never overlap inside fleet.close() (max_concurrent == 1).
    comp_in_close = threading.Event()
    comp_release = threading.Event()
    comp_mu = threading.Lock()
    comp_active = [0]
    comp_max_active = [0]
    comp_calls = [0]

    class _CompetingCloseFleet:
        config = None

        def close(self) -> None:
            with comp_mu:
                comp_active[0] += 1
                comp_max_active[0] = max(comp_max_active[0], comp_active[0])
                comp_calls[0] += 1
                first = comp_calls[0] == 1
            try:
                if first:
                    comp_in_close.set()
                    assert comp_release.wait(timeout=5.0)
            finally:
                with comp_mu:
                    comp_active[0] -= 1

    p10 = SubstrateSandboxProvider(_CompetingCloseFleet())
    t10_a = threading.Thread(target=p10.close)
    t10_b = threading.Thread(target=p10.close)
    t10_a.start()
    try:
        assert comp_in_close.wait(timeout=5.0)
        t10_b.start()
        # Give t10_b a moment to contend on _close_lock before releasing t10_a.
        time.sleep(0.03)
        assert comp_max_active[0] == 1
        assert comp_calls[0] == 1
    finally:
        comp_release.set()
        t10_a.join(timeout=5.0)
        t10_b.join(timeout=5.0)
    assert comp_max_active[0] == 1
    assert comp_calls[0] == 2

    # 11. Second _warmer_lock.acquire(blocking=False) in close() closes warmers if first acquire missed
    #     a concurrent release right before _deferred_warmer_close was set.
    w11_closed = [0]

    class _W11Warmer:
        def close(self) -> Any:
            w11_closed[0] += 1
            return None

    class _RetryLock:
        def __init__(self) -> None:
            self.attempts = 0
            self.released = 0

        def acquire(self, blocking: bool = True) -> bool:
            self.attempts += 1
            return self.attempts >= 2

        def release(self) -> None:
            self.released += 1

    fleet11, _ = _make_fleet()
    p11 = SubstrateSandboxProvider(fleet11)
    p11._rollout_warmer = _W11Warmer()
    retry_lock = _RetryLock()
    p11._warmer_lock = retry_lock  # type: ignore[assignment]
    p11.close()
    assert retry_lock.attempts == 2
    assert retry_lock.released == 1
    assert w11_closed[0] == 1
    assert p11._rollout_warmer is None
    assert p11._deferred_warmer_close is False


@pytest.mark.asyncio
async def test_tx38_substrate_driver_close_races_do_not_hang_or_leak_loop_runner(
    fake_stack, caplog
):
    """TX-38: close() racing with warm_step, finish_step, slow acquire, two late acquires, and close_warmers on SubstrateBackendDriver."""
    from ate_env_rl.backend.substrate import SubstrateBackendDriver

    client, fakes = fake_stack
    endpoint = client.endpoint
    test_loop = asyncio.get_running_loop()

    def _make_provider() -> tuple[SubstrateSandboxProvider, SubstrateBackendDriver]:
        drv = SubstrateBackendDriver(api_endpoint=endpoint, atespace="ate-env")
        fleet = SandboxFleet(
            FleetConfig(backend="substrate", endpoint=endpoint, template=T),
            driver=drv,
        )
        return SubstrateSandboxProvider(fleet), drv

    # (a) close() during warm_step() overlapping an actual in-flight CreateEnvironment RPC
    def _case_warm_step() -> None:
        p, drv = _make_provider()
        in_rpc = threading.Event()
        release_rpc = asyncio.Event()
        orig_check_auth = fakes.environments._check_auth
        stalled_once = [False]

        async def _stalled_check_auth(context: Any) -> Any:
            if not stalled_once[0]:
                stalled_once[0] = True
                in_rpc.set()
                try:
                    await asyncio.wait_for(release_rpc.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    pass
            return await orig_check_auth(context)

        fakes.environments._check_auth = _stalled_check_auth  # type: ignore[method-assign]
        errs: list[BaseException] = []

        def _worker() -> None:
            try:
                p.warm_step(0, [_spec("sw0", IMG_A, "public")], wait=True)
            except BaseException as exc:
                errs.append(exc)

        th = threading.Thread(target=_worker, daemon=True)
        th.start()
        try:
            assert in_rpc.wait(timeout=5.0)
            p.close()
        finally:
            test_loop.call_soon_threadsafe(release_rpc.set)
            fakes.environments._check_auth = orig_check_auth  # type: ignore[method-assign]
            th.join(timeout=5.0)
        assert not th.is_alive()
        assert stalled_once[0] is True
        assert len(errs) == 1 and isinstance(errs[0], RuntimeError)
        assert "closed" in str(errs[0])
        assert drv._loop_runner is None

    # (b) close() during finish_step() overlapping an actual in-flight DeleteEnvironment RPC
    def _case_finish_step() -> None:
        p, drv = _make_provider()
        p.warm_step(0, [_spec("sf0", IMG_A, "public")], wait=True)
        in_rpc = threading.Event()
        release_rpc = asyncio.Event()
        orig_check_auth = fakes.environments._check_auth
        stalled_once = [False]

        async def _stalled_check_auth(context: Any) -> Any:
            if not stalled_once[0]:
                stalled_once[0] = True
                in_rpc.set()
                try:
                    await asyncio.wait_for(release_rpc.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    pass
            return await orig_check_auth(context)

        fakes.environments._check_auth = _stalled_check_auth  # type: ignore[method-assign]
        errs: list[BaseException] = []

        def _worker() -> None:
            try:
                p.finish_step(0)
            except BaseException as exc:
                errs.append(exc)

        th = threading.Thread(target=_worker, daemon=True)
        th.start()
        try:
            assert in_rpc.wait(timeout=5.0)
            p.close()
        finally:
            test_loop.call_soon_threadsafe(release_rpc.set)
            fakes.environments._check_auth = orig_check_auth  # type: ignore[method-assign]
            th.join(timeout=5.0)
        assert not th.is_alive()
        assert stalled_once[0] is True
        assert len(errs) == 1 and isinstance(errs[0], RuntimeError)
        assert "closed" in str(errs[0])
        assert drv._loop_runner is None

    # (c) close() during slow CreateEnvironment RPC on fake_stack
    def _case_slow_create_environment() -> None:
        p, drv = _make_provider()
        in_create = threading.Event()
        release_create = asyncio.Event()
        orig_check_auth = fakes.environments._check_auth
        stalled_once = [False]

        async def _stalled_check_auth(context: Any) -> Any:
            if not stalled_once[0]:
                stalled_once[0] = True
                in_create.set()
                try:
                    await asyncio.wait_for(release_create.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    pass
            return await orig_check_auth(context)

        fakes.environments._check_auth = _stalled_check_auth  # type: ignore[method-assign]
        acq_errs: list[BaseException] = []
        close_errs: list[BaseException] = []

        def _acq() -> None:
            try:
                p.acquire(_spec("slow-create", IMG_A, "public"))
            except BaseException as exc:
                acq_errs.append(exc)

        def _do_close() -> None:
            try:
                p.close()
            except BaseException as exc:
                close_errs.append(exc)

        th = threading.Thread(target=_acq, daemon=True)
        th.start()
        close_elapsed = 0.0
        try:
            assert in_create.wait(timeout=5.0)
            t0 = time.monotonic()
            close_th = threading.Thread(target=_do_close, daemon=True)
            close_th.start()
            close_th.join(timeout=10.0)
            close_elapsed = time.monotonic() - t0
            assert not close_th.is_alive()
        finally:
            test_loop.call_soon_threadsafe(release_create.set)
            fakes.environments._check_auth = orig_check_auth  # type: ignore[method-assign]
            th.join(timeout=5.0)
        assert close_elapsed < 4.5, f"close() stalled for {close_elapsed:.2f}s"
        assert not th.is_alive()
        assert close_errs == []
        assert len(acq_errs) == 1
        assert isinstance(acq_errs[0], RuntimeError) and "closed" in str(acq_errs[0]), acq_errs
        assert drv._loop_runner is None

    # (c2) close() while a failing fleet.acquire() is in flight re-closes restarted driver and raises closed error
    def _case_failed_late_acquire() -> None:
        p, drv = _make_provider()
        in_acq = threading.Event()
        release_acq = threading.Event()
        orig_acquire = drv.acquire

        def _failing_late_acquire(*args: Any, **kwargs: Any) -> Any:
            in_acq.set()
            assert release_acq.wait(timeout=5.0)
            # Touch the driver after close() so a new LoopRunner starts, then fail.
            try:
                orig_acquire(*args, **kwargs)
            except Exception:
                pass
            raise RuntimeError("backend create failed after close")

        drv.acquire = _failing_late_acquire  # type: ignore[method-assign]
        acq_errs: list[BaseException] = []

        def _acq() -> None:
            try:
                p.acquire(_spec("fail-late", IMG_A, "public"))
            except BaseException as exc:
                acq_errs.append(exc)

        th = threading.Thread(target=_acq, daemon=True)
        th.start()
        try:
            assert in_acq.wait(timeout=5.0)
            p.close()
        finally:
            release_acq.set()
            th.join(timeout=5.0)
        assert not th.is_alive()
        assert len(acq_errs) == 1
        assert isinstance(acq_errs[0], RuntimeError) and "closed" in str(acq_errs[0]), acq_errs
        assert isinstance(acq_errs[0].__cause__, RuntimeError)
        assert drv._loop_runner is None

    # (f) close() returning before real SubstrateBackendDriver.release() finishes still re-closes driver
    def _case_late_release() -> None:
        p, drv = _make_provider()
        sbx = p.acquire(_spec("rel-race", IMG_A, "public"))
        in_rel = threading.Event()
        release_rel = threading.Event()
        orig_release = drv.release
        runner_ref: list[Any] = []

        def _slow_release(*args: Any, **kwargs: Any) -> Any:
            in_rel.set()
            assert release_rel.wait(timeout=5.0)
            res = orig_release(*args, **kwargs)
            runner_ref.append(drv._loop_runner)
            return res

        drv.release = _slow_release  # type: ignore[method-assign]
        rel_errs: list[BaseException] = []
        orig_drain_timeout = sp_mod._CLOSE_DRAIN_TIMEOUT_S

        def _do_rel() -> None:
            try:
                p.release(sbx)
            except BaseException as exc:
                rel_errs.append(exc)

        th_rel = threading.Thread(target=_do_rel, daemon=True)
        th_rel.start()
        try:
            assert in_rel.wait(timeout=5.0)
            sp_mod._CLOSE_DRAIN_TIMEOUT_S = 0.05
            # close() times out waiting for the in-flight release and returns first.
            p.close()
            assert p._fleet_closed is True
            release_rel.set()
        finally:
            sp_mod._CLOSE_DRAIN_TIMEOUT_S = orig_drain_timeout
            release_rel.set()
            th_rel.join(timeout=5.0)
        assert not th_rel.is_alive()
        assert rel_errs == []
        assert drv._loop_runner is None
        assert p._reclose_needed is False
        assert p._inflight_releases == {}
        assert p._late_recloses_inflight == {}
        if runner_ref and runner_ref[0] is not None:
            assert not runner_ref[0]._thread.is_alive()

    # (f2) Two overlapping late releases finishing after close() returns re-close fleet once,
    #      even if a late acquire entry is still registered in _inflight_acquires.
    def _case_two_late_releases() -> None:
        p, drv = _make_provider()
        sbx1 = p.acquire(_spec("rel2-a", IMG_A, "public"))
        sbx2 = p.acquire(_spec("rel2-b", IMG_A, "public"))
        both_in_rel = threading.Barrier(3, timeout=5.0)
        release_rel = threading.Event()
        exit_barrier = threading.Barrier(2, timeout=5.0)
        orig_release = drv.release
        orig_fleet_close = p._fleet.close
        close_calls = [0]

        def _counting_close() -> None:
            close_calls[0] += 1
            orig_fleet_close()

        def _slow_release(*args: Any, **kwargs: Any) -> Any:
            both_in_rel.wait()
            assert release_rel.wait(timeout=5.0)
            res = orig_release(*args, **kwargs)
            exit_barrier.wait()
            return res

        drv.release = _slow_release  # type: ignore[method-assign]
        p._fleet.close = _counting_close  # type: ignore[method-assign]
        rel_errs: list[BaseException] = []
        orig_drain_timeout = sp_mod._CLOSE_DRAIN_TIMEOUT_S

        def _do_rel(sbx: SubstrateSandbox) -> None:
            try:
                p.release(sbx)
            except BaseException as exc:
                rel_errs.append(exc)

        t1 = threading.Thread(target=_do_rel, args=(sbx1,), daemon=True)
        t2 = threading.Thread(target=_do_rel, args=(sbx2,), daemon=True)
        t1.start()
        t2.start()
        try:
            both_in_rel.wait()
            sp_mod._CLOSE_DRAIN_TIMEOUT_S = 0.05
            p.close()
            assert p._fleet_closed is True
            assert close_calls[0] == 1
            # Simulate a late acquire between its own re-close and unregistering.
            with p._state_lock:
                p._inflight_acquires[-1] = 1
            release_rel.set()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)
        finally:
            sp_mod._CLOSE_DRAIN_TIMEOUT_S = orig_drain_timeout
            with p._state_lock:
                p._inflight_acquires.pop(-1, None)
            release_rel.set()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)
        assert not t1.is_alive() and not t2.is_alive()
        assert rel_errs == []
        assert close_calls[0] == 2
        assert drv._loop_runner is None
        assert p._reclose_needed is False
        assert p._inflight_releases == {}
        assert p._late_recloses_inflight == {}

    # (f3) Late release whose fleet.release() raises after close() returns still re-closes fleet
    #      and propagates the original exception.
    def _case_late_release_exception() -> None:
        p, drv = _make_provider()
        sbx = p.acquire(_spec("rel-err", IMG_A, "public"))
        in_rel = threading.Event()
        release_rel = threading.Event()
        orig_release = drv.release

        def _failing_release(*args: Any, **kwargs: Any) -> Any:
            in_rel.set()
            assert release_rel.wait(timeout=5.0)
            orig_release(*args, **kwargs)
            raise RuntimeError("late release boom")

        drv.release = _failing_release  # type: ignore[method-assign]
        rel_errs: list[BaseException] = []
        orig_drain_timeout = sp_mod._CLOSE_DRAIN_TIMEOUT_S

        def _do_rel() -> None:
            try:
                p.release(sbx)
            except BaseException as exc:
                rel_errs.append(exc)

        th_rel = threading.Thread(target=_do_rel, daemon=True)
        th_rel.start()
        try:
            assert in_rel.wait(timeout=5.0)
            sp_mod._CLOSE_DRAIN_TIMEOUT_S = 0.05
            p.close()
            assert p._fleet_closed is True
            release_rel.set()
        finally:
            sp_mod._CLOSE_DRAIN_TIMEOUT_S = orig_drain_timeout
            release_rel.set()
            th_rel.join(timeout=5.0)
        assert not th_rel.is_alive()
        assert len(rel_errs) == 1
        assert isinstance(rel_errs[0], RuntimeError) and "late release boom" in str(
            rel_errs[0]
        )
        assert drv._loop_runner is None
        assert p._reclose_needed is False
        assert p._inflight_releases == {}
        assert p._late_recloses_inflight == {}

    # (d) close() racing with two late acquire() handles returning after first fleet.close()
    def _case_two_late_acquires() -> None:
        p, drv = _make_provider()
        acquired_1 = threading.Event()
        acquired_2 = threading.Event()
        first_close_done = threading.Event()
        orig_fleet_acquire = p._fleet.acquire
        orig_fleet_close = p._fleet.close
        acq_lock = threading.Lock()
        count = [0]

        def _late_fleet_acquire(*args: Any, **kwargs: Any) -> Any:
            handle = orig_fleet_acquire(*args, **kwargs)
            with acq_lock:
                count[0] += 1
                idx = count[0]
            if idx == 1:
                acquired_1.set()
            else:
                acquired_2.set()
            assert first_close_done.wait(timeout=5.0)
            return handle

        def _tracking_fleet_close() -> None:
            with overlap_lock:
                in_close[0] += 1
                if in_release[0] > 0:
                    overlaps.append("close_during_release")
            try:
                first_close_done.set()
                time.sleep(0.03)
                orig_fleet_close()
            finally:
                with overlap_lock:
                    in_close[0] -= 1

        orig_fleet_release = p._fleet.release
        overlap_lock = threading.Lock()
        in_close = [0]
        in_release = [0]
        overlaps: list[str] = []

        def _tracking_fleet_release(*args: Any, **kwargs: Any) -> Any:
            with overlap_lock:
                in_release[0] += 1
                if in_close[0] > 0:
                    overlaps.append("release_during_close")
            try:
                return orig_fleet_release(*args, **kwargs)
            finally:
                with overlap_lock:
                    in_release[0] -= 1

        p._fleet.acquire = _late_fleet_acquire  # type: ignore[method-assign]
        p._fleet.close = _tracking_fleet_close  # type: ignore[method-assign]
        p._fleet.release = _tracking_fleet_release  # type: ignore[method-assign]
        errs: list[BaseException] = []
        close_errs: list[BaseException] = []

        def _acq(idx: int) -> None:
            try:
                p.acquire(_spec(f"la{idx}", IMG_A, "public"))
            except BaseException as exc:
                errs.append(exc)

        def _do_close() -> None:
            try:
                p.close()
            except BaseException as exc:
                close_errs.append(exc)

        t1 = threading.Thread(target=_acq, args=(1,), daemon=True)
        t2 = threading.Thread(target=_acq, args=(2,), daemon=True)
        t1.start()
        t2.start()
        try:
            assert acquired_1.wait(timeout=5.0)
            assert acquired_2.wait(timeout=5.0)
            close_th = threading.Thread(target=_do_close, daemon=True)
            close_th.start()
            close_th.join(timeout=10.0)
            assert not close_th.is_alive()
        finally:
            first_close_done.set()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)
        assert not t1.is_alive() and not t2.is_alive()
        assert close_errs == []
        assert overlaps == []
        assert len(errs) == 2
        assert all(
            isinstance(e, RuntimeError) and "closed" in str(e) for e in errs
        ), errs
        assert drv._loop_runner is None

    # (e) close() racing with close_warmers() with both warmers active and deterministic
    #     non-overlap between second warmer.close() and fleet.close()
    def _case_close_warmers() -> None:
        p, drv = _make_provider()
        p.warm_step(
            0,
            [_spec("cw0", IMG_A, "public")],
            include_grading_pool=True,
            wait=True,
        )
        assert p._rollout_warmer is not None and p._grading_warmer is not None
        entered = threading.Event()
        release_gate = threading.Event()
        orig_unwarm = drv.unwarm_pool
        orig_fleet_close = p._fleet.close
        orig_grading_close = p._grading_warmer.close
        overlap_lock = threading.Lock()
        in_fleet_close = [0]
        in_second_warmer_close = [0]
        warmer_overlaps: list[str] = []

        def _slow_unwarm(*args: Any, **kwargs: Any) -> Any:
            if not entered.is_set():
                entered.set()
                release_gate.wait(timeout=5.0)
            return orig_unwarm(*args, **kwargs)

        def _tracked_fleet_close() -> None:
            with overlap_lock:
                in_fleet_close[0] += 1
                if in_second_warmer_close[0] > 0:
                    warmer_overlaps.append("fleet_close_during_warmer_close")
            try:
                release_gate.set()
                time.sleep(0.03)
                orig_fleet_close()
            finally:
                with overlap_lock:
                    in_fleet_close[0] -= 1

        def _tracked_grading_close() -> Any:
            with overlap_lock:
                in_second_warmer_close[0] += 1
                if in_fleet_close[0] > 0:
                    warmer_overlaps.append("warmer_close_during_fleet_close")
            try:
                return orig_grading_close()
            finally:
                with overlap_lock:
                    in_second_warmer_close[0] -= 1

        drv.unwarm_pool = _slow_unwarm  # type: ignore[method-assign]
        p._fleet.close = _tracked_fleet_close  # type: ignore[method-assign]
        p._grading_warmer.close = _tracked_grading_close  # type: ignore[method-assign]
        cw_errs: list[BaseException] = []

        def _worker() -> None:
            try:
                p.close_warmers()
            except BaseException as exc:
                cw_errs.append(exc)

        th = threading.Thread(target=_worker, daemon=True)
        th.start()
        try:
            assert entered.wait(timeout=5.0)
            p.close()
        finally:
            release_gate.set()
            th.join(timeout=5.0)
        assert not th.is_alive()
        assert cw_errs == []
        assert warmer_overlaps == []
        assert p._deferred_warmer_close is False
        assert drv._loop_runner is None

    # (g) Post-close release(sbx2) starting as release(sbx1) enters fleet.close() after
    #     provider.close() is serialized under _close_lock with zero overlap and no error.
    def _case_post_close_release_serialized_against_reclose() -> None:
        p, drv = _make_provider()
        sbx1 = p.acquire(_spec("pc-rel1", IMG_A, "public"))
        sbx2 = p.acquire(_spec("pc-rel2", IMG_A, "public"))
        p.close()
        assert p._fleet_closed is True
        assert drv._loop_runner is None

        in_reclose = threading.Event()
        orig_fleet_close = p._fleet.close
        orig_fleet_release = p._fleet.release
        overlap_lock = threading.Lock()
        in_close = [0]
        in_rel = [0]
        overlaps: list[str] = []

        def _tracked_close() -> None:
            with overlap_lock:
                in_close[0] += 1
                if in_rel[0] > 0:
                    overlaps.append("close_during_release")
            try:
                in_reclose.set()
                time.sleep(0.05)
                orig_fleet_close()
            finally:
                with overlap_lock:
                    in_close[0] -= 1

        def _tracked_release(*args: Any, **kwargs: Any) -> Any:
            with overlap_lock:
                in_rel[0] += 1
                if in_close[0] > 0:
                    overlaps.append("release_during_close")
            try:
                return orig_fleet_release(*args, **kwargs)
            finally:
                with overlap_lock:
                    in_rel[0] -= 1

        p._fleet.close = _tracked_close  # type: ignore[method-assign]
        p._fleet.release = _tracked_release  # type: ignore[method-assign]
        errs: list[BaseException] = []

        def _rel1() -> None:
            try:
                p.release(sbx1)
            except BaseException as exc:
                errs.append(exc)

        def _rel2() -> None:
            try:
                p.release(sbx2)
            except BaseException as exc:
                errs.append(exc)

        t1 = threading.Thread(target=_rel1, daemon=True)
        t2 = threading.Thread(target=_rel2, daemon=True)
        t1.start()
        try:
            assert in_reclose.wait(timeout=5.0)
            t2.start()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)
        finally:
            if t1.is_alive():
                t1.join(timeout=2.0)
            if t2.is_alive():
                t2.join(timeout=2.0)
        assert not t1.is_alive() and not t2.is_alive()
        assert errs == []
        assert overlaps == []
        assert sbx1._closed is True and sbx2._closed is True
        assert drv._loop_runner is None

    # (h) Open-provider acquire failure, BaseException propagation during closed acquire,
    #     and acquire/release ending with _closed=True and _fleet_closed=False.
    def _case_acquire_and_release_edge_branches() -> None:
        # 1. Open-provider acquire() failure propagates original exception unchanged.
        p_open, drv_open = _make_provider()
        try:
            def _boom_open(*args: Any, **kwargs: Any) -> Any:
                raise ValueError("open acquire boom")

            p_open._fleet.acquire = _boom_open  # type: ignore[method-assign]
            with pytest.raises(ValueError, match="open acquire boom"):
                p_open.acquire(_spec("open-fail", IMG_A, "public"))
        finally:
            p_open.close()
        assert drv_open._loop_runner is None

        # 2. KeyboardInterrupt, SystemExit, and GeneratorExit during closed acquire propagate
        #    unchanged (not wrapped in RuntimeError) and still re-close the fleet.
        for base_exc_cls in (KeyboardInterrupt, SystemExit, GeneratorExit):
            p_be, drv_be = _make_provider()
            in_acq = threading.Event()
            go_acq = threading.Event()
            orig_acq = drv_be.acquire

            def _raise_base(*args: Any, _cls: type[BaseException] = base_exc_cls, **kwargs: Any) -> Any:
                in_acq.set()
                assert go_acq.wait(timeout=5.0)
                try:
                    orig_acq(*args, **kwargs)
                except Exception:
                    pass
                raise _cls("base exc")

            drv_be.acquire = _raise_base  # type: ignore[method-assign]
            be_errs: list[BaseException] = []

            def _run_be() -> None:
                try:
                    p_be.acquire(_spec("be-fail", IMG_A, "public"))
                except BaseException as exc:
                    be_errs.append(exc)

            th_be = threading.Thread(target=_run_be, daemon=True)
            th_be.start()
            try:
                assert in_acq.wait(timeout=5.0)
                p_be.close()
            finally:
                go_acq.set()
                th_be.join(timeout=5.0)
            assert not th_be.is_alive()
            assert len(be_errs) == 1 and type(be_errs[0]) is base_exc_cls
            assert drv_be._loop_runner is None

        # 3. acquire() failing and release() ending while _closed=True and _fleet_closed=False
        #    both set _reclose_needed=True so close() performs the final re-close pass.
        p_mid, drv_mid = _make_provider()
        sbx_mid = p_mid.acquire(_spec("mid-rel", IMG_A, "public"))
        with p_mid._state_lock:
            p_mid._closed = True
            p_mid._fleet_closed = False
            p_mid._reclose_needed = False

        # (3a) release() ending with _closed=True, _fleet_closed=False sets _reclose_needed=True.
        p_mid.release(sbx_mid)
        assert p_mid._reclose_needed is True

        # (3b) acquire() failing with _closed=True, _fleet_closed=False sets _reclose_needed=True.
        with p_mid._state_lock:
            p_mid._closed = False
            p_mid._reclose_needed = False

        def _close_mid_and_fail(*args: Any, **kwargs: Any) -> Any:
            with p_mid._state_lock:
                p_mid._closed = True
                p_mid._fleet_closed = False
            raise RuntimeError("mid-close acquire fail")

        p_mid._fleet.acquire = _close_mid_and_fail  # type: ignore[method-assign]
        with pytest.raises(RuntimeError, match="SubstrateSandboxProvider is closed"):
            p_mid.acquire(_spec("mid-acq", IMG_A, "public"))
        assert p_mid._reclose_needed is True
        p_mid.close()
        assert p_mid._reclose_needed is False
        assert drv_mid._loop_runner is None

    with caplog.at_level(logging.WARNING, logger=sp_mod.__name__):
        for case in (
            _case_warm_step,
            _case_finish_step,
            _case_slow_create_environment,
            _case_failed_late_acquire,
            _case_two_late_acquires,
            _case_close_warmers,
            _case_late_release,
            _case_two_late_releases,
            _case_late_release_exception,
            _case_post_close_release_serialized_against_reclose,
            _case_acquire_and_release_edge_branches,
        ):
            await asyncio.to_thread(case)
    sp_warnings = [
        r
        for r in caplog.records
        if r.name == sp_mod.__name__ and r.levelno >= logging.WARNING
    ]
    assert sp_warnings == [], sp_warnings
