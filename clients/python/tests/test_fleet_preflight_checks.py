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

"""Preflight pull-permission and disk-headroom checks: FL-101 to FL-108."""

from __future__ import annotations

import asyncio
import inspect
import math
from collections.abc import Sequence
from types import MappingProxyType
from typing import Any

import grpc
import pytest

from ate_env_rl import (
    AsyncSandboxFleet,
    FleetConfig,
    PreflightCheck,
    PreflightError,
    PreflightReport,
    PullCheckResult,
    SandboxFleet,
    Task,
)
from ate_env_rl._gen.ateenv.v1alpha import env_pb2
from ate_env_rl._preflight_checks import apply_headroom, repo_scope
from ate_env_rl.backend.base import BackendDriver
from ate_env_rl.backend.mock import MockBackendDriver
from ate_env_rl.backend.substrate import SubstrateBackendDriver
from ate_env_rl.client import Client
from ate_env_rl.config import ValidationError
from ate_env_rl.loop_runner import LoopRunner
from ate_env_rl.types import EnvironmentSpec, RawSandboxInstance

BASE = "tmpl-test"
DIGEST_A = "a" * 64
DIGEST_B = "b" * 64
DIGEST_C = "c" * 64
DIGEST_D = "d" * 64
IMG_A = f"docker.io/library/python@sha256:{DIGEST_A}"
IMG_B = f"docker.io/library/python@sha256:{DIGEST_B}"
IMG_AR_1 = f"us-central1-docker.pkg.dev/proj/repo-a/app-1@sha256:{DIGEST_A}"
IMG_AR_2 = f"us-central1-docker.pkg.dev/proj/repo-a/app-2@sha256:{DIGEST_B}"
IMG_AR_OTHER = f"us-central1-docker.pkg.dev/proj/repo-b/app-3@sha256:{DIGEST_C}"
IMG_GHCR = f"ghcr.io/org/tool@sha256:{DIGEST_D}"


def _golden(fakes, image: str, state=env_pb2.GOLDEN_SNAPSHOT_STATE_READY, error: str = "") -> None:
    digest = image.split("@sha256:", 1)[1]
    fakes.environments.image_templates[("ate-env", f"{BASE}-{digest[:12]}")] = env_pb2.ImageStatus(
        golden=state,
        golden_tag="g1" if state == env_pb2.GOLDEN_SNAPSHOT_STATE_READY else "",
        golden_error=error,
    )


def _setup_domains(fakes, domains: dict[str, list[str]] | None = None) -> None:
    fakes.environments.domain_nodes = (
        {"d0": ["node-1", "node-2"]} if domains is None else domains
    )
    fakes.environments.template_selectors[("ate-env", BASE)] = {}


def _cfg(client, **kw) -> FleetConfig:
    return FleetConfig(backend="substrate", endpoint=client.endpoint, template=BASE, **kw)


def _statuses(report: PreflightReport) -> dict[str, str]:
    return {c.name: c.status for c in report.checks}


def _sync_report(
    client,
    tasks: Sequence[Task],
    *,
    cfg_kw: dict[str, Any] | None = None,
    **report_kw: Any,
) -> PreflightReport:
    fleet = SandboxFleet(_cfg(client, **(cfg_kw or {})))
    try:
        fleet.load_tasks(tasks)
        return fleet.preflight_report(**report_kw)
    finally:
        fleet.close()


class _MinimalCustomDriver(BackendDriver):
    """Custom BackendDriver implementing only preflight() and preflight_checks(images)."""

    backend_name = "mock"

    def __init__(self, *, fail_preflight: bool = False) -> None:
        self.fail_preflight = fail_preflight
        self.preflight_calls = 0
        self.preflight_checks_calls: list[list[str]] = []

    def preflight(self) -> None:
        self.preflight_calls += 1
        if self.fail_preflight:
            raise RuntimeError("custom connectivity down")

    def preflight_checks(self, images: Sequence[str]) -> list[PreflightCheck]:
        self.preflight_checks_calls.append(list(images))
        return [
            *(PreflightCheck(f"image:{img}", "ok", "custom") for img in images),
            PreflightCheck("placement", "ok", "custom"),
        ]

    def ensure_template(self, env: EnvironmentSpec) -> str:
        return env.template_key()

    def warm_pool(self, template_id: str, replicas: int, wait: bool = True, run_id: str | None = None,
                  rootfs_image: str | None = None, egress_policy: Any = None) -> None:
        return None

    def unwarm_pool(self, template_id: str, rootfs_image: str | None = None,
                    egress_policy: Any = None) -> None:
        return None

    def acquire(self, template_id: str, run_id: str, timeout_s: float = 180.0,
                rootfs_image: str | None = None, egress_policy: Any = None) -> RawSandboxInstance:
        return RawSandboxInstance("inst-1", "mock://1", template_id, run_id)

    def release(self, instance_id: str, recycle: bool = False) -> None:
        return None

    def reap(self, run_id: str) -> int:
        return 0


# ---------------------------------------------------------------------------
# FL-101: opt-in check_pull, backwards compatibility, validation
# ---------------------------------------------------------------------------


async def test_fl101_preflight_report_skips_pull_by_default(fake_stack):
    """FL-101: check_pull is keyword-only and defaults to False with zero CheckImagePull RPCs."""
    for cls in (SandboxFleet, AsyncSandboxFleet):
        param = inspect.signature(cls.preflight_report).parameters["check_pull"]
        assert param.kind is inspect.Parameter.KEYWORD_ONLY
        assert param.default is False

    client, fakes = fake_stack
    _setup_domains(fakes)
    _golden(fakes, IMG_A)
    tasks = [Task(id="t1", image=IMG_A)]

    report = await asyncio.to_thread(_sync_report, client, tasks)
    assert fakes.environments.pull_requests == []
    assert not any(c.name == "pull" or c.name.startswith("pull:") for c in report.checks)

    fleet = SandboxFleet(FleetConfig(backend="mock"))
    with pytest.raises(TypeError):
        fleet.preflight_report(False, True)  # type: ignore[misc]


async def test_fl101_preflight_and_custom_driver_unchanged(fake_stack):
    """FL-101: preflight()/setup()/run() unchanged; custom drivers keep working and skip pull."""
    client, fakes = fake_stack
    _setup_domains(fakes)
    _golden(fakes, IMG_A)

    def _run_preflight_only() -> None:
        fleet = SandboxFleet(_cfg(client))
        try:
            fleet.load_tasks([Task(id="t1", image=IMG_A)])
            fleet.preflight()
        finally:
            fleet.close()

    await asyncio.to_thread(_run_preflight_only)
    assert fakes.environments.pull_requests == []

    # Custom driver implementing only preflight() and preflight_checks(images).
    drv = _MinimalCustomDriver()
    fleet = SandboxFleet(FleetConfig(backend="mock"), driver=drv)
    fleet.load_tasks([Task(id="t1", image=IMG_A)])
    rep_default = fleet.preflight_report()
    assert _statuses(rep_default) == {
        "connectivity": "ok",
        f"image:{IMG_A}": "ok",
        "placement": "ok",
        "disk": "skipped",
    }
    assert drv.preflight_checks_calls == [[IMG_A]]

    rep_pull = fleet.preflight_report(check_pull=True)
    assert _statuses(rep_pull) == {
        "connectivity": "ok",
        f"image:{IMG_A}": "ok",
        "placement": "ok",
        "disk": "skipped",
        "pull": "skipped",
    }
    assert rep_pull.ok

    # On failed connectivity, custom driver without pull hook still emits one pull skipped check.
    drv.fail_preflight = True
    rep_fail = fleet.preflight_report(check_pull=True)
    assert _statuses(rep_fail) == {
        "connectivity": "failed",
        f"image:{IMG_A}": "skipped",
        "placement": "skipped",
        "disk": "skipped",
        "pull": "skipped",
    }

    # AsyncSandboxFleet matches on custom driver.
    afleet = AsyncSandboxFleet(FleetConfig(backend="mock"), driver=drv)
    afleet.load_tasks([Task(id="t1", image=IMG_A)])
    assert await afleet.preflight_report(check_pull=True) == rep_fail

    # No derived images -> no pull or pull:* check emitted even when check_pull=True.
    drv.fail_preflight = False
    fleet.load_tasks([Task(id="u1", image="python:3.12"), Task(id="u2", image=IMG_A, template="fixed")])
    rep_no_derived = fleet.preflight_report(check_pull=True)
    assert not any(c.name == "pull" or c.name.startswith("pull:") for c in rep_no_derived.checks)
    assert not any(c.name == "disk" or c.name.startswith("disk:") for c in rep_no_derived.checks)


async def test_fl101_invalid_check_pull_raises():
    """FL-101: non-bool check_pull raises ValidationError before observer phase or any RPC."""
    for bad in (1, 0, "true", None, [], {}):
        drv = _MinimalCustomDriver()
        fleet = SandboxFleet(FleetConfig(backend="mock"), driver=drv)
        phases: list[str] = []
        fleet._obs.record_phase = lambda name, dur, **k: phases.append(name)
        with pytest.raises(ValidationError):
            fleet.preflight_report(check_pull=bad)  # type: ignore[arg-type]
        assert phases == []
        assert drv.preflight_calls == 0

        afleet = AsyncSandboxFleet(FleetConfig(backend="mock"), driver=drv)
        aphases: list[str] = []
        afleet.observer.record_phase = lambda name, dur, **k: aphases.append(name)
        with pytest.raises(ValidationError):
            await afleet.preflight_report(check_pull=bad)  # type: ignore[arg-type]
        assert aphases == []
        assert drv.preflight_calls == 0


async def test_fl101_substrate_subclass_override_preflight_checks(fake_stack):
    """FL-101: SubstrateBackendDriver subclasses overriding preflight_checks[_async] are called."""
    client, fakes = fake_stack
    _setup_domains(fakes)
    _golden(fakes, IMG_A)
    tasks = [Task(id="t1", image=IMG_A, metadata={"image_bytes_compressed": 100})]  # unpacked 250

    class _SyncOverrideDriver(SubstrateBackendDriver):
        def __init__(self, *args: Any, call_super: bool = False, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.call_super = call_super
            self.seen: list[list[str]] = []

        def preflight_checks(self, images: Sequence[str]) -> list[PreflightCheck]:
            self.seen.append(list(images))
            base = super().preflight_checks(images) if self.call_super else []
            return [*base, PreflightCheck("custom-sync", "ok", "from override")]

    class _AsyncOverrideDriver(SubstrateBackendDriver):
        def __init__(self, *args: Any, call_super: bool = False, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.call_super = call_super
            self.seen: list[list[str]] = []

        async def preflight_checks_async(self, images: Sequence[str]) -> list[PreflightCheck]:
            self.seen.append(list(images))
            base = await super().preflight_checks_async(images) if self.call_super else []
            return [*base, PreflightCheck("custom-async", "ok", "from async override")]

    # Sync subclass override without calling super(): override runs, no ListPlacementDomains RPC,
    # disk follows domains-unavailable rules.
    def _run_sync_override(call_super: bool, budget: Any) -> tuple[PreflightReport, list[list[str]]]:
        drv = _SyncOverrideDriver(
            api_endpoint=client.endpoint,
            default_template=BASE,
            call_super=call_super,
        )
        fleet = SandboxFleet(_cfg(client), driver=drv)
        try:
            fleet.load_tasks(tasks)
            return fleet.preflight_report(node_disk_budget_bytes=budget), drv.seen
        finally:
            fleet.close()

    fakes.environments.list_domains_calls = 0
    rep_sync_only, seen_sync = await asyncio.to_thread(_run_sync_override, False, 1000)
    assert seen_sync == [[IMG_A]]
    assert fakes.environments.list_domains_calls == 0
    assert rep_sync_only.check("custom-sync") == PreflightCheck(
        "custom-sync", "ok", "from override"
    )
    assert rep_sync_only.check("placement") is None
    assert rep_sync_only.check("disk").status == "ok"

    # Sync subclass override calling super(): override runs AND domains from the single
    # ListPlacementDomains RPC are reused for per-domain disk checks.
    fakes.environments.list_domains_calls = 0
    rep_sync_super, seen_sync_super = await asyncio.to_thread(
        _run_sync_override, True, {"pool-d0": 1000}
    )
    assert seen_sync_super == [[IMG_A]]
    assert fakes.environments.list_domains_calls == 1
    assert rep_sync_super.check("placement").status == "ok"
    assert rep_sync_super.check("custom-sync").status == "ok"
    assert rep_sync_super.check("disk:pool-d0").status == "ok"

    # Async subclass override without calling super() on AsyncSandboxFleet and SandboxFleet.
    fakes.environments.list_domains_calls = 0
    adrv_only = _AsyncOverrideDriver(
        api_endpoint=client.endpoint,
        default_template=BASE,
        call_super=False,
    )
    afleet_only = AsyncSandboxFleet(_cfg(client), driver=adrv_only)
    try:
        afleet_only.load_tasks(tasks)
        rep_async_only = await afleet_only.preflight_report(node_disk_budget_bytes=1000)
    finally:
        await afleet_only.close_async()
    assert adrv_only.seen == [[IMG_A]]
    assert fakes.environments.list_domains_calls == 0
    assert rep_async_only.check("custom-async") == PreflightCheck(
        "custom-async", "ok", "from async override"
    )
    assert rep_async_only.check("placement") is None
    assert rep_async_only.check("disk").status == "ok"

    def _run_sync_on_async_override() -> tuple[PreflightReport, list[list[str]]]:
        drv = _AsyncOverrideDriver(
            api_endpoint=client.endpoint,
            default_template=BASE,
            call_super=False,
        )
        fleet = SandboxFleet(_cfg(client), driver=drv)
        try:
            fleet.load_tasks(tasks)
            return fleet.preflight_report(), drv.seen
        finally:
            fleet.close()

    fakes.environments.list_domains_calls = 0
    rep_sync_via_async, seen_via_async = await asyncio.to_thread(_run_sync_on_async_override)
    assert seen_via_async == [[IMG_A]]
    assert fakes.environments.list_domains_calls == 0
    assert rep_sync_via_async.check("custom-async").status == "ok"
    assert rep_sync_via_async.check("disk").status == "skipped"

    # Async subclass override calling super() reuses the single ListPlacementDomains RPC.
    fakes.environments.list_domains_calls = 0
    adrv_super = _AsyncOverrideDriver(
        api_endpoint=client.endpoint,
        default_template=BASE,
        call_super=True,
    )
    afleet_super = AsyncSandboxFleet(_cfg(client), driver=adrv_super)
    try:
        afleet_super.load_tasks(tasks)
        rep_async_super = await afleet_super.preflight_report(
            node_disk_budget_bytes={"pool-d0": 1000}
        )
    finally:
        await afleet_super.close_async()
    assert adrv_super.seen == [[IMG_A]]
    assert fakes.environments.list_domains_calls == 1
    assert rep_async_super.check("placement").status == "ok"
    assert rep_async_super.check("custom-async").status == "ok"
    assert rep_async_super.check("disk:pool-d0").status == "ok"

    # Concurrent AsyncSandboxFleet.preflight_report() calls on one shared driver keep per-call
    # domain capture isolated even while both calls overlap inside preflight_checks_async.
    _golden(fakes, IMG_B)
    call1_recorded = asyncio.Event()
    call2_done = asyncio.Event()

    class _OverlappingOverrideDriver(SubstrateBackendDriver):
        async def preflight_checks_async(self, images: Sequence[str]) -> list[PreflightCheck]:
            if IMG_A in images:
                checks = await super().preflight_checks_async(images)
                call1_recorded.set()
                await call2_done.wait()
                return checks
            await call1_recorded.wait()
            try:
                return [PreflightCheck("custom-no-domains", "ok", "skipped super")]
            finally:
                call2_done.set()

    adrv_conc = _OverlappingOverrideDriver(
        api_endpoint=client.endpoint,
        default_template=BASE,
    )
    afleet_with = AsyncSandboxFleet(_cfg(client), driver=adrv_conc)
    afleet_without = AsyncSandboxFleet(_cfg(client), driver=adrv_conc)
    try:
        afleet_with.load_tasks(tasks)
        afleet_without.load_tasks(
            [Task(id="t2", image=IMG_B, metadata={"image_bytes_compressed": 100})]
        )
        rep_with_domains, rep_without_domains = await asyncio.gather(
            afleet_with.preflight_report(node_disk_budget_bytes={"pool-d0": 1000}),
            afleet_without.preflight_report(node_disk_budget_bytes=1000),
        )
    finally:
        await afleet_with.close_async()
        await afleet_without.close_async()
    assert rep_with_domains.check("disk:pool-d0").status == "ok"
    assert rep_without_domains.check("custom-no-domains").status == "ok"
    assert rep_without_domains.check("disk").status == "ok"
    assert rep_without_domains.check("disk:pool-d0") is None


# ---------------------------------------------------------------------------
# FL-102: repo_scope, deduplication, concurrency, timeout, filtering
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("image", "want"),
    [
        (f"python@sha256:{DIGEST_A}", "docker.io"),
        (f"ubuntu:22.04@sha256:{DIGEST_A}", "docker.io"),
        (f"library/python@sha256:{DIGEST_A}", "docker.io"),
        (f"library/python:3.12@sha256:{DIGEST_A}", "docker.io"),
        (f"myorg/myimg:v1@sha256:{DIGEST_A}", "docker.io"),
        (f"docker.io/library/python@sha256:{DIGEST_A}", "docker.io"),
        (f"DOCKER.IO/library/python@sha256:{DIGEST_A}", "docker.io"),
        (f"index.docker.io/library/python@sha256:{DIGEST_A}", "docker.io"),
        (f"INDEX.DOCKER.IO/org/app:1@sha256:{DIGEST_A}", "docker.io"),
        (f"registry-1.docker.io/org/app@sha256:{DIGEST_A}", "docker.io"),
        (f"REGISTRY-1.DOCKER.IO/org/app:v2@sha256:{DIGEST_A}", "docker.io"),
        (f"localhost/app@sha256:{DIGEST_A}", "localhost"),
        (f"LOCALHOST/org/app:v1@sha256:{DIGEST_A}", "localhost"),
        (f"localhost:5000/org/app:v1@sha256:{DIGEST_A}", "localhost:5000"),
        (f"notlocalhost/org/app@sha256:{DIGEST_A}", "docker.io"),
        (f"GHCR.IO/Org/Repo:v2@sha256:{DIGEST_A}", "ghcr.io"),
        (f"gcr.io/my-proj/my-img@sha256:{DIGEST_A}", "gcr.io"),
        (f"[::1]:5000/org/app@sha256:{DIGEST_A}", "[::1]:5000"),
        (f"us-central1-docker.pkg.dev/Proj/Repo-A/img-1:v1@sha256:{DIGEST_A}", "us-central1-docker.pkg.dev/proj/repo-a"),
        (f"US-CENTRAL1-DOCKER.PKG.DEV/Proj/Repo-B/sub/img:v2@sha256:{DIGEST_A}", "us-central1-docker.pkg.dev/proj/repo-b"),
        (f"us-docker.pkg.dev:443/Proj/Repo/img@sha256:{DIGEST_A}", "us-docker.pkg.dev:443/proj/repo"),
        (f"us-docker.pkg.dev/proj/repo@sha256:{DIGEST_A}", "us-docker.pkg.dev"),
        (f"us-docker.pkg.dev/proj/repo:tag@sha256:{DIGEST_A}", "us-docker.pkg.dev"),
        (f"us-docker.pkg.dev/proj//img@sha256:{DIGEST_A}", "us-docker.pkg.dev"),
        (f"us-docker.pkg.dev/proj/repo/:tag@sha256:{DIGEST_A}", "us-docker.pkg.dev"),
        (f"us-docker.pkg.dev//proj/repo/img@sha256:{DIGEST_A}", "us-docker.pkg.dev"),
        (f".pkg.dev/proj/repo/img@sha256:{DIGEST_A}", ".pkg.dev"),
        (f"pkg.dev/proj/repo/img@sha256:{DIGEST_A}", "pkg.dev"),
        (f"notpkg.dev/proj/repo/img@sha256:{DIGEST_A}", "notpkg.dev"),
    ],
)
def test_fl102_repo_scope_normalization_and_ar_split(image: str, want: str):
    """FL-102: OCI host normalization, Docker Hub aliases, and Artifact Registry 3-segment split."""
    assert repo_scope(image) == want


async def test_fl102_deduplicates_per_scope_and_selector(fake_stack, monkeypatch):
    """FL-102: deduplicates by (repo_scope, worker_selector), picks first image, timeout=210s, omits probe_timeout."""
    client, fakes = fake_stack
    _setup_domains(fakes, {"d0": ["node-1"], "d1": ["node-2"]})
    routed_img = f"us-central1-docker.pkg.dev/proj/routed/img@sha256:{'e' * 64}"
    tmpl_img = f"us-central1-docker.pkg.dev/proj/tmpl/img@sha256:{'f' * 64}"
    img_hub_1 = f"ubuntu:22.04@sha256:{DIGEST_A}"
    img_hub_2 = f"index.docker.io/library/python@sha256:{DIGEST_B}"
    img_hub_d1 = f"registry-1.docker.io/org/other@sha256:{DIGEST_C}"
    for img in (IMG_AR_1, IMG_AR_2, IMG_AR_OTHER, img_hub_1, img_hub_2, img_hub_d1):
        _golden(fakes, img)

    seen_calls: list[dict[str, Any]] = []
    real_check_pull = Client.check_image_pull

    async def _spy_check_pull(self, rootfs_image, **kw):
        seen_calls.append({"rootfs_image": rootfs_image, **kw})
        return await real_check_pull(self, rootfs_image, **kw)

    monkeypatch.setattr(Client, "check_image_pull", _spy_check_pull)

    tasks = [
        Task(id="t-tmpl", image=tmpl_img, template="explicit-tmpl"),
        Task(id="t-routed", image=routed_img),
        Task(id="t-unpinned", image="us-central1-docker.pkg.dev/proj/unpinned/img:latest"),
        Task(id="t-ar-1", image=IMG_AR_1),
        Task(id="t-ar-2", image=IMG_AR_2),  # same AR repo & selector as IMG_AR_1 -> deduplicated
        Task(id="t-ar-b", image=IMG_AR_OTHER),  # different AR repo under same regional host
        Task(id="t-hub-1", image=img_hub_1),  # docker.io with d0
        Task(id="t-hub-2", image=img_hub_2),  # docker.io with d0 -> deduplicated
        Task(id="t-hub-d1", image=img_hub_d1),  # docker.io with d1 -> separate selector group
    ]
    placement = {
        IMG_AR_1: {"ate-env/domain": "d0"},
        IMG_AR_2: {"ate-env/domain": "d0"},
        IMG_AR_OTHER: {"ate-env/domain": "d1"},  # single selector d1 != d0 -> still unbracketed per-scope
        img_hub_1: {"ate-env/domain": "d0"},
        img_hub_2: {"ate-env/domain": "d0"},
        img_hub_d1: {"ate-env/domain": "d1"},
    }
    report = await asyncio.to_thread(
        _sync_report,
        client,
        tasks,
        cfg_kw={
            "image_templates": {routed_img: "fixed-tmpl"},
            "node_selector": {"pool-class": "cpu"},
            "placement": placement,
        },
        check_pull=True,
    )

    reqs = fakes.environments.pull_requests
    assert {(r.rootfs_image, tuple(sorted(r.worker_selector.items()))) for r in reqs} == {
        (IMG_AR_1, (("ate-env/domain", "d0"), ("pool-class", "cpu"))),
        (IMG_AR_OTHER, (("ate-env/domain", "d1"), ("pool-class", "cpu"))),
        (img_hub_1, (("ate-env/domain", "d0"), ("pool-class", "cpu"))),
        (img_hub_d1, (("ate-env/domain", "d1"), ("pool-class", "cpu"))),
    }
    assert len(reqs) == 4
    for r in reqs:
        assert not r.HasField("probe_timeout")
        assert r.template.name == BASE
        assert r.atespace == "ate-env"
    assert len(seen_calls) == 4
    for call in seen_calls:
        assert call.get("probe_timeout") is None
        assert call.get("timeout") == 210.0
    for dl in fakes.environments.pull_deadlines:
        assert dl is not None and 200.0 <= dl <= 212.0

    pull_checks = [c for c in report.checks if c.name.startswith("pull:")]
    assert [c.name for c in pull_checks] == [
        "pull:us-central1-docker.pkg.dev/proj/repo-a",
        "pull:us-central1-docker.pkg.dev/proj/repo-b",
        "pull:docker.io[ate-env/domain=d0,pool-class=cpu]",
        "pull:docker.io[ate-env/domain=d1,pool-class=cpu]",
    ]
    assert all(c.status == "ok" for c in pull_checks)

    # Driver lacking image_templates and worker_selector_for defaults both to empty {}.
    class _PullOnlyDriver(_MinimalCustomDriver):
        def __init__(self) -> None:
            super().__init__()
            self.seen_targets: list[Any] = []

        def preflight_pull_checks(self, targets):
            self.seen_targets = list(targets)
            return [PreflightCheck(t.name, "ok", t.image) for t in targets]

    drv = _PullOnlyDriver()
    fleet = SandboxFleet(FleetConfig(backend="mock"), driver=drv)
    fleet.load_tasks([Task(id="1", image=IMG_AR_1), Task(id="2", image=IMG_AR_2)])
    rep_drv = fleet.preflight_report(check_pull=True)
    assert len(drv.seen_targets) == 1
    assert drv.seen_targets[0].image == IMG_AR_1
    assert drv.seen_targets[0].worker_selector == {}
    assert rep_drv.check("pull:us-central1-docker.pkg.dev/proj/repo-a").status == "ok"


async def test_fl102_pull_concurrency_bounded(fake_stack):
    """FL-102: CheckImagePull fan-out is bounded at 4 concurrent RPCs in flight."""
    client, fakes = fake_stack
    _setup_domains(fakes)
    fakes.environments.pull_delay_s = 0.05
    images = [
        f"us-central1-docker.pkg.dev/proj/repo-{i}/img@sha256:{i:064x}"
        for i in range(10)
    ]
    for img in images:
        _golden(fakes, img)
    tasks = [Task(id=f"t{i}", image=img) for i, img in enumerate(images)]
    report = await asyncio.to_thread(_sync_report, client, tasks, check_pull=True)
    pull_checks = [c for c in report.checks if c.name.startswith("pull:")]
    assert len(pull_checks) == 10
    assert all(c.status == "ok" for c in pull_checks)
    assert 1 < fakes.environments.max_concurrent_pulls <= 4


async def test_fl102_no_derived_images_sends_no_probe(fake_stack):
    """FL-102: empty tasks or only routed/unpinned/Task.template tasks send zero probes."""
    client, fakes = fake_stack
    _setup_domains(fakes)

    for tasks, cfg_kw in (
        ([], {}),
        ([Task(id="t1", image="python:3.12")], {}),
        ([Task(id="t2", image=IMG_A, template="fixed")], {}),
        ([Task(id="t3", image=IMG_A)], {"image_templates": {IMG_A: "fixed"}}),
    ):
        report = await asyncio.to_thread(
            _sync_report, client, tasks, cfg_kw=cfg_kw, check_pull=True
        )
        assert fakes.environments.pull_requests == []
        assert not any(c.name == "pull" or c.name.startswith("pull:") for c in report.checks)


# ---------------------------------------------------------------------------
# FL-103: pull status mapping, naming, cache caveat, undeleted, UNIMPLEMENTED
# ---------------------------------------------------------------------------


async def test_fl103_pull_status_mapping_and_naming(fake_stack, monkeypatch):
    """FL-103: status mapping for OK/DENIED/NOT_FOUND/ERROR/UNSPECIFIED/unknown/RPC error and [] naming."""
    client, fakes = fake_stack
    fakes.environments.custom_domains = [
        env_pb2.PlacementDomain(
            name="pool-a",
            worker_namespace="ate-system",
            selector={"a": "1", "z": "2"},
            nodes=2,
            workers=2,
        ),
        env_pb2.PlacementDomain(
            name="pool-b",
            worker_namespace="ate-system",
            selector={"tier": "gpu"},
            nodes=1,
            workers=1,
        ),
    ]
    fakes.environments.template_selectors[("ate-env", BASE)] = {}

    img_ok = f"us-central1-docker.pkg.dev/proj/ok-repo/img@sha256:{'1' * 64}"
    img_denied = f"us-central1-docker.pkg.dev/proj/denied-repo/img@sha256:{'2' * 64}"
    img_not_found = f"us-central1-docker.pkg.dev/proj/nf-repo/img@sha256:{'3' * 64}"
    img_err = f"us-central1-docker.pkg.dev/proj/err-repo/img@sha256:{'4' * 64}"
    img_unspec = f"us-central1-docker.pkg.dev/proj/unspec-repo/img@sha256:{'5' * 64}"
    img_rpc_err = f"us-central1-docker.pkg.dev/proj/rpc-repo/img@sha256:{'6' * 64}"
    img_multi_empty = f"ghcr.io/org/a@sha256:{'7' * 64}"
    img_multi_sorted = f"ghcr.io/org/b@sha256:{'8' * 64}"

    all_imgs = [
        img_ok,
        img_denied,
        img_not_found,
        img_err,
        img_unspec,
        img_rpc_err,
        img_multi_empty,
        img_multi_sorted,
    ]
    for img in all_imgs:
        _golden(fakes, img)

    fakes.environments.pull_responses = {
        img_ok: env_pb2.CheckImagePullResponse(status=env_pb2.PULL_CHECK_STATUS_OK, node="gke-node-7"),
        img_denied: env_pb2.CheckImagePullResponse(
            status=env_pb2.PULL_CHECK_STATUS_DENIED,
            detail="artifactregistry.repositories.downloadArtifacts denied",
            node="gke-node-8",
        ),
        img_not_found: env_pb2.CheckImagePullResponse(
            status=env_pb2.PULL_CHECK_STATUS_NOT_FOUND,
            detail="MANIFEST_UNKNOWN",
        ),
        img_err: env_pb2.CheckImagePullResponse(
            status=env_pb2.PULL_CHECK_STATUS_ERROR,
            detail="probe timed out",
        ),
        img_unspec: env_pb2.CheckImagePullResponse(
            status=env_pb2.PULL_CHECK_STATUS_UNSPECIFIED,
            detail="unspecified outcome",
        ),
    }
    fakes.environments.pull_fail_by_image = {
        img_rpc_err: (grpc.StatusCode.PERMISSION_DENIED, "caller lacks access"),
    }

    tasks = [Task(id=f"t{i}", image=img) for i, img in enumerate(all_imgs)]
    placement = {
        img_multi_sorted: {"z": "2", "a": "1"},  # unsorted insertion -> sorted [a=1,z=2]
    }
    report = await asyncio.to_thread(
        _sync_report, client, tasks, cfg_kw={"placement": placement}, check_pull=True
    )

    # OK check names probed image, node, and cache caveat.
    c_ok = report.check("pull:us-central1-docker.pkg.dev/proj/ok-repo")
    assert c_ok is not None and c_ok.status == "ok"
    assert img_ok in c_ok.detail
    assert "gke-node-7" in c_ok.detail
    assert "cached" in c_ok.detail.lower() and "registry" in c_ok.detail.lower()

    # Multi-selector scope uses [] for empty selector and sorted [a=1,z=2].
    c_empty = report.check("pull:ghcr.io[]")
    c_sorted = report.check("pull:ghcr.io[a=1,z=2]")
    assert c_empty is not None and c_empty.status == "ok"
    assert c_sorted is not None and c_sorted.status == "ok"

    # Failure mappings.
    for check_name, img, expected_substr in (
        ("pull:us-central1-docker.pkg.dev/proj/denied-repo", img_denied, "downloadArtifacts denied"),
        ("pull:us-central1-docker.pkg.dev/proj/nf-repo", img_not_found, "MANIFEST_UNKNOWN"),
        ("pull:us-central1-docker.pkg.dev/proj/err-repo", img_err, "probe timed out"),
        ("pull:us-central1-docker.pkg.dev/proj/unspec-repo", img_unspec, "UNSPECIFIED"),
        ("pull:us-central1-docker.pkg.dev/proj/rpc-repo", img_rpc_err, "caller lacks access"),
    ):
        chk = report.check(check_name)
        assert chk is not None and chk.status == "failed"
        assert img in chk.detail
        assert expected_substr in chk.detail

    # Unknown numeric status (not a known PullCheckStatus enum member) also maps to failed.
    async def _unknown_status(self, rootfs_image, **kw):
        return PullCheckResult(status=99, detail="future status")  # type: ignore[arg-type]

    monkeypatch.setattr(Client, "check_image_pull", _unknown_status)
    rep_unk = await asyncio.to_thread(_sync_report, client, [Task(id="u", image=img_ok)], check_pull=True)
    chk_unk = rep_unk.check("pull:us-central1-docker.pkg.dev/proj/ok-repo")
    assert chk_unk is not None and chk_unk.status == "failed"
    assert img_ok in chk_unk.detail and "future status" in chk_unk.detail


async def test_fl103_pull_unimplemented_and_connectivity_failed_skipped(fake_stack):
    """FL-103: UNIMPLEMENTED maps to skipped (strict ok); failed connectivity skips each target with zero RPCs."""
    client, fakes = fake_stack
    _setup_domains(fakes, {"d0": ["node-1"], "d1": ["node-2"]})
    _golden(fakes, IMG_A)
    _golden(fakes, IMG_B)
    fakes.environments.pull_unimplemented = True

    tasks = [Task(id="a", image=IMG_A), Task(id="b", image=IMG_B)]
    placement = {IMG_B: {"ate-env/domain": "d1"}}
    report = await asyncio.to_thread(
        _sync_report, client, tasks, cfg_kw={"placement": placement}, strict=True, check_pull=True
    )
    assert report.ok
    assert report.check("pull:docker.io[]").status == "skipped"
    assert report.check("pull:docker.io[ate-env/domain=d1]").status == "skipped"

    # Failed connectivity -> zero CheckImagePull RPCs, each deduplicated target skipped.
    fakes.environments.pull_requests.clear()
    fakes.environments.pull_unimplemented = False
    fakes.environments.required_auth_token = "secret"
    rep_conn_fail = await asyncio.to_thread(
        _sync_report, client, tasks, cfg_kw={"placement": placement}, check_pull=True
    )
    assert fakes.environments.pull_requests == []
    assert rep_conn_fail.check("connectivity").status == "failed"
    assert rep_conn_fail.check("pull:docker.io[]").status == "skipped"
    assert rep_conn_fail.check("pull:docker.io[ate-env/domain=d1]").status == "skipped"


async def test_fl103_pull_undeleted_reported_and_strict_raises(fake_stack):
    """FL-103: undeleted_actor / undeleted_template appended on ok and failed; strict raises on failed only."""
    client, fakes = fake_stack
    _setup_domains(fakes)
    _golden(fakes, IMG_AR_1)
    _golden(fakes, IMG_AR_OTHER)

    fakes.environments.pull_responses = {
        IMG_AR_1: env_pb2.CheckImagePullResponse(
            status=env_pb2.PULL_CHECK_STATUS_OK,
            node="node-1",
            undeleted_actor="pull-probe-aaaa1111bbbb2222",
            undeleted_template="pull-probe-tttt1111uuuu2222",
        ),
        IMG_AR_OTHER: env_pb2.CheckImagePullResponse(
            status=env_pb2.PULL_CHECK_STATUS_DENIED,
            detail="403 Forbidden",
            undeleted_actor="pull-probe-cccc3333dddd4444",
            undeleted_template="pull-probe-vvvv3333wwww4444",
        ),
    }

    # OK with undeleted leftovers does not fail strict=True, and reports both actor and template.
    rep_ok = await asyncio.to_thread(
        _sync_report, client, [Task(id="a", image=IMG_AR_1)], strict=True, check_pull=True
    )
    chk_ok = rep_ok.check("pull:us-central1-docker.pkg.dev/proj/repo-a")
    assert chk_ok is not None and chk_ok.status == "ok"
    assert "undeleted_actor=pull-probe-aaaa1111bbbb2222" in chk_ok.detail
    assert "undeleted_template=pull-probe-tttt1111uuuu2222" in chk_ok.detail

    # Failed pull with leftovers fails report and raises PreflightError under strict=True.
    tasks = [Task(id="a", image=IMG_AR_1), Task(id="b", image=IMG_AR_OTHER)]
    rep_fail = await asyncio.to_thread(_sync_report, client, tasks, check_pull=True)
    chk_fail = rep_fail.check("pull:us-central1-docker.pkg.dev/proj/repo-b")
    assert chk_fail is not None and chk_fail.status == "failed"
    assert "undeleted_actor=pull-probe-cccc3333dddd4444" in chk_fail.detail
    assert "undeleted_template=pull-probe-vvvv3333wwww4444" in chk_fail.detail
    assert "403 Forbidden" in chk_fail.detail

    with pytest.raises(PreflightError, match="pull:us-central1-docker.pkg.dev/proj/repo-b"):
        await asyncio.to_thread(_sync_report, client, tasks, strict=True, check_pull=True)


# ---------------------------------------------------------------------------
# FL-104: disk argument validation
# ---------------------------------------------------------------------------


async def test_fl104_disk_args_validation():
    """FL-104: all four disk args are keyword-only and validated before observer phase or RPC."""
    for cls in (SandboxFleet, AsyncSandboxFleet):
        params = inspect.signature(cls.preflight_report).parameters
        for name, default in (
            ("node_disk_budget_bytes", None),
            ("image_sizes", None),
            ("unpack_factor", 2.5),
            ("disk_headroom_fraction", None),
        ):
            assert params[name].kind is inspect.Parameter.KEYWORD_ONLY
            assert params[name].default == default

    invalid_kwargs: list[dict[str, Any]] = [
        # node_disk_budget_bytes
        {"node_disk_budget_bytes": True},
        {"node_disk_budget_bytes": False},
        {"node_disk_budget_bytes": 0},
        {"node_disk_budget_bytes": -100},
        {"node_disk_budget_bytes": 100.5},
        {"node_disk_budget_bytes": "100"},
        {"node_disk_budget_bytes": [100]},
        {"node_disk_budget_bytes": {"": 100}},
        {"node_disk_budget_bytes": {"   ": 100}},
        {"node_disk_budget_bytes": {123: 100}},
        {"node_disk_budget_bytes": {"d0": True}},
        {"node_disk_budget_bytes": {"d0": False}},
        {"node_disk_budget_bytes": {"d0": 0}},
        {"node_disk_budget_bytes": {"d0": -1}},
        {"node_disk_budget_bytes": {"d0": 10.5}},
        {"node_disk_budget_bytes": {"d0": "10"}},
        # image_sizes
        {"image_sizes": 100},
        {"image_sizes": [IMG_A]},
        {"image_sizes": {"": 100}},
        {"image_sizes": {" \t ": 100}},
        {"image_sizes": {42: 100}},
        {"image_sizes": {IMG_A: True}},
        {"image_sizes": {IMG_A: False}},
        {"image_sizes": {IMG_A: 0}},
        {"image_sizes": {IMG_A: -5}},
        {"image_sizes": {IMG_A: 10.0}},
        {"image_sizes": {IMG_A: "10"}},
        # unpack_factor
        {"unpack_factor": True},
        {"unpack_factor": False},
        {"unpack_factor": "2.5"},
        {"unpack_factor": None},
        {"unpack_factor": 0},
        {"unpack_factor": 0.0},
        {"unpack_factor": -1.5},
        {"unpack_factor": -(10**400)},
        {"unpack_factor": float("nan")},
        {"unpack_factor": float("inf")},
        {"unpack_factor": float("-inf")},
        # disk_headroom_fraction
        {"disk_headroom_fraction": True},
        {"disk_headroom_fraction": False},
        {"disk_headroom_fraction": "0.2"},
        {"disk_headroom_fraction": -0.01},
        {"disk_headroom_fraction": -(10**400)},
        {"disk_headroom_fraction": 1.0},
        {"disk_headroom_fraction": 1},
        {"disk_headroom_fraction": 1.5},
        {"disk_headroom_fraction": 10**400},
        {"disk_headroom_fraction": float("nan")},
        {"disk_headroom_fraction": float("inf")},
        {"disk_headroom_fraction": float("-inf")},
    ]

    for kw in invalid_kwargs:
        drv = _MinimalCustomDriver()
        fleet = SandboxFleet(FleetConfig(backend="mock"), driver=drv)
        phases: list[str] = []
        fleet._obs.record_phase = lambda name, dur, **k: phases.append(name)
        with pytest.raises(ValidationError):
            fleet.preflight_report(**kw)
        assert phases == [], f"observer ran for {kw}"
        assert drv.preflight_calls == 0, f"driver ran for {kw}"

        afleet = AsyncSandboxFleet(FleetConfig(backend="mock"), driver=drv)
        aphases: list[str] = []
        afleet.observer.record_phase = lambda name, dur, **k: aphases.append(name)
        with pytest.raises(ValidationError):
            await afleet.preflight_report(**kw)
        assert aphases == [], f"async observer ran for {kw}"
        assert drv.preflight_calls == 0, f"async driver ran for {kw}"

    # Empty mappings, MappingProxyType, 0.0 headroom, int unpack_factor are valid.
    fleet = SandboxFleet(FleetConfig(backend="mock"))
    rep = fleet.preflight_report(
        node_disk_budget_bytes=MappingProxyType({}),
        image_sizes=MappingProxyType({"unloaded:tag": 100}),
        unpack_factor=3,
        disk_headroom_fraction=0.0,
    )
    assert rep.ok


# ---------------------------------------------------------------------------
# FL-105: image size precedence, math, unknown sizes
# ---------------------------------------------------------------------------


async def test_fl105_image_size_precedence_and_math(fake_stack):
    """FL-105: image_sizes > max positive int metadata (excluding Task.template), math.ceil(c * f)."""
    client, fakes = fake_stack
    _setup_domains(fakes)
    _golden(fakes, IMG_A)
    _golden(fakes, IMG_B)
    routed_img = f"ghcr.io/org/routed@sha256:{'9' * 64}"

    # IMG_A: metadata has invalid values + 100 + 300 (plus 99999 on a Task.template task, ignored).
    # IMG_B: metadata has 500, overridden by image_sizes[IMG_B] = 3.
    # Extra keys in image_sizes (routed, unpinned, unloaded) must be ignored.
    tasks = [
        Task(id="a1", image=IMG_A, metadata={"image_bytes_compressed": 100}),
        Task(id="a2", image=IMG_A, metadata={"image_bytes_compressed": 300}),
        Task(id="a3", image=IMG_A, metadata={"image_bytes_compressed": True}),
        Task(id="a4", image=IMG_A, metadata={"image_bytes_compressed": 999.0}),
        Task(id="a5", image=IMG_A, metadata={"image_bytes_compressed": "999"}),
        Task(id="a6", image=IMG_A, metadata={"image_bytes_compressed": -5}),
        Task(id="a7", image=IMG_A, metadata="not-a-mapping"),  # type: ignore[arg-type]
        Task(id="a-tmpl", image=IMG_A, template="fixed", metadata={"image_bytes_compressed": 99_999}),
        Task(id="b1", image=IMG_B, metadata={"image_bytes_compressed": 500}),
        Task(id="r1", image=routed_img, metadata={"image_bytes_compressed": 50_000}),
        Task(id="u1", image="python:3.12", metadata={"image_bytes_compressed": 50_000}),
    ]
    # Expected unpacked with default 2.5:
    # IMG_A = ceil(300 * 2.5) = 750
    # IMG_B = ceil(3 * 2.5) = ceil(7.5) = 8
    # Total = 758
    image_sizes = {
        IMG_B: 3,
        routed_img: 99_999,
        "python:3.12": 99_999,
        IMG_GHCR: 99_999,
    }

    rep_fit = await asyncio.to_thread(
        _sync_report,
        client,
        tasks,
        cfg_kw={"image_templates": {routed_img: "fixed"}},
        node_disk_budget_bytes=758,
        image_sizes=image_sizes,
        disk_headroom_fraction=0.0,
    )
    assert rep_fit.check("disk:pool-d0").status == "ok"

    rep_over = await asyncio.to_thread(
        _sync_report,
        client,
        tasks,
        cfg_kw={"image_templates": {routed_img: "fixed"}},
        node_disk_budget_bytes=757,
        image_sizes=image_sizes,
        disk_headroom_fraction=0.0,
    )
    assert rep_over.check("disk:pool-d0").status == "failed"

    # Custom unpack_factor=3.0 -> IMG_A = 900, IMG_B = 9 -> total = 909.
    rep_3x = await asyncio.to_thread(
        _sync_report,
        client,
        tasks,
        cfg_kw={"image_templates": {routed_img: "fixed"}},
        node_disk_budget_bytes=909,
        image_sizes=image_sizes,
        unpack_factor=3.0,
        disk_headroom_fraction=0.0,
    )
    assert rep_3x.check("disk:pool-d0").status == "ok"


async def test_fl105_unknown_sizes_never_treated_as_zero(fake_stack):
    """FL-105: images without size are unknown (skipped if known fits, failed if known exceeds)."""
    client, fakes = fake_stack
    _setup_domains(fakes)
    _golden(fakes, IMG_A)
    _golden(fakes, IMG_B)

    # All invalid metadata values count as unknown, never 0.
    tasks_only_unknown = [
        Task(id="a1", image=IMG_A, metadata={}),
        Task(id="a2", image=IMG_A, metadata={"image_bytes_compressed": None}),
        Task(id="a3", image=IMG_A, metadata={"image_bytes_compressed": 0}),
        Task(id="a4", image=IMG_A, metadata={"image_bytes_compressed": True}),
        Task(id="a5", image=IMG_A, metadata={"image_bytes_compressed": 100.0}),
        Task(id="a6", image=IMG_A, metadata={"image_bytes_compressed": "100"}),
        Task(id="a7", image=IMG_A, template="fixed", metadata={"image_bytes_compressed": 100}),
    ]
    rep = await asyncio.to_thread(
        _sync_report,
        client,
        tasks_only_unknown,
        node_disk_budget_bytes=10**12,
        disk_headroom_fraction=0.0,
    )
    chk = rep.check("disk:pool-d0")
    assert chk is not None and chk.status == "skipped"
    assert "1" in chk.detail

    # One known image fitting + one unknown image -> skipped, never ok.
    tasks_mixed = [
        Task(id="a1", image=IMG_A, metadata={"image_bytes_compressed": 100}),
        Task(id="b1", image=IMG_B),
    ]
    rep_mixed_fit = await asyncio.to_thread(
        _sync_report,
        client,
        tasks_mixed,
        node_disk_budget_bytes=1000,
        disk_headroom_fraction=0.0,
    )
    chk_fit = rep_mixed_fit.check("disk:pool-d0")
    assert chk_fit is not None and chk_fit.status == "skipped"
    assert "1" in chk_fit.detail

    # One known image exceeding usable + one unknown image -> failed!
    rep_mixed_over = await asyncio.to_thread(
        _sync_report,
        client,
        tasks_mixed,
        node_disk_budget_bytes=200,  # 100 * 2.5 = 250 > 200
        disk_headroom_fraction=0.0,
    )
    assert rep_mixed_over.check("disk:pool-d0").status == "failed"


# ---------------------------------------------------------------------------
# FL-106: per-domain disk checks, headroom, precedence, ambiguity, single RPC
# ---------------------------------------------------------------------------


async def test_fl106_disk_fit_overbudget_and_headroom(fake_stack):
    """FL-106: per-domain deduplication, default 0.20 headroom, exact apply_headroom, qualified key precedence."""
    assert apply_headroom(1000, 0.20) == 800
    assert apply_headroom(1001, 0.20) == 1001 - math.ceil(1001 * 0.20) == 800
    large = (1 << 60) + 1
    assert apply_headroom(large, 0.0) == large

    client, fakes = fake_stack
    _setup_domains(fakes, {"d0": ["n1"], "d1": ["n2"]})
    _golden(fakes, IMG_A)
    _golden(fakes, IMG_B)

    # Duplicate tasks for IMG_A on d0 must be deduplicated (counted once, not twice).
    tasks = [
        Task(id="a1", image=IMG_A, metadata={"image_bytes_compressed": 320}),  # unpacked 800
        Task(id="a2", image=IMG_A, metadata={"image_bytes_compressed": 320}),  # duplicate image
        Task(id="b1", image=IMG_B, metadata={"image_bytes_compressed": 400}),  # unpacked 1000
    ]
    placement = {
        IMG_A: {"ate-env/domain": "d0"},
        IMG_B: {"ate-env/domain": "d1"},
    }
    # Default headroom 0.20:
    # pool-d0 budget 1000 -> usable 800 == 800 -> ok
    # pool-d1 qualified key ate-system/pool-d1 (1000 -> usable 800 < 1000 -> failed) wins over unqualified pool-d1 (10000).
    rep = await asyncio.to_thread(
        _sync_report,
        client,
        tasks,
        cfg_kw={"placement": placement},
        node_disk_budget_bytes={
            "pool-d0": 1000,
            "ate-system/pool-d1": 1000,
            "pool-d1": 10_000,
        },
    )
    assert rep.check("disk:pool-d0").status == "ok"
    assert rep.check("disk:pool-d1").status == "failed"

    with pytest.raises(PreflightError, match="disk:pool-d1"):
        await asyncio.to_thread(
            _sync_report,
            client,
            tasks,
            cfg_kw={"placement": placement},
            strict=True,
            node_disk_budget_bytes={"pool-d0": 1000, "ate-system/pool-d1": 1000},
        )


async def test_fl106_disk_partial_sizes_and_unknown_domain_key(fake_stack):
    """FL-106: partial sizes skip if fitting / fail if over; unknown mapping key fails; unmatched returned domain key ok."""
    client, fakes = fake_stack
    _setup_domains(fakes, {"d0": ["n1"], "d1": ["n2"]})
    _golden(fakes, IMG_A)
    _golden(fakes, IMG_B)

    tasks = [
        Task(id="a1", image=IMG_A, metadata={"image_bytes_compressed": 100}),  # unpacked 250
        Task(id="b1", image=IMG_B),  # unknown size
    ]
    placement = {
        IMG_A: {"ate-env/domain": "d0"},
        IMG_B: {"ate-env/domain": "d0"},
    }
    # pool-d1 is returned by ListPlacementDomains (unmatched by derived images -> not unknown key).
    # pool-missing matches no returned domain -> disk:pool-missing failed.
    rep = await asyncio.to_thread(
        _sync_report,
        client,
        tasks,
        cfg_kw={"placement": placement},
        node_disk_budget_bytes={
            "pool-d0": 1000,  # usable 800 >= 250, 1 unknown -> skipped
            "pool-d1": 1000,  # unmatched returned domain -> no check emitted, not failed
            "pool-missing": 1000,  # unknown -> failed
        },
    )
    assert rep.check("disk:pool-d0").status == "skipped"
    assert "1" in rep.check("disk:pool-d0").detail
    assert rep.check("disk:pool-d1") is None
    assert rep.check("disk:pool-missing").status == "failed"

    with pytest.raises(PreflightError, match="disk:pool-missing"):
        await asyncio.to_thread(
            _sync_report,
            client,
            tasks,
            cfg_kw={"placement": placement},
            strict=True,
            node_disk_budget_bytes={"pool-d0": 1000, "pool-missing": 1000},
        )


async def test_fl106_disk_server_capacity_takes_precedence(fake_stack):
    """FL-106: domain.node_cache_bytes > 0 takes precedence over explicit budget; frac defaults to 0.0."""
    client, fakes = fake_stack
    _setup_domains(fakes)
    _golden(fakes, IMG_A)
    fakes.environments.node_cache_bytes = {"d0": 1000}

    # Unpacked = 400 * 2.5 = 1000.
    tasks = [Task(id="a1", image=IMG_A, metadata={"image_bytes_compressed": 400})]

    # Even with tiny explicit budget (100), server capacity 1000 wins with frac=0.0 -> usable 1000 == 1000 -> ok.
    rep_srv = await asyncio.to_thread(
        _sync_report,
        client,
        tasks,
        node_disk_budget_bytes=100,
    )
    assert rep_srv.check("disk:pool-d0").status == "ok"

    # With explicit disk_headroom_fraction=0.10, server capacity gets headroom -> usable 900 < 1000 -> failed.
    rep_srv_hr = await asyncio.to_thread(
        _sync_report,
        client,
        tasks,
        node_disk_budget_bytes=10_000,
        disk_headroom_fraction=0.10,
    )
    assert rep_srv_hr.check("disk:pool-d0").status == "failed"


async def test_fl106_disk_ambiguous_name_and_single_list_rpc(fake_stack):
    """FL-106: shared domain name requires <ns>/<name>; unqualified key fails ambiguous; single ListPlacementDomains RPC."""
    client, fakes = fake_stack
    fakes.environments.custom_domains = [
        env_pb2.PlacementDomain(
            name="shared",
            worker_namespace="ns-a",
            selector={"pool": "a"},
            nodes=2,
            workers=2,
            node_cache_bytes=0,
        ),
        env_pb2.PlacementDomain(
            name="shared",
            worker_namespace="ns-b",
            selector={"pool": "b"},
            nodes=2,
            workers=2,
            node_cache_bytes=0,
        ),
    ]
    fakes.environments.template_selectors[("ate-env", BASE)] = {}
    _golden(fakes, IMG_A)
    _golden(fakes, IMG_B)

    tasks = [
        Task(id="a1", image=IMG_A, metadata={"image_bytes_compressed": 100}),  # unpacked 250
        Task(id="b1", image=IMG_B, metadata={"image_bytes_compressed": 100}),  # unpacked 250
    ]
    placement = {IMG_A: {"pool": "a"}, IMG_B: {"pool": "b"}}

    # Unqualified "shared" is ambiguous -> disk:shared failed, neither ns-a/shared nor ns-b/shared gets it.
    rep_ambig = await asyncio.to_thread(
        _sync_report,
        client,
        tasks,
        cfg_kw={"placement": placement},
        node_disk_budget_bytes={"shared": 1000},
        check_pull=True,
    )
    assert fakes.environments.list_domains_calls == 1
    assert rep_ambig.check("disk:ns-a/shared").status == "skipped"
    assert rep_ambig.check("disk:ns-b/shared").status == "skipped"
    assert rep_ambig.check("disk:shared").status == "failed"
    assert "ambiguous" in rep_ambig.check("disk:shared").detail.lower()

    # Qualified keys apply cleanly with a single ListPlacementDomains RPC, and mixing
    # qualified "ns-a/shared" with ambiguous "shared" applies ns-a/shared while failing disk:shared.
    fakes.environments.list_domains_calls = 0
    rep_mixed = await asyncio.to_thread(
        _sync_report,
        client,
        tasks,
        cfg_kw={"placement": placement},
        node_disk_budget_bytes={"ns-a/shared": 1000, "shared": 1000},
        disk_headroom_fraction=0,
    )
    assert fakes.environments.list_domains_calls == 1
    assert rep_mixed.check("disk:ns-a/shared").status == "ok"
    assert rep_mixed.check("disk:ns-b/shared").status == "skipped"
    assert rep_mixed.check("disk:shared").status == "failed"

    # AsyncSandboxFleet also reuses a single ListPlacementDomains RPC.
    fakes.environments.list_domains_calls = 0
    afleet = AsyncSandboxFleet(_cfg(client, placement=placement))
    try:
        afleet.load_tasks(tasks)
        rep_async = await afleet.preflight_report(
            node_disk_budget_bytes={"ns-a/shared": 1000, "ns-b/shared": 200},
            disk_headroom_fraction=0.0,
        )
        assert fakes.environments.list_domains_calls == 1
        assert rep_async.check("disk:ns-a/shared").status == "ok"
        assert rep_async.check("disk:ns-b/shared").status == "failed"
    finally:
        await afleet.close_async()

    # Qualified keys apply cleanly with a single ListPlacementDomains RPC.
    fakes.environments.list_domains_calls = 0
    rep_qual = await asyncio.to_thread(
        _sync_report,
        client,
        tasks,
        cfg_kw={"placement": placement},
        node_disk_budget_bytes={"ns-a/shared": 1000, "ns-b/shared": 200},
        disk_headroom_fraction=0.0,
    )
    assert fakes.environments.list_domains_calls == 1
    assert rep_qual.check("disk:ns-a/shared").status == "ok"
    assert rep_qual.check("disk:ns-b/shared").status == "failed"
    assert rep_qual.check("disk:shared") is None


# ---------------------------------------------------------------------------
# FL-107: edge cases, check ordering, strict behavior
# ---------------------------------------------------------------------------


async def test_fl107_disk_skipped_without_budget_or_domains(fake_stack):
    """FL-107: disk skipped without budget/matched nodes/domains; check ordering and strict=True."""
    client, fakes = fake_stack
    _setup_domains(fakes)
    fakes.environments.environment_store = True
    _golden(fakes, IMG_A)

    tasks = [Task(id="a1", image=IMG_A, metadata={"image_bytes_compressed": 100})]

    # Full check order: connectivity, image:*, placement, labels, time_to_live, disk:*, pull:*.
    rep_order = await asyncio.to_thread(
        _sync_report,
        client,
        tasks,
        cfg_kw={"label_environments": True, "time_to_live_s": 120.0},
        strict=True,
        check_pull=True,
    )
    assert [c.name for c in rep_order.checks] == [
        "connectivity",
        f"image:{IMG_A}",
        "placement",
        "labels",
        "time_to_live",
        "disk:pool-d0",
        "pull:docker.io",
    ]
    assert rep_order.check("disk:pool-d0").status == "skipped"
    assert rep_order.ok

    # Domains returned, none with nodes matching derived image -> single disk skipped + unknown key failed.
    fakes.environments.domain_nodes = {"d0": []}
    rep_no_nodes = await asyncio.to_thread(
        _sync_report,
        client,
        tasks,
        node_disk_budget_bytes={"pool-d0": 1000, "pool-missing": 1000},
    )
    assert rep_no_nodes.check("disk").status == "skipped"
    assert rep_no_nodes.check("disk:pool-d0") is None
    assert rep_no_nodes.check("disk:pool-missing").status == "failed"

    # Domains unavailable (UNIMPLEMENTED) with None or mapping -> single disk skipped.
    fakes.environments.domain_nodes = {"d0": ["n1"]}
    fakes.environments.list_domains_unimplemented = True
    for budget in (None, {"pool-d0": 1000, "pool-missing": 1000}):
        rep_unimpl = await asyncio.to_thread(
            _sync_report,
            client,
            tasks,
            strict=True,
            node_disk_budget_bytes=budget,
        )
        disk_checks = [c for c in rep_unimpl.checks if c.name == "disk" or c.name.startswith("disk:")]
        assert [(c.name, c.status) for c in disk_checks] == [("disk", "skipped")]
        assert rep_unimpl.ok

    # Domains unavailable (RPC error) with mapping -> single disk skipped.
    fakes.environments.list_domains_unimplemented = False
    fakes.environments.list_domains_fail = (grpc.StatusCode.PERMISSION_DENIED, "no viewer role")
    rep_err = await asyncio.to_thread(
        _sync_report,
        client,
        tasks,
        node_disk_budget_bytes={"pool-d0": 1000},
    )
    disk_checks = [c for c in rep_err.checks if c.name == "disk" or c.name.startswith("disk:")]
    assert [(c.name, c.status) for c in disk_checks] == [("disk", "skipped")]


async def test_fl107_disk_int_budget_without_domains(fake_stack):
    """FL-107: domains unavailable + int budget checks each distinct worker_selector group."""
    client, fakes = fake_stack
    _setup_domains(fakes)
    fakes.environments.list_domains_unimplemented = True
    _golden(fakes, IMG_A)
    _golden(fakes, IMG_B)

    # Single selector group -> check named "disk".
    tasks_one = [Task(id="a1", image=IMG_A, metadata={"image_bytes_compressed": 100})]  # unpacked 250
    rep_one_ok = await asyncio.to_thread(
        _sync_report, client, tasks_one, strict=True, node_disk_budget_bytes=400
    )
    # 400 with default 0.20 headroom -> usable 320 >= 250 -> ok.
    assert rep_one_ok.check("disk").status == "ok"

    rep_one_fail = await asyncio.to_thread(
        _sync_report, client, tasks_one, node_disk_budget_bytes=300
    )
    # 300 with default 0.20 headroom -> usable 240 < 250 -> failed.
    assert rep_one_fail.check("disk").status == "failed"

    # Multiple selector groups (including empty selector -> disk[] and sorted keys -> disk[a=1,b=2]).
    tasks_two = [
        Task(id="a1", image=IMG_A, metadata={"image_bytes_compressed": 100}),  # unpacked 250
        Task(id="b1", image=IMG_B, metadata={"image_bytes_compressed": 200}),  # unpacked 500
    ]
    placement = {IMG_B: {"b": "2", "a": "1"}}
    rep_multi = await asyncio.to_thread(
        _sync_report,
        client,
        tasks_two,
        cfg_kw={"placement": placement},
        node_disk_budget_bytes=400,  # usable 320
    )
    assert rep_multi.check("disk[]").status == "ok"
    assert rep_multi.check("disk[a=1,b=2]").status == "failed"


async def test_fl107_disk_absent_without_derived_images(fake_stack):
    """FL-107: no disk or disk:* check when no derived images are loaded, even with budget."""
    client, fakes = fake_stack
    _setup_domains(fakes)

    for tasks, cfg_kw in (
        ([], {}),
        ([Task(id="u1", image="python:3.12")], {}),
        ([Task(id="t1", image=IMG_A, template="fixed")], {}),
        ([Task(id="r1", image=IMG_A)], {"image_templates": {IMG_A: "fixed"}}),
    ):
        for budget in (None, 1000, {"pool-d0": 1000, "pool-missing": 1000}):
            rep = await asyncio.to_thread(
                _sync_report,
                client,
                tasks,
                cfg_kw=cfg_kw,
                node_disk_budget_bytes=budget,
            )
            assert not any(
                c.name == "disk" or c.name.startswith("disk:") or c.name.startswith("disk[")
                for c in rep.checks
            )


async def test_fl107_disk_skipped_on_failed_connectivity_with_int_budget(fake_stack):
    """FL-107: failed connectivity always emits a single disk skipped check, even with int or mapping budget."""
    client, fakes = fake_stack
    _setup_domains(fakes)
    fakes.environments.required_auth_token = "secret"
    tasks = [
        Task(id="a1", image=IMG_A, metadata={"image_bytes_compressed": 100}),
        Task(id="b1", image=IMG_B, metadata={"image_bytes_compressed": 200}),
    ]
    placement = {IMG_B: {"pool": "gpu"}}
    for budget in (1000, {"pool-d0": 1000, "pool-missing": 1000}):
        rep = await asyncio.to_thread(
            _sync_report,
            client,
            tasks,
            cfg_kw={"placement": placement},
            node_disk_budget_bytes=budget,
        )
        assert rep.check("connectivity").status == "failed"
        disk_checks = [
            c
            for c in rep.checks
            if c.name == "disk" or c.name.startswith("disk:") or c.name.startswith("disk[")
        ]
        assert [(c.name, c.status) for c in disk_checks] == [("disk", "skipped")]


# ---------------------------------------------------------------------------
# FL-108: AsyncSandboxFleet parity & MockBackendDriver
# ---------------------------------------------------------------------------


async def test_fl108_async_preflight_pull_and_disk_matches_sync(fake_stack, monkeypatch):
    """FL-108: AsyncSandboxFleet matches SandboxFleet for pull & disk checks without LoopRunner.run()."""
    client, fakes = fake_stack
    _setup_domains(fakes, {"d0": ["node-1"], "d1": ["node-2"]})
    fakes.environments.environment_store = True
    fakes.environments.node_cache_bytes = {"d0": 1000}
    _golden(fakes, IMG_AR_1)
    _golden(fakes, IMG_AR_OTHER)
    fakes.environments.pull_responses = {
        IMG_AR_1: env_pb2.CheckImagePullResponse(status=env_pb2.PULL_CHECK_STATUS_OK, node="node-1"),
        IMG_AR_OTHER: env_pb2.CheckImagePullResponse(
            status=env_pb2.PULL_CHECK_STATUS_DENIED,
            detail="downloadArtifacts denied",
        ),
    }

    tasks = [
        Task(id="a1", image=IMG_AR_1, metadata={"image_bytes_compressed": 300}),
        Task(id="b1", image=IMG_AR_OTHER, metadata={"image_bytes_compressed": 500}),
    ]
    cfg_kw = {
        "placement": {IMG_AR_1: {"ate-env/domain": "d0"}, IMG_AR_OTHER: {"ate-env/domain": "d1"}},
        "label_environments": True,
        "time_to_live_s": 120.0,
    }
    report_kw = {
        "check_pull": True,
        "node_disk_budget_bytes": {"pool-d1": 1000},
        "unpack_factor": 2.5,
    }

    sync_rep = await asyncio.to_thread(_sync_report, client, tasks, cfg_kw=cfg_kw, **report_kw)

    # Assert AsyncSandboxFleet dispatches on caller's event loop and never calls LoopRunner.run().
    def _forbid_loop_runner(self, *args, **kwargs):
        raise AssertionError("AsyncSandboxFleet.preflight_report must not call LoopRunner.run()")

    monkeypatch.setattr(LoopRunner, "run", _forbid_loop_runner)

    afleet = AsyncSandboxFleet(_cfg(client, **cfg_kw))
    try:
        afleet.load_tasks(tasks)
        async_rep = await afleet.preflight_report(**report_kw)
        assert async_rep == sync_rep

        with pytest.raises(PreflightError) as err:
            await afleet.preflight_report(strict=True, **report_kw)
        assert "disk:pool-d1" in str(err.value)
        assert "pull:us-central1-docker.pkg.dev/proj/repo-b" in str(err.value)

        with pytest.raises(ValidationError):
            await afleet.preflight_report(unpack_factor=-1)
    finally:
        await afleet.close_async()

    # Failed connectivity parity.
    fakes.environments.required_auth_token = "secret"
    monkeypatch.undo()
    sync_conn = await asyncio.to_thread(_sync_report, client, tasks, cfg_kw=cfg_kw, **report_kw)
    monkeypatch.setattr(LoopRunner, "run", _forbid_loop_runner)
    afleet2 = AsyncSandboxFleet(_cfg(client, **cfg_kw))
    try:
        afleet2.load_tasks(tasks)
        async_conn = await afleet2.preflight_report(**report_kw)
        assert async_conn == sync_conn
    finally:
        await afleet2.close_async()


async def test_fl108_mock_driver_pull_and_disk():
    """FL-108: MockBackendDriver supports fail_pull and domains-unavailable disk checks on both fleets."""
    tasks = [
        Task(id="a1", image=IMG_AR_1, metadata={"image_bytes_compressed": 100}),
        Task(id="a2", image=IMG_AR_2, metadata={"image_bytes_compressed": 100}),
        Task(id="b1", image=IMG_AR_OTHER, metadata={"image_bytes_compressed": 100}),
    ]
    # Total unpacked across 3 unique images = 3 * 250 = 750.
    # Default fail_pull=False.
    drv_ok = MockBackendDriver()
    fleet_ok = SandboxFleet(FleetConfig(backend="mock"), driver=drv_ok)
    fleet_ok.load_tasks(tasks)

    rep_default = fleet_ok.preflight_report()
    assert not any(c.name == "pull" or c.name.startswith("pull:") for c in rep_default.checks)
    assert rep_default.check("disk").status == "skipped"

    rep_pull_ok = fleet_ok.preflight_report(
        strict=True, check_pull=True, node_disk_budget_bytes=1000
    )
    assert rep_pull_ok.ok
    assert rep_pull_ok.check("disk").status == "ok"  # 1000 * 0.8 = 800 >= 750
    assert rep_pull_ok.check("pull:us-central1-docker.pkg.dev/proj/repo-a").status == "ok"
    assert rep_pull_ok.check("pull:us-central1-docker.pkg.dev/proj/repo-b").status == "ok"

    # Mapping budget on mock (domains unavailable) -> single disk skipped.
    rep_map = fleet_ok.preflight_report(node_disk_budget_bytes={"pool-d0": 1000})
    assert rep_map.check("disk").status == "skipped"
    assert rep_map.check("disk:pool-d0") is None

    # fail_pull=True -> pull checks fail and strict=True raises.
    drv_fail = MockBackendDriver(fail_pull=True)
    fleet_fail = SandboxFleet(FleetConfig(backend="mock"), driver=drv_fail)
    fleet_fail.load_tasks(tasks)
    rep_pull_fail = fleet_fail.preflight_report(check_pull=True, node_disk_budget_bytes=500)
    assert rep_pull_fail.check("disk").status == "failed"  # 500 * 0.8 = 400 < 750
    assert rep_pull_fail.check("pull:us-central1-docker.pkg.dev/proj/repo-a").status == "failed"
    assert rep_pull_fail.check("pull:us-central1-docker.pkg.dev/proj/repo-b").status == "failed"
    with pytest.raises(PreflightError, match="pull:us-central1-docker.pkg.dev/proj/repo-a"):
        fleet_fail.preflight_report(strict=True, check_pull=True)

    # AsyncSandboxFleet matches MockBackendDriver sync results.
    afleet_ok = AsyncSandboxFleet(FleetConfig(backend="mock"), driver=drv_ok)
    afleet_ok.load_tasks(tasks)
    assert (
        await afleet_ok.preflight_report(strict=True, check_pull=True, node_disk_budget_bytes=1000)
        == rep_pull_ok
    )

    afleet_fail = AsyncSandboxFleet(FleetConfig(backend="mock"), driver=drv_fail)
    afleet_fail.load_tasks(tasks)
    assert (
        await afleet_fail.preflight_report(check_pull=True, node_disk_budget_bytes=500)
        == rep_pull_fail
    )

    # MockBackendDriver(fail_preflight=True, fail_pull=True): failed connectivity skips pull checks.
    drv_conn_fail = MockBackendDriver(fail_preflight=True, fail_pull=True)
    fleet_conn_fail = SandboxFleet(FleetConfig(backend="mock"), driver=drv_conn_fail)
    fleet_conn_fail.load_tasks(tasks)
    rep_conn_fail = fleet_conn_fail.preflight_report(check_pull=True, node_disk_budget_bytes=1000)
    assert rep_conn_fail.check("connectivity").status == "failed"
    assert rep_conn_fail.check("disk").status == "skipped"
    assert rep_conn_fail.check("pull:us-central1-docker.pkg.dev/proj/repo-a").status == "skipped"
    assert rep_conn_fail.check("pull:us-central1-docker.pkg.dev/proj/repo-b").status == "skipped"
