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

"""Shared helpers for ``preflight_report()`` pull-permission and disk-headroom checks.

Implements ``FL-101`` through ``FL-108`` of ``docs/plans/fleet-sdk/acceptance-criteria.md``.
"""

from __future__ import annotations

import collections
import contextlib
import contextvars
import math
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import grpc

from .config import ValidationError
from .errors import RpcError
from .preflight import _DIGEST
from .types import (
    PlacementDomain,
    PreflightCheck,
    PullCheckResult,
    PullCheckStatus,
    Task,
)

# Default expansion factor from compressed OCI bytes to unpacked disk bytes,
# matching swebench.DefaultUnpackFactor (FL-105).
DEFAULT_UNPACK_FACTOR: float = 2.5

# Default headroom reserved on operator-supplied budgets, matching atelet's
# 80% image-cache GC low watermark (FL-106).
DEFAULT_DISK_HEADROOM_FRACTION: float = 0.20

# Bound on concurrent CheckImagePull RPCs in flight per preflight_report() (FL-102).
PREFLIGHT_PULL_CONCURRENCY: int = 4

# Per-call gRPC timeout for CheckImagePull: 120 s default probe_timeout +
# 60 s warmDeleteTimeout cleanup budget + 30 s margin (FL-102).
PREFLIGHT_PULL_TIMEOUT_S: float = 210.0


@dataclass(frozen=True)
class PreflightReportOptions:
    """Validated keyword arguments for ``preflight_report()``."""

    check_pull: bool
    node_disk_budget_bytes: int | dict[str, int] | None
    image_sizes: dict[str, int] | None
    unpack_factor: int | float
    disk_headroom_fraction: float | None


@dataclass(frozen=True)
class PullTarget:
    """One deduplicated ``CheckImagePull`` target."""

    name: str
    image: str
    scope: str
    worker_selector: dict[str, str]


@dataclass
class _DomainCapture:
    driver: object
    domains: list[PlacementDomain] | None = None


_PREFLIGHT_DOMAINS_CAPTURE: contextvars.ContextVar[_DomainCapture | None] = contextvars.ContextVar(
    "ate_env_rl_preflight_domains_capture", default=None
)


@contextlib.contextmanager
def capture_preflight_domains(driver: object) -> Iterator[_DomainCapture]:
    """Scope a per-call sink so ``preflight_checks`` can share its domains with the fleet."""
    sink = _DomainCapture(driver=driver)
    token = _PREFLIGHT_DOMAINS_CAPTURE.set(sink)
    try:
        yield sink
    finally:
        _PREFLIGHT_DOMAINS_CAPTURE.reset(token)


def record_preflight_domains(driver: object, domains: list[PlacementDomain] | None) -> None:
    """Publish ``ListPlacementDomains`` results for the enclosing ``preflight_report()`` call."""
    sink = _PREFLIGHT_DOMAINS_CAPTURE.get()
    if sink is not None and sink.driver is driver:
        sink.domains = domains


def _validate_positive_int(name: str, value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValidationError(f"{name} must be a positive int, got {value!r}")
    return value


def _validate_nonempty_str_key(name: str, key: Any) -> str:
    if not isinstance(key, str) or not key.strip():
        raise ValidationError(f"{name} keys must be non-empty strings, got {key!r}")
    return key


def validate_preflight_report_options(
    *,
    check_pull: Any = False,
    node_disk_budget_bytes: Any = None,
    image_sizes: Any = None,
    unpack_factor: Any = DEFAULT_UNPACK_FACTOR,
    disk_headroom_fraction: Any = None,
) -> PreflightReportOptions:
    """Validate ``preflight_report()`` arguments before observer phase or RPCs (FL-101, FL-104)."""
    if not isinstance(check_pull, bool):
        raise ValidationError(f"check_pull must be a bool, got {check_pull!r}")

    budget: int | dict[str, int] | None
    if node_disk_budget_bytes is None:
        budget = None
    elif isinstance(node_disk_budget_bytes, Mapping):
        budget = {}
        for k, v in node_disk_budget_bytes.items():
            key = _validate_nonempty_str_key("node_disk_budget_bytes", k)
            budget[key] = _validate_positive_int(f"node_disk_budget_bytes[{key!r}]", v)
    elif not isinstance(node_disk_budget_bytes, bool) and isinstance(node_disk_budget_bytes, int):
        budget = _validate_positive_int("node_disk_budget_bytes", node_disk_budget_bytes)
    else:
        raise ValidationError(
            "node_disk_budget_bytes must be a positive int, a mapping of domain names "
            f"to positive ints, or None, got {node_disk_budget_bytes!r}"
        )

    sizes: dict[str, int] | None
    if image_sizes is None:
        sizes = None
    elif isinstance(image_sizes, Mapping):
        sizes = {}
        for k, v in image_sizes.items():
            key = _validate_nonempty_str_key("image_sizes", k)
            sizes[key] = _validate_positive_int(f"image_sizes[{key!r}]", v)
    else:
        raise ValidationError(
            f"image_sizes must be a mapping of image refs to positive ints, or None, got {image_sizes!r}"
        )

    if (
        isinstance(unpack_factor, bool)
        or not isinstance(unpack_factor, (int, float))
        or (isinstance(unpack_factor, float) and not math.isfinite(unpack_factor))
        or unpack_factor <= 0
    ):
        raise ValidationError(
            f"unpack_factor must be a finite number > 0, got {unpack_factor!r}"
        )

    headroom: float | None
    if disk_headroom_fraction is None:
        headroom = None
    else:
        if (
            isinstance(disk_headroom_fraction, bool)
            or not isinstance(disk_headroom_fraction, (int, float))
            or (
                isinstance(disk_headroom_fraction, float)
                and not math.isfinite(disk_headroom_fraction)
            )
            or disk_headroom_fraction < 0.0
            or disk_headroom_fraction >= 1.0
        ):
            raise ValidationError(
                "disk_headroom_fraction must be a finite number in [0.0, 1.0) or None, "
                f"got {disk_headroom_fraction!r}"
            )
        headroom = 0.0 if disk_headroom_fraction == 0.0 else float(disk_headroom_fraction)

    return PreflightReportOptions(
        check_pull=check_pull,
        node_disk_budget_bytes=budget,
        image_sizes=sizes,
        unpack_factor=unpack_factor,
        disk_headroom_fraction=headroom,
    )


def pools_with_nodes(
    pools: Sequence[PlacementDomain], selector: Mapping[str, str]
) -> list[PlacementDomain]:
    """Pools with active nodes whose labels match ``selector``."""
    return [
        p
        for p in pools
        if p.nodes > 0 and all(p.selector.get(k) == v for k, v in selector.items())
    ]


def filter_derived_images(images: Sequence[str], driver: Any) -> list[str]:
    """Return unique digest-pinned images that derive a template (FL-102).

    Excludes images routed through ``driver.image_templates`` (defaulting to
    empty if the driver lacks ``image_templates``) and unpinned images.
    """
    image_templates = getattr(driver, "image_templates", None) or {}
    return [
        img
        for img in dict.fromkeys(images)
        if img not in image_templates and _DIGEST.search(img)
    ]


def selector_for_image(driver: Any, image: str) -> dict[str, str]:
    """Effective worker selector for ``image``, defaulting to ``{}`` if unavailable."""
    if hasattr(driver, "worker_selector_for"):
        return dict(driver.worker_selector_for(image) or {})
    return {}


def format_selector_bracket(sel_items: tuple[tuple[str, str], ...]) -> str:
    """Format a sorted selector tuple as ``[k=v,...]`` (``[]`` when empty)."""
    return "[" + ",".join(f"{k}={v}" for k, v in sel_items) + "]"


def repo_scope(image: str) -> str:
    """Normalize an OCI image reference to its pull-check repository scope (FL-102, PC-B)."""
    head, sep, _ = image.rpartition("@sha256:")
    if not sep:
        head = image
    if "/" not in head:
        host = "docker.io"
        path = ""
    else:
        first, rest = head.split("/", 1)
        first_lower = first.lower()
        if "." in first_lower or ":" in first_lower or first_lower == "localhost":
            host = first_lower
            path = rest
        else:
            host = "docker.io"
            path = f"{first}/{rest}"

    if path:
        prefix, sep, last = path.rpartition("/")
        if ":" in last:
            last = last.split(":", 1)[0]
        path = f"{prefix}{sep}{last}" if sep else last

    if host in ("index.docker.io", "registry-1.docker.io"):
        host = "docker.io"

    hostname = host if host.startswith("[") else host.partition(":")[0]
    if hostname.endswith(".pkg.dev") and len(hostname) > len(".pkg.dev") and path:
        parts = path.split("/")
        if len(parts) >= 3 and all(parts):
            return f"{host}/{parts[0].lower()}/{parts[1].lower()}"
    return host


def build_pull_targets(derived_images: Sequence[str], driver: Any) -> list[PullTarget]:
    """Deduplicate derived images by ``(repo_scope, worker_selector)`` in load order (FL-102, FL-103)."""
    groups: dict[tuple[str, tuple[tuple[str, str], ...]], tuple[str, dict[str, str]]] = {}
    for img in derived_images:
        scope = repo_scope(img)
        sel = selector_for_image(driver, img)
        sel_key = tuple(sorted(sel.items()))
        key = (scope, sel_key)
        if key not in groups:
            groups[key] = (img, sel)

    scope_counts = collections.Counter(scope for scope, _ in groups)
    targets: list[PullTarget] = []
    for (scope, sel_key), (img, sel) in groups.items():
        if scope_counts[scope] > 1:
            name = f"pull:{scope}{format_selector_bracket(sel_key)}"
        else:
            name = f"pull:{scope}"
        targets.append(PullTarget(name=name, image=img, scope=scope, worker_selector=sel))
    return targets


def format_pull_check(
    name: str, image: str, outcome: PullCheckResult | BaseException
) -> PreflightCheck:
    """Map one ``CheckImagePull`` result or exception to a ``PreflightCheck`` (FL-103)."""
    if isinstance(outcome, BaseException):
        if not isinstance(outcome, Exception):
            raise outcome
        if isinstance(outcome, RpcError) and outcome.code == grpc.StatusCode.UNIMPLEMENTED:
            return PreflightCheck(name, "skipped", f"the server does not serve it: {outcome}")
        return PreflightCheck(
            name, "failed", f"probed {image}: {type(outcome).__name__}: {outcome}"
        )

    leftovers: list[str] = []
    if outcome.undeleted_actor:
        leftovers.append(f"undeleted_actor={outcome.undeleted_actor}")
    if outcome.undeleted_template:
        leftovers.append(f"undeleted_template={outcome.undeleted_template}")
    leftover_suffix = f"; cleanup leftover: {', '.join(leftovers)}" if leftovers else ""

    if not isinstance(outcome.status, bool) and outcome.status == PullCheckStatus.OK:
        node_part = f" on node {outcome.node}" if outcome.node else ""
        detail = (
            f"probed {image}{node_part} "
            f"(note: an already-cached digest on the node skips the registry){leftover_suffix}"
        )
        return PreflightCheck(name, "ok", detail)

    status_name = (
        outcome.status.name if isinstance(outcome.status, PullCheckStatus) else str(outcome.status)
    )
    parts = [f"probed {image}: {status_name}"]
    if outcome.node:
        parts.append(f"node={outcome.node}")
    if outcome.detail:
        parts.append(outcome.detail)
    return PreflightCheck(name, "failed", f"{'; '.join(parts)}{leftover_suffix}")


def resolve_image_unpacked_bytes(
    derived_images: Sequence[str],
    tasks: Sequence[Task],
    image_sizes: Mapping[str, int] | None,
    unpack_factor: int | float,
) -> dict[str, int | None]:
    """Compute unpacked byte estimates per derived image, or ``None`` when unknown (FL-105)."""
    derived_set = set(derived_images)
    meta_max: dict[str, int] = {}
    for task in tasks:
        if task.template or task.image not in derived_set:
            continue
        md = task.metadata
        if not isinstance(md, Mapping):
            continue
        raw = md.get("image_bytes_compressed")
        if isinstance(raw, bool) or not isinstance(raw, int) or raw <= 0:
            continue
        prev = meta_max.get(task.image)
        if prev is None or raw > prev:
            meta_max[task.image] = raw

    out: dict[str, int | None] = {}
    for img in derived_images:
        compressed: int | None = None
        if image_sizes is not None and img in image_sizes:
            compressed = image_sizes[img]
        elif img in meta_max:
            compressed = meta_max[img]
        out[img] = None if compressed is None else math.ceil(compressed * unpack_factor)
    return out


def apply_headroom(budget: int, frac: float) -> int:
    """Reserve ``frac`` of ``budget`` (``budget`` directly when ``frac == 0.0``) (FL-106)."""
    if frac == 0.0:
        return budget
    return budget - math.ceil(budget * frac)


def _fmt_iec(num_bytes: int) -> str:
    value = float(num_bytes)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(value) < 1024.0 or unit == "TiB":
            if unit == "B":
                return f"{num_bytes}B"
            return f"{value:.1f}{unit}"
        value /= 1024.0
    return f"{num_bytes}B"


def _evaluate_disk_group(
    name: str,
    images: Sequence[str],
    unpacked_by_image: Mapping[str, int | None],
    usable: int,
) -> PreflightCheck:
    known_unpacked = 0
    unknown_count = 0
    for img in images:
        size = unpacked_by_image[img]
        if size is None:
            unknown_count += 1
        else:
            known_unpacked += size

    if known_unpacked > usable:
        extra = f" ({unknown_count} unknown size)" if unknown_count else ""
        return PreflightCheck(
            name,
            "failed",
            f"estimated unpacked {known_unpacked} B ({_fmt_iec(known_unpacked)}) exceeds "
            f"usable budget {usable} B ({_fmt_iec(usable)}) across {len(images)} image(s){extra}",
        )
    if unknown_count > 0:
        return PreflightCheck(
            name,
            "skipped",
            f"{unknown_count} of {len(images)} image(s) have unknown size "
            f"(known unpacked {known_unpacked} B <= usable {usable} B)",
        )
    return PreflightCheck(
        name,
        "ok",
        f"estimated unpacked {known_unpacked} B ({_fmt_iec(known_unpacked)}) <= "
        f"usable budget {usable} B ({_fmt_iec(usable)}) across {len(images)} image(s)",
    )


def _lookup_domain_budget(
    domain: PlacementDomain,
    budget: int | Mapping[str, int] | None,
    ambiguous_names: set[str],
) -> int | None:
    if budget is None:
        return None
    if isinstance(budget, int):
        return budget
    if domain.worker_namespace:
        qualified = f"{domain.worker_namespace}/{domain.name}"
        if qualified in budget:
            return budget[qualified]
    if domain.name not in ambiguous_names and domain.name in budget:
        return budget[domain.name]
    return None


def build_disk_checks(
    derived_images: Sequence[str],
    tasks: Sequence[Task],
    driver: Any,
    domains: Sequence[PlacementDomain] | None,
    *,
    connectivity_ok: bool,
    options: PreflightReportOptions,
) -> list[PreflightCheck]:
    """Build ``disk`` / ``disk:*`` checks from loaded tasks, domains, and options (FL-105..FL-107)."""
    if not derived_images:
        return []
    if not connectivity_ok:
        return [PreflightCheck("disk", "skipped", "the connectivity check failed")]

    unpacked_by_image = resolve_image_unpacked_bytes(
        derived_images, tasks, options.image_sizes, options.unpack_factor
    )

    if domains is None:
        budget = options.node_disk_budget_bytes
        if budget is None:
            return [
                PreflightCheck(
                    "disk",
                    "skipped",
                    "placement domains unavailable and no node disk budget configured",
                )
            ]
        if isinstance(budget, Mapping):
            return [
                PreflightCheck(
                    "disk",
                    "skipped",
                    "placement domains unavailable; cannot match per-domain node_disk_budget_bytes",
                )
            ]
        frac = (
            DEFAULT_DISK_HEADROOM_FRACTION
            if options.disk_headroom_fraction is None
            else options.disk_headroom_fraction
        )
        usable = apply_headroom(budget, frac)
        groups: dict[tuple[tuple[str, str], ...], list[str]] = {}
        for img in derived_images:
            sel_key = tuple(sorted(selector_for_image(driver, img).items()))
            groups.setdefault(sel_key, []).append(img)
        if len(groups) == 1:
            only_images = next(iter(groups.values()))
            return [_evaluate_disk_group("disk", only_images, unpacked_by_image, usable)]
        return [
            _evaluate_disk_group(
                f"disk{format_selector_bracket(sel_key)}", imgs, unpacked_by_image, usable
            )
            for sel_key, imgs in groups.items()
        ]

    name_counts = collections.Counter(d.name for d in domains)
    ambiguous_names = {name for name, count in name_counts.items() if count > 1}
    valid_qualified = {f"{d.worker_namespace}/{d.name}" for d in domains if d.worker_namespace}
    valid_unqualified = {d.name for d in domains if d.name not in ambiguous_names}

    id_to_idx = {id(d): idx for idx, d in enumerate(domains)}
    domain_images: dict[int, list[str]] = {}
    for img in dict.fromkeys(derived_images):
        sel = selector_for_image(driver, img)
        for pool in pools_with_nodes(domains, sel):
            domain_images.setdefault(id_to_idx[id(pool)], []).append(img)

    checks: list[PreflightCheck] = []
    if not domain_images:
        checks.append(
            PreflightCheck(
                "disk", "skipped", "no placement domain with nodes matched any derived image"
            )
        )
    else:
        for idx in sorted(domain_images):
            d = domains[idx]
            imgs = domain_images[idx]
            # ListPlacementDomains groups workers by (worker_namespace, name),
            # so the server never returns two domains with the same name and an
            # empty worker_namespace.
            label = (
                f"{d.worker_namespace}/{d.name}"
                if (name_counts[d.name] > 1 and d.worker_namespace)
                else d.name
            )
            check_name = f"disk:{label}"
            if d.node_cache_bytes > 0:
                frac = (
                    0.0
                    if options.disk_headroom_fraction is None
                    else options.disk_headroom_fraction
                )
                usable: int | None = apply_headroom(d.node_cache_bytes, frac)
            else:
                explicit = _lookup_domain_budget(d, options.node_disk_budget_bytes, ambiguous_names)
                if explicit is not None:
                    frac = (
                        DEFAULT_DISK_HEADROOM_FRACTION
                        if options.disk_headroom_fraction is None
                        else options.disk_headroom_fraction
                    )
                    usable = apply_headroom(explicit, frac)
                else:
                    usable = None

            if usable is None:
                checks.append(
                    PreflightCheck(
                        check_name,
                        "skipped",
                        f"no node disk budget configured and server reported node_cache_bytes=0 "
                        f"({len(imgs)} image(s))",
                    )
                )
            else:
                checks.append(_evaluate_disk_group(check_name, imgs, unpacked_by_image, usable))

    if isinstance(options.node_disk_budget_bytes, Mapping):
        for key in options.node_disk_budget_bytes:
            if key in ambiguous_names:
                ambig_check = PreflightCheck(
                    f"disk:{key}",
                    "failed",
                    f"ambiguous domain budget key {key!r}: matches multiple returned "
                    "placement domains; qualify as <worker_namespace>/<name>",
                )
                existing_idx = next(
                    (i for i, c in enumerate(checks) if c.name == ambig_check.name), None
                )
                if existing_idx is not None:
                    checks[existing_idx] = ambig_check
                else:
                    checks.append(ambig_check)
            elif key not in valid_qualified and key not in valid_unqualified:
                checks.append(
                    PreflightCheck(
                        f"disk:{key}",
                        "failed",
                        f"unknown placement domain {key!r} in node_disk_budget_bytes",
                    )
                )

    return checks
