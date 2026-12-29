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

"""Fail-closed verifier, paired statistics, and SSOT extractor for Trellis benchmarks.

Validates ``cmd/benchmarking/bench report`` bundles (``benchArtifactReport`` embedding
``*swebench.Report`` in ``cmd/benchmarking/bench/main.go`` and
``internal/benchmarking/swebench/report.go``) alongside native ``v1`` ``Event`` and
``TraceEvent`` streams (``internal/benchmarking/schema/{event.go,trace.go}``) against
Trellis MLPerf 6.1 and Nydus parity gates (TB-1 to TB-8). Standard library only.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import os
import re
import sys
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

# Exact one-sided 95% Student's t critical values (alpha = 0.05) for df = 1..30.
_T_CRIT_95_ONE_SIDED: dict[int, float] = {
    1: 6.313751514800932,
    2: 2.919985580355516,
    3: 2.3533634348018264,
    4: 2.13184678133629,
    5: 2.015048372669157,
    6: 1.9431802803927816,
    7: 1.894578605061305,
    8: 1.8595480375228424,
    9: 1.8331129326536335,
    10: 1.8124611228107335,
    11: 1.7958848187036691,
    12: 1.782287555649159,
    13: 1.7709333959867988,
    14: 1.7613101357748562,
    15: 1.7530503556925547,
    16: 1.74588367627624,
    17: 1.7396067260750672,
    18: 1.7340636066175354,
    19: 1.729132811521367,
    20: 1.7247182429207857,
    21: 1.7207429028118775,
    22: 1.717144374380242,
    23: 1.7138715277470473,
    24: 1.7108820799094275,
    25: 1.7081407612518986,
    26: 1.7056179197592727,
    27: 1.7032884457221265,
    28: 1.701130934265931,
    29: 1.6991270265334972,
    30: 1.6972608865939571,
}

_Z_95 = 1.6448536269514722
_MIN_REPLICATES = 5
_H3_REQUIRED_METRICS = ("first_cmd", "attach", "tool_calls", "task_total", "wall_clock")

# Preregistered ratio gate specifications (threshold, strict_less).
PREREGISTERED_RATIO_GATES: dict[str, tuple[float, bool]] = {
    "T4": (1.0, False),
    "T6": (1.05, True),
}

# Matches internal/benchmarking/schema/trace.go ValidTraceOps.
VALID_TRACE_OPS: frozenset[str] = frozenset(
    {
        "create",
        "get",
        "suspend",
        "delete",
        "wake",
        "exec",
        "shell",
        "start_process",
        "write_file",
        "read_file",
    }
)

_ENV_SCOPED_EVENTS: frozenset[str] = frozenset(
    {
        "create",
        "ttfi",
        "ttfic",
        "wake",
        "suspend",
        "delete",
        "step",
        "task",
        "grade",
        "exec",
    }
)

# In diagnostic (injected-fault) profile, ONLY exact Rule 4 failed_creates reasons from
# internal/benchmarking/swebench/validate.go:373 are waived (full-string anchored).
_DIAGNOSTIC_WAIVABLE_REASON_RE = re.compile(
    r"^rule 4 \(failed_creates\): failed create ratio [0-9]+\.[0-9]{4} > max [0-9]+\.[0-9]{4} \([0-9]+/[0-9]+\)$"
)
_GEN_RE = re.compile(r"^[1-9][0-9]*$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_GCS_URI_RE = re.compile(r"^gs://[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]/.+$")
_VISIBLE_SSOT_RE = re.compile(
    r"(?P<visible>-?[0-9]+(?:\.[0-9]+)?)\s*(?:[a-zA-Z%/]+)?\s*<!--\s*ssot:(?P<key>[a-zA-Z0-9_.-]+)=(?P<tagged>-?[0-9]+(?:\.[0-9]+)?)\s*-->"
)
_RAW_SSOT_TAG_RE = re.compile(
    r"<!--\s*ssot:(?P<key>[a-zA-Z0-9_.-]+)=(?P<tagged>[^\s>]+)\s*-->"
)


def _is_strict_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _is_finite_number(val: Any) -> bool:
    return (
        isinstance(val, (int, float))
        and not isinstance(val, bool)
        and math.isfinite(float(val))
    )


def _is_nonempty_str(val: Any) -> bool:
    return isinstance(val, str) and bool(val.strip())


def _is_rfc3339(val: Any) -> bool:
    if not _is_nonempty_str(val):
        return False
    text = val.strip()
    if "T" not in text and "t" not in text:
        return False
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return False
    return dt.tzinfo is not None


def t_crit_95_one_sided(df: int) -> float:
    """Return the one-sided 95% Student's t critical value for degrees of freedom ``df``."""
    if not _is_strict_int(df) or df < 1:
        raise ValueError(f"degrees of freedom must be int >= 1, got {df!r}")
    if df in _T_CRIT_95_ONE_SIDED:
        return _T_CRIT_95_ONE_SIDED[df]
    z = _Z_95
    return z + (z**3 + z) / (4.0 * df) + (5.0 * z**5 + 16.0 * z**3 + 3.0 * z) / (96.0 * df * df)


@dataclass
class CheckResult:
    """Outcome of a single fail-closed verification check."""

    criterion: str
    scope: str
    name: str
    status: str  # PASS, FAIL, BLOCKED, INCONCLUSIVE
    detail: str
    metrics: dict[str, Any] = field(default_factory=dict)

    @property
    def key(self) -> str:
        return f"{self.scope}:{self.name}"


def _load_json(path: Path) -> Any:
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(f"cannot read {path}: {exc}") from exc
    if not raw.strip():
        raise ValueError(f"empty JSON file: {path}")
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"invalid JSON in {path}: {exc}") from exc


def _iter_jsonl(path: Path) -> list[dict[str, Any]]:
    """Parse every line of a JSONL file, failing on empty, blank, truncated, or non-object rows."""
    raw_bytes = path.read_bytes()
    if not raw_bytes:
        raise ValueError(f"empty JSONL file: {path}")
    if not raw_bytes.endswith(b"\n"):
        raise ValueError(f"truncated JSONL file (missing trailing newline): {path}")
    rows: list[dict[str, Any]] = []
    for line_no, line in enumerate(raw_bytes.decode("utf-8").splitlines(), start=1):
        if not line.strip():
            raise ValueError(f"blank line {line_no} in JSONL file: {path}")
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"malformed JSONL at {path}:{line_no}: {exc}") from exc
        if not isinstance(obj, dict):
            raise TypeError(f"non-object JSONL row at {path}:{line_no}")
        rows.append(obj)
    return rows


def _validate_bench_artifact_report(report: dict[str, Any], profile: str) -> list[str]:
    """Validate benchArtifactReport (*swebench.Report) emitted by `bench report`."""
    errs: list[str] = []
    if not _is_nonempty_str(report.get("run")):
        errs.append("run (benchArtifactReport.run) is required")
    if not _is_strict_int(report.get("tasks")) or report["tasks"] <= 0:
        errs.append(f"tasks must be int > 0, got {report.get('tasks')!r}")
    if not _is_strict_int(report.get("failed")) or report["failed"] < 0:
        errs.append(f"failed must be int >= 0, got {report.get('failed')!r}")
    elif _is_strict_int(report.get("tasks")) and report["failed"] > report["tasks"]:
        errs.append(f"failed ({report['failed']}) > tasks ({report['tasks']})")

    # Fail closed on trace truncation, missing reap, failed reap, and orphans.
    if report.get("trace_captured") is not True:
        errs.append("trace_captured must be true")
    trunc = report.get("trace_truncated_lines", 0)
    if not _is_strict_int(trunc) or trunc != 0:
        errs.append(f"trace_truncated_lines must be 0, got {trunc!r}")
    if report.get("reap_seen") is not True:
        errs.append("reap_seen must be true")
    if report.get("reap_failed", False) is not False:
        errs.append(f"reap_failed must be false, got {report.get('reap_failed')!r}")
    orphans = report.get("orphan_count", 0)
    if not _is_strict_int(orphans) or orphans != 0:
        errs.append(f"orphan_count must be 0, got {orphans!r}")

    validity = report.get("validity")
    if not isinstance(validity, dict) or not isinstance(validity.get("valid"), bool):
        errs.append("validity.valid bool is required")
    elif validity["valid"] is not True:
        reasons = validity.get("reasons")
        if not isinstance(reasons, list) or not reasons or not all(_is_nonempty_str(r) for r in reasons):
            errs.append("validity.reasons must be non-empty strings when valid=false")
        elif profile == "standard":
            errs.append(f"validity.valid is false in standard profile: {reasons}")
        else:
            non_waivable = [r for r in reasons if not _DIAGNOSTIC_WAIVABLE_REASON_RE.fullmatch(r.strip())]
            if non_waivable:
                errs.append(f"diagnostic profile cannot waive non-Rule-4 invalidity reasons: {non_waivable}")
    return errs


def verify_expected_arms(
    bundle_dir: Path,
    expected_arms: list[str],
    profile: str = "standard",
) -> CheckResult:
    """TB-1: Assert bundle exists and every expected arm has its own distinct valid directory."""
    try:
        is_bundle_dir = bundle_dir.is_dir()
    except OSError as exc:
        return CheckResult(
            "TB-1", "bundle", "expected_arms", "FAIL", f"bundle directory unreadable: {bundle_dir} ({exc})"
        )
    if not is_bundle_dir:
        return CheckResult(
            "TB-1", "bundle", "expected_arms", "FAIL", f"bundle directory not found: {bundle_dir}"
        )
    if not expected_arms:
        return CheckResult("TB-1", "bundle", "expected_arms", "FAIL", "expected_arms is empty")
    if profile not in ("standard", "diagnostic"):
        return CheckResult("TB-1", "bundle", "expected_arms", "FAIL", f"invalid profile: {profile!r}")

    cleaned: list[str] = []
    seen_arms: set[str] = set()
    for arm in expected_arms:
        if not _is_nonempty_str(arm) or "/" in arm or "\\" in arm or arm in (".", ".."):
            return CheckResult(
                "TB-1", "bundle", "expected_arms", "FAIL", f"invalid arm identifier: {arm!r}"
            )
        if arm in seen_arms:
            return CheckResult(
                "TB-1", "bundle", "expected_arms", "FAIL", f"duplicate expected arm: {arm!r}"
            )
        seen_arms.add(arm)
        cleaned.append(arm)

    arms_root = bundle_dir / "arms"
    if not arms_root.is_dir():
        return CheckResult(
            "TB-1",
            "bundle",
            "expected_arms",
            "FAIL",
            f"missing arms/ subdirectory under {bundle_dir} (flat root fallback is forbidden)",
        )

    missing: list[str] = []
    invalid: list[str] = []
    seen_run_ids: dict[str, str] = {}
    for arm in cleaned:
        arm_dir = arms_root / arm
        if not arm_dir.is_dir():
            missing.append(arm)
            continue
        rep_path = arm_dir / "report.json"
        sys_path = arm_dir / "system_description.json"
        if not rep_path.is_file():
            missing.append(f"{arm}/report.json")
        else:
            try:
                rep = _load_json(rep_path)
                if not isinstance(rep, dict):
                    invalid.append(f"{arm}/report.json (not an object)")
                else:
                    rep_errs = _validate_bench_artifact_report(rep, profile)
                    if rep_errs:
                        invalid.append(f"{arm}/report.json ({', '.join(rep_errs)})")
                    else:
                        rid = rep["run"]
                        if rid in seen_run_ids:
                            invalid.append(
                                f"{arm}/report.json (duplicate run {rid!r} shared with {seen_run_ids[rid]!r})"
                            )
                        seen_run_ids[rid] = arm
            except ValueError as exc:
                invalid.append(f"{arm}/report.json ({exc})")

        if not sys_path.is_file():
            missing.append(f"{arm}/system_description.json")
        else:
            try:
                sys_desc = _load_json(sys_path)
                if not isinstance(sys_desc, dict) or sys_desc.get("schema_version") != "v1":
                    invalid.append(f"{arm}/system_description.json (schema_version != 'v1')")
            except ValueError as exc:
                invalid.append(f"{arm}/system_description.json ({exc})")

    if missing or invalid:
        return CheckResult(
            "TB-1",
            "bundle",
            "expected_arms",
            "FAIL",
            f"Arm completeness failed: missing={missing}, invalid={invalid}",
            {"missing": missing, "invalid": invalid},
        )
    return CheckResult(
        "TB-1",
        "bundle",
        "expected_arms",
        "PASS",
        f"All {len(cleaned)} distinct arms verified with unique run IDs and valid v1 headers.",
        {"arms": cleaned, "run_ids": sorted(seen_run_ids.keys())},
    )


def _parse_coverage_pairs(raw_pairs: Any, label: str) -> set[tuple[str, str, str]]:
    if not isinstance(raw_pairs, list) or not raw_pairs:
        raise ValueError(f"{label} must be a non-empty list of [node, digest, role] triples")
    out: set[tuple[str, str, str]] = set()
    for idx, item in enumerate(raw_pairs):
        if not isinstance(item, list) or len(item) != 3 or not all(_is_nonempty_str(x) for x in item):
            raise ValueError(f"{label}[{idx}] must be [node, digest, role] non-empty strings")
        triple = (item[0].strip(), item[1].strip(), item[2].strip())
        if triple in out:
            raise ValueError(f"{label} contains duplicate triple {triple!r}")
        out.add(triple)
    return out


def _verify_node_cache_delta(arm_dir: Path) -> tuple[int, int, set[str]]:
    """Return (hits_delta, misses_delta, observed_nodes) failing on node churn, resets, or errors."""
    before_path = arm_dir / "cache_before.json"
    after_path = arm_dir / "cache_after.json"
    if not before_path.is_file() or not after_path.is_file():
        raise ValueError("missing cache_before.json or cache_after.json")
    before = _load_json(before_path)
    after = _load_json(after_path)
    b_nodes = before.get("nodes") if isinstance(before, dict) else None
    a_nodes = after.get("nodes") if isinstance(after, dict) else None
    if not isinstance(b_nodes, list) or not b_nodes or not isinstance(a_nodes, list) or not a_nodes:
        raise ValueError("cache_before.json and cache_after.json must contain non-empty 'nodes' lists")

    def _index_nodes(entries: list[Any], src: str) -> dict[str, tuple[int, int, int]]:
        indexed: dict[str, tuple[int, int, int]] = {}
        for entry in entries:
            if not isinstance(entry, dict) or not _is_nonempty_str(entry.get("node")):
                raise ValueError(f"{src} node entry missing non-empty 'node'")
            node = entry["node"].strip()
            if node in indexed:
                raise ValueError(f"{src} duplicate node entry {node!r}")
            hits = entry.get("hits")
            misses = entry.get("misses")
            errors = entry.get("errors", 0)
            if not (_is_strict_int(hits) and hits >= 0):
                raise ValueError(f"{src} node {node!r} has invalid hits={hits!r}")
            if not (_is_strict_int(misses) and misses >= 0):
                raise ValueError(f"{src} node {node!r} has invalid misses={misses!r}")
            if not (_is_strict_int(errors) and errors >= 0):
                raise ValueError(f"{src} node {node!r} has invalid errors={errors!r}")
            if errors > 0:
                raise ValueError(f"{src} node {node!r} had {errors} cache scrape errors")
            indexed[node] = (hits, misses, errors)
        return indexed

    b_map = _index_nodes(b_nodes, "cache_before.json")
    a_map = _index_nodes(a_nodes, "cache_after.json")
    if set(b_map.keys()) != set(a_map.keys()):
        raise ValueError(
            f"node set changed between cache_before and cache_after: "
            f"removed={sorted(set(b_map) - set(a_map))}, added={sorted(set(a_map) - set(b_map))}"
        )

    hits_delta = 0
    misses_delta = 0
    for node in sorted(b_map.keys()):
        bh, bm, _ = b_map[node]
        ah, am, _ = a_map[node]
        if ah < bh or am < bm:
            raise ValueError(
                f"counter reset detected on node {node!r}: before=({bh},{bm}) after=({ah},{am})"
            )
        hits_delta += ah - bh
        misses_delta += am - bm
    return hits_delta, misses_delta, set(b_map.keys())


def _verify_native_preflight_coverage(cov_path: Path, obs_nodes: set[str]) -> None:
    """Validate native schema.PreflightCoverage (internal/benchmarking/schema/preflight_coverage.go)."""
    if not cov_path.is_file():
        raise ValueError(f"missing native {cov_path.name} for truly_hot arm")
    cov = _load_json(cov_path)
    if not isinstance(cov, dict):
        raise TypeError("preflight-coverage.json must be a JSON object")
    if cov.get("schema_version") != "v1":
        raise ValueError(f"preflight-coverage.json schema_version must be 'v1', got {cov.get('schema_version')!r}")
    if cov.get("complete") is not True:
        raise ValueError("preflight-coverage.json complete must be true")
    goldens = cov.get("goldens")
    if not isinstance(goldens, list) or not goldens:
        raise ValueError("preflight-coverage.json goldens must be a non-empty list")
    for idx, g in enumerate(goldens):
        if not isinstance(g, dict) or g.get("state") not in ("ready", "none") or _is_nonempty_str(g.get("error")):
            raise ValueError(f"preflight-coverage.json goldens[{idx}] not ready/clean: {g!r}")
    domains = cov.get("domains")
    if not isinstance(domains, list) or not domains:
        raise ValueError("preflight-coverage.json domains must be a non-empty list")
    seen_nodes: set[str] = set()
    for didx, dom in enumerate(domains):
        if not isinstance(dom, dict) or dom.get("complete") is not True:
            raise ValueError(f"preflight-coverage.json domains[{didx}] complete must be true")
        dnodes = dom.get("nodes_seen")
        if not isinstance(dnodes, list) or not dnodes or not all(_is_nonempty_str(n) for n in dnodes):
            raise ValueError(f"preflight-coverage.json domains[{didx}].nodes_seen missing")
        seen_nodes.update(n.strip() for n in dnodes)
        imgs = dom.get("images")
        if not isinstance(imgs, list) or not imgs:
            raise ValueError(f"preflight-coverage.json domains[{didx}].images missing")
        for iidx, img in enumerate(imgs):
            if not isinstance(img, dict) or img.get("complete") is not True:
                raise ValueError(f"preflight-coverage.json domains[{didx}].images[{iidx}] incomplete")
            undeleted = img.get("undeleted_probes") or []
            if not isinstance(undeleted, list) or len(undeleted) > 0:
                raise ValueError(
                    f"preflight-coverage.json domains[{didx}].images[{iidx}] has undeleted_probes: {undeleted!r}"
                )
    if seen_nodes != obs_nodes:
        raise ValueError(
            f"preflight-coverage.json nodes_seen {sorted(seen_nodes)} != observed cache nodes {sorted(obs_nodes)}"
        )


def verify_cache_state(arm_dir: Path, mode: str, scope: str | None = None) -> CheckResult:
    """TB-2: Validate native PreflightCoverage, Trellis coverage sidecar, and monotonic node counters."""
    arm_scope = scope or arm_dir.name
    if mode not in ("truly_hot", "verified_cold", "natural_mixed"):
        return CheckResult("TB-2", arm_scope, "cache_state", "FAIL", f"unknown cache mode: {mode!r}")
    if mode == "natural_mixed":
        try:
            hits_d, misses_d, obs_nodes = _verify_node_cache_delta(arm_dir)
        except ValueError as exc:
            return CheckResult("TB-2", arm_scope, "cache_state", "FAIL", str(exc))
        return CheckResult(
            "TB-2",
            arm_scope,
            "cache_state",
            "PASS",
            f"natural_mixed counters verified across {len(obs_nodes)} nodes: hits_delta={hits_d}, misses_delta={misses_d}.",
            {"nodes": len(obs_nodes), "hits_delta": hits_d, "misses_delta": misses_d},
        )

    if mode == "truly_hot":
        native_cov_path = arm_dir / "preflight-coverage.json"
        sidecar_path = arm_dir / "trellis_warm_coverage.json"
        if not sidecar_path.is_file():
            return CheckResult(
                "TB-2", arm_scope, "cache_state", "FAIL", f"missing {sidecar_path} for truly_hot arm"
            )
        try:
            hits_d, misses_d, obs_nodes = _verify_node_cache_delta(arm_dir)
            _verify_native_preflight_coverage(native_cov_path, obs_nodes)
            sidecar = _load_json(sidecar_path)
            if not isinstance(sidecar, dict):
                raise TypeError("trellis_warm_coverage.json must be a JSON object")
            expected_set = _parse_coverage_pairs(sidecar.get("expected_pairs"), "expected_pairs")
            warmed_set = _parse_coverage_pairs(sidecar.get("warmed_pairs"), "warmed_pairs")
        except (TypeError, ValueError) as exc:
            return CheckResult("TB-2", arm_scope, "cache_state", "FAIL", str(exc))

        if warmed_set != expected_set:
            missing_p = sorted(expected_set - warmed_set)
            extra_p = sorted(warmed_set - expected_set)
            return CheckResult(
                "TB-2",
                arm_scope,
                "cache_state",
                "FAIL",
                f"warmed_pairs != expected_pairs (missing={len(missing_p)}, extra={len(extra_p)})",
                {"missing_pair_count": len(missing_p), "extra_pair_count": len(extra_p)},
            )
        cov_nodes = {p[0] for p in expected_set}
        if cov_nodes != obs_nodes:
            return CheckResult(
                "TB-2",
                arm_scope,
                "cache_state",
                "FAIL",
                f"sidecar coverage nodes {sorted(cov_nodes)} != observed cache nodes {sorted(obs_nodes)}",
            )
        if misses_d > 0:
            return CheckResult(
                "TB-2",
                arm_scope,
                "cache_state",
                "FAIL",
                f"truly_hot arm observed {misses_d} cache misses (must be 0)",
                {"cache_misses": misses_d, "cache_hits": hits_d},
            )
        return CheckResult(
            "TB-2",
            arm_scope,
            "cache_state",
            "PASS",
            f"truly_hot verified: native preflight complete and exact {len(expected_set)} sidecar pairs across {len(obs_nodes)} nodes, 0 misses.",
            {"expected_pair_count": len(expected_set), "cache_hits": hits_d, "cache_misses": 0},
        )

    # verified_cold
    receipt_path = arm_dir / "cold_reset_receipt.json"
    if not receipt_path.is_file():
        return CheckResult(
            "TB-2", arm_scope, "cache_state", "FAIL", f"missing {receipt_path} for verified_cold arm"
        )
    try:
        receipt = _load_json(receipt_path)
        if not isinstance(receipt, dict):
            raise TypeError("cold_reset_receipt.json must be a JSON object")
        hits_d, misses_d, obs_nodes = _verify_node_cache_delta(arm_dir)
    except (TypeError, ValueError) as exc:
        return CheckResult("TB-2", arm_scope, "cache_state", "FAIL", str(exc))

    required_true = (
        "nydus_cache_cleared",
        "dragonfly_cache_cleared",
        "snapshot_cache_cleared",
        "plain_atelet_cache_cleared",
        "page_cache_dropped",
    )
    failed = [k for k in required_true if receipt.get(k) is not True]
    if receipt.get("nydus_prefetch") is not False or receipt.get("dragonfly_prefetch") is not False:
        failed.append("prefetch_not_locked_off")
    if receipt.get("seed_vm_state") not in ("on", "off"):
        failed.append("seed_vm_state_invalid")
    reset_nodes = receipt.get("reset_nodes")
    if not isinstance(reset_nodes, list) or not reset_nodes or not all(_is_nonempty_str(n) for n in reset_nodes):
        failed.append("reset_nodes_missing")
    else:
        reset_set = {n.strip() for n in reset_nodes}
        if reset_set != obs_nodes:
            failed.append("reset_nodes_mismatch_observed_cache_nodes")
    if failed:
        return CheckResult(
            "TB-2",
            arm_scope,
            "cache_state",
            "FAIL",
            f"verified_cold reset receipt incomplete: {failed}",
            {"failed_flags": failed},
        )
    return CheckResult(
        "TB-2",
        arm_scope,
        "cache_state",
        "PASS",
        f"verified_cold reset matched all {len(obs_nodes)} observed nodes (seed_vm_state={receipt['seed_vm_state']}).",
        {"seed_vm_state": receipt["seed_vm_state"], "hits_delta": hits_d, "misses_delta": misses_d},
    )


def verify_native_v1_traces_and_joins(
    arm_dir: Path,
    profile: str = "standard",
    scope: str | None = None,
) -> CheckResult:
    """TB-3: Validate native v1 Event, TraceEvent, and benchArtifactReport with exact terminal task joins."""
    arm_scope = scope or arm_dir.name
    try:
        report = _load_json(arm_dir / "report.json")
    except ValueError as exc:
        return CheckResult("TB-3", arm_scope, "traces_and_joins", "FAIL", str(exc))
    if not isinstance(report, dict):
        return CheckResult("TB-3", arm_scope, "traces_and_joins", "FAIL", "report.json is not an object")
    rep_errs = _validate_bench_artifact_report(report, profile)
    if rep_errs:
        return CheckResult("TB-3", arm_scope, "traces_and_joins", "FAIL", "; ".join(rep_errs))
    run_id = report["run"]

    traces_dir = arm_dir / "traces"
    trace_files = sorted(traces_dir.glob("*.jsonl")) if traces_dir.is_dir() else []
    if not trace_files:
        return CheckResult(
            "TB-3", arm_scope, "traces_and_joins", "FAIL", "missing required traces/*.jsonl files"
        )

    trace_keys: set[tuple[str, str]] = set()
    trace_rows_count = 0
    for tf in trace_files:
        try:
            rows = _iter_jsonl(tf)
        except (TypeError, ValueError) as exc:
            return CheckResult("TB-3", arm_scope, "traces_and_joins", "FAIL", str(exc))
        for idx, row in enumerate(rows, start=1):
            if row.get("schema_version") != "v1":
                return CheckResult(
                    "TB-3", arm_scope, "traces_and_joins", "FAIL", f"{tf.name}:{idx} schema_version != 'v1'"
                )
            if not _is_rfc3339(row.get("ts")) or not _is_nonempty_str(row.get("env")):
                return CheckResult(
                    "TB-3", arm_scope, "traces_and_joins", "FAIL", f"{tf.name}:{idx} invalid ts or missing env"
                )
            op = row.get("op")
            if op not in VALID_TRACE_OPS:
                return CheckResult(
                    "TB-3", arm_scope, "traces_and_joins", "FAIL", f"{tf.name}:{idx} invalid op {op!r}"
                )
            if not _is_finite_number(row.get("dur_ms")) or float(row["dur_ms"]) < 0.0:
                return CheckResult(
                    "TB-3", arm_scope, "traces_and_joins", "FAIL", f"{tf.name}:{idx} invalid dur_ms"
                )
            if not isinstance(row.get("ok"), bool):
                return CheckResult(
                    "TB-3", arm_scope, "traces_and_joins", "FAIL", f"{tf.name}:{idx} ok must be bool"
                )
            if _is_nonempty_str(row.get("run")) and row["run"] != run_id:
                return CheckResult(
                    "TB-3",
                    arm_scope,
                    "traces_and_joins",
                    "FAIL",
                    f"{tf.name}:{idx} run {row['run']!r} != report.run {run_id!r}",
                )
            inst = row.get("instance", "")
            if not isinstance(inst, str):
                return CheckResult(
                    "TB-3", arm_scope, "traces_and_joins", "FAIL", f"{tf.name}:{idx} instance must be str"
                )
            trace_keys.add((row["env"].strip(), inst.strip()))
            trace_rows_count += 1

    if not trace_keys:
        return CheckResult("TB-3", arm_scope, "traces_and_joins", "FAIL", "no trace records found")

    events_dir = arm_dir / "events"
    event_files = sorted(events_dir.glob("*.jsonl")) if events_dir.is_dir() else []
    if not event_files:
        return CheckResult("TB-3", arm_scope, "traces_and_joins", "FAIL", "missing events/*.jsonl")

    event_keys: set[tuple[str, str]] = set()
    terminal_tasks_total = 0
    terminal_failed_total = 0
    terminal_tasks_by_job: dict[str, int] = {}
    terminal_failed_by_job: dict[str, int] = {}
    event_rows_count = 0
    for ef in event_files:
        try:
            rows = _iter_jsonl(ef)
        except (TypeError, ValueError) as exc:
            return CheckResult("TB-3", arm_scope, "traces_and_joins", "FAIL", str(exc))
        for idx, row in enumerate(rows, start=1):
            sv = row.get("schema_version")
            if sv is not None and sv != "" and sv != "v1":
                return CheckResult(
                    "TB-3", arm_scope, "traces_and_joins", "FAIL", f"{ef.name}:{idx} invalid schema_version {sv!r}"
                )
            if not _is_rfc3339(row.get("ts")) or not _is_nonempty_str(row.get("event")):
                return CheckResult(
                    "TB-3", arm_scope, "traces_and_joins", "FAIL", f"{ef.name}:{idx} invalid ts or missing event"
                )
            if not _is_finite_number(row.get("dur_ms")) or float(row["dur_ms"]) < 0.0:
                return CheckResult(
                    "TB-3", arm_scope, "traces_and_joins", "FAIL", f"{ef.name}:{idx} invalid dur_ms"
                )
            if row.get("run") != run_id:
                return CheckResult(
                    "TB-3",
                    arm_scope,
                    "traces_and_joins",
                    "FAIL",
                    f"{ef.name}:{idx} run {row.get('run')!r} != report.run {run_id!r}",
                )
            if not isinstance(row.get("ok"), bool):
                return CheckResult(
                    "TB-3", arm_scope, "traces_and_joins", "FAIL", f"{ef.name}:{idx} ok must be bool"
                )
            ev_name = row["event"].strip()
            if ev_name in _ENV_SCOPED_EVENTS:
                if not _is_nonempty_str(row.get("env")):
                    return CheckResult(
                        "TB-3",
                        arm_scope,
                        "traces_and_joins",
                        "FAIL",
                        f"{ef.name}:{idx} env-scoped event {ev_name!r} missing env",
                    )
                inst = row.get("instance", "")
                if not isinstance(inst, str):
                    return CheckResult(
                        "TB-3", arm_scope, "traces_and_joins", "FAIL", f"{ef.name}:{idx} instance must be str"
                    )
                env_id = row["env"].strip()
                event_keys.add((env_id, inst.strip()))
            if ev_name == "task":
                terminal_tasks_total += 1
                if row["ok"] is False:
                    terminal_failed_total += 1
                job_val = row.get("job")
                if _is_nonempty_str(job_val):
                    jk = job_val.strip()
                    terminal_tasks_by_job[jk] = terminal_tasks_by_job.get(jk, 0) + 1
                    if row["ok"] is False:
                        terminal_failed_by_job[jk] = terminal_failed_by_job.get(jk, 0) + 1
            event_rows_count += 1

    if not event_keys:
        return CheckResult(
            "TB-3", arm_scope, "traces_and_joins", "FAIL", "no env-scoped events found in events/*.jsonl"
        )
    if terminal_tasks_total == 0:
        return CheckResult(
            "TB-3", arm_scope, "traces_and_joins", "FAIL", "no terminal 'task' events found in events/*.jsonl"
        )

    missing_in_traces = sorted(event_keys - trace_keys)
    if missing_in_traces:
        return CheckResult(
            "TB-3",
            arm_scope,
            "traces_and_joins",
            "FAIL",
            f"(env, instance) pairs missing from traces: {missing_in_traces[:5]}",
            {"missing_count": len(missing_in_traces)},
        )

    # Exact reconciliation at top-level and per-job terminal task granularity.
    if report["tasks"] != terminal_tasks_total or report["failed"] != terminal_failed_total:
        return CheckResult(
            "TB-3",
            arm_scope,
            "traces_and_joins",
            "FAIL",
            f"top-level task mismatch: report=({report['tasks']},{report['failed']}) != terminal_task_events=({terminal_tasks_total},{terminal_failed_total})",
        )

    jobs = report.get("jobs")
    if jobs is not None:
        if not isinstance(jobs, dict) or not jobs:
            return CheckResult("TB-3", arm_scope, "traces_and_joins", "FAIL", "report.jobs must be non-empty object when set")
        if set(terminal_tasks_by_job.keys()) != set(jobs.keys()):
            return CheckResult(
                "TB-3",
                arm_scope,
                "traces_and_joins",
                "FAIL",
                f"terminal task event jobs {sorted(terminal_tasks_by_job)} != report.jobs {sorted(jobs)}",
            )
        sum_j_tasks = 0
        sum_j_failed = 0
        for jname, jsum in jobs.items():
            if not isinstance(jsum, dict) or not _is_strict_int(jsum.get("tasks")) or not _is_strict_int(jsum.get("failed")):
                return CheckResult(
                    "TB-3", arm_scope, "traces_and_joins", "FAIL", f"report.jobs[{jname!r}] missing int tasks/failed"
                )
            want_t = terminal_tasks_by_job[jname]
            want_f = terminal_failed_by_job.get(jname, 0)
            if jsum["tasks"] != want_t or jsum["failed"] != want_f:
                return CheckResult(
                    "TB-3",
                    arm_scope,
                    "traces_and_joins",
                    "FAIL",
                    f"job {jname!r} mismatch: report=({jsum['tasks']},{jsum['failed']}) != terminal_task_events=({want_t},{want_f})",
                )
            sum_j_tasks += jsum["tasks"]
            sum_j_failed += jsum["failed"]
        if sum_j_tasks != report["tasks"] or sum_j_failed != report["failed"]:
            return CheckResult(
                "TB-3",
                arm_scope,
                "traces_and_joins",
                "FAIL",
                f"sum(report.jobs)=({sum_j_tasks},{sum_j_failed}) != top-level=({report['tasks']},{report['failed']})",
            )

    return CheckResult(
        "TB-3",
        arm_scope,
        "traces_and_joins",
        "PASS",
        f"Verified {trace_rows_count} v1 traces, {event_rows_count} v1 events, and exact terminal task reconciliation ({terminal_tasks_total} tasks, {terminal_failed_total} failed).",
        {
            "trace_rows": trace_rows_count,
            "event_rows": event_rows_count,
            "joined_env_instance_pairs": len(event_keys),
            "reported_tasks": report["tasks"],
            "reported_failed": report["failed"],
        },
    )


def _wilson_upper_95(failures: int, total: int) -> float:
    """One-sided 95% Wilson upper bound for a binomial proportion."""
    if total <= 0:
        return 1.0
    p = failures / total
    z = _Z_95
    z2 = z * z
    denom = 1.0 + z2 / total
    center = p + z2 / (2.0 * total)
    margin = z * math.sqrt((p * (1.0 - p) + z2 / (4.0 * total)) / total)
    return min(1.0, (center + margin) / denom)


def evaluate_organic_t5(
    scheduled_ids: set[str],
    attempts: list[dict[str, Any]],
    max_rate: float = 0.02,
    scope: str = "bundle",
) -> CheckResult:
    """TB-4: Deduplicate retries to scheduled logical rollout IDs and check T5 organic loss."""
    if not scheduled_ids or not all(_is_nonempty_str(s) for s in scheduled_ids):
        return CheckResult("TB-4", scope, "organic_t5", "FAIL", "scheduled_ids must be non-empty strings")
    if not attempts:
        return CheckResult("TB-4", scope, "organic_t5", "FAIL", "attempts list is empty")

    by_logical: dict[str, list[dict[str, Any]]] = {}
    for att in attempts:
        if not isinstance(att, dict):
            return CheckResult("TB-4", scope, "organic_t5", "FAIL", "attempt entry must be an object")
        lid = att.get("logical_rollout_id")
        if not _is_nonempty_str(lid):
            return CheckResult("TB-4", scope, "organic_t5", "FAIL", "attempt missing logical_rollout_id")
        idx = att.get("attempt_index")
        if not _is_strict_int(idx) or idx < 0:
            return CheckResult("TB-4", scope, "organic_t5", "FAIL", f"invalid attempt_index {idx!r} for {lid!r}")
        by_logical.setdefault(lid, []).append(att)

    missing_sched = sorted(scheduled_ids - set(by_logical.keys()))
    extra_sched = sorted(set(by_logical.keys()) - scheduled_ids)
    if missing_sched or extra_sched:
        return CheckResult(
            "TB-4",
            scope,
            "organic_t5",
            "FAIL",
            f"scheduled_ids mismatch: missing={missing_sched[:5]}, extra={extra_sched[:5]}",
        )

    scheduled = len(scheduled_ids)
    retry_attempts = len(attempts) - scheduled
    infra_lost = 0
    valid_grades = 0
    context_cap_skips = 0
    timeouts = 0
    cancellations = 0
    task_errors = 0

    for lid in sorted(scheduled_ids):
        group = sorted(by_logical[lid], key=lambda x: x["attempt_index"])
        expected_indices = list(range(len(group)))
        got_indices = [x["attempt_index"] for x in group]
        if got_indices != expected_indices:
            return CheckResult(
                "TB-4",
                scope,
                "organic_t5",
                "FAIL",
                f"non-contiguous or duplicate attempt_index for {lid!r}: {got_indices}",
            )
        final = group[-1]
        outcome = str(final.get("outcome", "")).upper()
        if outcome == "INFRA_FAULT":
            infra_lost += 1
        elif outcome == "CONTEXT_CAP_SKIP":
            context_cap_skips += 1
        elif outcome == "VALID_GRADE":
            valid_grades += 1
        elif outcome == "TIMEOUT":
            timeouts += 1
        elif outcome == "CANCELLED":
            cancellations += 1
        elif outcome == "TASK_ERROR":
            task_errors += 1
        else:
            return CheckResult(
                "TB-4", scope, "organic_t5", "FAIL", f"unknown outcome {outcome!r} for {lid!r}"
            )

    unattributed_losses = timeouts + cancellations
    total_loss = infra_lost + unattributed_losses
    infra_rate = infra_lost / scheduled
    total_loss_rate = total_loss / scheduled
    upper_95 = _wilson_upper_95(total_loss, scheduled)
    metrics = {
        "scheduled_logical_rollouts": scheduled,
        "total_attempts": len(attempts),
        "retry_attempts": retry_attempts,
        "infra_lost": infra_lost,
        "valid_grades": valid_grades,
        "context_cap_skips": context_cap_skips,
        "timeouts": timeouts,
        "cancellations": cancellations,
        "task_errors": task_errors,
        "organic_infra_rate": round(infra_rate, 6),
        "total_loss_rate": round(total_loss_rate, 6),
        "wilson_upper_95": round(upper_95, 6),
        "threshold": max_rate,
    }
    if valid_grades == 0:
        return CheckResult(
            "TB-4",
            scope,
            "organic_t5",
            "FAIL",
            f"zero valid grades across {scheduled} scheduled rollouts (timeouts={timeouts}, cancellations={cancellations})",
            metrics,
        )
    if total_loss_rate >= max_rate:
        return CheckResult(
            "TB-4",
            scope,
            "organic_t5",
            "FAIL",
            f"Total organic loss {total_loss_rate:.4%} >= {max_rate:.2%} (infra={infra_lost}, unattributed={unattributed_losses} / {scheduled})",
            metrics,
        )
    if upper_95 >= max_rate:
        return CheckResult(
            "TB-4",
            scope,
            "organic_t5",
            "INCONCLUSIVE",
            f"Point loss {total_loss_rate:.4%} < {max_rate:.2%}, but 95% upper bound {upper_95:.4%} >= {max_rate:.2%}",
            metrics,
        )
    return CheckResult(
        "TB-4",
        scope,
        "organic_t5",
        "PASS",
        f"Organic loss {total_loss_rate:.4%} (95% upper {upper_95:.4%} < {max_rate:.2%}) over {scheduled} scheduled rollouts.",
        metrics,
    )


def verify_diagnostic_fault_run(fault_report: dict[str, Any], scope: str = "diagnostic") -> CheckResult:
    """TB-5: Diagnostic validation profile for injected base and streaming fault runs."""
    if not isinstance(fault_report, dict):
        return CheckResult("TB-5", scope, "diagnostic_fault", "FAIL", "fault_report must be an object")
    required_keys = (
        "fault_name",
        "affected_nodes",
        "paired_no_fault_control_run_id",
        "paired_no_fault_control_passed",
        "negative_control_run_id",
        "negative_control_reward_zero_rate",
        "expected_infra_faults_min",
        "observed_infra_faults",
        "leaked_zero_rewards",
        "leaked_task_errors",
        "leaked_valid_updates",
        "orphan_count",
    )
    missing = [k for k in required_keys if k not in fault_report]
    if missing:
        return CheckResult(
            "TB-5", scope, "diagnostic_fault", "FAIL", f"diagnostic report missing fields: {missing}"
        )

    failures: list[str] = []
    fault_name = fault_report["fault_name"]
    if not _is_nonempty_str(fault_name):
        failures.append("fault_name must be a non-empty string")
        check_name = "diagnostic_unnamed"
    else:
        check_name = f"diagnostic_{fault_name.strip()}"

    nodes = fault_report["affected_nodes"]
    if not isinstance(nodes, list) or not nodes or not all(_is_nonempty_str(n) for n in nodes):
        failures.append("affected_nodes must be a non-empty list of non-empty node names")
    if not _is_nonempty_str(fault_report["paired_no_fault_control_run_id"]):
        failures.append("paired_no_fault_control_run_id is required")
    if fault_report["paired_no_fault_control_passed"] is not True:
        failures.append("paired_no_fault_control_passed must be true")
    if not _is_nonempty_str(fault_report["negative_control_run_id"]):
        failures.append("negative_control_run_id is required")
    neg_rate = fault_report["negative_control_reward_zero_rate"]
    if not _is_finite_number(neg_rate) or float(neg_rate) != 1.0:
        failures.append(f"negative_control_reward_zero_rate={neg_rate!r} (must be 1.0)")

    for int_field in (
        "expected_infra_faults_min",
        "observed_infra_faults",
        "leaked_zero_rewards",
        "leaked_task_errors",
        "leaked_valid_updates",
        "orphan_count",
    ):
        val = fault_report[int_field]
        if not _is_strict_int(val) or val < 0:
            failures.append(f"{int_field} must be non-negative int, got {val!r}")

    if not failures:
        if fault_report["expected_infra_faults_min"] < 1:
            failures.append("expected_infra_faults_min must be >= 1")
        if fault_report["observed_infra_faults"] < fault_report["expected_infra_faults_min"]:
            failures.append(
                f"observed_infra_faults ({fault_report['observed_infra_faults']}) < "
                f"expected_infra_faults_min ({fault_report['expected_infra_faults_min']})"
            )
        for zero_field in ("leaked_zero_rewards", "leaked_task_errors", "leaked_valid_updates", "orphan_count"):
            if fault_report[zero_field] != 0:
                failures.append(f"{zero_field}={fault_report[zero_field]} (must be 0)")

    if failures:
        return CheckResult("TB-5", scope, check_name, "FAIL", "; ".join(failures), {"failures": failures})
    return CheckResult(
        "TB-5",
        scope,
        check_name,
        "PASS",
        f"Injected fault {fault_name!r} surfaced cleanly with 0 leaked rewards/task errors and 0 orphans.",
        {
            "observed_infra_faults": fault_report["observed_infra_faults"],
            "affected_nodes": len(nodes),
        },
    )


def _align_blocks(
    candidate_blocks: dict[str, Any] | None,
    baseline_blocks: dict[str, Any] | None,
    require_positive: bool,
) -> tuple[list[tuple[str, float, float]] | None, str | None, str | None]:
    if candidate_blocks is None or baseline_blocks is None:
        return None, "BLOCKED", "missing paired reference arm"
    if not isinstance(candidate_blocks, dict) or not isinstance(baseline_blocks, dict):
        return None, "FAIL", "paired blocks must be dicts mapping block_id -> number"
    c_keys = set(candidate_blocks.keys())
    b_keys = set(baseline_blocks.keys())
    if not c_keys or not all(_is_nonempty_str(k) for k in c_keys):
        return None, "FAIL", "block IDs must be non-empty strings"
    if c_keys != b_keys:
        return (
            None,
            "FAIL",
            f"mismatched block IDs: only_candidate={sorted(c_keys - b_keys)}, only_baseline={sorted(b_keys - c_keys)}",
        )
    pairs: list[tuple[str, float, float]] = []
    for bid in sorted(c_keys):
        cv = candidate_blocks[bid]
        bv = baseline_blocks[bid]
        if not _is_finite_number(cv) or not _is_finite_number(bv):
            return None, "FAIL", f"non-finite or bool value in block {bid!r}: ({cv!r}, {bv!r})"
        cf, bf = float(cv), float(bv)
        if require_positive and (cf <= 0.0 or bf <= 0.0):
            return None, "FAIL", f"non-positive value in block {bid!r}: ({cf}, {bf})"
        if not require_positive and (cf < 0.0 or bf < 0.0):
            return None, "FAIL", f"negative value in block {bid!r}: ({cf}, {bf})"
        pairs.append((bid, cf, bf))
    return pairs, None, None


def evaluate_paired_ratio_gate(
    gate_name: str,
    candidate_blocks: dict[str, Any] | None,
    baseline_blocks: dict[str, Any] | None,
    max_ratio: float,
    strict_less: bool = False,
    min_replicates: int = _MIN_REPLICATES,
    scope: str = "gate",
) -> CheckResult:
    """TB-6: Evaluate one-sided 95% upper bound on block-paired log-ratio (candidate / baseline)."""
    if not _is_finite_number(max_ratio) or float(max_ratio) <= 0.0:
        return CheckResult("TB-6", scope, gate_name, "FAIL", f"invalid max_ratio={max_ratio!r}")
    pairs, err_status, err_reason = _align_blocks(candidate_blocks, baseline_blocks, require_positive=True)
    if err_status is not None or pairs is None:
        return CheckResult("TB-6", scope, gate_name, err_status or "FAIL", f"{gate_name}: {err_reason}")

    n = len(pairs)
    if n < min_replicates:
        return CheckResult(
            "TB-6",
            scope,
            gate_name,
            "INCONCLUSIVE",
            f"insufficient paired blocks: R={n} < {min_replicates}",
            {"replicates": n, "min_replicates": min_replicates},
        )

    log_ratios = [math.log(c / b) for _, c, b in pairs]
    mean_lr = sum(log_ratios) / n
    var_lr = sum((x - mean_lr) ** 2 for x in log_ratios) / (n - 1)
    se_lr = math.sqrt(var_lr / n)
    upper_lr = mean_lr + t_crit_95_one_sided(n - 1) * se_lr
    geo_ratio = math.exp(mean_lr)
    upper_ratio = math.exp(upper_lr)

    metrics = {
        "replicates": n,
        "block_ids": [p[0] for p in pairs],
        "paired_geo_ratio": round(geo_ratio, 6),
        "upper_95_ratio": round(upper_ratio, 6),
        "threshold": float(max_ratio),
        "strict_less": strict_less,
    }
    point_bad = geo_ratio >= max_ratio if strict_less else geo_ratio > max_ratio
    upper_bad = upper_ratio >= max_ratio if strict_less else upper_ratio > max_ratio
    op_sym = "<" if strict_less else "<="
    if point_bad:
        return CheckResult(
            "TB-6", scope, gate_name, "FAIL", f"paired ratio {geo_ratio:.6f} fails {op_sym} {max_ratio}", metrics
        )
    if upper_bad:
        return CheckResult(
            "TB-6",
            scope,
            gate_name,
            "INCONCLUSIVE",
            f"point ratio {geo_ratio:.6f} {op_sym} {max_ratio} but 95% upper bound {upper_ratio:.6f} fails {op_sym} {max_ratio}",
            metrics,
        )
    return CheckResult(
        "TB-6",
        scope,
        gate_name,
        "PASS",
        f"paired ratio {geo_ratio:.6f} (95% upper {upper_ratio:.6f} {op_sym} {max_ratio}, R={n}).",
        metrics,
    )


def evaluate_h3_suite(
    candidate_by_metric: dict[str, dict[str, Any]] | None,
    baseline_by_metric: dict[str, dict[str, Any]] | None,
    min_replicates: int = _MIN_REPLICATES,
    scope: str = "gate",
) -> CheckResult:
    """TB-6: Evaluate H3 across all 5 required metrics (first_cmd, attach, tool_calls, task_total, wall_clock)."""
    if candidate_by_metric is None or baseline_by_metric is None:
        return CheckResult(
            "TB-6", scope, "H3", "BLOCKED", "H3 paired plain-warm baseline arm unavailable on identical build"
        )
    per_metric: dict[str, dict[str, Any]] = {}
    statuses: list[str] = []
    for metric in _H3_REQUIRED_METRICS:
        res = evaluate_paired_ratio_gate(
            f"H3_{metric}",
            candidate_by_metric.get(metric),
            baseline_by_metric.get(metric),
            max_ratio=1.0,
            strict_less=False,
            min_replicates=min_replicates,
            scope=scope,
        )
        per_metric[metric] = {"status": res.status, "detail": res.detail, **res.metrics}
        statuses.append(res.status)

    if "FAIL" in statuses:
        overall = "FAIL"
    elif "BLOCKED" in statuses:
        overall = "BLOCKED"
    elif "INCONCLUSIVE" in statuses:
        overall = "INCONCLUSIVE"
    else:
        overall = "PASS"
    return CheckResult(
        "TB-6", scope, "H3", overall, f"H3 across {len(_H3_REQUIRED_METRICS)} metrics: {overall}", {"metrics": per_metric}
    )


def evaluate_h4_disk_saving(
    plain_gib_blocks: dict[str, Any] | None,
    nydus_gib_blocks: dict[str, Any] | None,
    min_replicates: int = _MIN_REPLICATES,
    scope: str = "gate",
) -> CheckResult:
    """TB-6: Evaluate H4 paired GiB/node disk saving (95% one-sided lower bound > 0)."""
    pairs, err_status, err_reason = _align_blocks(plain_gib_blocks, nydus_gib_blocks, require_positive=False)
    if err_status is not None or pairs is None:
        return CheckResult("TB-6", scope, "H4", err_status or "FAIL", f"H4: {err_reason}")

    n = len(pairs)
    if n < min_replicates:
        return CheckResult(
            "TB-6", scope, "H4", "INCONCLUSIVE", f"insufficient paired blocks for H4: R={n} < {min_replicates}", {"replicates": n}
        )
    savings = [p - ny for _, p, ny in pairs]
    mean_save = sum(savings) / n
    var_save = sum((x - mean_save) ** 2 for x in savings) / (n - 1)
    se_save = math.sqrt(var_save / n)
    lower_95 = mean_save - t_crit_95_one_sided(n - 1) * se_save
    metrics = {
        "replicates": n,
        "block_ids": [p[0] for p in pairs],
        "mean_saving_gib": round(mean_save, 4),
        "lower_95_saving_gib": round(lower_95, 4),
    }
    if mean_save <= 0.0:
        return CheckResult("TB-6", scope, "H4", "FAIL", f"mean disk saving {mean_save:.2f} GiB <= 0", metrics)
    if lower_95 <= 0.0:
        return CheckResult(
            "TB-6",
            scope,
            "H4",
            "INCONCLUSIVE",
            f"mean disk saving {mean_save:.2f} GiB > 0 but 95% lower bound {lower_95:.2f} GiB <= 0",
            metrics,
        )
    return CheckResult(
        "TB-6",
        scope,
        "H4",
        "PASS",
        f"Paired disk saving {mean_save:.2f} GiB/node (95% lower {lower_95:.2f} GiB > 0, R={n}).",
        metrics,
    )


def _verify_gcs_receipt_bytes(
    bundle_dir: Path, receipt_path: Path, raw_bytes: bytes | None = None
) -> tuple[CheckResult, bytes | None]:
    """TB-7: Read receipt bytes once and verify full bundle coverage, URI, SHA-256, MD5, size, and gen."""
    if not bundle_dir.is_dir():
        return CheckResult("TB-7", "bundle", "gcs_receipt", "FAIL", f"missing bundle_dir {bundle_dir}"), None
    if raw_bytes is None:
        if not receipt_path.is_file():
            return CheckResult("TB-7", "bundle", "gcs_receipt", "FAIL", f"missing receipt {receipt_path}"), None
        try:
            raw_bytes = receipt_path.read_bytes()
        except OSError as exc:
            return CheckResult("TB-7", "bundle", "gcs_receipt", "FAIL", f"failed to read {receipt_path}: {exc}"), None
    try:
        receipt = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return CheckResult("TB-7", "bundle", "gcs_receipt", "FAIL", f"invalid JSON in {receipt_path}: {exc}"), raw_bytes
    entries = receipt.get("objects") if isinstance(receipt, dict) else None
    if not isinstance(entries, list) or not entries:
        return CheckResult("TB-7", "bundle", "gcs_receipt", "FAIL", "receipt objects list is empty"), raw_bytes

    bundle_root = bundle_dir.resolve()
    receipt_resolved = receipt_path.resolve()
    expected_files: set[str] = set()
    for p in sorted(bundle_root.rglob("*")):
        if p.is_file() and p.resolve() != receipt_resolved:
            expected_files.add(p.relative_to(bundle_root).as_posix())

    mismatches: list[str] = []
    seen_paths: set[str] = set()
    seen_uris: set[str] = set()
    for idx, entry in enumerate(entries):
        if not isinstance(entry, dict):
            mismatches.append(f"objects[{idx}] not an object")
            continue
        rel = entry.get("relative_path")
        want_sha = entry.get("sha256")
        gen = entry.get("gcs_generation")
        md5_b64 = entry.get("gcs_md5_hash")
        uri = entry.get("gcs_uri")
        size_bytes = entry.get("size_bytes")
        if not _is_nonempty_str(rel) or not _is_nonempty_str(uri):
            mismatches.append(f"objects[{idx}] missing relative_path or gcs_uri")
            continue
        norm = os.path.normpath(rel).replace("\\", "/")
        if norm != rel or norm.startswith(("/", "..")) or "/../" in f"/{norm}/":
            mismatches.append(f"non-canonical or escaping relative_path: {rel!r}")
            continue
        if not _GCS_URI_RE.fullmatch(uri) or not uri.endswith(f"/{norm}"):
            mismatches.append(f"gcs_uri {uri!r} must be valid gs:// URI ending with /{norm}")
            continue
        if norm in seen_paths:
            mismatches.append(f"duplicate relative_path in receipt: {norm!r}")
            continue
        if uri in seen_uris:
            mismatches.append(f"duplicate gcs_uri in receipt: {uri!r}")
            continue
        seen_paths.add(norm)
        seen_uris.add(uri)

        if not isinstance(want_sha, str) or not _SHA256_RE.fullmatch(want_sha):
            mismatches.append(f"invalid sha256 for {norm}: {want_sha!r}")
            continue
        if not isinstance(gen, str) or not _GEN_RE.fullmatch(gen):
            mismatches.append(f"invalid gcs_generation for {norm}: {gen!r}")
            continue
        if not _is_nonempty_str(md5_b64):
            mismatches.append(f"missing gcs_md5_hash for {norm}")
            continue
        if not _is_strict_int(size_bytes) or size_bytes < 0:
            mismatches.append(f"invalid size_bytes for {norm}: {size_bytes!r}")
            continue

        local_path = (bundle_root / norm).resolve()
        try:
            local_path.relative_to(bundle_root)
        except ValueError:
            mismatches.append(f"symlink/path escape for {norm}")
            continue
        if not local_path.is_file():
            mismatches.append(f"missing local file: {norm}")
            continue
        raw = local_path.read_bytes()
        if len(raw) != size_bytes:
            mismatches.append(f"size_bytes mismatch for {norm}: {len(raw)} != {size_bytes}")
        got_sha = hashlib.sha256(raw).hexdigest()
        got_md5_b64 = base64.b64encode(hashlib.md5(raw).digest()).decode("ascii")
        if got_sha != want_sha:
            mismatches.append(f"sha256 mismatch for {norm}: {got_sha} != {want_sha}")
        if got_md5_b64 != md5_b64:
            mismatches.append(f"md5 mismatch for {norm}: {got_md5_b64} != {md5_b64}")

    uncovered = sorted(expected_files - seen_paths)
    if uncovered:
        mismatches.append(f"bundle files absent from receipt: {uncovered[:5]}")

    if mismatches:
        return (
            CheckResult(
                "TB-7",
                "bundle",
                "gcs_receipt",
                "FAIL",
                "GCS receipt verification failed: " + "; ".join(mismatches),
                {"mismatches": mismatches},
            ),
            raw_bytes,
        )
    return (
        CheckResult(
            "TB-7",
            "bundle",
            "gcs_receipt",
            "PASS",
            f"Verified local-vs-receipt integrity for all {len(seen_paths)} archived objects (SHA-256, MD5, size, URI, generation).",
            {"object_count": len(seen_paths)},
        ),
        raw_bytes,
    )


def verify_gcs_receipt(bundle_dir: Path, receipt_path: Path) -> CheckResult:
    """TB-7: Enforce full bundle coverage, canonical paths, matching gs:// URI, SHA-256, MD5, size, and gen."""
    res, _ = _verify_gcs_receipt_bytes(bundle_dir, receipt_path)
    return res


_SSOT_CORE_FIELDS = (
    "schema_version",
    "run_id",
    "local_verification_status",
    "raw_run_ids",
    "denominators",
    "metrics",
    "checks",
)
_GATE3_AUDIT_SCHEMA_VERSION = "trellis-gate3-audit-v1"


def compute_ssot_core_sha256(ssot: dict[str, Any]) -> str:
    """Compute canonical SHA-256 over immutable SSOT core fields (excludes publish_gate/self hash)."""
    core = {k: ssot[k] for k in _SSOT_CORE_FIELDS}
    canonical = json.dumps(
        core, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def build_ssot(
    run_id: str,
    checks: list[CheckResult],
    raw_run_ids: list[str],
    denominators: dict[str, int],
    metrics: dict[str, float],
) -> dict[str, Any]:
    """TB-7: Build deterministic SSOT dictionary with unique check keys and provenance."""
    seen_keys: set[str] = set()
    serialized_checks: list[dict[str, Any]] = []
    for c in checks:
        if c.key in seen_keys:
            raise ValueError(f"duplicate check key in SSOT: {c.key!r}")
        seen_keys.add(c.key)
        d = asdict(c)
        d["key"] = c.key
        serialized_checks.append(d)
    local_verification_status = (
        "PASS" if serialized_checks and all(c["status"] == "PASS" for c in serialized_checks) else "FAIL"
    )
    ssot: dict[str, Any] = {
        "schema_version": "trellis-ssot-v1",
        "run_id": run_id,
        "local_verification_status": local_verification_status,
        "publish_gate_status": "PUBLISH_GATE_BLOCKED",
        "raw_run_ids": sorted(set(raw_run_ids)),
        "denominators": dict(sorted(denominators.items())),
        "metrics": dict(sorted(metrics.items())),
        "checks": serialized_checks,
    }
    ssot["ssot_core_sha256"] = compute_ssot_core_sha256(ssot)
    return ssot


def lint_report_against_ssot(report_markdown: str, ssot: dict[str, Any]) -> tuple[CheckResult, CheckResult]:
    """TB-8: Verify visible report text matches SSOT metrics; keep publication unconditionally BLOCKED."""
    if not _is_nonempty_str(report_markdown):
        lint = CheckResult("TB-8", "publish", "report_lint", "FAIL", "report markdown is empty")
    else:
        raw_ids = ssot.get("raw_run_ids")
        checks = ssot.get("checks")
        errors: list[str] = []
        if not isinstance(raw_ids, list) or not raw_ids:
            errors.append("ssot.raw_run_ids is empty")
        else:
            for rid in raw_ids:
                if rid not in report_markdown:
                    errors.append(f"raw_run_id {rid!r} absent from report")
        if not isinstance(checks, list) or not checks:
            errors.append("ssot.checks is empty")
        else:
            seen_keys: set[str] = set()
            for c in checks:
                k = c.get("key") if isinstance(c, dict) else None
                if not _is_nonempty_str(k) or k in seen_keys:
                    errors.append(f"invalid or duplicate check key {k!r}")
                else:
                    seen_keys.add(k)

        all_raw_tags = list(_RAW_SSOT_TAG_RE.finditer(report_markdown))
        matched_visible = list(_VISIBLE_SSOT_RE.finditer(report_markdown))
        if len(matched_visible) != len(all_raw_tags):
            errors.append(
                f"ssot tag without adjacent visible numeric value ({len(matched_visible)}/{len(all_raw_tags)})"
            )

        flat_metrics = ssot.get("metrics", {})
        seen_metric_keys: set[str] = set()
        for match in matched_visible:
            key = match.group("key")
            vis = float(match.group("visible"))
            tagged = float(match.group("tagged"))
            if abs(vis - tagged) > 1e-4:
                errors.append(f"visible/tag mismatch for {key}: visible={vis} vs tag={tagged}")
            if key not in flat_metrics:
                errors.append(f"ssot tag references unknown metric {key!r}")
                continue
            actual = float(flat_metrics[key])
            if abs(actual - tagged) > 1e-4:
                errors.append(f"metric drift for {key}: report={tagged} vs ssot={actual}")
            seen_metric_keys.add(key)

        missing_metrics = sorted(set(flat_metrics.keys()) - seen_metric_keys)
        if missing_metrics:
            errors.append(f"ssot metrics not rendered/verified in report: {missing_metrics}")

        if errors:
            lint = CheckResult("TB-8", "publish", "report_lint", "FAIL", "; ".join(errors))
        else:
            lint = CheckResult(
                "TB-8",
                "publish",
                "report_lint",
                "PASS",
                f"Verified all {len(seen_metric_keys)} rendered SSOT metrics and {len(raw_ids or [])} raw run IDs.",
            )

    # Without a verified hash-bound Gate 3 audit receipt, publication stays BLOCKED.
    publish_block = CheckResult(
        "TB-8",
        "publish",
        "publish_gate",
        "BLOCKED",
        "PUBLISH_GATE_BLOCKED: requires verified --gcs-receipt, --report-md, and cross-model --gate3-audit receipt.",
    )
    return lint, publish_block


def verify_gate3_audit_receipt(
    ssot: dict[str, Any],
    *,
    gcs_receipt_result: CheckResult | None,
    gcs_receipt_bytes: bytes | None,
    report_lint_result: CheckResult | None,
    report_bytes: bytes | None,
    gate3_audit_path: Path | None,
) -> CheckResult:
    """TB-8: Verify hash-bound cross-model Gate 3 audit receipt for publish clearance."""
    missing: list[str] = []
    if gate3_audit_path is None:
        missing.append("--gate3-audit")
    if gcs_receipt_bytes is None or gcs_receipt_result is None:
        missing.append("--gcs-receipt")
    if report_bytes is None or report_lint_result is None:
        missing.append("--report-md")
    if missing:
        return CheckResult(
            "TB-8",
            "publish",
            "publish_gate",
            "BLOCKED",
            f"PUBLISH_GATE_BLOCKED: missing required publish inputs: {', '.join(missing)}.",
        )

    prereq_failures: list[str] = []
    if ssot.get("local_verification_status") != "PASS":
        prereq_failures.append(f"local_verification_status={ssot.get('local_verification_status')!r}")
    if gcs_receipt_result.status != "PASS":
        prereq_failures.append(f"gcs_receipt={gcs_receipt_result.status!r}")
    if report_lint_result.status != "PASS":
        prereq_failures.append(f"report_lint={report_lint_result.status!r}")
    if prereq_failures:
        return CheckResult(
            "TB-8",
            "publish",
            "publish_gate",
            "FAIL",
            "PUBLISH_GATE_BLOCKED: prerequisite checks did not pass: " + "; ".join(prereq_failures),
        )

    if not gate3_audit_path.is_file():
        return CheckResult(
            "TB-8",
            "publish",
            "publish_gate",
            "FAIL",
            f"PUBLISH_GATE_BLOCKED: missing gate3 audit receipt file {gate3_audit_path}",
        )
    try:
        doc = _load_json(gate3_audit_path)
    except ValueError as exc:
        return CheckResult(
            "TB-8", "publish", "publish_gate", "FAIL", f"PUBLISH_GATE_BLOCKED: {exc}"
        )
    if not isinstance(doc, dict):
        return CheckResult(
            "TB-8",
            "publish",
            "publish_gate",
            "FAIL",
            "PUBLISH_GATE_BLOCKED: gate3 audit receipt must be a JSON object",
        )

    errors: list[str] = []
    if doc.get("schema_version") != _GATE3_AUDIT_SCHEMA_VERSION:
        errors.append(
            f"schema_version must be {_GATE3_AUDIT_SCHEMA_VERSION!r}, got {doc.get('schema_version')!r}"
        )
    if doc.get("verdict") != "PASS":
        errors.append(f"verdict must be 'PASS', got {doc.get('verdict')!r}")

    auditor = doc.get("auditor_model")
    if not _is_nonempty_str(auditor):
        errors.append("auditor_model must be a non-empty string")
    if "generator_model" in doc and doc["generator_model"] is not None:
        generator = doc["generator_model"]
        if not _is_nonempty_str(generator):
            errors.append("generator_model must be a non-empty string when provided")
        elif _is_nonempty_str(auditor) and auditor.strip().lower() == generator.strip().lower():
            errors.append(
                f"auditor_model ({auditor!r}) must be distinct from generator_model ({generator!r})"
            )

    reviewed_utc = doc.get("reviewed_utc")
    if not _is_rfc3339(reviewed_utc):
        errors.append(f"reviewed_utc must be a valid ISO-8601/RFC3339 timestamp, got {reviewed_utc!r}")

    try:
        want_ssot_sha = compute_ssot_core_sha256(ssot)
    except (KeyError, TypeError, ValueError) as exc:
        errors.append(f"failed to compute canonical ssot_core_sha256: {exc}")
        want_ssot_sha = ""
    want_gcs_sha = hashlib.sha256(gcs_receipt_bytes).hexdigest()
    want_report_sha = hashlib.sha256(report_bytes).hexdigest()

    for field_name, expected in (
        ("ssot_core_sha256", want_ssot_sha),
        ("gcs_receipt_sha256", want_gcs_sha),
        ("report_sha256", want_report_sha),
    ):
        got = doc.get(field_name)
        if not isinstance(got, str) or not _SHA256_RE.fullmatch(got):
            errors.append(f"{field_name} must be a 64-char hex sha256, got {got!r}")
        elif expected and got != expected:
            errors.append(f"{field_name} mismatch: receipt={got} != computed={expected}")

    if errors:
        return CheckResult(
            "TB-8",
            "publish",
            "publish_gate",
            "FAIL",
            "PUBLISH_GATE_BLOCKED: " + "; ".join(errors),
            {"errors": errors},
        )
    return CheckResult(
        "TB-8",
        "publish",
        "publish_gate",
        "PASS",
        f"Verified cross-model Gate 3 audit receipt ({auditor}) with exact SSOT, GCS receipt, and report SHA-256 bindings.",
        {
            "auditor_model": auditor.strip(),
            "reviewed_utc": reviewed_utc,
            "ssot_core_sha256": want_ssot_sha,
            "gcs_receipt_sha256": want_gcs_sha,
            "report_sha256": want_report_sha,
        },
    )


def _evaluate_paired_file(pdoc: Any, metrics: dict[str, float]) -> list[CheckResult]:
    """Run all preregistered paired gates from --paired-json, rejecting empty specs or custom overrides."""
    if not isinstance(pdoc, dict) or not pdoc:
        return [CheckResult("TB-6", "gate", "paired_spec", "FAIL", "--paired-json must be a non-empty object")]
    results: list[CheckResult] = []
    ran_any = False

    if "ratio_gates" in pdoc:
        rg = pdoc["ratio_gates"]
        if not isinstance(rg, list) or not rg:
            return [CheckResult("TB-6", "gate", "paired_spec", "FAIL", "ratio_gates must be a non-empty list")]
        for gate in rg:
            if not isinstance(gate, dict) or gate.get("name") not in PREREGISTERED_RATIO_GATES:
                results.append(
                    CheckResult(
                        "TB-6",
                        "gate",
                        str(gate.get("name", "unknown")) if isinstance(gate, dict) else "unknown",
                        "FAIL",
                        f"gate must be one of preregistered {sorted(PREREGISTERED_RATIO_GATES)}",
                    )
                )
                continue
            gname = gate["name"]
            max_ratio, strict_less = PREREGISTERED_RATIO_GATES[gname]
            res = evaluate_paired_ratio_gate(
                gname,
                gate.get("candidate_blocks"),
                gate.get("baseline_blocks"),
                max_ratio=max_ratio,
                strict_less=strict_less,
            )
            results.append(res)
            ran_any = True
            if "paired_geo_ratio" in res.metrics:
                metrics[f"{gname}_ratio"] = float(res.metrics["paired_geo_ratio"])

    if "h3" in pdoc:
        h3_doc = pdoc["h3"]
        if not isinstance(h3_doc, dict):
            results.append(CheckResult("TB-6", "gate", "H3", "FAIL", "h3 must be an object"))
        else:
            res = evaluate_h3_suite(h3_doc.get("candidate_by_metric"), h3_doc.get("baseline_by_metric"))
            results.append(res)
            ran_any = True

    if "h4" in pdoc:
        h4_doc = pdoc["h4"]
        if not isinstance(h4_doc, dict):
            results.append(CheckResult("TB-6", "gate", "H4", "FAIL", "h4 must be an object"))
        else:
            res = evaluate_h4_disk_saving(h4_doc.get("plain_gib_blocks"), h4_doc.get("nydus_gib_blocks"))
            results.append(res)
            ran_any = True
            if "mean_saving_gib" in res.metrics:
                metrics["H4_mean_saving_gib"] = float(res.metrics["mean_saving_gib"])

    if not ran_any:
        results.append(
            CheckResult("TB-6", "gate", "paired_spec", "FAIL", "--paired-json contained no preregistered gates (ratio_gates, h3, or h4)")
        )
    return results


def _validate_ssot_out_path(
    ssot_out: Path | None,
    bundle_dir: Path,
    input_paths: list[Path | None],
) -> str | None:
    """Reject --ssot-out aliasing any input evidence file or path inside --bundle-dir."""
    if ssot_out is None:
        return None
    out_resolved = ssot_out.resolve()
    bundle_resolved = bundle_dir.resolve()
    try:
        out_resolved.relative_to(bundle_resolved)
    except ValueError:
        pass
    else:
        return f"--ssot-out ({ssot_out}) must be outside --bundle-dir ({bundle_dir})"
    for inp in input_paths:
        if inp is not None and inp.resolve() == out_resolved:
            return f"--ssot-out ({ssot_out}) must not alias input path ({inp})"
    return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify Trellis benchmark bundles and SSOT.")
    parser.add_argument("--bundle-dir", type=Path, required=True)
    parser.add_argument("--profile", choices=("standard", "diagnostic"), required=True)
    parser.add_argument("--expected-arm", action="append", required=True)
    parser.add_argument(
        "--cache-mode",
        choices=("truly_hot", "verified_cold", "natural_mixed"),
        required=True,
    )
    parser.add_argument("--attempts-json", type=Path, default=None)
    parser.add_argument("--diagnostic-json", type=Path, default=None)
    parser.add_argument("--paired-json", type=Path, default=None)
    parser.add_argument("--gcs-receipt", type=Path, default=None)
    parser.add_argument("--report-md", type=Path, default=None)
    parser.add_argument("--gate3-audit", type=Path, default=None)
    parser.add_argument("--ssot-out", type=Path, default=None)
    args = parser.parse_args(argv)

    alias_err = _validate_ssot_out_path(
        args.ssot_out,
        args.bundle_dir,
        [
            args.attempts_json,
            args.diagnostic_json,
            args.paired_json,
            args.gcs_receipt,
            args.report_md,
            args.gate3_audit,
        ],
    )
    if alias_err is not None:
        sys.stderr.write(f"ERROR: {alias_err}\n")
        return 1

    checks: list[CheckResult] = []
    arm_check = verify_expected_arms(args.bundle_dir, args.expected_arm, profile=args.profile)
    checks.append(arm_check)

    raw_run_ids: list[str] = list(arm_check.metrics.get("run_ids", []))
    denominators: dict[str, int] = {"expected_arms": len(args.expected_arm)}
    metrics: dict[str, float] = {}

    if arm_check.status == "PASS":
        total_tasks = 0
        total_failed = 0
        for arm in args.expected_arm:
            ad = args.bundle_dir / "arms" / arm
            checks.append(verify_cache_state(ad, args.cache_mode, scope=arm))
            tj = verify_native_v1_traces_and_joins(ad, profile=args.profile, scope=arm)
            checks.append(tj)
            total_tasks += int(tj.metrics.get("reported_tasks", 0))
            total_failed += int(tj.metrics.get("reported_failed", 0))
        denominators["reported_tasks"] = total_tasks
        denominators["reported_failed"] = total_failed
        if total_tasks > 0:
            metrics["reported_failure_rate"] = round(total_failed / total_tasks, 6)

    if args.attempts_json is not None:
        att_doc = _load_json(args.attempts_json)
        t5 = evaluate_organic_t5(set(att_doc.get("scheduled_ids", [])), att_doc.get("attempts", []))
        checks.append(t5)
        if "scheduled_logical_rollouts" in t5.metrics:
            denominators["scheduled_logical_rollouts"] = int(t5.metrics["scheduled_logical_rollouts"])
            metrics["organic_total_loss_rate"] = float(t5.metrics["total_loss_rate"])

    if args.profile == "diagnostic":
        if args.diagnostic_json is None:
            checks.append(
                CheckResult("TB-5", "diagnostic", "diagnostic_fault", "FAIL", "--diagnostic-json required in diagnostic profile")
            )
        else:
            diag_doc = _load_json(args.diagnostic_json)
            checks.append(verify_diagnostic_fault_run(diag_doc))

    if args.paired_json is not None:
        pdoc = _load_json(args.paired_json)
        checks.extend(_evaluate_paired_file(pdoc, metrics))

    gcs_res: CheckResult | None = None
    gcs_bytes: bytes | None = None
    if args.gcs_receipt is not None:
        gcs_res, gcs_bytes = _verify_gcs_receipt_bytes(args.bundle_dir, args.gcs_receipt)
        checks.append(gcs_res)

    ssot = build_ssot(
        run_id=args.bundle_dir.name,
        checks=checks,
        raw_run_ids=raw_run_ids,
        denominators=denominators,
        metrics=metrics,
    )
    lint_res: CheckResult | None = None
    report_bytes: bytes | None = None
    if args.report_md is not None:
        if args.report_md.is_file():
            report_bytes = args.report_md.read_bytes()
            lint_res, _ = lint_report_against_ssot(report_bytes.decode("utf-8"), ssot)
        else:
            lint_res = CheckResult(
                "TB-8", "publish", "report_lint", "FAIL", f"missing report file {args.report_md}"
            )
        ssot["report_lint_result"] = asdict(lint_res)

    # Always evaluate the publish gate so CLI exits 0 iff publish_gate_status == PASS.
    pub_res = verify_gate3_audit_receipt(
        ssot,
        gcs_receipt_result=gcs_res,
        gcs_receipt_bytes=gcs_bytes,
        report_lint_result=lint_res,
        report_bytes=report_bytes,
        gate3_audit_path=args.gate3_audit,
    )
    ssot["publish_gate_result"] = asdict(pub_res)
    if pub_res.status == "PASS":
        ssot["publish_gate_status"] = "PASS"

    payload = json.dumps(ssot, indent=2, sort_keys=True) + "\n"
    if args.ssot_out is not None:
        args.ssot_out.write_text(payload, encoding="utf-8")
    else:
        sys.stdout.write(payload)

    local_ok = ssot["local_verification_status"] == "PASS"
    lint_ok = lint_res is not None and lint_res.status == "PASS"
    pub_ok = pub_res.status == "PASS" and ssot["publish_gate_status"] == "PASS"
    return 0 if (local_ok and lint_ok and pub_ok) else 1


if __name__ == "__main__":
    raise SystemExit(main())
