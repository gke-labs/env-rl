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

"""Bundle, arm, cache, event, trace, and reconciliation checks (TB-1..TB-5)."""

from __future__ import annotations

import os
import re
import stat
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from ._io import (
    CheckResult,
    InputFormatError,
    InputParseError,
    JsonlStreamError,
    NonRegularFileError,
    is_finite_number,
    is_rfc3339,
    is_strict_int,
    iter_jsonl,
    load_json_file,
    open_regular_rb,
    parse_rfc3339_ns,
    reject_nul_path,
    relative_label,
    validate_v1_schema,
)


class CacheFormatError(ValueError):
    """Raised on TB-2/TB-3 cache snapshot schema/format/missing-file failures (exit 1)."""


# Mirrors internal/benchmarking/schema/trace.go:ValidTraceOps (tested for parity).
VALID_TRACE_OPS = frozenset(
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

# Extended rawTraceRecord ops emitted by internal/benchmarking/job/telemetry.go.
RAW_TRACE_EXTRA_OPS = frozenset(
    {
        "grade",
        "episode",
        "rollout",
        "init_env",
        "acquire",
        "prewarm",
        "destroy",
        "close",
        "snapshot",
        "reap",
        "execute",
        "run_command",
        "resume",
        "restore",
    }
)

# Fields unique to Go rawTraceRecord (internal/benchmarking/job/telemetry.go:293-317).
RAW_TRACE_ONLY_FIELDS = frozenset(
    {"run_id", "size_mb", "deleted_count", "orphan_count", "reward", "snapshot"}
)

RAW_TRACE_ALLOWED_FIELDS = frozenset(
    {
        "schema_version",
        "ts",
        "run",
        "run_id",
        "job",
        "worker",
        "step",
        "env",
        "instance",
        "image",
        "op",
        "command",
        "dur_ms",
        "size_mb",
        "bytes",
        "deleted_count",
        "orphan_count",
        "ok",
        "exit",
        "reward",
        "err",
        "snapshot",
        "tags",
    }
)

_KNOWN_FAULT_TIERS = frozenset(
    {"tier1_before_episode", "tier2_policy", "tier3_during_episode"}
)

_KNOWN_FAULT_CATEGORIES = frozenset(
    {
        "create_timeout",
        "no_capacity",
        "image_pull_unpack",
        "transport_error",
        "nonzero_exit",
        "command_timeout",
        "guest_oom",
        "wake_resume_failure",
        "sandbox_crash",
        "snapshot_restore_failure",
        "eviction_preemption",
        "other",
    }
)

# Exact Rule 4 failed_creates reason format from internal/benchmarking/swebench/validate.go:374.
_RULE4_FAILED_CREATES_RE = re.compile(
    r"\Arule 4 \(failed_creates\): failed create ratio \d+\.\d{4} > max \d+\.\d{4} \(\d+/\d+\)\Z",
    re.ASCII,
)

# Prometheus exposition metric line matcher.
_PROM_LINE_RE = re.compile(
    r"\A(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)"
    r"(?:\{(?P<labels>[^}]*)\})?[ \t]+"
    r"(?P<value>[^\s#]+)(?:\s+\d+)?(?:\s*#.*)?\Z",
    re.ASCII,
)
_PROM_LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')
_PROM_TARGET_METRICS = frozenset(
    {
        "ate_imagecache_requests_total",
        "kubelet_image_manager_ensure_image_requests_total",
        "ate_imagecache_bytes_used",
        "process_start_time_seconds",
    }
)
_PROM_NODE_PREFIX_RE = re.compile(r"\A[a-zA-Z0-9._:-]+\Z", re.ASCII)

VALID_PROFILES = frozenset({"standard", "diagnostic"})
VALID_CACHE_MODES = frozenset({"truly_hot", "verified_cold", "natural_mixed"})


def is_safe_arm_name(name: Any) -> bool:
    """Return True iff name is a single safe path segment."""
    if not isinstance(name, str):
        return False
    if not name or name != name.strip():
        return False
    if name in (".", ".."):
        return False
    if "/" in name or "\\" in name or "\x00" in name:
        return False
    return True


def scan_tree_for_symlinks_and_specials(root: Path) -> list[str]:
    """Walk root without following symlinks; return bundle-relative paths of symlinks/specials."""
    bad: list[str] = []
    stack: list[Path] = [root]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                entries = sorted(it, key=lambda e: e.name)
        except OSError as exc:
            raise InputFormatError(
                f"{relative_label(cur, root)}: cannot scan directory: {exc}"
            ) from exc
        for entry in entries:
            p = Path(entry.path)
            rel = p.relative_to(root).as_posix()
            try:
                st = os.lstat(p)
            except OSError as exc:
                raise InputFormatError(f"{rel}: cannot lstat: {exc}") from exc
            if stat.S_ISLNK(st.st_mode):
                bad.append(f"{rel}: symlink not allowed")
            elif stat.S_ISDIR(st.st_mode):
                stack.append(p)
            elif not stat.S_ISREG(st.st_mode):
                bad.append(f"{rel}: non-regular file not allowed")
    return bad


def _validate_bench_artifact_report(
    rep: Any,
    *,
    profile: str,
    label: str,
) -> tuple[list[str], dict[str, Any]]:
    """Validate benchArtifactReport / swebench.Report (TB-1)."""
    errors: list[str] = []
    info: dict[str, Any] = {}
    if profile not in VALID_PROFILES:
        return [
            f"unknown profile {profile!r}; expected one of {sorted(VALID_PROFILES)}"
        ], info
    if not isinstance(rep, Mapping):
        return [f"{label}: report.json must be a JSON object"], info

    run_val = rep.get("run")
    if (
        not isinstance(run_val, str)
        or not run_val.strip()
        or run_val != run_val.strip()
    ):
        errors.append(f"{label}: report.run must be a non-empty trimmed string")
    else:
        info["run"] = run_val

    runs_list = rep.get("runs")
    allowed_runs: set[str] = set()
    if "run" in info:
        allowed_runs.add(info["run"])
    if runs_list is not None:
        if not isinstance(runs_list, list) or not all(
            isinstance(r, str) and r.strip() for r in runs_list
        ):
            errors.append(f"{label}: report.runs must be a list of non-empty strings")
        else:
            allowed_runs.update(runs_list)
    info["allowed_runs"] = allowed_runs

    reap_seen = rep.get("reap_seen")
    if reap_seen is not True:
        errors.append(f"{label}: report.reap_seen must be true, got {reap_seen!r}")

    reap_failed = rep.get("reap_failed", False)
    if not isinstance(reap_failed, bool):
        errors.append(f"{label}: report.reap_failed must be bool, got {reap_failed!r}")
    elif reap_failed:
        errors.append(f"{label}: report.reap_failed must be false")

    orphan_count = rep.get("orphan_count", 0)
    if not is_strict_int(orphan_count) or orphan_count < 0:
        errors.append(
            f"{label}: report.orphan_count must be int >= 0, got {orphan_count!r}"
        )
    else:
        info["orphan_count"] = orphan_count
        if orphan_count != 0:
            errors.append(f"{label}: report.orphan_count must be 0, got {orphan_count}")

    truncated = rep.get("trace_truncated_lines", 0)
    if not is_strict_int(truncated) or truncated < 0:
        errors.append(
            f"{label}: report.trace_truncated_lines must be int >= 0, got {truncated!r}"
        )
    elif truncated != 0:
        errors.append(
            f"{label}: report.trace_truncated_lines must be 0, got {truncated}"
        )

    tasks = rep.get("tasks", 0)
    failed = rep.get("failed", 0)
    if not is_strict_int(tasks) or tasks < 0:
        errors.append(f"{label}: report.tasks must be int >= 0, got {tasks!r}")
    else:
        info["reported_tasks"] = tasks
    if not is_strict_int(failed) or failed < 0:
        errors.append(f"{label}: report.failed must be int >= 0, got {failed!r}")
    else:
        info["reported_failed"] = failed

    tc_raw = rep.get("trace_captured", False)
    if not isinstance(tc_raw, bool):
        errors.append(f"{label}: report.trace_captured must be bool, got {tc_raw!r}")
        info["trace_captured"] = False
    else:
        info["trace_captured"] = tc_raw

    distinct_images = rep.get("distinct_images")
    if distinct_images is not None:
        if not isinstance(distinct_images, list) or not all(
            isinstance(x, str) and x.strip() for x in distinct_images
        ):
            errors.append(
                f"{label}: report.distinct_images must be a list of non-empty strings"
            )
        else:
            info["distinct_images"] = list(distinct_images)

    info["validity_waived"] = False

    # validity is optional (bench report -dest omits it; bench run / swebench-loader -validate emit it).
    validity = rep.get("validity")
    if validity is not None:
        if not isinstance(validity, Mapping):
            errors.append(f"{label}: report.validity must be an object")
        else:
            valid_flag = validity.get("valid")
            reasons = validity.get("reasons", [])
            if not isinstance(valid_flag, bool):
                errors.append(f"{label}: report.validity.valid must be bool")
            elif not isinstance(reasons, list) or not all(
                isinstance(r, str) for r in reasons
            ):
                errors.append(
                    f"{label}: report.validity.reasons must be a list of strings"
                )
            elif valid_flag:
                if reasons:
                    errors.append(
                        f"{label}: report.validity.valid is true but reasons is non-empty"
                    )
            else:
                if not reasons:
                    errors.append(
                        f"{label}: report.validity.valid is false with empty reasons"
                    )
                elif profile == "standard":
                    errors.append(
                        f"{label}: report.validity.valid is false in standard profile: {reasons}"
                    )
                else:
                    # diagnostic waives ONLY exact Rule 4 failed_creates reasons.
                    unwaived = [
                        r for r in reasons if not _RULE4_FAILED_CREATES_RE.fullmatch(r)
                    ]
                    if unwaived:
                        errors.append(
                            f"{label}: unwaived validity reasons in diagnostic profile: {unwaived}"
                        )
                    else:
                        info["validity_waived"] = True

    return errors, info


def _validate_system_description(sys_doc: Any, *, label: str) -> list[str]:
    """Validate system_description.json via validate_schema.py + ValidateArtifactBundle rules."""
    errors: list[str] = []
    try:
        validate_v1_schema(sys_doc, "system_description")
    except Exception as exc:
        errors.append(f"{label}: v1 schema validation failed: {exc}")
        return errors

    cap = sys_doc.get("max_concurrent_sandboxes_cap")
    if not is_strict_int(cap) or cap <= 0:
        errors.append(f"{label}: max_concurrent_sandboxes_cap must be int > 0")

    load = sys_doc.get("load")
    if not isinstance(load, Mapping):
        errors.append(f"{label}: load object is required")
    else:
        mc = load.get("max_concurrent")
        tps = load.get("trajectories_per_step")
        if not is_strict_int(mc) or mc <= 0:
            errors.append(f"{label}: load.max_concurrent must be int > 0")
        if not is_strict_int(tps) or tps <= 0:
            errors.append(f"{label}: load.trajectories_per_step must be int > 0")

    lp = sys_doc.get("lifecycle_policy")
    if (
        not isinstance(lp, Mapping)
        or not isinstance(lp.get("mode"), str)
        or not lp["mode"].strip()
    ):
        errors.append(f"{label}: lifecycle_policy.mode is required")

    overlays = sys_doc.get("overlays")
    if overlays is not None:
        if not isinstance(overlays, list):
            errors.append(f"{label}: overlays must be a list")
        else:
            for idx, ov in enumerate(overlays):
                if not isinstance(ov, Mapping):
                    errors.append(f"{label}: overlays[{idx}] must be an object")
                    continue
                for k in ("base_recipe_path", "base_recipe_hash"):
                    v = ov.get(k)
                    if not isinstance(v, str) or not v.strip():
                        errors.append(
                            f"{label}: overlays[{idx}].{k} is required when overlays is present"
                        )

    return errors


def verify_expected_arms(
    bundle_dir: Path,
    expected_arms: Sequence[str],
    *,
    profile: str = "standard",
) -> tuple[CheckResult, dict[str, dict[str, Any]]]:
    """Verify staged arms/<arm>/ completeness, path safety, report.json, and system_description (TB-1)."""
    arm_meta: dict[str, dict[str, Any]] = {}
    if profile not in VALID_PROFILES:
        return (
            CheckResult(
                key="TB-1:arms",
                status="FAIL",
                detail=f"unknown profile {profile!r}",
            ),
            arm_meta,
        )
    if not expected_arms:
        return (
            CheckResult(
                key="TB-1:arms",
                status="FAIL",
                detail="--expected-arm must be non-empty",
            ),
            arm_meta,
        )
    seen_expected: set[str] = set()
    for arm in expected_arms:
        if not is_safe_arm_name(arm):
            return (
                CheckResult(
                    key="TB-1:arms",
                    status="FAIL",
                    detail=f"unsafe arm name {arm!r}: must be a single safe path segment",
                ),
                arm_meta,
            )
        if arm in seen_expected:
            return (
                CheckResult(
                    key="TB-1:arms",
                    status="FAIL",
                    detail=f"duplicate --expected-arm {arm!r}",
                ),
                arm_meta,
            )
        seen_expected.add(arm)

    reject_nul_path(bundle_dir, label="bundle_dir")
    try:
        bst = os.lstat(bundle_dir)
    except FileNotFoundError as exc:
        return (
            CheckResult(
                key="TB-1:arms",
                status="FAIL",
                detail=f"bundle directory missing: {exc}",
            ),
            arm_meta,
        )
    except OSError as exc:
        raise InputFormatError(f"bundle directory unreadable: {exc}") from exc
    if stat.S_ISLNK(bst.st_mode) or not stat.S_ISDIR(bst.st_mode):
        return (
            CheckResult(
                key="TB-1:arms",
                status="FAIL",
                detail="bundle_dir must be a real directory (not a symlink)",
            ),
            arm_meta,
        )

    bad_tree = scan_tree_for_symlinks_and_specials(bundle_dir)
    if bad_tree:
        return (
            CheckResult(
                key="TB-1:arms",
                status="FAIL",
                detail=f"disallowed symlinks or special files in bundle: {'; '.join(bad_tree[:5])}",
            ),
            arm_meta,
        )

    arms_dir = bundle_dir / "arms"
    if not arms_dir.is_dir():
        return (
            CheckResult(
                key="TB-1:arms",
                status="FAIL",
                detail="missing arms/ directory under bundle_dir",
            ),
            arm_meta,
        )

    actual_entries = sorted(p.name for p in arms_dir.iterdir())
    expected_sorted = sorted(seen_expected)
    missing_arms = sorted(seen_expected - set(actual_entries))
    extra_arms = sorted(set(actual_entries) - seen_expected)
    if missing_arms or extra_arms:
        parts = []
        if missing_arms:
            parts.append(f"missing arms: {missing_arms}")
        if extra_arms:
            parts.append(f"unexpected extra entries in arms/: {extra_arms}")
        return CheckResult(
            key="TB-1:arms", status="FAIL", detail="; ".join(parts)
        ), arm_meta

    bundle_resolved = bundle_dir.resolve()
    seen_dirs: set[Path] = set()
    seen_runs: dict[str, str] = {}
    errors: list[str] = []

    for arm in expected_sorted:
        arm_dir = arms_dir / arm
        if not arm_dir.is_dir():
            errors.append(f"arms/{arm}: expected directory")
            continue
        resolved = arm_dir.resolve()
        try:
            resolved.relative_to(bundle_resolved)
        except ValueError:
            errors.append(f"arms/{arm}: resolves outside bundle_dir")
            continue
        if resolved in seen_dirs:
            errors.append(f"arms/{arm}: aliases another arm directory")
            continue
        seen_dirs.add(resolved)

        rep_path = arm_dir / "report.json"
        if not rep_path.exists():
            errors.append(f"arms/{arm}/report.json: missing required report.json")
            continue
        rep = load_json_file(rep_path, label=f"arms/{arm}/report.json")
        if not isinstance(rep, Mapping):
            errors.append(f"arms/{arm}/report.json: report.json must be a JSON object")
            continue

        rep_errs, rep_info = _validate_bench_artifact_report(
            rep, profile=profile, label=f"arms/{arm}/report.json"
        )
        errors.extend(rep_errs)

        run_id = rep_info.get("run")
        for candidate_run in sorted(rep_info.get("allowed_runs", set())):
            if candidate_run in seen_runs:
                errors.append(
                    f"arms/{arm}: duplicate report run {candidate_run!r} "
                    f"(already used by {seen_runs[candidate_run]!r})"
                )
            else:
                seen_runs[candidate_run] = arm

        # Cross-check optional run_window.json and measurements.json run_id and timestamps.
        run_window_traced = False
        for opt_name, schema_name in (
            ("run_window.json", "run_window"),
            ("measurements.json", "measurements"),
        ):
            opt_path = arm_dir / opt_name
            if opt_path.exists() or opt_path.is_symlink():
                try:
                    opt_doc = load_json_file(opt_path, label=f"arms/{arm}/{opt_name}")
                except NonRegularFileError as exc:
                    errors.append(str(exc))
                    continue
                try:
                    validate_v1_schema(opt_doc, schema_name)
                except Exception as exc:
                    errors.append(f"arms/{arm}/{opt_name}: {exc}")
                else:
                    opt_run = opt_doc.get("run_id")
                    if (
                        run_id
                        and opt_run
                        and not _run_matches_arm(
                            opt_run,
                            rep_info.get("allowed_runs", set()),
                            allow_shared_prefix=True,
                        )
                    ):
                        errors.append(
                            f"arms/{arm}/{opt_name}: run_id {opt_run!r} does not match report.run {run_id!r}"
                        )
                    if opt_name == "run_window.json":
                        s_ns = parse_rfc3339_ns(opt_doc.get("start_ts"))
                        e_ns = parse_rfc3339_ns(opt_doc.get("end_ts"))
                        if s_ns is None:
                            errors.append(
                                f"arms/{arm}/{opt_name}: start_ts must be valid RFC3339Nano"
                            )
                        if e_ns is None:
                            errors.append(
                                f"arms/{arm}/{opt_name}: end_ts must be valid RFC3339Nano"
                            )
                        if s_ns is not None and e_ns is not None and e_ns < s_ns:
                            errors.append(
                                f"arms/{arm}/{opt_name}: end_ts precedes start_ts"
                            )
                        meta = opt_doc.get("metadata")
                        if (
                            isinstance(meta, Mapping)
                            and meta.get("trace_captured") == "true"
                        ):
                            run_window_traced = True

        sys_path = arm_dir / "system_description.json"
        if not (sys_path.exists() or sys_path.is_symlink()):
            errors.append(
                f"arms/{arm}/system_description.json: missing required system_description.json"
            )
        else:
            try:
                sys_doc = load_json_file(
                    sys_path, label=f"arms/{arm}/system_description.json"
                )
            except NonRegularFileError as exc:
                errors.append(str(exc))
            else:
                errors.extend(
                    _validate_system_description(
                        sys_doc, label=f"arms/{arm}/system_description.json"
                    )
                )

        arm_meta[arm] = {
            "arm_dir": arm_dir,
            "report": rep,
            "run": rep_info.get("run", ""),
            "allowed_runs": rep_info.get("allowed_runs", set()),
            "orphan_count": rep_info.get("orphan_count", 0),
            "reported_tasks": rep_info.get("reported_tasks", 0),
            "reported_failed": rep_info.get("reported_failed", 0),
            "trace_captured": bool(
                rep_info.get("trace_captured", False) or run_window_traced
            ),
            "distinct_images": rep_info.get("distinct_images"),
            "validity_waived": rep_info.get("validity_waived", False),
        }

    if errors:
        return (
            CheckResult(key="TB-1:arms", status="FAIL", detail="; ".join(errors[:6])),
            arm_meta,
        )
    return (
        CheckResult(
            key="TB-1:arms",
            status="PASS",
            detail=f"verified {len(expected_sorted)} staged arms: {', '.join(expected_sorted)}",
        ),
        arm_meta,
    )


def _parse_prom_cache_snapshot(path: Path, *, label: str) -> dict[str, dict[str, Any]]:
    """Parse Prometheus text node cache snapshot (tab-prefixed k8s/script and labeled forms)."""
    nodes: dict[str, dict[str, Any]] = {}
    try:
        with open_regular_rb(path, label=label) as fh:
            raw_bytes = fh.read()
    except (InputFormatError, NonRegularFileError):
        raise
    except OSError as exc:
        raise InputFormatError(f"{label}: cannot read: {exc}") from exc
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise InputParseError(f"{label}: invalid UTF-8: {exc}") from exc

    for line_no, raw_line in enumerate(text.split("\n"), start=1):
        if not raw_line.strip():
            continue
        tab_node: str | None = None
        metric_part = raw_line.strip()
        if "\t" in raw_line:
            prefix_node, rest = raw_line.split("\t", 1)
            prefix_clean = prefix_node.strip()
            rest_stripped = rest.strip()
            # Distinguish <node>\t<metric_or_comment> from <metric>\t<value>.
            is_node_prefix = (
                bool(prefix_clean)
                and _PROM_NODE_PREFIX_RE.fullmatch(prefix_clean) is not None
                and prefix_clean not in _PROM_TARGET_METRICS
                and bool(rest_stripped)
                and (
                    rest_stripped.startswith("#")
                    or rest_stripped[0].isalpha()
                    or rest_stripped[0] in ("_", ":")
                )
            )
            if is_node_prefix:
                tab_node = prefix_clean
                if rest_stripped.startswith("#"):
                    nodes.setdefault(
                        tab_node, {"hits": 0, "misses": 0, "errors": 0, "bytes_used": 0}
                    )
                    continue
                metric_part = rest_stripped
        if not metric_part or metric_part.startswith("#"):
            continue
        m = _PROM_LINE_RE.fullmatch(metric_part)
        if m is None:
            # Reject malformed/truncated target metric lines instead of silently skipping them.
            prefix_tokens = metric_part.split("{", 1)[0].split()
            head = prefix_tokens[0] if prefix_tokens else ""
            if head in _PROM_TARGET_METRICS:
                raise CacheFormatError(
                    f"{label}:{line_no}: malformed Prometheus metric line for {head!r}"
                )
            continue
        name = m.group("name")
        if name not in _PROM_TARGET_METRICS:
            continue
        labels_raw = m.group("labels") or ""
        labels = dict(_PROM_LABEL_RE.findall(labels_raw))
        val_str = m.group("value")
        try:
            val_f = float(val_str)
        except ValueError as exc:
            raise CacheFormatError(
                f"{label}:{line_no}: invalid float {val_str!r}"
            ) from exc
        if not is_finite_number(val_f) or val_f < 0:
            raise CacheFormatError(
                f"{label}:{line_no}: non-finite or negative value {val_str!r}"
            )

        node = tab_node or labels.get("node") or labels.get("instance") or ""
        if not node:
            raise CacheFormatError(
                f"{label}:{line_no}: metric {name!r} missing node prefix or node/instance label"
            )
        rec = nodes.setdefault(
            node, {"hits": 0, "misses": 0, "errors": 0, "bytes_used": 0}
        )
        if name == "ate_imagecache_requests_total":
            if val_f != int(val_f):
                raise CacheFormatError(
                    f"{label}:{line_no}: counter {name} must be an integer, got {val_str!r}"
                )
            val_i = int(val_f)
            outcome = (
                labels.get("ate_imagecache_outcome") or labels.get("outcome") or ""
            )
            if outcome == "hit":
                rec["hits"] += val_i
            elif outcome == "miss":
                rec["misses"] += val_i
            elif outcome == "error":
                rec["errors"] += val_i
            else:
                raise CacheFormatError(
                    f"{label}:{line_no}: {name} missing or unknown outcome label {outcome!r}"
                )
        elif name == "kubelet_image_manager_ensure_image_requests_total":
            if val_f != int(val_f):
                raise CacheFormatError(
                    f"{label}:{line_no}: counter {name} must be an integer, got {val_str!r}"
                )
            val_i = int(val_f)
            present = labels.get("present_locally")
            if present == "true":
                rec["hits"] += val_i
            elif present == "false":
                rec["misses"] += val_i
            else:
                raise CacheFormatError(
                    f"{label}:{line_no}: {name} missing or unknown present_locally label {present!r}"
                )
        elif name == "ate_imagecache_bytes_used":
            if val_f != int(val_f):
                raise CacheFormatError(
                    f"{label}:{line_no}: gauge {name} must be an integer, got {val_str!r}"
                )
            rec["bytes_used"] = int(val_f)
        elif name == "process_start_time_seconds":
            rec["process_start_time_seconds"] = val_f

    if not nodes:
        raise CacheFormatError(
            f"{label}: no node cache metrics found in .prom snapshot"
        )
    return nodes


def _load_json_cache_snapshot(path: Path, *, label: str) -> dict[str, dict[str, Any]]:
    """Load and validate cache_<stem>.json against node_cache.schema.json + RFC 3339 collected_at."""
    doc = load_json_file(path, label=label)
    try:
        validate_v1_schema(doc, "node_cache")
    except Exception as exc:
        raise CacheFormatError(f"{label}: v1 node_cache schema error: {exc}") from exc
    if not is_rfc3339(doc.get("collected_at")):
        raise CacheFormatError(f"{label}: collected_at must be valid RFC3339Nano")
    nodes_raw = doc.get("nodes", [])
    out: dict[str, dict[str, Any]] = {}
    for idx, item in enumerate(nodes_raw):
        node = item.get("node")
        if not isinstance(node, str) or not node.strip():
            raise CacheFormatError(f"{label}: nodes[{idx}].node must be non-empty")
        if node in out:
            raise CacheFormatError(f"{label}: duplicate node {node!r}")
        if "errors" not in item or not is_strict_int(item["errors"]):
            raise CacheFormatError(
                f"{label}: nodes[{idx}] missing integer 'errors' counter (uncollected)"
            )
        for field in ("hits", "misses", "errors"):
            v = item.get(field)
            if not is_strict_int(v) or v < 0:
                raise CacheFormatError(
                    f"{label}: nodes[{idx}].{field} must be int >= 0"
                )
        rec: dict[str, Any] = {
            "hits": item["hits"],
            "misses": item["misses"],
            "errors": item["errors"],
        }
        if "bytes_used" in item:
            bytes_used = item["bytes_used"]
            if not is_strict_int(bytes_used) or bytes_used < 0:
                raise CacheFormatError(
                    f"{label}: nodes[{idx}].bytes_used must be int >= 0 when present"
                )
            rec["bytes_used"] = bytes_used
        else:
            rec["bytes_used"] = None
        if "evictions" in item:
            ev = item["evictions"]
            if not is_strict_int(ev) or ev < 0:
                raise CacheFormatError(
                    f"{label}: nodes[{idx}].evictions must be int >= 0 when present"
                )
            rec["evictions"] = ev
        out[node] = rec
    if not out:
        raise CacheFormatError(f"{label}: nodes list is empty")
    return out


def _load_cache_snapshot_pair(
    arm_dir: Path, *, arm: str
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], str]:
    """Load matching (.prom/.prom) or (.json/.json) cache pair; .prom takes precedence; reject mixed."""
    b_prom = arm_dir / "cache_before.prom"
    a_prom = arm_dir / "cache_after.prom"
    b_json = arm_dir / "cache_before.json"
    a_json = arm_dir / "cache_after.json"

    has_b_prom = b_prom.exists() or b_prom.is_symlink()
    has_a_prom = a_prom.exists() or a_prom.is_symlink()
    has_b_json = b_json.exists() or b_json.is_symlink()
    has_a_json = a_json.exists() or a_json.is_symlink()

    if has_b_prom and has_a_prom:
        return (
            _parse_prom_cache_snapshot(b_prom, label=f"arms/{arm}/cache_before.prom"),
            _parse_prom_cache_snapshot(a_prom, label=f"arms/{arm}/cache_after.prom"),
            "prom",
        )
    if has_b_prom != has_a_prom:
        raise CacheFormatError(
            f"arms/{arm}: mixed or incomplete .prom cache snapshot pair "
            f"(before={has_b_prom}, after={has_a_prom})"
        )
    if has_b_json and has_a_json:
        return (
            _load_json_cache_snapshot(b_json, label=f"arms/{arm}/cache_before.json"),
            _load_json_cache_snapshot(a_json, label=f"arms/{arm}/cache_after.json"),
            "json",
        )
    if has_b_json != has_a_json:
        raise CacheFormatError(
            f"arms/{arm}: incomplete .json cache snapshot pair "
            f"(before={has_b_json}, after={has_a_json})"
        )
    raise CacheFormatError(
        f"arms/{arm}: missing cache_before/cache_after (.prom or .json) snapshots"
    )


def _verify_preflight_coverage(
    arm_dir: Path,
    *,
    arm: str,
    observed_nodes: set[str],
    distinct_images: Sequence[str] | None = None,
) -> list[str]:
    """Validate preflight-coverage.json via v1 schema + Go semantic checks (TB-2)."""
    label = f"arms/{arm}/preflight-coverage.json"
    path = arm_dir / "preflight-coverage.json"
    if not (path.exists() or path.is_symlink()):
        return [f"{label}: missing required preflight-coverage.json for truly_hot"]
    try:
        doc = load_json_file(path, label=label)
    except NonRegularFileError as exc:
        return [str(exc)]
    try:
        validate_v1_schema(doc, "preflight_coverage")
    except Exception as exc:
        return [f"{label}: {exc}"]

    errors: list[str] = []
    started = parse_rfc3339_ns(doc.get("started_at"))
    finished = parse_rfc3339_ns(doc.get("finished_at"))
    if started is not None and finished is not None and finished < started:
        errors.append(f"{label}: finished_at precedes started_at")

    if doc.get("complete") is not True:
        errors.append(f"{label}: top-level complete must be true")

    seen_goldens: set[tuple[str, str]] = set()
    for g_idx, golden in enumerate(doc.get("goldens", [])):
        if isinstance(golden, Mapping):
            g_key = (str(golden.get("image", "")), str(golden.get("base_template", "")))
            if g_key in seen_goldens:
                errors.append(f"{label}: duplicate goldens entry {g_key!r}")
            else:
                seen_goldens.add(g_key)
            state = golden.get("state")
            g_err = golden.get("error", "")
            if "error" in golden and not isinstance(golden["error"], str):
                errors.append(f"{label}: goldens[{g_idx}].error must be string")
            elif state == "ready":
                pass
            elif state == "none":
                if g_err != "":
                    errors.append(
                        f"{label}: goldens[{g_idx}] state='none' must have empty error, got {g_err!r}"
                    )
            else:
                errors.append(
                    f"{label}: goldens[{g_idx}].state={state!r} not ready or none"
                )

    domains = doc.get("domains", [])
    union_nodes_seen: set[str] = set()
    covered_images: set[str] = set()
    seen_domains: set[str] = set()
    for d_idx, dom in enumerate(domains):
        d_name = str(dom.get("name", ""))
        if d_name in seen_domains:
            errors.append(f"{label}: duplicate domain {d_name!r}")
        else:
            seen_domains.add(d_name)
        if dom.get("complete") is not True:
            errors.append(f"{label}: domains[{d_idx}].complete must be true")
        d_nodes = dom.get("nodes_seen", [])
        if len(d_nodes) != len(set(d_nodes)):
            errors.append(f"{label}: domains[{d_idx}].nodes_seen contains duplicates")
        union_nodes_seen.update(d_nodes)
        wanted_nodes = dom.get("nodes")
        if is_strict_int(wanted_nodes):
            expected_complete = len(set(d_nodes)) >= wanted_nodes
            if dom.get("complete") != expected_complete:
                errors.append(
                    f"{label}: domains[{d_idx}].complete={dom.get('complete')} "
                    f"disagrees with len(nodes_seen)={len(set(d_nodes))} >= nodes={wanted_nodes}"
                )
        seen_images: set[tuple[str, str]] = set()
        for i_idx, img in enumerate(dom.get("images", [])):
            img_name = str(img.get("image", ""))
            if img_name:
                covered_images.add(img_name)
            img_key = (img_name, str(img.get("base_template", "")))
            if img_key in seen_images:
                errors.append(f"{label}: domains[{d_idx}] duplicate image {img_key!r}")
            else:
                seen_images.add(img_key)
            if img.get("complete") is not True:
                errors.append(
                    f"{label}: domains[{d_idx}].images[{i_idx}].complete must be true"
                )
            # undeleted_probes must be absent or an empty list of strings.
            if "undeleted_probes" in img:
                up = img["undeleted_probes"]
                if not isinstance(up, list) or not all(isinstance(x, str) for x in up):
                    errors.append(
                        f"{label}: domains[{d_idx}].images[{i_idx}].undeleted_probes must be list[str]"
                    )
                elif up:
                    errors.append(
                        f"{label}: domains[{d_idx}].images[{i_idx}] has undeleted_probes: {up}"
                    )
            if "nodes" in img:
                inodes = img["nodes"]
                if len(inodes) != len(set(inodes)):
                    errors.append(
                        f"{label}: domains[{d_idx}].images[{i_idx}].nodes contains duplicates"
                    )
                if is_strict_int(img.get("wanted")):
                    exp_img_complete = len(set(inodes)) >= img["wanted"]
                    if img.get("complete") != exp_img_complete:
                        errors.append(
                            f"{label}: domains[{d_idx}].images[{i_idx}].complete mismatch"
                        )

    if distinct_images:
        missing_imgs = sorted(set(distinct_images) - covered_images)
        if missing_imgs:
            errors.append(
                f"{label}: report.distinct_images not covered by preflight: {missing_imgs[:3]}"
            )

    if union_nodes_seen != observed_nodes:
        errors.append(
            f"{label}: domains[].nodes_seen {sorted(union_nodes_seen)} != "
            f"observed cache nodes {sorted(observed_nodes)}"
        )
    return errors


def _verify_warm_coverage_sidecar(
    arm_dir: Path,
    *,
    arm: str,
    observed_nodes: set[str],
) -> list[str]:
    """Validate trellis_warm_coverage.json exact non-empty unique (node, digest, role) sets."""
    label = f"arms/{arm}/trellis_warm_coverage.json"
    path = arm_dir / "trellis_warm_coverage.json"
    if not (path.exists() or path.is_symlink()):
        return [f"{label}: missing required trellis_warm_coverage.json for truly_hot"]
    try:
        doc = load_json_file(path, label=label)
    except NonRegularFileError as exc:
        return [str(exc)]
    if not isinstance(doc, Mapping):
        return [f"{label}: expected JSON object"]

    sets: dict[str, set[tuple[str, str, str]]] = {}
    errors: list[str] = []
    for key in ("expected", "observed"):
        arr = doc.get(key)
        if not isinstance(arr, list) or not arr:
            errors.append(f"{label}: {key} must be a non-empty list")
            continue
        cur: set[tuple[str, str, str]] = set()
        for idx, item in enumerate(arr):
            if not isinstance(item, Mapping):
                errors.append(f"{label}: {key}[{idx}] must be an object")
                continue
            node = item.get("node")
            digest = item.get("digest")
            role = item.get("role")
            if not all(isinstance(v, str) and v.strip() for v in (node, digest, role)):
                errors.append(
                    f"{label}: {key}[{idx}] requires non-empty string node, digest, role"
                )
                continue
            tup = (node, digest, role)
            if tup in cur:
                errors.append(f"{label}: duplicate {key} entry {tup!r}")
            else:
                cur.add(tup)
        sets[key] = cur

    if not errors:
        if sets["expected"] != sets["observed"]:
            errors.append(
                f"{label}: expected != observed warm coverage sets "
                f"(missing={sorted(sets['expected'] - sets['observed'])[:3]}, "
                f"extra={sorted(sets['observed'] - sets['expected'])[:3]})"
            )
        exp_nodes = {t[0] for t in sets["expected"]}
        if exp_nodes != observed_nodes:
            errors.append(
                f"{label}: expected nodes {sorted(exp_nodes)} != "
                f"observed cache nodes {sorted(observed_nodes)}"
            )
    return errors


def _verify_cold_reset_receipt(
    arm_dir: Path,
    *,
    arm: str,
    observed_nodes: set[str],
) -> list[str]:
    """Validate cold_reset_receipt.json for verified_cold (TB-3)."""
    label = f"arms/{arm}/cold_reset_receipt.json"
    path = arm_dir / "cold_reset_receipt.json"
    if not (path.exists() or path.is_symlink()):
        return [f"{label}: missing required cold_reset_receipt.json for verified_cold"]
    try:
        doc = load_json_file(path, label=label)
    except NonRegularFileError as exc:
        return [str(exc)]
    if not isinstance(doc, Mapping):
        return [f"{label}: expected JSON object"]

    errors: list[str] = []
    if doc.get("schema_version") != "trellis-cold-reset-v1":
        errors.append(f"{label}: schema_version must be 'trellis-cold-reset-v1'")
    if not is_rfc3339(doc.get("reset_completed_at")):
        errors.append(f"{label}: reset_completed_at must be valid RFC3339")
    if doc.get("verified_empty_bytes") is not True:
        errors.append(f"{label}: verified_empty_bytes must be true")
    nodes = doc.get("nodes")
    if (
        not isinstance(nodes, list)
        or not nodes
        or not all(isinstance(n, str) and n.strip() for n in nodes)
    ):
        errors.append(f"{label}: nodes must be a non-empty list of strings")
    else:
        if len(nodes) != len(set(nodes)):
            errors.append(f"{label}: nodes contains duplicates")
        if set(nodes) != observed_nodes:
            errors.append(
                f"{label}: receipt nodes {sorted(set(nodes))} != observed cache nodes {sorted(observed_nodes)}"
            )
    return errors


def verify_cache_state(
    arm_dir: Path,
    *,
    arm: str,
    cache_mode: str,
    distinct_images: Sequence[str] | None = None,
) -> CheckResult:
    """Verify node cache deltas, daemon restarts, and mode-specific receipts (TB-2, TB-3)."""
    key = f"TB-2:cache:{arm}" if cache_mode == "truly_hot" else f"TB-3:cache:{arm}"
    if cache_mode not in VALID_CACHE_MODES:
        return CheckResult(
            key=key, status="FAIL", detail=f"unknown cache_mode {cache_mode!r}"
        )

    try:
        before, after, snap_fmt = _load_cache_snapshot_pair(arm_dir, arm=arm)
    except (InputParseError, InputFormatError):
        raise
    except (CacheFormatError, NonRegularFileError) as exc:
        return CheckResult(key=key, status="FAIL", detail=str(exc))

    before_nodes = set(before.keys())
    after_nodes = set(after.keys())
    if before_nodes != after_nodes:
        return CheckResult(
            key=key,
            status="FAIL",
            detail=(
                f"arms/{arm}: cache node set mismatch before={sorted(before_nodes)} "
                f"after={sorted(after_nodes)}"
            ),
        )

    errors: list[str] = []
    hits_delta = 0
    misses_delta = 0
    errors_delta = 0
    for node in sorted(before_nodes):
        b = before[node]
        a = after[node]
        has_b_pst = "process_start_time_seconds" in b
        has_a_pst = "process_start_time_seconds" in a
        if has_b_pst != has_a_pst:
            errors.append(
                f"arms/{arm}: node {node!r} process_start_time_seconds present in only one snapshot "
                f"(before={has_b_pst}, after={has_a_pst})"
            )
        elif (
            has_b_pst
            and has_a_pst
            and b["process_start_time_seconds"] != a["process_start_time_seconds"]
        ):
            errors.append(
                f"arms/{arm}: node {node!r} daemon restart detected "
                f"(process_start_time_seconds {b['process_start_time_seconds']} -> "
                f"{a['process_start_time_seconds']})"
            )
        for counter in ("hits", "misses", "errors"):
            if a[counter] < b[counter]:
                errors.append(
                    f"arms/{arm}: node {node!r} {counter} counter reset ({b[counter]} -> {a[counter]})"
                )
        if "evictions" in b and "evictions" in a and a["evictions"] < b["evictions"]:
            errors.append(
                f"arms/{arm}: node {node!r} evictions counter reset ({b['evictions']} -> {a['evictions']})"
            )
        hits_delta += a["hits"] - b["hits"]
        misses_delta += a["misses"] - b["misses"]
        errors_delta += a["errors"] - b["errors"]

    if errors_delta != 0:
        errors.append(f"arms/{arm}: cache errors_delta={errors_delta} (must be 0)")

    if cache_mode == "truly_hot":
        if hits_delta <= 0:
            errors.append(
                f"arms/{arm}: truly_hot requires hits_delta > 0, got {hits_delta}"
            )
        if misses_delta != 0:
            errors.append(
                f"arms/{arm}: truly_hot requires misses_delta == 0, got {misses_delta}"
            )
        errors.extend(
            _verify_preflight_coverage(
                arm_dir,
                arm=arm,
                observed_nodes=before_nodes,
                distinct_images=distinct_images,
            )
        )
        errors.extend(
            _verify_warm_coverage_sidecar(arm_dir, arm=arm, observed_nodes=before_nodes)
        )
    elif cache_mode == "verified_cold":
        if hits_delta != 0:
            errors.append(
                f"arms/{arm}: verified_cold requires hits_delta == 0, got {hits_delta}"
            )
        if misses_delta <= 0:
            errors.append(
                f"arms/{arm}: verified_cold requires misses_delta > 0, got {misses_delta}"
            )
        if (arm_dir / "preflight-coverage.json").exists() or (
            arm_dir / "preflight-coverage.json"
        ).is_symlink():
            errors.append(
                f"arms/{arm}: verified_cold must not contain preflight-coverage.json"
            )
        if snap_fmt == "json":
            for node in sorted(before_nodes):
                bu = before[node].get("bytes_used")
                if bu is not None and bu != 0:
                    errors.append(
                        f"arms/{arm}: verified_cold requires cache_before.json bytes_used == 0 "
                        f"on node {node!r}, got {bu}"
                    )
        errors.extend(
            _verify_cold_reset_receipt(arm_dir, arm=arm, observed_nodes=before_nodes)
        )

    metrics = {
        "nodes": len(before_nodes),
        "observed_nodes": sorted(before_nodes),
        "hits_delta": hits_delta,
        "misses_delta": misses_delta,
        "errors_delta": errors_delta,
    }
    if errors:
        return CheckResult(
            key=key, status="FAIL", detail="; ".join(errors[:5]), metrics=metrics
        )
    return CheckResult(
        key=key,
        status="PASS",
        detail=(
            f"arms/{arm} ({cache_mode}): nodes={len(before_nodes)}, "
            f"hits_delta={hits_delta}, misses_delta={misses_delta}, errors_delta=0"
        ),
        metrics=metrics,
    )


def find_trace_files(arm_dir: Path) -> list[Path]:
    """Scan all 6 FindTraceFiles patterns from internal/benchmarking/swebench/validate.go:489."""
    patterns = (
        "trace.jsonl",
        "verl-live-trace.jsonl",
        "traces/*.jsonl",
        "traces/*/*.jsonl",
        "traces/*/*/*.jsonl",
        "results/traces/*.jsonl",
    )
    found: dict[Path, None] = {}
    for pat in patterns:
        for p in sorted(arm_dir.glob(pat)):
            found[p] = None
    return sorted(found.keys())


def find_event_files(arm_dir: Path) -> list[Path]:
    """Match bench report -dest: read events/*.jsonl when present, else fall back to events.jsonl."""
    ev_dir = arm_dir / "events"
    if ev_dir.is_dir():
        subdir_files = sorted(ev_dir.glob("*.jsonl"))
        if subdir_files:
            return subdir_files
    root_ev = arm_dir / "events.jsonl"
    if root_ev.exists() or root_ev.is_symlink():
        return [root_ev]
    return []


def _is_untraced_go_arm(arm: str, *, trace_captured: bool) -> bool:
    if trace_captured:
        return False
    low = arm.lower()
    return low == "go" or low.startswith("go-")


def _exact_shared_prefix(allowed_runs: set[str]) -> str | None:
    """Return the exact shared dash-delimited <prefix> for multi-shard runs (<prefix>-*), else None."""
    if len(allowed_runs) < 2:
        return None
    parts_list = [r.split("-") for r in sorted(allowed_runs)]
    min_len = min(len(p) for p in parts_list)
    common: list[str] = []
    for idx in range(min_len):
        seg = parts_list[0][idx]
        if all(p[idx] == seg for p in parts_list[1:]):
            common.append(seg)
        else:
            break
    if not common:
        return None
    prefix = "-".join(common)
    if all(r.startswith(f"{prefix}-") for r in allowed_runs):
        return prefix
    return None


def _run_matches_arm(
    row_run: str, allowed_runs: set[str], *, allow_shared_prefix: bool = False
) -> bool:
    if row_run in allowed_runs:
        return True
    if not allow_shared_prefix:
        return False
    shared = _exact_shared_prefix(allowed_runs)
    return shared is not None and row_run == shared


def _validate_trace_row(row: Mapping[str, Any], *, label: str) -> list[str]:
    """Validate either SDK v1 TraceEvent (with forward-compatible VL-6 worker/tags) or Go rawTraceRecord."""
    op = row.get("op")
    if not isinstance(op, str) or not op:
        return [f"{label}: trace op must be a non-empty string"]

    is_raw_trace = op in RAW_TRACE_EXTRA_OPS or any(
        k in row for k in RAW_TRACE_ONLY_FIELDS
    )
    if not is_raw_trace:
        if op not in VALID_TRACE_OPS:
            return [f"{label}: invalid TraceEvent op {op!r}"]
        errs: list[str] = []
        # Planned VL-6 forward-compatible fields: validate and strip before v1 schema check.
        if "worker" in row and not isinstance(row["worker"], str):
            errs.append(f"{label}: worker must be string")
        if "tags" in row:
            tags = row["tags"]
            if not isinstance(tags, Mapping) or not all(
                isinstance(tk, str) and isinstance(tv, str) for tk, tv in tags.items()
            ):
                errs.append(
                    f"{label}: tags must be an object mapping string keys to string values"
                )
        if errs:
            return errs
        if "worker" in row or "tags" in row:
            stripped = {k: v for k, v in row.items() if k not in ("worker", "tags")}
        else:
            stripped = row
        try:
            validate_v1_schema(stripped, "trace_event")
        except Exception as exc:
            return [f"{label}: v1 trace_event schema error: {exc}"]
        return []

    # Extended rawTraceRecord validation (internal/benchmarking/job/telemetry.go:293-317).
    errs = []
    unknown = sorted(set(row.keys()) - RAW_TRACE_ALLOWED_FIELDS)
    if unknown:
        errs.append(f"{label}: unknown rawTraceRecord fields: {unknown}")
    if op not in VALID_TRACE_OPS and op not in RAW_TRACE_EXTRA_OPS:
        errs.append(f"{label}: invalid rawTraceRecord op {op!r}")
    sv = row.get("schema_version")
    if sv is not None and sv != "v1":
        errs.append(f"{label}: schema_version must be 'v1' when set, got {sv!r}")
    if not is_rfc3339(row.get("ts")):
        errs.append(f"{label}: ts must be valid RFC3339")
    if not isinstance(row.get("env"), str) or not row["env"].strip():
        errs.append(f"{label}: env must be a non-empty string")
    if not is_finite_number(row.get("dur_ms")) or float(row["dur_ms"]) < 0:
        errs.append(f"{label}: dur_ms must be finite number >= 0")
    if not isinstance(row.get("ok"), bool):
        errs.append(f"{label}: ok must be bool")
    for sfield in (
        "run",
        "run_id",
        "job",
        "worker",
        "instance",
        "image",
        "err",
        "snapshot",
    ):
        if sfield in row and not isinstance(row[sfield], str):
            errs.append(f"{label}: {sfield} must be string")
    if "command" in row:
        cmd = row["command"]
        if not isinstance(cmd, list) or not all(isinstance(c, str) for c in cmd):
            errs.append(f"{label}: command must be list[str]")
    if "exit" in row and row["exit"] is not None and not is_strict_int(row["exit"]):
        errs.append(f"{label}: exit must be int or null")
    if (
        "reward" in row
        and row["reward"] is not None
        and not is_finite_number(row["reward"])
    ):
        errs.append(f"{label}: reward must be finite number or null")
    if "size_mb" in row and (
        not is_finite_number(row["size_mb"]) or float(row["size_mb"]) < 0
    ):
        errs.append(f"{label}: size_mb must be finite number >= 0")
    for ifield in ("step", "bytes", "deleted_count", "orphan_count"):
        if ifield in row and (not is_strict_int(row[ifield]) or row[ifield] < 0):
            errs.append(f"{label}: {ifield} must be int >= 0")
    if "tags" in row:
        tags = row["tags"]
        if not isinstance(tags, Mapping) or not all(
            isinstance(tk, str) and isinstance(tv, str) for tk, tv in tags.items()
        ):
            errs.append(
                f"{label}: tags must be an object mapping string keys to string values"
            )
    return errs


def _validate_event_row(row: Mapping[str, Any], *, label: str) -> list[str]:
    """Validate Event row against v1/event.schema.json plus Go event.go semantic checks."""
    if "schema_version" in row:
        if row["schema_version"] != "v1":
            return [f"{label}: event.schema_version must be 'v1' when present"]
        check_obj: Mapping[str, Any] = row
    else:
        check_obj = dict(row, schema_version="v1")
    try:
        validate_v1_schema(check_obj, "event")
    except Exception as exc:
        return [f"{label}: v1 event schema error: {exc}"]

    errs: list[str] = []
    if not is_rfc3339(row.get("ts")):
        errs.append(
            f"{label}: event.ts must be valid RFC3339Nano, got {row.get('ts')!r}"
        )
    if not isinstance(row.get("run"), str) or not row["run"].strip():
        errs.append(f"{label}: event.run must be a non-blank string")
    if not isinstance(row.get("event"), str) or not row["event"].strip():
        errs.append(f"{label}: event.event must be a non-blank string")
    if not is_finite_number(row.get("dur_ms")) or float(row["dur_ms"]) < 0:
        errs.append(f"{label}: event.dur_ms must be a finite number >= 0")
    for num_field in (
        "slot_wait_ms",
        "size_mb",
        "working_set_hit_rate",
    ):
        if num_field in row and (
            not is_finite_number(row[num_field]) or float(row[num_field]) < 0
        ):
            errs.append(f"{label}: event.{num_field} must be a finite number >= 0")
    for signed_field in ("prefetch_lead_margin_ms", "release_overlap_ms"):
        if signed_field in row and not is_finite_number(row[signed_field]):
            errs.append(f"{label}: event.{signed_field} must be a finite number")
    metrics = row.get("metrics")
    if isinstance(metrics, Mapping):
        for mk, mv in metrics.items():
            if not is_finite_number(mv):
                errs.append(f"{label}: event.metrics[{mk!r}] must be a finite number")
    return errs


def verify_events_and_traces(
    arm_dir: Path,
    *,
    arm: str,
    report: Mapping[str, Any],
    allowed_runs: set[str],
    trace_captured: bool,
    profile: str = "standard",
) -> tuple[CheckResult, CheckResult, dict[str, Any]]:
    """Verify event/trace schemas (TB-4) and event-trace/report reconciliation (TB-5)."""
    schema_key = f"TB-4:schema:{arm}"
    recon_key = f"TB-5:reconcile:{arm}"
    summary: dict[str, Any] = {
        "has_traces": False,
        "logical_tasks": 0,
        "logical_failed": 0,
        "raw_tasks": 0,
        "raw_failed": 0,
        "infra_fault_count": None,
        "fault_classification": None,
    }

    event_files = find_event_files(arm_dir)
    trace_files = find_trace_files(arm_dir)

    schema_errors: list[str] = []
    recon_errors: list[str] = []

    # 1. Stream and validate traces (TB-4).
    trace_envs: set[str] = set()
    trace_env_instances: dict[str, set[str]] = {}
    trace_count = 0

    for tf in trace_files:
        tlabel = f"arms/{arm}/{tf.relative_to(arm_dir).as_posix()}"
        try:
            for line_no, row in iter_jsonl(tf, label=tlabel):
                trace_count += 1
                errs = _validate_trace_row(row, label=f"{tlabel}:{line_no}")
                if errs:
                    schema_errors.extend(errs)
                    continue
                for rkey in ("run", "run_id"):
                    t_run = row.get(rkey)
                    if (
                        isinstance(t_run, str)
                        and t_run
                        and not _run_matches_arm(t_run, allowed_runs)
                    ):
                        recon_errors.append(
                            f"{tlabel}:{line_no}: trace {rkey} {t_run!r} not in arm runs {sorted(allowed_runs)}"
                        )
                env = row.get("env", "")
                inst = row.get("instance", "")
                if env:
                    trace_envs.add(env)
                    trace_env_instances.setdefault(env, set())
                    if isinstance(inst, str) and inst:
                        trace_env_instances[env].add(inst)
        except JsonlStreamError as exc:
            schema_errors.append(str(exc))

    summary["has_traces"] = trace_count > 0
    traces_required = not _is_untraced_go_arm(arm, trace_captured=trace_captured)
    if traces_required and trace_count == 0:
        schema_errors.append(f"arms/{arm}: traced arm has no TraceEvent records")

    # 2. Stream and validate events (TB-4 + TB-5).
    if not event_files:
        schema_errors.append(f"arms/{arm}: no events.jsonl or events/*.jsonl found")

    has_non_verl_events = any(
        ef.relative_to(arm_dir).as_posix() != "events/verl.jsonl" for ef in event_files
    )

    raw_tasks = 0
    raw_failed = 0
    logical_tasks = 0
    logical_failed = 0
    raw_tasks_by_job: dict[str, int] = {}
    reap_events: list[dict[str, Any]] = []
    terminal_join_keys: list[tuple[str, str]] = []

    for ef in event_files:
        rel_ef = ef.relative_to(arm_dir).as_posix()
        elabel = f"arms/{arm}/{rel_ef}"
        exclude_from_logical = has_non_verl_events and rel_ef == "events/verl.jsonl"
        try:
            for line_no, row in iter_jsonl(ef, label=elabel):
                errs = _validate_event_row(row, label=f"{elabel}:{line_no}")
                if errs:
                    schema_errors.extend(errs)
                    continue
                ev_type = row.get("event", "")
                ev_run = row.get("run", "")
                allow_prefix = (
                    ev_type in ("reap", "delete") and rel_ef == "events/reap.jsonl"
                )
                if not _run_matches_arm(
                    ev_run, allowed_runs, allow_shared_prefix=allow_prefix
                ):
                    recon_errors.append(
                        f"{elabel}:{line_no}: event run {ev_run!r} not in arm runs {sorted(allowed_runs)}"
                    )
                if ev_type == "reap":
                    reap_events.append(row)
                elif ev_type == "task":
                    raw_tasks += 1
                    ok = bool(row.get("ok"))
                    if not ok:
                        raw_failed += 1
                    if not exclude_from_logical:
                        logical_tasks += 1
                        if not ok:
                            logical_failed += 1
                    job = row.get("job")
                    if isinstance(job, str) and job:
                        raw_tasks_by_job[job] = raw_tasks_by_job.get(job, 0) + 1
                    env = row.get("env", "")
                    inst = row.get("instance", "")
                    if isinstance(env, str) and env and isinstance(inst, str) and inst:
                        terminal_join_keys.append((env, inst))
        except JsonlStreamError as exc:
            schema_errors.append(str(exc))

    summary["raw_tasks"] = raw_tasks
    summary["raw_failed"] = raw_failed
    summary["logical_tasks"] = logical_tasks
    summary["logical_failed"] = logical_failed

    # 3. Join terminal task (env, instance) to traces whenever traces exist (TB-5).
    if trace_count > 0:
        missing_joins: list[tuple[str, str]] = []
        for env, inst in terminal_join_keys:
            if env not in trace_envs:
                missing_joins.append((env, inst))
            else:
                insts = trace_env_instances.get(env, set())
                if insts and inst not in insts:
                    missing_joins.append((env, inst))
        if missing_joins:
            recon_errors.append(
                f"arms/{arm}: {len(missing_joins)} terminal task(s) missing matching trace: "
                f"{missing_joins[:3]}"
            )

    # 4. Reconcile raw counts against report.json (TB-5).
    rep_tasks = report.get("tasks", 0)
    rep_failed = report.get("failed", 0)
    if is_strict_int(rep_tasks) and raw_tasks != rep_tasks:
        recon_errors.append(
            f"arms/{arm}: raw task events ({raw_tasks}) != report.tasks ({rep_tasks})"
        )
    if is_strict_int(rep_failed) and raw_failed != rep_failed:
        recon_errors.append(
            f"arms/{arm}: raw failed task events ({raw_failed}) != report.failed ({rep_failed})"
        )

    # Reconcile reap events against report.reap_seen / reap_failed / orphan_count.
    if report.get("reap_seen") is True and not reap_events:
        recon_errors.append(
            f"arms/{arm}: report.reap_seen is true but no reap event found in events"
        )
    if reap_events:
        any_reap_failed = any(not bool(r.get("ok")) for r in reap_events)
        orphan_vals: list[int] = [0]
        for r in reap_events:
            top_o = r.get("orphan_count")
            if is_strict_int(top_o) and top_o >= 0:
                orphan_vals.append(top_o)
            if r.get("name") == "orphans" and "count" in r:
                cnt = r.get("count")
                if not is_strict_int(cnt) or cnt < 0:
                    recon_errors.append(
                        f"arms/{arm}: reap orphans event count must be int >= 0, got {cnt!r}"
                    )
                else:
                    orphan_vals.append(cnt)
            rm = r.get("metrics")
            if isinstance(rm, Mapping) and "orphan_count" in rm:
                mo = rm["orphan_count"]
                if (
                    not is_finite_number(mo)
                    or float(mo) < 0
                    or float(mo) != int(float(mo))
                ):
                    recon_errors.append(
                        f"arms/{arm}: reap metrics.orphan_count must be a non-negative integer, got {mo!r}"
                    )
                else:
                    orphan_vals.append(int(float(mo)))
        max_orphans = max(orphan_vals)
        if any_reap_failed != bool(report.get("reap_failed", False)):
            recon_errors.append(
                f"arms/{arm}: reap event ok=false disagrees with report.reap_failed"
            )
        if max_orphans != report.get("orphan_count", 0):
            recon_errors.append(
                f"arms/{arm}: reap event orphan_count ({max_orphans}) != "
                f"report.orphan_count ({report.get('orphan_count', 0)})"
            )

    # Reconcile optional report.jobs in both directions with strict int checks.
    rep_jobs = report.get("jobs")
    if rep_jobs is not None and not isinstance(rep_jobs, Mapping):
        recon_errors.append(
            f"arms/{arm}: report.jobs must be an object, got {type(rep_jobs).__name__}"
        )
    elif raw_tasks_by_job:
        if not isinstance(rep_jobs, Mapping):
            recon_errors.append(
                f"arms/{arm}: task events carry jobs {sorted(raw_tasks_by_job)} "
                "but report.jobs is missing"
            )
        else:
            for job_name, ev_cnt in sorted(raw_tasks_by_job.items()):
                jentry = rep_jobs.get(job_name)
                got = jentry.get("tasks") if isinstance(jentry, Mapping) else None
                if (
                    not isinstance(jentry, Mapping)
                    or not is_strict_int(got)
                    or got != ev_cnt
                ):
                    recon_errors.append(
                        f"arms/{arm}: job {job_name!r} task events ({ev_cnt}) != report.jobs ({got!r})"
                    )
            extra_jobs = sorted(set(rep_jobs.keys()) - set(raw_tasks_by_job.keys()))
            for job_name in extra_jobs:
                jentry = rep_jobs[job_name]
                got = jentry.get("tasks") if isinstance(jentry, Mapping) else None
                if (
                    not isinstance(jentry, Mapping)
                    or not is_strict_int(got)
                    or got != 0
                ):
                    recon_errors.append(
                        f"arms/{arm}: unmatched report.jobs[{job_name!r}].tasks={got!r}"
                    )
    elif isinstance(rep_jobs, Mapping):
        for job_name, jentry in sorted(rep_jobs.items()):
            got = jentry.get("tasks", 0) if isinstance(jentry, Mapping) else None
            if not isinstance(jentry, Mapping) or not is_strict_int(got) or got != 0:
                recon_errors.append(
                    f"arms/{arm}: report.jobs[{job_name!r}].tasks={got!r} "
                    "has no matching job-labelled task events"
                )

    # Reconcile fault_classification (optional in standard, required in diagnostic).
    fc = report.get("fault_classification")
    if fc is None and profile == "diagnostic":
        recon_errors.append(
            f"arms/{arm}: report.fault_classification is required in diagnostic profile"
        )
    elif fc is not None:
        if not isinstance(fc, Mapping):
            recon_errors.append(f"arms/{arm}: fault_classification must be an object")
        else:
            all_rollouts = fc.get("all_rollouts")
            infra_dropped = fc.get("infra_dropped")
            t1 = fc.get("tier1_dropped")
            t2 = fc.get("tier2_policy")
            t3 = fc.get("tier3_dropped")
            recovered = fc.get("recovered_retries", 0)
            post_errs = fc.get("post_rollout_errors", 0)
            rate = fc.get("infra_fault_rate")
            target = fc.get("target_rate")
            meets = fc.get("meets_target")

            int_fields = (all_rollouts, infra_dropped, t1, t2, t3, recovered, post_errs)
            counts_ok = all(is_strict_int(x) and x >= 0 for x in int_fields)
            if not counts_ok:
                recon_errors.append(
                    f"arms/{arm}: fault_classification counts must be int >= 0 "
                    "(all_rollouts, infra_dropped, tier1_dropped, tier2_policy, tier3_dropped)"
                )
            else:
                if infra_dropped != t1 + t3:
                    recon_errors.append(
                        f"arms/{arm}: fault_classification.infra_dropped ({infra_dropped}) != "
                        f"tier1_dropped ({t1}) + tier3_dropped ({t3})"
                    )
                if t1 + t2 + t3 > all_rollouts:
                    recon_errors.append(
                        f"arms/{arm}: fault_classification drops ({t1 + t2 + t3}) > "
                        f"all_rollouts ({all_rollouts})"
                    )
                if all_rollouts != raw_tasks:
                    recon_errors.append(
                        f"arms/{arm}: fault_classification.all_rollouts ({all_rollouts}) != "
                        f"raw task events ({raw_tasks})"
                    )
                if t1 + t2 + t3 != raw_failed:
                    recon_errors.append(
                        f"arms/{arm}: fault_classification tier drops ({t1 + t2 + t3}) != "
                        f"raw failed task events ({raw_failed})"
                    )
                summary["infra_fault_count"] = infra_dropped

            if not is_finite_number(rate) or float(rate) < 0:
                recon_errors.append(
                    f"arms/{arm}: fault_classification.infra_fault_rate must be finite >= 0"
                )
            if not is_finite_number(target) or float(target) <= 0:
                recon_errors.append(
                    f"arms/{arm}: fault_classification.target_rate must be finite > 0"
                )
            if not isinstance(meets, bool):
                recon_errors.append(
                    f"arms/{arm}: fault_classification.meets_target must be bool"
                )

            if (
                counts_ok
                and infra_dropped <= all_rollouts
                and is_finite_number(rate)
                and is_finite_number(target)
                and float(target) > 0
                and isinstance(meets, bool)
            ):
                try:
                    expected_rate = (
                        (infra_dropped / all_rollouts) if all_rollouts > 0 else 0.0
                    )
                except OverflowError:
                    recon_errors.append(
                        f"arms/{arm}: fault_classification counts overflow float64 division"
                    )
                else:
                    if abs(float(rate) - expected_rate) > 1e-6:
                        recon_errors.append(
                            f"arms/{arm}: fault_classification.infra_fault_rate ({rate}) != "
                            f"infra_dropped/all_rollouts ({expected_rate:.6f})"
                        )
                    expected_meets = all_rollouts > 0 and expected_rate < float(target)
                    if meets != expected_meets:
                        recon_errors.append(
                            f"arms/{arm}: fault_classification.meets_target ({meets}) != "
                            f"expected ({expected_meets})"
                        )
                    summary["fault_classification"] = {
                        "all_rollouts": all_rollouts,
                        "infra_dropped": infra_dropped,
                        "infra_fault_rate": float(rate),
                    }

            cats = fc.get("categories")
            if cats is not None:
                if not isinstance(cats, list):
                    recon_errors.append(
                        f"arms/{arm}: fault_classification.categories must be a list"
                    )
                else:
                    tier_drop_sums = {
                        "tier1_before_episode": 0,
                        "tier2_policy": 0,
                        "tier3_during_episode": 0,
                    }
                    cats_valid = True
                    for c_idx, cat in enumerate(cats):
                        if not isinstance(cat, Mapping):
                            recon_errors.append(
                                f"arms/{arm}: fault_classification.categories[{c_idx}] must be an object"
                            )
                            cats_valid = False
                            continue
                        tier = cat.get("tier")
                        cname = cat.get("category")
                        c_drop = cat.get("dropped", 0)
                        c_rec = cat.get("recovered", 0)
                        c_ev = cat.get("events", 0)
                        if tier not in _KNOWN_FAULT_TIERS:
                            recon_errors.append(
                                f"arms/{arm}: fault_classification.categories[{c_idx}].tier={tier!r} invalid"
                            )
                            cats_valid = False
                        if (
                            not isinstance(cname, str)
                            or cname not in _KNOWN_FAULT_CATEGORIES
                        ):
                            recon_errors.append(
                                f"arms/{arm}: fault_classification.categories[{c_idx}].category={cname!r} invalid"
                            )
                            cats_valid = False
                        if not all(
                            is_strict_int(v) and v >= 0 for v in (c_drop, c_rec, c_ev)
                        ):
                            recon_errors.append(
                                f"arms/{arm}: fault_classification.categories[{c_idx}] counts must be int >= 0"
                            )
                            cats_valid = False
                        elif tier in tier_drop_sums:
                            tier_drop_sums[tier] += c_drop
                    if cats_valid and cats and counts_ok:
                        if tier_drop_sums["tier1_before_episode"] != t1:
                            recon_errors.append(
                                f"arms/{arm}: categories tier1 sum ({tier_drop_sums['tier1_before_episode']}) != tier1_dropped ({t1})"
                            )
                        if tier_drop_sums["tier2_policy"] != t2:
                            recon_errors.append(
                                f"arms/{arm}: categories tier2 sum ({tier_drop_sums['tier2_policy']}) != tier2_policy ({t2})"
                            )
                        if tier_drop_sums["tier3_during_episode"] != t3:
                            recon_errors.append(
                                f"arms/{arm}: categories tier3 sum ({tier_drop_sums['tier3_during_episode']}) != tier3_dropped ({t3})"
                            )

    schema_res = CheckResult(
        key=schema_key,
        status="FAIL" if schema_errors else "PASS",
        detail=(
            "; ".join(schema_errors[:5])
            if schema_errors
            else f"arms/{arm}: validated {len(event_files)} event file(s), {trace_count} trace(s)"
        ),
    )
    recon_res = CheckResult(
        key=recon_key,
        status="FAIL" if recon_errors else "PASS",
        detail=(
            "; ".join(recon_errors[:5])
            if recon_errors
            else (
                f"arms/{arm}: reconciled raw_tasks={raw_tasks}, logical_tasks={logical_tasks}, "
                f"joined={len(terminal_join_keys)}"
            )
        ),
    )
    return schema_res, recon_res, summary
