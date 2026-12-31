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

"""Trellis parity benchmark verifier, paired stats, SSOT builder, and report linter (TB-1..TB-14)."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

# Support both `python3 benchmarking/trellis/verify.py` and package import.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    __package__ = "trellis"

from ._bundle import (
    RAW_TRACE_EXTRA_OPS,
    VALID_CACHE_MODES,
    VALID_PROFILES,
    VALID_TRACE_OPS,
    find_event_files,
    find_trace_files,
    is_safe_arm_name,
    scan_tree_for_symlinks_and_specials,
    verify_cache_state,
    verify_events_and_traces,
    verify_expected_arms,
)
from ._io import (
    CheckResult,
    InputFormatError,
    NonRegularFileError,
    canonical_json_bytes,
    check_folder_name,
    hash_file_digests,
    is_finite_number,
    is_rfc3339,
    is_strict_int,
    iter_jsonl,
    load_json_file,
    parse_rfc3339,
    reject_nul_path,
    round6,
    sha256_file,
    strict_json_loads,
    validate_v1_schema,
)
from ._publish import (
    GATE3_AUDIT_SCHEMA_VERSION,
    GCS_RECEIPT_SCHEMA_VERSION,
    SSOT_CORE_KEYS,
    SSOT_SCHEMA_VERSION,
    build_ssot,
    compute_ssot_core_sha256,
    lint_report_against_ssot,
    read_report_markdown,
    validate_ssot_out_path,
    verify_gate3_audit_receipt,
    verify_gcs_receipt,
    write_ssot_atomic,
)
from ._stats import (
    DEFAULT_INFRA_FAULT_RATE_TARGET,
    H3_REQUIRED_METRICS,
    T5_CLOSED_OUTCOMES,
    WILSON_Z_95_ONE_SIDED,
    evaluate_diagnostic_profile,
    evaluate_h3_suite,
    evaluate_h4_disk_savings,
    evaluate_organic_t5,
    evaluate_paired_file,
    evaluate_paired_ratio_gate,
    t_crit_95_one_sided,
    wilson_upper_95,
)

__all__ = [
    "CheckResult",
    "DEFAULT_INFRA_FAULT_RATE_TARGET",
    "GATE3_AUDIT_SCHEMA_VERSION",
    "GCS_RECEIPT_SCHEMA_VERSION",
    "H3_REQUIRED_METRICS",
    "InputFormatError",
    "RAW_TRACE_EXTRA_OPS",
    "SSOT_CORE_KEYS",
    "SSOT_SCHEMA_VERSION",
    "T5_CLOSED_OUTCOMES",
    "VALID_CACHE_MODES",
    "VALID_PROFILES",
    "VALID_TRACE_OPS",
    "WILSON_Z_95_ONE_SIDED",
    "build_ssot",
    "canonical_json_bytes",
    "check_folder_name",
    "compute_ssot_core_sha256",
    "evaluate_diagnostic_profile",
    "evaluate_h3_suite",
    "evaluate_h4_disk_savings",
    "evaluate_organic_t5",
    "evaluate_paired_file",
    "evaluate_paired_ratio_gate",
    "find_event_files",
    "find_trace_files",
    "hash_file_digests",
    "is_finite_number",
    "is_rfc3339",
    "is_safe_arm_name",
    "is_strict_int",
    "iter_jsonl",
    "lint_report_against_ssot",
    "load_json_file",
    "main",
    "parse_rfc3339",
    "read_report_markdown",
    "round6",
    "scan_tree_for_symlinks_and_specials",
    "sha256_file",
    "strict_json_loads",
    "t_crit_95_one_sided",
    "validate_ssot_out_path",
    "validate_v1_schema",
    "verify_cache_state",
    "verify_events_and_traces",
    "verify_expected_arms",
    "verify_gate3_audit_receipt",
    "verify_gcs_receipt",
    "wilson_upper_95",
    "write_ssot_atomic",
]


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="verify.py",
        description="Verify staged Trellis parity benchmark bundles, paired stats, SSOT, and reports.",
    )
    p.add_argument(
        "--bundle-dir", type=Path, required=True, help="Staged benchmark bundle root."
    )
    p.add_argument(
        "--profile",
        choices=sorted(VALID_PROFILES),
        required=True,
        help="Verification profile (standard or diagnostic).",
    )
    p.add_argument(
        "--expected-arm",
        action="append",
        required=True,
        help="Expected arm directory name under arms/ (repeatable).",
    )
    p.add_argument(
        "--cache-mode",
        choices=sorted(VALID_CACHE_MODES),
        required=True,
        help="Cache state mode (truly_hot, verified_cold, or natural_mixed).",
    )
    p.add_argument(
        "--attempts-json", type=Path, default=None, help="Optional T5 attempts JSON."
    )
    p.add_argument(
        "--diagnostic-json",
        type=Path,
        default=None,
        help="Diagnostic fault-injection JSON (required in diagnostic, rejected in standard).",
    )
    p.add_argument(
        "--paired-json", type=Path, default=None, help="Optional paired gate JSON."
    )
    p.add_argument(
        "--gcs-receipt",
        type=Path,
        default=None,
        help="Optional offline gcs_verification_receipt.json path.",
    )
    p.add_argument(
        "--report-md",
        type=Path,
        default=None,
        help="Optional rendered Markdown benchmark report to lint against SSOT.",
    )
    p.add_argument(
        "--gate3-audit",
        type=Path,
        default=None,
        help="Optional trellis-gate3-audit-v1 receipt JSON.",
    )
    p.add_argument(
        "--ssot-out",
        type=Path,
        default=None,
        help="Optional output path for canonical ssot.json (must stay outside --bundle-dir).",
    )
    return p


def _parse_attempts_doc(doc: Any) -> tuple[set[str], list[dict[str, Any]]]:
    if not isinstance(doc, dict):
        raise InputFormatError("--attempts-json must be a JSON object")
    raw_ids = doc.get("scheduled_rollout_ids")
    if not isinstance(raw_ids, list) or not raw_ids:
        raise InputFormatError(
            "--attempts-json: scheduled_rollout_ids must be a non-empty list"
        )
    seen: set[str] = set()
    for idx, rid in enumerate(raw_ids):
        if not isinstance(rid, str) or not rid.strip():
            raise InputFormatError(
                f"--attempts-json: scheduled_rollout_ids[{idx}] must be a non-blank string"
            )
        if rid in seen:
            raise InputFormatError(
                f"--attempts-json: duplicate scheduled_rollout_id {rid!r}"
            )
        seen.add(rid)
    attempts = doc.get("attempts")
    if not isinstance(attempts, list):
        raise InputFormatError("--attempts-json: attempts must be a list")
    return seen, attempts


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint; exits 0 (pass), 1 (check fail/blocked), or 2 (input/CLI error)."""
    parser = _build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else 2
        return 0 if code == 0 else 2

    if args.profile == "diagnostic" and args.diagnostic_json is None:
        print(
            "ERROR: --diagnostic-json is required when --profile diagnostic",
            file=sys.stderr,
        )
        return 2
    if args.profile == "standard" and args.diagnostic_json is not None:
        print(
            "ERROR: --diagnostic-json is not allowed when --profile standard",
            file=sys.stderr,
        )
        return 2

    input_paths = [
        p
        for p in (
            args.attempts_json,
            args.diagnostic_json,
            args.paired_json,
            args.gcs_receipt,
            args.report_md,
            args.gate3_audit,
        )
        if p is not None
    ]

    try:
        reject_nul_path(args.bundle_dir, label="--bundle-dir")
        for p in input_paths:
            reject_nul_path(p, label="CLI input path")
        if args.ssot_out is not None:
            validate_ssot_out_path(
                args.ssot_out,
                bundle_dir=args.bundle_dir,
                input_paths=input_paths,
            )

        checks: list[CheckResult] = []
        denominators: dict[str, Any] = {"arms": {}}
        metrics: dict[str, Any] = {}
        external_hashes: dict[str, str] = {}

        # TB-1: arms, report.json, system_description.json
        arms_res, arm_meta = verify_expected_arms(
            args.bundle_dir, args.expected_arm, profile=args.profile
        )
        checks.append(arms_res)

        arm_summaries: dict[str, dict[str, Any]] = {}
        arm_passing: dict[str, bool] = {}
        arm_runs: dict[str, str] = {}
        arm_orphans: dict[str, int] = {}
        arm_infra_faults: dict[str, int | None] = {}
        arm_fcs: dict[str, dict[str, Any] | None] = {}
        arm_observed_nodes: dict[str, list[str]] = {}
        arm_validity_waived: dict[str, bool] = {}
        bundle_has_traces = False

        for arm in sorted(arm_meta.keys()):
            meta = arm_meta[arm]
            arm_dir: Path = meta["arm_dir"]
            arm_validity_waived[arm] = bool(meta.get("validity_waived", False))
            cache_res = verify_cache_state(
                arm_dir,
                arm=arm,
                cache_mode=args.cache_mode,
                distinct_images=meta.get("distinct_images"),
            )
            checks.append(cache_res)
            obs_nodes = cache_res.metrics.get("observed_nodes")
            if isinstance(obs_nodes, list):
                arm_observed_nodes[arm] = list(obs_nodes)

            schema_res, recon_res, ev_sum = verify_events_and_traces(
                arm_dir,
                arm=arm,
                report=meta["report"],
                allowed_runs=meta["allowed_runs"],
                trace_captured=meta["trace_captured"],
                profile=args.profile,
            )
            checks.append(schema_res)
            checks.append(recon_res)

            bundle_has_traces = (
                bundle_has_traces
                or bool(ev_sum["has_traces"])
                or bool(meta["trace_captured"])
            )
            arm_runs[arm] = meta["run"]
            arm_orphans[arm] = meta["orphan_count"]
            arm_infra_faults[arm] = ev_sum["infra_fault_count"]
            arm_fcs[arm] = ev_sum["fault_classification"]
            arm_passing[arm] = (
                arms_res.status == "PASS"
                and cache_res.status == "PASS"
                and schema_res.status == "PASS"
                and recon_res.status == "PASS"
            )
            arm_summaries[arm] = {
                "run": meta["run"],
                "reported_tasks": meta["reported_tasks"],
                "reported_failed": meta["reported_failed"],
                "logical_tasks": ev_sum["logical_tasks"],
                "logical_failed": ev_sum["logical_failed"],
                "has_traces": ev_sum["has_traces"],
            }
            denominators["arms"][arm] = {
                "reported_tasks": meta["reported_tasks"],
                "reported_failed": meta["reported_failed"],
                "logical_tasks": ev_sum["logical_tasks"],
                "logical_failed": ev_sum["logical_failed"],
            }

        # TB-6: optional organic T5
        if args.attempts_json is not None:
            external_hashes["attempts_json"] = sha256_file(args.attempts_json)
            att_doc = load_json_file(args.attempts_json, label="--attempts-json")
            sched_ids, attempts = _parse_attempts_doc(att_doc)
            t5_res = evaluate_organic_t5(sched_ids, attempts)
            checks.append(t5_res)
            t5_denoms: dict[str, Any] = {}
            for k in (
                "scheduled_rollouts",
                "eligible_rollouts",
                "infra_faults_k",
                "valid_grades",
                "context_cap_skips",
            ):
                if k in t5_res.metrics:
                    t5_denoms[k] = t5_res.metrics[k]
            if t5_denoms:
                denominators["t5"] = t5_denoms
            for k in ("t5_infra_fault_rate", "t5_wilson_upper_95"):
                if k in t5_res.metrics:
                    metrics[k] = t5_res.metrics[k]
        else:
            checks.append(
                CheckResult(
                    key="TB-6:organic_t5",
                    status="SKIPPED",
                    detail="--attempts-json omitted",
                )
            )

        # TB-7: diagnostic profile
        if args.profile == "diagnostic" and args.diagnostic_json is not None:
            external_hashes["diagnostic_json"] = sha256_file(args.diagnostic_json)
            diag_doc = load_json_file(args.diagnostic_json, label="--diagnostic-json")
            diag_res = evaluate_diagnostic_profile(
                diag_doc,
                arm_runs=arm_runs,
                arm_orphans=arm_orphans,
                arm_passing=arm_passing,
                arm_infra_fault_counts=arm_infra_faults,
                arm_observed_nodes=arm_observed_nodes,
                arm_validity_waived=arm_validity_waived,
                arm_fault_classifications=arm_fcs,
            )
            checks.append(diag_res)

        # TB-8 / TB-9: optional paired gates
        if args.paired_json is not None:
            external_hashes["paired_json"] = sha256_file(args.paired_json)
            paired_doc = load_json_file(args.paired_json, label="--paired-json")
            p_checks, p_metrics = evaluate_paired_file(paired_doc)
            checks.extend(p_checks)
            metrics.update(p_metrics)
        else:
            checks.append(
                CheckResult(
                    key="TB-8:paired",
                    status="SKIPPED",
                    detail="--paired-json omitted",
                )
            )

        # Build SSOT over local checks (TB-1..TB-9) BEFORE pass-2 publish checks (TB-11..TB-13)
        # so ssot_core_sha256 is invariant between pass 1 and pass 2.
        ssot = build_ssot(
            profile=args.profile,
            cache_mode=args.cache_mode,
            arms=arm_summaries,
            denominators=denominators,
            metrics=metrics,
            checks=checks,
            external_input_hashes=external_hashes,
            publish_gate_status="PUBLISH_GATE_BLOCKED",
        )

        # TB-11: optional offline GCS receipt
        gcs_receipt_sha: str | None = None
        gcs_passed = False
        if args.gcs_receipt is not None:
            gcs_res, gcs_receipt_sha = verify_gcs_receipt(
                args.bundle_dir, args.gcs_receipt, bundle_has_traces=bundle_has_traces
            )
            checks.append(gcs_res)
            gcs_passed = gcs_res.status == "PASS"

        # TB-12: optional report lint
        report_sha: str | None = None
        report_passed = False
        if args.report_md is not None:
            rep_text, report_sha = read_report_markdown(args.report_md)
            lint_res = lint_report_against_ssot(
                rep_text,
                ssot,
                require_run_ids=sorted(r for r in arm_runs.values() if r),
            )
            checks.append(lint_res)
            report_passed = lint_res.status == "PASS"

        # TB-13: optional Gate 3 audit receipt
        audit_summary: dict[str, Any] = {}
        gate3_passed = False
        if args.gate3_audit is not None:
            g3_res, audit_summary = verify_gate3_audit_receipt(
                args.gate3_audit,
                ssot=ssot,
                expected_gcs_receipt_sha256=gcs_receipt_sha,
                expected_report_sha256=report_sha,
            )
            checks.append(g3_res)
            gate3_passed = g3_res.status == "PASS"

        # Determine invoked local checks status (SKIPPED is exit-0 neutral).
        invoked_failures = [c for c in checks if c.status not in ("PASS", "SKIPPED")]
        all_local_pass = not invoked_failures
        publish_ready = (
            all_local_pass
            and args.gcs_receipt is not None
            and gcs_passed
            and args.report_md is not None
            and report_passed
            and args.gate3_audit is not None
            and gate3_passed
        )
        publish_status = (
            "PUBLISH_GATE_READY" if publish_ready else "PUBLISH_GATE_BLOCKED"
        )

        # Finalize SSOT preserving the exact ssot_core_sha256 bound to local+gate results.
        ssot["publish_gate_status"] = publish_status
        ssot["audit"] = audit_summary

        bundle_has_symlinks = (
            args.bundle_dir.is_dir()
            and not args.bundle_dir.is_symlink()
            and bool(scan_tree_for_symlinks_and_specials(args.bundle_dir))
        )
        if args.ssot_out is not None and not bundle_has_symlinks:
            write_ssot_atomic(args.ssot_out, ssot)

        output = {
            "local_verification_status": "PASS" if all_local_pass else "FAIL",
            "publish_gate_status": publish_status,
            "ssot_core_sha256": ssot["ssot_core_sha256"],
            "checks": [c.to_dict() for c in sorted(checks, key=lambda c: c.key)],
        }
        print(json.dumps(output, sort_keys=True, ensure_ascii=True, allow_nan=False))

        if not all_local_pass:
            for c in invoked_failures:
                print(f"FAIL {c.key} ({c.status}): {c.detail}", file=sys.stderr)
            return 1
        if args.gate3_audit is not None and publish_status != "PUBLISH_GATE_READY":
            print("FAIL publish_gate_status is PUBLISH_GATE_BLOCKED", file=sys.stderr)
            return 1
        return 0
    except NonRegularFileError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    except InputFormatError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    except OSError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
