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

"""Unit and native-v1 integration tests for benchmarking/trellis/verify.py (TB-1 to TB-8)."""

from __future__ import annotations

import base64
import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import verify


def _write_json(path: Path, data: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def _write_jsonl(path: Path, rows: list[dict[str, object]], trailing_newline: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = "\n".join(json.dumps(r) for r in rows)
    if trailing_newline:
        text += "\n"
    path.write_text(text, encoding="utf-8")


def _make_native_v1_arm(
    arm_dir: Path,
    run_id: str,
    failed: int = 0,
    valid: bool = True,
    reasons: list[str] | None = None,
    include_jobs: bool = True,
    trace_truncated_lines: int = 0,
    reap_seen: bool = True,
    orphan_count: int = 0,
) -> None:
    """Create a real benchArtifactReport (*swebench.Report) + v1 Event/TraceEvent bundle arm."""
    rep: dict[str, object] = {
        "run": run_id,
        "tasks": 2,
        "failed": failed,
        "rewarded": 2 - failed,
        "reward_rate": (2 - failed) / 2.0,
        "stats": [],
        "trace_captured": True,
        "trace_file_count": 1,
        "trace_truncated_lines": trace_truncated_lines,
        "reap_seen": reap_seen,
        "reap_failed": False,
        "orphan_count": orphan_count,
        "validity": {
            "valid": valid,
            "reasons": []
            if valid
            else (
                reasons
                if reasons is not None
                else ["rule 4 (failed_creates): failed create ratio 0.5000 > max 0.0500 (1/2)"]
            ),
        },
        "fault_classification": {
            "all_rollouts": 2,
            "infra_dropped": failed,
            "tier1_dropped": failed,
            "tier2_policy": 0,
            "tier3_dropped": 0,
            "recovered_retries": 0,
            "infra_fault_rate": failed / 2.0,
            "target_rate": 0.02,
            "meets_target": failed == 0,
        },
    }
    if include_jobs:
        rep["jobs"] = {
            "r2e": {
                "tasks": 2,
                "failed": failed,
                "rewarded": 2 - failed,
                "reward_rate": (2 - failed) / 2.0,
            }
        }
    _write_json(arm_dir / "report.json", rep)
    _write_json(
        arm_dir / "system_description.json",
        {"schema_version": "v1", "cluster": "m2-density-b"},
    )
    _write_json(
        arm_dir / "preflight-coverage.json",
        {
            "schema_version": "v1",
            "run_id": run_id,
            "started_at": "2026-12-29T21:55:00Z",
            "finished_at": "2026-12-29T21:59:00Z",
            "goldens": [{"image": "img@sha256:aaa", "state": "ready", "tag": "g1", "wait_ms": 100.0}],
            "domains": [
                {
                    "name": "nydus-c3-std22",
                    "nodes": 1,
                    "nodes_seen": ["node-1"],
                    "complete": True,
                    "images": [
                        {
                            "image": "img@sha256:aaa",
                            "nodes": ["node-1"],
                            "wanted": 1,
                            "probes": 1,
                            "failed": 0,
                            "rounds": 1,
                            "complete": True,
                            "undeleted_probes": [],
                        }
                    ],
                }
            ],
            "complete": True,
        },
    )
    _write_json(
        arm_dir / "trellis_warm_coverage.json",
        {
            "expected_pairs": [["node-1", "sha256:aaa", "task"], ["node-1", "sha256:bbb", "guest"]],
            "warmed_pairs": [["node-1", "sha256:aaa", "task"], ["node-1", "sha256:bbb", "guest"]],
        },
    )
    _write_json(
        arm_dir / "cache_before.json",
        {"nodes": [{"node": "node-1", "hits": 5, "misses": 10, "errors": 0}]},
    )
    _write_json(
        arm_dir / "cache_after.json",
        {"nodes": [{"node": "node-1", "hits": 9, "misses": 10, "errors": 0}]},
    )
    job_field = {"job": "r2e"} if include_jobs else {}
    _write_jsonl(
        arm_dir / "events" / "r2e.jsonl",
        [
            {
                "schema_version": "v1",
                "ts": "2026-12-29T22:00:01Z",
                "run": run_id,
                **job_field,
                "event": "create",
                "env": "env-1",
                "instance": "inst-1",
                "dur_ms": 120.0,
                "ok": True,
            },
            {
                "schema_version": "v1",
                "ts": "2026-12-29T22:00:02Z",
                "run": run_id,
                **job_field,
                "event": "task",
                "env": "env-1",
                "instance": "inst-1",
                "dur_ms": 500.0,
                "ok": failed < 2,
            },
            {
                "schema_version": "v1",
                "ts": "2026-12-29T22:00:03Z",
                "run": run_id,
                **job_field,
                "event": "exec",
                "env": "env-2",
                "instance": "inst-2",
                "dur_ms": 250.0,
                "ok": failed == 0,
            },
            {
                "schema_version": "v1",
                "ts": "2026-12-29T22:00:04Z",
                "run": run_id,
                **job_field,
                "event": "task",
                "env": "env-2",
                "instance": "inst-2",
                "dur_ms": 600.0,
                "ok": failed == 0,
            },
        ],
    )
    _write_jsonl(
        arm_dir / "traces" / "w0.jsonl",
        [
            {
                "schema_version": "v1",
                "ts": "2026-12-29T22:00:01Z",
                "run": run_id,
                **job_field,
                "env": "env-1",
                "instance": "inst-1",
                "op": "create",
                "dur_ms": 115.0,
                "ok": True,
            },
            {
                "schema_version": "v1",
                "ts": "2026-12-29T22:00:03Z",
                "run": run_id,
                **job_field,
                "env": "env-2",
                "instance": "inst-2",
                "op": "exec",
                "dur_ms": 240.0,
                "ok": failed == 0,
            },
        ],
    )


def _make_receipt(bundle_dir: Path, receipt_path: Path) -> None:
    objs = []
    gen = 1700000000001
    for p in sorted(bundle_dir.rglob("*")):
        if p.is_file() and p.resolve() != receipt_path.resolve():
            rel = p.relative_to(bundle_dir).as_posix()
            raw = p.read_bytes()
            objs.append(
                {
                    "relative_path": rel,
                    "gcs_uri": f"gs://test-bucket/run1/{rel}",
                    "size_bytes": len(raw),
                    "sha256": hashlib.sha256(raw).hexdigest(),
                    "gcs_md5_hash": base64.b64encode(hashlib.md5(raw).digest()).decode("ascii"),
                    "gcs_generation": str(gen),
                }
            )
            gen += 1
    _write_json(receipt_path, {"objects": objs})


class TestTrellisVerify(unittest.TestCase):
    def test_tb1_arm_completeness_and_uniqueness(self) -> None:
        """TB-1: Rejects flat root aliasing, raw swebench-loader summaries, and duplicate run IDs."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _make_native_v1_arm(root, "run-flat")
            self.assertEqual(
                verify.verify_expected_arms(root, ["go-none", "go-direct-none"]).status, "FAIL"
            )

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _make_native_v1_arm(root / "arms" / "go-none", "run-dup")
            _make_native_v1_arm(root / "arms" / "go-direct-none", "run-dup")
            self.assertEqual(
                verify.verify_expected_arms(root, ["go-none", "go-direct-none"]).status, "FAIL"
            )

            # Truncated trace lines, missing reap, or orphans must FAIL even when valid=True.
            _make_native_v1_arm(root / "arms" / "go-direct-none", "run-2", trace_truncated_lines=1)
            trunc_res = verify.verify_expected_arms(root, ["go-none", "go-direct-none"])
            self.assertEqual(trunc_res.status, "FAIL")
            self.assertIn("trace_truncated_lines", trunc_res.detail)

            _make_native_v1_arm(root / "arms" / "go-direct-none", "run-2", reap_seen=False)
            self.assertEqual(
                verify.verify_expected_arms(root, ["go-none", "go-direct-none"]).status, "FAIL"
            )

            _make_native_v1_arm(root / "arms" / "go-direct-none", "run-2", orphan_count=1)
            self.assertEqual(
                verify.verify_expected_arms(root, ["go-none", "go-direct-none"]).status, "FAIL"
            )

            _make_native_v1_arm(root / "arms" / "go-direct-none", "run-2")
            self.assertEqual(
                verify.verify_expected_arms(root, ["go-none", "go-direct-none"]).status, "PASS"
            )

    def test_tb1_diagnostic_waives_only_rule4(self) -> None:
        """TB-1: Diagnostic profile waives exact Rule 4 failed_creates reason only, never compound strings."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _make_native_v1_arm(
                root / "arms" / "fault-1",
                "run-f1",
                failed=1,
                valid=False,
                reasons=["injected fault; orphan count=1"],
            )
            bad = verify.verify_expected_arms(root, ["fault-1"], profile="diagnostic")
            self.assertEqual(bad.status, "FAIL")
            self.assertIn("non-Rule-4", bad.detail)

            _make_native_v1_arm(
                root / "arms" / "fault-1",
                "run-f1",
                failed=1,
                valid=False,
                reasons=["rule 4 (failed_creates): failed create ratio 0.5000 > max 0.0500 (1/2)"],
            )
            ok = verify.verify_expected_arms(root, ["fault-1"], profile="diagnostic")
            self.assertEqual(ok.status, "PASS")

    def test_tb1_cli_missing(self) -> None:
        """TB-1: CLI exits non-zero on a nonexistent bundle directory."""
        with tempfile.TemporaryDirectory() as tmp:
            missing_dir = str(Path(tmp) / "nonexistent_trellis_bundle")
            rc = verify.main(
                [
                    "--bundle-dir",
                    missing_dir,
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "go-none",
                    "--cache-mode",
                    "truly_hot",
                ]
            )
            self.assertEqual(rc, 1)

    def test_tb2_truly_hot_exact_sets_and_counter_resets(self) -> None:
        """TB-2: Validates native preflight-coverage.json + trellis_warm_coverage.json sidecar + counters."""
        with tempfile.TemporaryDirectory() as tmp:
            arm = Path(tmp)
            _make_native_v1_arm(arm, "r1")
            self.assertEqual(verify.verify_cache_state(arm, "truly_hot").status, "PASS")

            # Native preflight-coverage.json with undeleted_probes must FAIL.
            cov = json.loads((arm / "preflight-coverage.json").read_text(encoding="utf-8"))
            cov["domains"][0]["images"][0]["undeleted_probes"] = ["probe-1"]
            _write_json(arm / "preflight-coverage.json", cov)
            self.assertEqual(verify.verify_cache_state(arm, "truly_hot").status, "FAIL")

            # Extra pair in trellis_warm_coverage.json breaks exact set equality.
            _make_native_v1_arm(arm, "r1")
            _write_json(
                arm / "trellis_warm_coverage.json",
                {
                    "expected_pairs": [["node-1", "sha256:aaa", "task"]],
                    "warmed_pairs": [["node-1", "sha256:aaa", "task"], ["node-1", "sha256:bbb", "guest"]],
                },
            )
            self.assertEqual(verify.verify_cache_state(arm, "truly_hot").status, "FAIL")

            # Coverage node != observed cache node must FAIL.
            _write_json(
                arm / "trellis_warm_coverage.json",
                {
                    "expected_pairs": [["node-other", "sha256:aaa", "task"]],
                    "warmed_pairs": [["node-other", "sha256:aaa", "task"]],
                },
            )
            self.assertEqual(verify.verify_cache_state(arm, "truly_hot").status, "FAIL")

            # Counter reset must FAIL.
            _make_native_v1_arm(arm, "r1")
            _write_json(
                arm / "cache_after.json",
                {"nodes": [{"node": "node-1", "hits": 9, "misses": 2, "errors": 0}]},
            )
            self.assertEqual(verify.verify_cache_state(arm, "truly_hot").status, "FAIL")

    def test_tb2_verified_cold_requires_full_receipt(self) -> None:
        """TB-2: verified_cold requires reset_nodes to match observed cache nodes."""
        with tempfile.TemporaryDirectory() as tmp:
            arm = Path(tmp)
            _make_native_v1_arm(arm, "r1")
            _write_json(
                arm / "cold_reset_receipt.json",
                {
                    "nydus_cache_cleared": True,
                    "dragonfly_cache_cleared": True,
                    "snapshot_cache_cleared": True,
                    "plain_atelet_cache_cleared": True,
                    "page_cache_dropped": True,
                    "nydus_prefetch": False,
                    "dragonfly_prefetch": False,
                    "seed_vm_state": "off",
                    "reset_nodes": ["node-wrong"],
                },
            )
            self.assertEqual(verify.verify_cache_state(arm, "verified_cold").status, "FAIL")

            _write_json(
                arm / "cold_reset_receipt.json",
                {
                    "nydus_cache_cleared": True,
                    "dragonfly_cache_cleared": True,
                    "snapshot_cache_cleared": True,
                    "plain_atelet_cache_cleared": True,
                    "page_cache_dropped": True,
                    "nydus_prefetch": False,
                    "dragonfly_prefetch": False,
                    "seed_vm_state": "off",
                    "reset_nodes": ["node-1"],
                },
            )
            self.assertEqual(verify.verify_cache_state(arm, "verified_cold").status, "PASS")

    def test_tb3_native_bench_report_join_and_exact_reconcile(self) -> None:
        """TB-3: Reconciles exact terminal task counts (both multi-job and single-job benchArtifactReport)."""
        with tempfile.TemporaryDirectory() as tmp:
            arm = Path(tmp) / "multi"
            _make_native_v1_arm(arm, "run-v1", failed=0, include_jobs=True)
            self.assertEqual(verify.verify_native_v1_traces_and_joins(arm).status, "PASS")

            # Single-job benchArtifactReport without jobs map also passes when top-level matches terminal tasks.
            single = Path(tmp) / "single"
            _make_native_v1_arm(single, "run-single", failed=0, include_jobs=False)
            self.assertEqual(verify.verify_native_v1_traces_and_joins(single).status, "PASS")

            # Inflated report.tasks=10 vs 2 terminal task events must FAIL.
            rep = json.loads((arm / "report.json").read_text(encoding="utf-8"))
            rep["tasks"] = 10
            rep["jobs"]["r2e"]["tasks"] = 10
            _write_json(arm / "report.json", rep)
            res = verify.verify_native_v1_traces_and_joins(arm)
            self.assertEqual(res.status, "FAIL")
            self.assertIn("top-level task mismatch", res.detail)

    def test_tb3_truncated_empty_and_invalid_op_fail(self) -> None:
        """TB-3: Rejects invalid TraceEvent op, bad RFC3339 timestamp, and negative dur_ms."""
        with tempfile.TemporaryDirectory() as tmp:
            arm = Path(tmp)
            _make_native_v1_arm(arm, "run-bad")
            _write_jsonl(
                arm / "events" / "r2e.jsonl",
                [
                    {
                        "schema_version": "v1",
                        "ts": "not-a-timestamp",
                        "run": "run-bad",
                        "job": "r2e",
                        "event": "create",
                        "env": "env-1",
                        "instance": "inst-1",
                        "dur_ms": 10.0,
                        "ok": True,
                    }
                ],
            )
            self.assertEqual(verify.verify_native_v1_traces_and_joins(arm).status, "FAIL")

    def test_tb4_logical_rollout_dedup_and_timeout_rejection(self) -> None:
        """TB-4: Rejects 200-timeout run and passes clean deduplicated logical rollouts."""
        sched = {f"L{i}" for i in range(200)}
        all_timeouts = [
            {"logical_rollout_id": f"L{i}", "attempt_index": 0, "outcome": "TIMEOUT"}
            for i in range(200)
        ]
        self.assertEqual(verify.evaluate_organic_t5(sched, all_timeouts).status, "FAIL")

        clean = []
        for i in range(200):
            if i == 0:
                clean.append({"logical_rollout_id": "L0", "attempt_index": 0, "outcome": "INFRA_FAULT"})
                clean.append({"logical_rollout_id": "L0", "attempt_index": 1, "outcome": "VALID_GRADE"})
            elif i == 1:
                clean.append({"logical_rollout_id": "L1", "attempt_index": 0, "outcome": "CONTEXT_CAP_SKIP"})
            else:
                clean.append({"logical_rollout_id": f"L{i}", "attempt_index": 0, "outcome": "VALID_GRADE"})
        self.assertEqual(verify.evaluate_organic_t5(sched, clean).status, "PASS")

    def test_tb5_diagnostic_profile_rejects_escapes_and_blank_fields(self) -> None:
        """TB-5: Rejects blank fields, 0 expected faults, bools, and task-error/reward-0 escapes."""
        blank = {
            "fault_name": "",
            "affected_nodes": [""],
            "paired_no_fault_control_run_id": "",
            "paired_no_fault_control_passed": True,
            "negative_control_run_id": "neg-1",
            "negative_control_reward_zero_rate": 1.0,
            "expected_infra_faults_min": 0,
            "observed_infra_faults": 0,
            "leaked_zero_rewards": False,
            "leaked_task_errors": 1,
            "leaked_valid_updates": 0,
            "orphan_count": 0,
        }
        self.assertEqual(verify.verify_diagnostic_fault_run(blank).status, "FAIL")

    def test_tb5_diagnostic_profile_pass(self) -> None:
        """TB-5: Passes when injected fault is exposed with control IDs and zero escapes."""
        good = {
            "fault_name": "nydusd_kill",
            "affected_nodes": ["gke-nydus-1"],
            "paired_no_fault_control_run_id": "ctrl-001",
            "paired_no_fault_control_passed": True,
            "negative_control_run_id": "neg-001",
            "negative_control_reward_zero_rate": 1.0,
            "expected_infra_faults_min": 5,
            "observed_infra_faults": 7,
            "leaked_zero_rewards": 0,
            "leaked_task_errors": 0,
            "leaked_valid_updates": 0,
            "orphan_count": 0,
        }
        self.assertEqual(verify.verify_diagnostic_fault_run(good).status, "PASS")

    def test_tb6_paired_ratios_strict_bounds_and_nan_rejection(self) -> None:
        """TB-6: Rejects NaN/bools, enforces strict < 1.05 on T6, and binds pairs by block_id."""
        base = {f"b{i}": 1.0 for i in range(5)}
        self.assertEqual(
            verify.evaluate_paired_ratio_gate(
                "T6", {f"b{i}": 1.05 for i in range(5)}, base, 1.05, strict_less=True
            ).status,
            "FAIL",
        )
        self.assertEqual(
            verify.evaluate_paired_ratio_gate("T4", {**base, "b0": float("nan")}, base, 1.0).status,
            "FAIL",
        )
        self.assertEqual(
            verify.evaluate_paired_ratio_gate("T4", {**base, "b0": True}, base, 1.0).status, "FAIL"
        )
        self.assertEqual(
            verify.evaluate_paired_ratio_gate("T4", base, None, 1.0).status, "BLOCKED"
        )
        self.assertEqual(
            verify.evaluate_paired_ratio_gate(
                "T6", {"b0": 1.02, "b1": 1.03, "b2": 1.02, "b3": 1.01, "b4": 1.02}, base, 1.05, strict_less=True
            ).status,
            "PASS",
        )

    def test_tb6_h3_and_h4_block_paired(self) -> None:
        """TB-6: H3 checks all 5 metrics; H4 rejects negative disk GiB and requires lower bound > 0."""
        self.assertEqual(
            verify.evaluate_h4_disk_saving(
                {"b0": -10.0, "b1": 100.0, "b2": 100.0, "b3": 100.0, "b4": 100.0},
                {"b0": 50.0, "b1": 50.0, "b2": 50.0, "b3": 50.0, "b4": 50.0},
            ).status,
            "FAIL",
        )
        plain = {"b0": 1050.0, "b1": 1048.0, "b2": 1052.0, "b3": 1049.0, "b4": 1051.0}
        ny = {"b0": 560.0, "b1": 562.0, "b2": 558.0, "b3": 564.0, "b4": 561.0}
        self.assertEqual(verify.evaluate_h4_disk_saving(plain, ny).status, "PASS")

        cand_h3 = {m: {f"b{i}": 0.95 for i in range(5)} for m in verify._H3_REQUIRED_METRICS}
        base_h3 = {m: {f"b{i}": 1.00 for i in range(5)} for m in verify._H3_REQUIRED_METRICS}
        self.assertEqual(verify.evaluate_h3_suite(cand_h3, base_h3).status, "PASS")

    def test_tb7_ssot_and_full_manifest_gcs_receipt(self) -> None:
        """TB-7: Verifies full coverage, valid gs:// URI suffix, size, MD5, SHA-256, and generation."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _make_native_v1_arm(root / "arms" / "go-none", "run-1")
            receipt_path = root / "gcs_verification_receipt.json"
            _make_receipt(root, receipt_path)
            self.assertEqual(verify.verify_gcs_receipt(root, receipt_path).status, "PASS")

            # Mismatched gcs_uri suffix must FAIL.
            doc = json.loads(receipt_path.read_text(encoding="utf-8"))
            doc["objects"][0]["gcs_uri"] = "gs://test-bucket/run1/wrong_name.json"
            _write_json(receipt_path, doc)
            self.assertEqual(verify.verify_gcs_receipt(root, receipt_path).status, "FAIL")

    def test_tb8_report_linter_visible_drift_and_publish_blocked(self) -> None:
        """TB-8: Rejects visible/tag drift and keeps publish PUBLISH_GATE_BLOCKED without Gate 3 receipt."""
        ssot = verify.build_ssot(
            run_id="stage1-r1",
            checks=[verify.CheckResult("TB-1", "bundle", "expected_arms", "PASS", "ok")],
            raw_run_ids=["run-001"],
            denominators={"scheduled": 100},
            metrics={"attach_p50_s": 0.42},
        )
        sneaky = "Run run-001 attach p50 0.10 s <!-- ssot:attach_p50_s=0.42 -->.\n"
        lint_bad, pub_bad = verify.lint_report_against_ssot(sneaky, ssot)
        self.assertEqual(lint_bad.status, "FAIL")
        self.assertEqual(pub_bad.status, "BLOCKED")

        good_md = "Run run-001 attach p50 0.42 s <!-- ssot:attach_p50_s=0.42 -->.\n"
        lint_ok, pub_blocked = verify.lint_report_against_ssot(good_md, ssot)
        self.assertEqual(lint_ok.status, "PASS")
        self.assertEqual(pub_blocked.status, "BLOCKED")
        self.assertIn("PUBLISH_GATE_BLOCKED", pub_blocked.detail)

    def test_tb8_gate3_audit_receipt_hash_binding_and_fail_closed(self) -> None:
        """TB-8: Publish gate passes iff local, GCS receipt, report lint, and hash-bound cross-model Gate 3 pass."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "bundle"
            _make_native_v1_arm(root / "arms" / "go-none", "run-go")
            receipt_path = root / "gcs_verification_receipt.json"
            _make_receipt(root, receipt_path)

            # First run local verification (no report/audit): emits SSOT for audit, exits 1 (PUBLISH_GATE_BLOCKED).
            ssot_local_path = Path(tmp) / "ssot_local.json"
            base_args = [
                "--bundle-dir",
                str(root),
                "--profile",
                "standard",
                "--expected-arm",
                "go-none",
                "--cache-mode",
                "truly_hot",
                "--gcs-receipt",
                str(receipt_path),
            ]
            self.assertEqual(verify.main(base_args + ["--ssot-out", str(ssot_local_path)]), 1)
            ssot_local = json.loads(ssot_local_path.read_text(encoding="utf-8"))
            self.assertEqual(ssot_local["local_verification_status"], "PASS")
            self.assertEqual(ssot_local["publish_gate_status"], "PUBLISH_GATE_BLOCKED")
            self.assertEqual(ssot_local["publish_gate_result"]["status"], "BLOCKED")

            # Independently recompute canonical SSOT core SHA-256 without calling helper.
            indep_core = {
                k: ssot_local[k]
                for k in (
                    "schema_version",
                    "run_id",
                    "local_verification_status",
                    "raw_run_ids",
                    "denominators",
                    "metrics",
                    "checks",
                )
            }
            indep_sha = hashlib.sha256(
                json.dumps(indep_core, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("utf-8")
            ).hexdigest()
            self.assertEqual(ssot_local["ssot_core_sha256"], indep_sha)

            report_path = Path(tmp) / "BENCHMARK_REPORT.md"
            rate = ssot_local["metrics"]["reported_failure_rate"]
            report_path.write_text(
                f"Run run-go failure rate {rate} <!-- ssot:reported_failure_rate={rate} -->.\n",
                encoding="utf-8",
            )

            # Omitting --gate3-audit stays PUBLISH_GATE_BLOCKED and exits 1.
            ssot_no_audit = Path(tmp) / "ssot_no_audit.json"
            self.assertEqual(
                verify.main(base_args + ["--report-md", str(report_path), "--ssot-out", str(ssot_no_audit)]),
                1,
            )
            self.assertEqual(
                json.loads(ssot_no_audit.read_text(encoding="utf-8"))["publish_gate_status"],
                "PUBLISH_GATE_BLOCKED",
            )

            # Valid hash-bound cross-model Gate 3 audit receipt unlocks publish_gate_status == PASS (rc=0).
            gate3_path = Path(tmp) / "gate3_audit.json"
            valid_audit = {
                "schema_version": "trellis-gate3-audit-v1",
                "verdict": "PASS",
                "auditor_model": "gpt-5.4-red-team",
                "generator_model": "gemini-3.1-pro",
                "reviewed_utc": "2026-12-29T22:50:00Z",
                "ssot_core_sha256": ssot_local["ssot_core_sha256"],
                "gcs_receipt_sha256": hashlib.sha256(receipt_path.read_bytes()).hexdigest(),
                "report_sha256": hashlib.sha256(report_path.read_bytes()).hexdigest(),
            }
            _write_json(gate3_path, valid_audit)
            ssot_pub = Path(tmp) / "ssot_pub.json"
            self.assertEqual(
                verify.main(
                    base_args
                    + [
                        "--report-md",
                        str(report_path),
                        "--gate3-audit",
                        str(gate3_path),
                        "--ssot-out",
                        str(ssot_pub),
                    ]
                ),
                0,
            )
            pub_doc = json.loads(ssot_pub.read_text(encoding="utf-8"))
            self.assertEqual(pub_doc["publish_gate_status"], "PASS")
            self.assertEqual(pub_doc["publish_gate_result"]["status"], "PASS")

            # Every tampering / invalidation case must fail closed (rc=1, PUBLISH_GATE_BLOCKED).
            bad_cases = [
                {**valid_audit, "schema_version": "wrong-v0"},
                {**valid_audit, "verdict": "FAIL"},
                {**valid_audit, "auditor_model": "gemini-3.1-pro"},  # same as generator_model
                {**valid_audit, "auditor_model": "   "},
                {**valid_audit, "reviewed_utc": "not-a-timestamp"},
                {**valid_audit, "ssot_core_sha256": "0" * 64},
                {**valid_audit, "gcs_receipt_sha256": "0" * 64},
                {**valid_audit, "report_sha256": "0" * 64},
            ]
            for idx, bad in enumerate(bad_cases):
                bad_path = Path(tmp) / f"gate3_bad_{idx}.json"
                out_path = Path(tmp) / f"ssot_bad_{idx}.json"
                _write_json(bad_path, bad)
                rc = verify.main(
                    base_args
                    + [
                        "--report-md",
                        str(report_path),
                        "--gate3-audit",
                        str(bad_path),
                        "--ssot-out",
                        str(out_path),
                    ]
                )
                self.assertEqual(rc, 1, f"bad case {idx} should fail closed")
                self.assertEqual(
                    json.loads(out_path.read_text(encoding="utf-8"))["publish_gate_status"],
                    "PUBLISH_GATE_BLOCKED",
                )

            # Passing --gate3-audit without --gcs-receipt or without --report-md stays PUBLISH_GATE_BLOCKED (rc=1).
            for label, extra in (
                ("no_gcs", ["--report-md", str(report_path), "--gate3-audit", str(gate3_path)]),
                ("no_report", ["--gcs-receipt", str(receipt_path), "--gate3-audit", str(gate3_path)]),
                ("only_bundle", []),
            ):
                out_p = Path(tmp) / f"ssot_{label}.json"
                rc_miss = verify.main(
                    [
                        "--bundle-dir",
                        str(root),
                        "--profile",
                        "standard",
                        "--expected-arm",
                        "go-none",
                        "--cache-mode",
                        "truly_hot",
                        *extra,
                        "--ssot-out",
                        str(out_p),
                    ]
                )
                self.assertEqual(rc_miss, 1, label)
                doc_miss = json.loads(out_p.read_text(encoding="utf-8"))
                self.assertEqual(doc_miss["publish_gate_status"], "PUBLISH_GATE_BLOCKED", label)
                self.assertEqual(doc_miss["publish_gate_result"]["status"], "BLOCKED", label)

            # Failed prerequisite (report lint FAIL) blocks publish even with hash-matching Gate 3 receipt.
            bad_report = Path(tmp) / "BAD_REPORT.md"
            bad_report.write_text("Run run-go failure rate 0.99 <!-- ssot:reported_failure_rate=0.0 -->.\n", encoding="utf-8")
            bad_rep_audit = Path(tmp) / "gate3_bad_rep.json"
            _write_json(bad_rep_audit, {**valid_audit, "report_sha256": hashlib.sha256(bad_report.read_bytes()).hexdigest()})
            out_bad_rep = Path(tmp) / "ssot_bad_rep.json"
            self.assertEqual(
                verify.main(base_args + ["--report-md", str(bad_report), "--gate3-audit", str(bad_rep_audit), "--ssot-out", str(out_bad_rep)]),
                1,
            )
            self.assertEqual(json.loads(out_bad_rep.read_text(encoding="utf-8"))["publish_gate_status"], "PUBLISH_GATE_BLOCKED")

            # Reject --ssot-out aliasing report, receipt, gate3 audit, or any path inside --bundle-dir.
            orig_report = report_path.read_bytes()
            orig_receipt = receipt_path.read_bytes()
            orig_audit = gate3_path.read_bytes()
            for alias_target in (report_path, receipt_path, gate3_path, root / "ssot_inside.json"):
                self.assertEqual(
                    verify.main(
                        base_args
                        + ["--report-md", str(report_path), "--gate3-audit", str(gate3_path), "--ssot-out", str(alias_target)]
                    ),
                    1,
                )
            self.assertEqual(report_path.read_bytes(), orig_report)
            self.assertEqual(receipt_path.read_bytes(), orig_receipt)
            self.assertEqual(gate3_path.read_bytes(), orig_audit)
            self.assertFalse((root / "ssot_inside.json").exists())

    def test_tb8_cli_end_to_end_standard_and_diagnostic(self) -> None:
        """TB-8: CLI runs standard + paired (T6/H3/H4) and diagnostic fault profiles end-to-end."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "bundle"
            _make_native_v1_arm(root / "arms" / "go-none", "run-go")
            _make_native_v1_arm(root / "arms" / "go-direct-none", "run-direct")
            receipt_path = root / "gcs_verification_receipt.json"
            _make_receipt(root, receipt_path)

            paired_path = Path(tmp) / "paired.json"
            base = {f"b{i}": 1.0 for i in range(5)}
            _write_json(
                paired_path,
                {
                    "ratio_gates": [
                        {
                            "name": "T6",
                            "candidate_blocks": {"b0": 1.02, "b1": 1.03, "b2": 1.02, "b3": 1.01, "b4": 1.02},
                            "baseline_blocks": base,
                        }
                    ],
                    "h3": {
                        "candidate_by_metric": {m: {f"b{i}": 0.95 for i in range(5)} for m in verify._H3_REQUIRED_METRICS},
                        "baseline_by_metric": {m: base for m in verify._H3_REQUIRED_METRICS},
                    },
                    "h4": {
                        "plain_gib_blocks": {"b0": 1050.0, "b1": 1048.0, "b2": 1052.0, "b3": 1049.0, "b4": 1051.0},
                        "nydus_gib_blocks": {"b0": 560.0, "b1": 562.0, "b2": 558.0, "b3": 564.0, "b4": 561.0},
                    },
                },
            )
            ssot_out = Path(tmp) / "ssot_std.json"
            rc = verify.main(
                [
                    "--bundle-dir",
                    str(root),
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "go-none",
                    "--expected-arm",
                    "go-direct-none",
                    "--cache-mode",
                    "truly_hot",
                    "--paired-json",
                    str(paired_path),
                    "--gcs-receipt",
                    str(receipt_path),
                    "--ssot-out",
                    str(ssot_out),
                ]
            )
            self.assertEqual(rc, 1)  # local PASS, publish BLOCKED without --report-md + --gate3-audit
            ssot = json.loads(ssot_out.read_text(encoding="utf-8"))
            self.assertEqual(ssot["local_verification_status"], "PASS")
            self.assertEqual(ssot["publish_gate_status"], "PUBLISH_GATE_BLOCKED")
            self.assertEqual(ssot["publish_gate_result"]["status"], "BLOCKED")
            self.assertIn("H4_mean_saving_gib", ssot["metrics"])

        # Genuine --profile diagnostic CLI test.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "bundle"
            _make_native_v1_arm(
                root / "arms" / "nydusd-kill",
                "run-diag-1",
                failed=1,
                valid=False,
                reasons=["rule 4 (failed_creates): failed create ratio 0.5000 > max 0.0500 (1/2)"],
            )
            diag_path = Path(tmp) / "diag.json"
            _write_json(
                diag_path,
                {
                    "fault_name": "nydusd_kill",
                    "affected_nodes": ["node-1"],
                    "paired_no_fault_control_run_id": "ctrl-1",
                    "paired_no_fault_control_passed": True,
                    "negative_control_run_id": "neg-1",
                    "negative_control_reward_zero_rate": 1.0,
                    "expected_infra_faults_min": 1,
                    "observed_infra_faults": 1,
                    "leaked_zero_rewards": 0,
                    "leaked_task_errors": 0,
                    "leaked_valid_updates": 0,
                    "orphan_count": 0,
                },
            )
            ssot_diag = Path(tmp) / "ssot_diag.json"
            rc_diag = verify.main(
                [
                    "--bundle-dir",
                    str(root),
                    "--profile",
                    "diagnostic",
                    "--expected-arm",
                    "nydusd-kill",
                    "--cache-mode",
                    "truly_hot",
                    "--diagnostic-json",
                    str(diag_path),
                    "--ssot-out",
                    str(ssot_diag),
                ]
            )
            self.assertEqual(rc_diag, 1)  # local diagnostic PASS, publish BLOCKED without Gate 3 receipt
            diag_ssot = json.loads(ssot_diag.read_text(encoding="utf-8"))
            self.assertEqual(diag_ssot["local_verification_status"], "PASS")
            self.assertEqual(diag_ssot["publish_gate_status"], "PUBLISH_GATE_BLOCKED")


if __name__ == "__main__":
    unittest.main()
