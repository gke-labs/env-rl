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

"""Hermetic unit tests for benchmarking/trellis (TB-1..TB-14)."""

from __future__ import annotations

import ast
import contextlib
import importlib
import io
import json
import math
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
verify = importlib.import_module("benchmarking.trellis.verify")


def _write_json(path: Path, obj: Any) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2) + "\n", encoding="utf-8")
    return path


def _write_jsonl(
    path: Path, rows: list[dict[str, Any]], *, trailing_newline: bool = True
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    body = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows)
    if trailing_newline and rows:
        body += "\n"
    path.write_bytes(body.encode("utf-8"))
    return path


def _make_system_description() -> dict[str, Any]:
    return {
        "schema_version": "v1",
        "cluster": "gke-test-cluster",
        "backend": "substrate",
        "access": "direct",
        "max_concurrent_sandboxes_cap": 64,
        "load": {"max_concurrent": 32, "trajectories_per_step": 16},
        "lifecycle_policy": {"mode": "warm_pool"},
    }


def _make_preflight_coverage(nodes: list[str]) -> dict[str, Any]:
    return {
        "schema_version": "v1",
        "run_id": "run-1",
        "started_at": "2026-12-30T00:00:00.123456789Z",
        "finished_at": "2026-12-30T00:01:00.000000000Z",
        "complete": True,
        "goldens": [
            {
                "image": "img@sha256:aaa",
                "state": "ready",
                "wait_ms": 100,
                "error": "prior transient warn",
            }
        ],
        "domains": [
            {
                "name": "rollout",
                "nodes": len(nodes),
                "nodes_seen": list(nodes),
                "complete": True,
                "images": [
                    {
                        "image": "img@sha256:aaa",
                        "wanted": len(nodes),
                        "nodes": list(nodes),
                        "probes": len(nodes),
                        "failed": 0,
                        "rounds": 1,
                        "complete": True,
                        "undeleted_probes": [],
                    }
                ],
            }
        ],
    }


def _make_node_cache_json(
    nodes: list[str], *, hits: int, misses: int, errors: int, bytes_used: int = 1024
) -> dict[str, Any]:
    return {
        "schema_version": "v1",
        "run_id": "run-1",
        "collected_at": "2026-12-30T00:02:00Z",
        "nodes": [
            {
                "node": n,
                "hits": hits,
                "misses": misses,
                "errors": errors,
                "bytes_used": bytes_used,
            }
            for n in nodes
        ],
    }


def _make_prom_cache(
    nodes: list[str],
    *,
    hits: int,
    misses: int,
    errors: int,
    bytes_used: int = 1024,
    start_time: float = 1700000000.0,
) -> str:
    lines: list[str] = []
    for n in nodes:
        lines.append(
            f'ate_imagecache_requests_total{{node="{n}",outcome="hit"}} {hits}'
        )
        lines.append(
            f'ate_imagecache_requests_total{{node="{n}",outcome="miss"}} {misses}'
        )
        lines.append(
            f'ate_imagecache_requests_total{{node="{n}",outcome="error"}} {errors}'
        )
        lines.append(f'ate_imagecache_bytes_used{{node="{n}"}} {bytes_used}')
        lines.append(f'process_start_time_seconds{{node="{n}"}} {start_time}')
    return "\n".join(lines) + "\n"


def _make_arm(
    bundle_dir: Path,
    arm: str,
    *,
    run_id: str,
    cache_mode: str = "truly_hot",
    use_prom: bool = False,
    nodes: list[str] | None = None,
    include_traces: bool = True,
    include_validity: bool = False,
    validity: dict[str, Any] | None = None,
    add_verl_synth: bool = False,
    runs: list[str] | None = None,
) -> Path:
    nodes = nodes or ["n1", "n2"]
    arm_dir = bundle_dir / "arms" / arm
    arm_dir.mkdir(parents=True, exist_ok=True)

    report: dict[str, Any] = {
        "run": run_id,
        "reap_seen": True,
        "tasks": 3 if add_verl_synth else 2,
        "failed": 0,
        "trace_captured": include_traces,
        "jobs": {"r2e": {"tasks": 3 if add_verl_synth else 2}},
    }
    if runs is not None:
        report["runs"] = runs
    if include_validity or validity is not None:
        report["validity"] = (
            validity if validity is not None else {"valid": True, "reasons": []}
        )
    _write_json(arm_dir / "report.json", report)
    _write_json(arm_dir / "system_description.json", _make_system_description())

    if use_prom:
        b_hits, a_hits = (10, 15) if cache_mode == "truly_hot" else (0, 0)
        b_miss, a_miss = (0, 0) if cache_mode == "truly_hot" else (0, 5)
        (arm_dir / "cache_before.prom").write_text(
            _make_prom_cache(nodes, hits=b_hits, misses=b_miss, errors=1),
            encoding="utf-8",
        )
        (arm_dir / "cache_after.prom").write_text(
            _make_prom_cache(nodes, hits=a_hits, misses=a_miss, errors=1),
            encoding="utf-8",
        )
    else:
        b_hits, a_hits = (10, 15) if cache_mode == "truly_hot" else (0, 0)
        b_miss, a_miss = (0, 0) if cache_mode == "truly_hot" else (0, 5)
        b_bytes = 0 if cache_mode == "verified_cold" else 1024
        _write_json(
            arm_dir / "cache_before.json",
            _make_node_cache_json(
                nodes, hits=b_hits, misses=b_miss, errors=1, bytes_used=b_bytes
            ),
        )
        _write_json(
            arm_dir / "cache_after.json",
            _make_node_cache_json(nodes, hits=a_hits, misses=a_miss, errors=1),
        )

    if cache_mode == "truly_hot":
        _write_json(
            arm_dir / "preflight-coverage.json", _make_preflight_coverage(nodes)
        )
        entries = [
            {"node": n, "digest": "sha256:aaa", "role": "rollout"} for n in nodes
        ]
        _write_json(
            arm_dir / "trellis_warm_coverage.json",
            {"expected": entries, "observed": list(entries)},
        )
    elif cache_mode == "verified_cold":
        _write_json(
            arm_dir / "cold_reset_receipt.json",
            {
                "schema_version": "trellis-cold-reset-v1",
                "nodes": list(nodes),
                "reset_completed_at": "2026-12-30T00:00:00Z",
                "verified_empty_bytes": True,
            },
        )

    events = [
        {
            "ts": "2026-12-30T00:02:01.123456789Z",
            "run": run_id,
            "job": "r2e",
            "event": "task",
            "env": f"env-{arm}-1",
            "instance": "inst-1",
            "dur_ms": 120.5,
            "ok": True,
            "source": "cold_start",
        },
        {
            "ts": "2026-12-30T00:02:02.5Z",
            "run": run_id,
            "job": "r2e",
            "event": "task",
            "env": f"env-{arm}-2",
            "instance": "inst-2",
            "dur_ms": 95.0,
            "ok": True,
        },
        {
            "ts": "2026-12-30T00:02:03Z",
            "run": run_id,
            "event": "reap",
            "dur_ms": 5.0,
            "ok": True,
            "orphan_count": 0,
        },
    ]
    _write_jsonl(arm_dir / "events" / "r2e.jsonl", events)
    if add_verl_synth:
        _write_jsonl(
            arm_dir / "events" / "verl.jsonl",
            [
                {
                    "ts": "2026-12-30T00:02:02.9Z",
                    "run": run_id,
                    "job": "r2e",
                    "event": "task",
                    "env": f"env-{arm}-1",
                    "instance": "inst-1",
                    "dur_ms": 10.0,
                    "ok": True,
                }
            ],
        )

    if include_traces:
        traces = [
            {
                "schema_version": "v1",
                "ts": "2026-12-30T00:02:01.2Z",
                "run": run_id,
                "env": f"env-{arm}-1",
                "instance": "inst-1",
                "op": "exec",
                "dur_ms": 12.0,
                "ok": True,
            },
            {
                "schema_version": "v1",
                "ts": "2026-12-30T00:02:02.1Z",
                "run": run_id,
                "env": f"env-{arm}-2",
                "instance": "inst-2",
                "op": "exec",
                "dur_ms": 11.0,
                "ok": True,
            },
        ]
        _write_jsonl(arm_dir / "traces" / "w0.jsonl", traces)

    return arm_dir


def _build_gcs_receipt(
    bundle_dir: Path, *, bucket: str = "test-bucket", prefix: str
) -> dict[str, Any]:
    objs = []
    for root_str, dirs, files in os.walk(bundle_dir, followlinks=False):
        dirs.sort()
        files.sort()
        root_p = Path(root_str)
        for fname in files:
            fpath = root_p / fname
            rel = fpath.relative_to(bundle_dir).as_posix()
            if "/" not in rel and rel.startswith("."):
                continue
            if rel == "gcs_verification_receipt.json":
                continue
            sz, sha, md5 = verify.hash_file_digests(fpath)
            objs.append(
                {
                    "path": rel,
                    "gcs_uri": f"gs://{bucket}/{prefix}/{rel}",
                    "size_bytes": sz,
                    "sha256": sha,
                    "md5_base64": md5,
                    "generation": "1001",
                }
            )
    return {
        "schema_version": verify.GCS_RECEIPT_SCHEMA_VERSION,
        "bucket": bucket,
        "prefix": prefix,
        "objects": objs,
    }


def _run_cli(argv: list[str]) -> tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = verify.main(argv)
    return rc, out.getvalue(), err.getvalue()


class TestTrellisVerify(unittest.TestCase):
    """Acceptance tests for TB-1 through TB-14."""

    def test_tb1_arm_completeness_and_uniqueness(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_arm(root, "arm-a", run_id="run-a")
            _make_arm(root, "arm-b", run_id="run-b")

            # Valid bench report -dest bundle without validity passes.
            res, _ = verify.verify_expected_arms(root, ["arm-a", "arm-b"])
            self.assertEqual(res.status, "PASS", res.detail)

            # Unsafe arm names, duplicates, empty expected-arm, unknown profile fail.
            for bad_arms in (
                [],
                ["arm-a", "arm-a"],
                ["../escape"],
                ["a/b"],
                ["arm\x00x"],
            ):
                r, _ = verify.verify_expected_arms(root, bad_arms)
                self.assertEqual(r.status, "FAIL")
            r_prof, _ = verify.verify_expected_arms(
                root, ["arm-a", "arm-b"], profile="typo"
            )
            self.assertEqual(r_prof.status, "FAIL")

            # Extra unexpected arm directory fails.
            (root / "arms" / "extra").mkdir()
            r_extra, _ = verify.verify_expected_arms(root, ["arm-a", "arm-b"])
            self.assertEqual(r_extra.status, "FAIL")
            (root / "arms" / "extra").rmdir()

            # Duplicate report.run across arms fails; padded run also fails.
            rep_b = json.loads((root / "arms" / "arm-b" / "report.json").read_text())
            rep_b["run"] = "run-a"
            _write_json(root / "arms" / "arm-b" / "report.json", rep_b)
            r_dup, _ = verify.verify_expected_arms(root, ["arm-a", "arm-b"])
            self.assertEqual(r_dup.status, "FAIL")

            rep_b["run"] = " run-b "
            _write_json(root / "arms" / "arm-b" / "report.json", rep_b)
            r_pad, _ = verify.verify_expected_arms(root, ["arm-a", "arm-b"])
            self.assertEqual(r_pad.status, "FAIL")
            rep_b["run"] = "run-b"
            _write_json(root / "arms" / "arm-b" / "report.json", rep_b)

            # Invalid system_description.json (missing cluster / bogus backend) fails.
            bad_sys = _make_system_description()
            del bad_sys["cluster"]
            _write_json(root / "arms" / "arm-a" / "system_description.json", bad_sys)
            r_sys, _ = verify.verify_expected_arms(root, ["arm-a", "arm-b"])
            self.assertEqual(r_sys.status, "FAIL")
            _write_json(
                root / "arms" / "arm-a" / "system_description.json",
                _make_system_description(),
            )

            # Symlinked arm directory fails.
            outside = Path(td) / "outside_arm"
            outside.mkdir()
            (root / "arms" / "arm-link").symlink_to(outside)
            r_sym, _ = verify.verify_expected_arms(root, ["arm-a", "arm-b", "arm-link"])
            self.assertEqual(r_sym.status, "FAIL")

    def test_tb1_cli_fails_on_missing_bundle(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            missing = Path(td) / "does-not-exist"
            rc, out, _ = _run_cli(
                [
                    "--bundle-dir",
                    str(missing),
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "arm-a",
                    "--cache-mode",
                    "truly_hot",
                ]
            )
            self.assertEqual(rc, 1)
            payload = json.loads(out)
            self.assertEqual(payload["local_verification_status"], "FAIL")

    def test_tb2_truly_hot_exact_sets_and_counter_resets(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # Both .prom (with steady cumulative errors=1) and .json pass.
            arm_prom = _make_arm(
                root, "arm-prom", run_id="run-p", cache_mode="truly_hot", use_prom=True
            )
            res = verify.verify_cache_state(
                arm_prom, arm="arm-prom", cache_mode="truly_hot"
            )
            self.assertEqual(res.status, "PASS", res.detail)

            arm_json = _make_arm(
                root, "arm-json", run_id="run-j", cache_mode="truly_hot", use_prom=False
            )
            res_j = verify.verify_cache_state(
                arm_json, arm="arm-json", cache_mode="truly_hot"
            )
            self.assertEqual(res_j.status, "PASS", res_j.detail)

            # Daemon restart via process_start_time_seconds fails.
            (arm_prom / "cache_after.prom").write_text(
                _make_prom_cache(
                    ["n1", "n2"], hits=15, misses=0, errors=1, start_time=1700000999.0
                ),
                encoding="utf-8",
            )
            self.assertEqual(
                verify.verify_cache_state(
                    arm_prom, arm="arm-prom", cache_mode="truly_hot"
                ).status,
                "FAIL",
            )

            # hits_delta == 0 fails truly_hot.
            _write_json(
                arm_json / "cache_after.json",
                _make_node_cache_json(["n1", "n2"], hits=10, misses=0, errors=1),
            )
            self.assertEqual(
                verify.verify_cache_state(
                    arm_json, arm="arm-json", cache_mode="truly_hot"
                ).status,
                "FAIL",
            )

            # misses_delta > 0 fails truly_hot.
            _write_json(
                arm_json / "cache_after.json",
                _make_node_cache_json(["n1", "n2"], hits=15, misses=1, errors=1),
            )
            self.assertEqual(
                verify.verify_cache_state(
                    arm_json, arm="arm-json", cache_mode="truly_hot"
                ).status,
                "FAIL",
            )

            # errors_delta > 0 and counter reset fail.
            _write_json(
                arm_json / "cache_after.json",
                _make_node_cache_json(["n1", "n2"], hits=15, misses=0, errors=2),
            )
            self.assertEqual(
                verify.verify_cache_state(
                    arm_json, arm="arm-json", cache_mode="truly_hot"
                ).status,
                "FAIL",
            )
            _write_json(
                arm_json / "cache_after.json",
                _make_node_cache_json(["n1", "n2"], hits=5, misses=0, errors=1),
            )
            self.assertEqual(
                verify.verify_cache_state(
                    arm_json, arm="arm-json", cache_mode="truly_hot"
                ).status,
                "FAIL",
            )

            # Missing errors field in JSON fails as uncollected.
            no_err = _make_node_cache_json(["n1", "n2"], hits=15, misses=0, errors=1)
            del no_err["nodes"][0]["errors"]
            _write_json(arm_json / "cache_after.json", no_err)
            self.assertEqual(
                verify.verify_cache_state(
                    arm_json, arm="arm-json", cache_mode="truly_hot"
                ).status,
                "FAIL",
            )
            _write_json(
                arm_json / "cache_after.json",
                _make_node_cache_json(["n1", "n2"], hits=15, misses=0, errors=1),
            )

            # Invalid preflight-coverage.json (undeleted_probes=false, complete mismatch) fails.
            bad_pf = _make_preflight_coverage(["n1", "n2"])
            bad_pf["domains"][0]["images"][0]["undeleted_probes"] = False
            _write_json(arm_json / "preflight-coverage.json", bad_pf)
            self.assertEqual(
                verify.verify_cache_state(
                    arm_json, arm="arm-json", cache_mode="truly_hot"
                ).status,
                "FAIL",
            )
            _write_json(
                arm_json / "preflight-coverage.json",
                _make_preflight_coverage(["n1", "n2"]),
            )

            # Warm coverage mismatch fails.
            _write_json(
                arm_json / "trellis_warm_coverage.json",
                {
                    "expected": [
                        {"node": "n1", "digest": "sha256:aaa", "role": "rollout"}
                    ],
                    "observed": [
                        {"node": "n2", "digest": "sha256:bbb", "role": "rollout"}
                    ],
                },
            )
            self.assertEqual(
                verify.verify_cache_state(
                    arm_json, arm="arm-json", cache_mode="truly_hot"
                ).status,
                "FAIL",
            )

    def test_tb3_verified_cold_and_natural_mixed_receipt(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            arm_cold = _make_arm(
                root, "arm-cold", run_id="run-c", cache_mode="verified_cold"
            )
            self.assertEqual(
                verify.verify_cache_state(
                    arm_cold, arm="arm-cold", cache_mode="verified_cold"
                ).status,
                "PASS",
            )

            # hits_delta > 0 fails verified_cold.
            _write_json(
                arm_cold / "cache_after.json",
                _make_node_cache_json(["n1", "n2"], hits=2, misses=5, errors=1),
            )
            self.assertEqual(
                verify.verify_cache_state(
                    arm_cold, arm="arm-cold", cache_mode="verified_cold"
                ).status,
                "FAIL",
            )
            _write_json(
                arm_cold / "cache_after.json",
                _make_node_cache_json(["n1", "n2"], hits=0, misses=5, errors=1),
            )

            # Presence of preflight-coverage.json fails verified_cold.
            _write_json(
                arm_cold / "preflight-coverage.json",
                _make_preflight_coverage(["n1", "n2"]),
            )
            self.assertEqual(
                verify.verify_cache_state(
                    arm_cold, arm="arm-cold", cache_mode="verified_cold"
                ).status,
                "FAIL",
            )
            (arm_cold / "preflight-coverage.json").unlink()

            # natural_mixed passes with monotonic counters and zero error delta via CLI.
            rc, out, _ = _run_cli(
                [
                    "--bundle-dir",
                    str(root),
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "arm-cold",
                    "--cache-mode",
                    "natural_mixed",
                ]
            )
            self.assertEqual(rc, 0, out)

    def test_tb4_v1_schema_parity_and_truncated_trace_rejection(self) -> None:
        # Parity check against internal/benchmarking/schema/trace.go:ValidTraceOps.
        trace_go = (
            REPO_ROOT / "internal" / "benchmarking" / "schema" / "trace.go"
        ).read_text(encoding="utf-8")
        m = re.search(
            r"var ValidTraceOps = map\[string\]bool\{(.*?)\}", trace_go, re.DOTALL
        )
        self.assertIsNotNone(m)
        go_ops = set(re.findall(r'"([a-z_]+)":\s*true', m.group(1)))
        self.assertEqual(verify.VALID_TRACE_OPS, go_ops)

        # RFC3339Nano 1/8/9 fractional digits pass; 5 non-RFC3339 forms fail.
        for good_ts in (
            "2026-10-22T01:23:23.9Z",
            "2026-10-22T01:23:23.60247828Z",
            "2026-10-22T01:23:23.905820625Z",
        ):
            self.assertTrue(verify.is_rfc3339(good_ts), good_ts)
        for bad_ts in (
            "20261229T22Z",
            "2026-W01-1T00:00Z",
            "2026-12-29T22:00Z",
            "2026-12-29T22:00:00,5Z",
            "2026-12-29T22:00:00+00:00:30",
        ):
            self.assertFalse(verify.is_rfc3339(bad_ts), bad_ts)

        # Strict JSON rejects duplicate keys and NaN; JSONL preserves raw U+0085.
        with self.assertRaises(verify.InputFormatError):
            verify.strict_json_loads('{"a": 1, "a": 2}')
        with self.assertRaises(verify.InputFormatError):
            verify.strict_json_loads('{"a": NaN}')

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # Untraced Go arm allowed to have empty traces.
            go_arm = _make_arm(root, "go-none", run_id="run-go", include_traces=False)
            rep = json.loads((go_arm / "report.json").read_text())
            s_res, r_res, _ = verify.verify_events_and_traces(
                go_arm,
                arm="go-none",
                report=rep,
                allowed_runs={"run-go"},
                trace_captured=False,
            )
            self.assertEqual(s_res.status, "PASS", s_res.detail)
            self.assertEqual(r_res.status, "PASS", r_res.detail)

            # Nested trace path (traces/r2e/w0.jsonl), extended rawTraceRecord, raw U+0085 in err.
            py_arm = _make_arm(root, "py-arm", run_id="run-py", include_traces=False)
            _write_jsonl(
                py_arm / "traces" / "r2e" / "w0.jsonl",
                [
                    {
                        "schema_version": "v1",
                        "ts": "2026-12-30T00:02:01.2Z",
                        "run": "run-py",
                        "env": "env-py-arm-1",
                        "instance": "inst-1",
                        "op": "grade",
                        "worker": "w0",
                        "dur_ms": 12.0,
                        "ok": True,
                        "err": "line\u0085kept",
                    },
                    {
                        "schema_version": "v1",
                        "ts": "2026-12-30T00:02:02.2Z",
                        "run": "run-py",
                        "env": "env-py-arm-2",
                        "instance": "inst-2",
                        "op": "exec",
                        "dur_ms": 5.0,
                        "ok": True,
                    },
                ],
            )
            rep_py = json.loads((py_arm / "report.json").read_text())
            s2, r2, _ = verify.verify_events_and_traces(
                py_arm,
                arm="py-arm",
                report=rep_py,
                allowed_runs={"run-py"},
                trace_captured=True,
            )
            self.assertEqual(s2.status, "PASS", s2.detail)
            self.assertEqual(r2.status, "PASS", r2.detail)

            # Truncated JSONL (missing trailing newline) fails.
            _write_jsonl(
                py_arm / "traces" / "r2e" / "w0.jsonl",
                [
                    {
                        "schema_version": "v1",
                        "ts": "2026-12-30T00:02:01.2Z",
                        "run": "run-py",
                        "env": "env-py-arm-1",
                        "op": "exec",
                        "dur_ms": 1.0,
                        "ok": True,
                    }
                ],
                trailing_newline=False,
            )
            s_trunc, _, _ = verify.verify_events_and_traces(
                py_arm,
                arm="py-arm",
                report=rep_py,
                allowed_runs={"run-py"},
                trace_captured=True,
            )
            self.assertEqual(s_trunc.status, "FAIL")

            # Invalid op / non-string op / non-UTF-8 fail cleanly without crashing.
            _write_jsonl(
                py_arm / "traces" / "r2e" / "w0.jsonl",
                [
                    {
                        "schema_version": "v1",
                        "ts": "2026-12-30T00:02:01.2Z",
                        "run": "run-py",
                        "env": "env-py-arm-1",
                        "op": [],
                        "dur_ms": 1.0,
                        "ok": True,
                    }
                ],
            )
            s_op, _, _ = verify.verify_events_and_traces(
                py_arm,
                arm="py-arm",
                report=rep_py,
                allowed_runs={"run-py"},
                trace_captured=True,
            )
            self.assertEqual(s_op.status, "FAIL")

            (py_arm / "traces" / "r2e" / "w0.jsonl").write_bytes(b"\xff\xfe\n")
            with self.assertRaises(verify.InputFormatError) as cm_utf8:
                verify.verify_events_and_traces(
                    py_arm,
                    arm="py-arm",
                    report=rep_py,
                    allowed_runs={"run-py"},
                    trace_captured=True,
                )
            self.assertIn("w0.jsonl:1", str(cm_utf8.exception))

            # FIFO and directory named *.jsonl fail cleanly without hanging.
            (py_arm / "traces" / "r2e" / "w0.jsonl").unlink()
            (py_arm / "traces" / "r2e" / "dir.jsonl").mkdir()
            s_dir, _, _ = verify.verify_events_and_traces(
                py_arm,
                arm="py-arm",
                report=rep_py,
                allowed_runs={"run-py"},
                trace_captured=True,
            )
            self.assertEqual(s_dir.status, "FAIL")
            (py_arm / "traces" / "r2e" / "dir.jsonl").rmdir()
            fifo = py_arm / "traces" / "r2e" / "fifo.jsonl"
            os.mkfifo(fifo)
            s_fifo, _, _ = verify.verify_events_and_traces(
                py_arm,
                arm="py-arm",
                report=rep_py,
                allowed_runs={"run-py"},
                trace_captured=True,
            )
            self.assertEqual(s_fifo.status, "FAIL")

    def test_tb5_event_trace_join_and_report_reconciliation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # Synthesized events/verl.jsonl counted in raw reconciliation (3) but excluded from logical (2).
            arm_dir = _make_arm(
                root,
                "py-arm",
                run_id="bkl-a1-r2e",
                runs=["bkl-a1-r2e", "bkl-a1-swe"],
                add_verl_synth=True,
            )
            # Reap event using shared shard prefix bkl-a1 passes.
            _write_jsonl(
                arm_dir / "events" / "reap.jsonl",
                [
                    {
                        "ts": "2026-12-30T00:02:05Z",
                        "run": "bkl-a1",
                        "event": "reap",
                        "dur_ms": 2.0,
                        "ok": True,
                        "orphan_count": 0,
                    },
                    {
                        "ts": "2026-12-30T00:02:05.5Z",
                        "run": "bkl-a1",
                        "event": "delete",
                        "env": "env-py-arm-1",
                        "dur_ms": 1.0,
                        "ok": True,
                    },
                ],
            )
            rep = json.loads((arm_dir / "report.json").read_text())
            s_res, r_res, summ = verify.verify_events_and_traces(
                arm_dir,
                arm="py-arm",
                report=rep,
                allowed_runs={"bkl-a1-r2e", "bkl-a1-swe"},
                trace_captured=True,
            )
            self.assertEqual(s_res.status, "PASS", s_res.detail)
            self.assertEqual(r_res.status, "PASS", r_res.detail)
            self.assertEqual(summ["raw_tasks"], 3)
            self.assertEqual(summ["logical_tasks"], 2)

            # Contradicting reap event fails reconciliation.
            _write_jsonl(
                arm_dir / "events" / "reap.jsonl",
                [
                    {
                        "ts": "2026-12-30T00:02:05Z",
                        "run": "bkl-a1",
                        "event": "reap",
                        "dur_ms": 2.0,
                        "ok": False,
                        "orphan_count": 3,
                    }
                ],
            )
            _, r_reap, _ = verify.verify_events_and_traces(
                arm_dir,
                arm="py-arm",
                report=rep,
                allowed_runs={"bkl-a1-r2e", "bkl-a1-swe"},
                trace_captured=True,
            )
            self.assertEqual(r_reap.status, "FAIL")

            # Missing report.jobs when task events carry job fails.
            rep_no_jobs = dict(rep)
            del rep_no_jobs["jobs"]
            _, r_jobs, _ = verify.verify_events_and_traces(
                arm_dir,
                arm="py-arm",
                report=rep_no_jobs,
                allowed_runs={"bkl-a1-r2e", "bkl-a1-swe"},
                trace_captured=True,
            )
            self.assertEqual(r_jobs.status, "FAIL")

            # Missing trace for terminal task fails join.
            _write_jsonl(
                arm_dir / "traces" / "w0.jsonl",
                [
                    {
                        "schema_version": "v1",
                        "ts": "2026-12-30T00:02:01.2Z",
                        "run": "bkl-a1-r2e",
                        "env": "env-py-arm-1",
                        "instance": "inst-1",
                        "op": "exec",
                        "dur_ms": 12.0,
                        "ok": True,
                    }
                ],
            )
            _, r_join, _ = verify.verify_events_and_traces(
                arm_dir,
                arm="py-arm",
                report=rep,
                allowed_runs={"bkl-a1-r2e", "bkl-a1-swe"},
                trace_captured=True,
            )
            self.assertEqual(r_join.status, "FAIL")

    def test_tb6_logical_rollout_dedup_and_wilson_bound(self) -> None:
        # 200 valid rollouts (including one recovered from infra_fault and one cancel/policy_timeout) -> PASS.
        sched = {f"r{i}" for i in range(200)}
        attempts: list[dict[str, Any]] = [
            {"rollout_id": "r0", "retry_index": 0, "outcome": "infra_fault"},
            {"rollout_id": "r0", "retry_index": 1, "outcome": "valid_grade"},
            {"rollout_id": "r1", "retry_index": 0, "outcome": "policy_timeout"},
            {"rollout_id": "r2", "retry_index": 0, "outcome": "cancel"},
        ] + [
            {"rollout_id": f"r{i}", "retry_index": 0, "outcome": "valid_grade"}
            for i in range(3, 200)
        ]
        res = verify.evaluate_organic_t5(sched, attempts)
        self.assertEqual(res.status, "PASS", res.detail)
        self.assertEqual(res.metrics["infra_faults_k"], 0)

        # context_cap_skip excluded from denominator (1 valid + 1 infra_fault + 498 skips -> n=2, rate=0.5 -> FAIL).
        sched_skip = {f"s{i}" for i in range(500)}
        att_skip = (
            [{"rollout_id": "s0", "retry_index": 0, "outcome": "valid_grade"}]
            + [{"rollout_id": "s1", "retry_index": 0, "outcome": "infra_fault"}]
            + [
                {"rollout_id": f"s{i}", "retry_index": 0, "outcome": "context_cap_skip"}
                for i in range(2, 500)
            ]
        )
        r_skip = verify.evaluate_organic_t5(sched_skip, att_skip)
        self.assertEqual(r_skip.status, "FAIL")
        self.assertEqual(r_skip.metrics["eligible_rollouts"], 2)

        # INCONCLUSIVE when point rate < 0.02 but Wilson upper >= 0.02 (0/50 -> upper ~0.051).
        sched_small = {f"k{i}" for i in range(50)}
        att_small = [
            {"rollout_id": f"k{i}", "retry_index": 0, "outcome": "valid_grade"}
            for i in range(50)
        ]
        self.assertEqual(
            verify.evaluate_organic_t5(sched_small, att_small).status, "INCONCLUSIVE"
        )

        # valid_grades == 0 fails.
        att_to = [
            {"rollout_id": f"k{i}", "retry_index": 0, "outcome": "policy_timeout"}
            for i in range(50)
        ]
        self.assertEqual(verify.evaluate_organic_t5(sched_small, att_to).status, "FAIL")

        # NaN max_rate, bad prior attempt outcome, non-contiguous retry_index, list scheduled_ids all fail.
        self.assertEqual(
            verify.evaluate_organic_t5(sched, attempts, max_rate=float("nan")).status,
            "FAIL",
        )
        self.assertEqual(
            verify.evaluate_organic_t5(list(sched), attempts).status, "FAIL"
        )  # type: ignore[arg-type]
        bad_prior = [
            {"rollout_id": "r0", "retry_index": 0, "outcome": "BOGUS"},
            {"rollout_id": "r0", "retry_index": 1, "outcome": "valid_grade"},
        ]
        self.assertEqual(verify.evaluate_organic_t5({"r0"}, bad_prior).status, "FAIL")
        non_contig = [
            {"rollout_id": "r0", "retry_index": 0, "outcome": "infra_fault"},
            {"rollout_id": "r0", "retry_index": 2, "outcome": "valid_grade"},
        ]
        self.assertEqual(verify.evaluate_organic_t5({"r0"}, non_contig).status, "FAIL")

    def test_tb7_diagnostic_profile_waiver_and_leak_checks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # Fault arm with exact Rule 4 failed_creates reason is waived in diagnostic, rejected in standard.
            r4_reason = (
                "rule 4 (failed_creates): failed create ratio 0.2500 > max 0.0500 (1/4)"
            )
            _make_arm(
                root,
                "fault-arm",
                run_id="run-fault",
                validity={"valid": False, "reasons": [r4_reason]},
            )
            _make_arm(
                root,
                "ctrl-arm",
                run_id="run-ctrl",
                validity={"valid": True, "reasons": []},
            )

            # Standard rejects Rule 4 invalidity.
            res_std, _ = verify.verify_expected_arms(
                root, ["fault-arm", "ctrl-arm"], profile="standard"
            )
            self.assertEqual(res_std.status, "FAIL")
            # Diagnostic waives ONLY exact Rule 4 reason.
            res_diag, _ = verify.verify_expected_arms(
                root, ["fault-arm", "ctrl-arm"], profile="diagnostic"
            )
            self.assertEqual(res_diag.status, "PASS", res_diag.detail)

            # Non-Rule-4 reason still fails diagnostic.
            rep_f = json.loads(
                (root / "arms" / "fault-arm" / "report.json").read_text()
            )
            rep_f["validity"]["reasons"].append("rule 1 (cache): unexpected miss")
            _write_json(root / "arms" / "fault-arm" / "report.json", rep_f)
            res_diag_bad, _ = verify.verify_expected_arms(
                root, ["fault-arm", "ctrl-arm"], profile="diagnostic"
            )
            self.assertEqual(res_diag_bad.status, "FAIL")
            rep_f["validity"]["reasons"] = [r4_reason]
            rep_f["failed"] = 2
            rep_f["fault_classification"] = {
                "all_rollouts": 2,
                "infra_dropped": 2,
                "tier1_dropped": 1,
                "tier2_policy": 0,
                "tier3_dropped": 1,
                "recovered_retries": 0,
                "infra_fault_rate": 1.0,
                "target_rate": 0.02,
                "meets_target": False,
            }
            _write_json(root / "arms" / "fault-arm" / "report.json", rep_f)
            # Mark both fault-arm task events as ok=False so raw_failed == 2 reconciles with fault_classification.
            fault_ev_path = root / "arms" / "fault-arm" / "events" / "r2e.jsonl"
            fault_rows = [
                json.loads(line)
                for line in fault_ev_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            for row in fault_rows:
                if row.get("event") == "task":
                    row["ok"] = False
            _write_jsonl(fault_ev_path, fault_rows)
            rep_c = json.loads((root / "arms" / "ctrl-arm" / "report.json").read_text())
            rep_c["fault_classification"] = {
                "all_rollouts": 2,
                "infra_dropped": 0,
                "tier1_dropped": 0,
                "tier2_policy": 0,
                "tier3_dropped": 0,
                "recovered_retries": 0,
                "infra_fault_rate": 0.0,
                "target_rate": 0.02,
                "meets_target": True,
            }
            _write_json(root / "arms" / "ctrl-arm" / "report.json", rep_c)

            good_diag = {
                "fault_name": "node-kill",
                "target_nodes": ["n1"],
                "expected_infra_faults_min": 1,
                "observed_infra_faults": 2,
                "leaked_reward_zero": 0,
                "leaked_task_errors": 0,
                "leaked_valid_updates": 0,
                "orphan_count": 0,
                "control_run_ids": ["run-ctrl"],
            }
            diag_path = _write_json(Path(td) / "diag.json", good_diag)

            # CLI passes in diagnostic and rejects --diagnostic-json in standard.
            rc_ok, out_ok, _ = _run_cli(
                [
                    "--bundle-dir",
                    str(root),
                    "--profile",
                    "diagnostic",
                    "--expected-arm",
                    "fault-arm",
                    "--expected-arm",
                    "ctrl-arm",
                    "--cache-mode",
                    "truly_hot",
                    "--diagnostic-json",
                    str(diag_path),
                ]
            )
            self.assertEqual(rc_ok, 0, out_ok)

            rc_std, _, _ = _run_cli(
                [
                    "--bundle-dir",
                    str(root),
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "ctrl-arm",
                    "--cache-mode",
                    "truly_hot",
                    "--diagnostic-json",
                    str(diag_path),
                ]
            )
            self.assertEqual(rc_std, 2)

            # Combined failures (blank fault_name + leaked_reward_zero) report both without hiding leaks.
            bad_diag = dict(
                good_diag,
                fault_name="",
                leaked_reward_zero=1,
                target_nodes=["n1", "n1"],
            )
            r_comb = verify.evaluate_diagnostic_profile(
                bad_diag,
                arm_runs={"fault-arm": "run-fault", "ctrl-arm": "run-ctrl"},
                arm_orphans={"fault-arm": 0, "ctrl-arm": 0},
                arm_passing={"fault-arm": True, "ctrl-arm": True},
            )
            self.assertEqual(r_comb.status, "FAIL")
            self.assertIn("leaked_reward_zero", r_comb.detail)
            self.assertIn("duplicate target_nodes", r_comb.detail)

            # Self-control (listing all arms as controls) fails.
            self_ctrl = dict(good_diag, control_run_ids=["run-ctrl", "run-fault"])
            self.assertEqual(
                verify.evaluate_diagnostic_profile(
                    self_ctrl,
                    arm_runs={"fault-arm": "run-fault", "ctrl-arm": "run-ctrl"},
                    arm_orphans={"fault-arm": 0, "ctrl-arm": 0},
                    arm_passing={"fault-arm": True, "ctrl-arm": True},
                ).status,
                "FAIL",
            )

    def test_tb8_paired_ratio_gates_t4_t6_h3(self) -> None:
        # Exact Student-t critical value checks across df=1, 4, 31, 100.
        self.assertAlmostEqual(
            verify.t_crit_95_one_sided(1), 6.313751514675026, places=10
        )
        self.assertAlmostEqual(
            verify.t_crit_95_one_sided(4), 2.131846786326649, places=10
        )
        self.assertAlmostEqual(
            verify.t_crit_95_one_sided(31), 1.695518782545868, places=10
        )
        self.assertAlmostEqual(
            verify.t_crit_95_one_sided(100), 1.660234326085455, places=10
        )

        blocks = {f"b{i}": 10.0 for i in range(5)}
        faster = {f"b{i}": 9.0 for i in range(5)}
        slower = {f"b{i}": 12.0 for i in range(5)}

        # T4 <= 1.00, T6 < 1.05, H3 all 5 metrics <= 1.00.
        paired_ok = {
            "T4": {"candidate": faster, "baseline": blocks},
            "T6": {"candidate": blocks, "baseline": blocks},
            "H3": {
                "candidate": {m: faster for m in verify.H3_REQUIRED_METRICS},
                "baseline": {m: blocks for m in verify.H3_REQUIRED_METRICS},
            },
        }
        checks, metrics = verify.evaluate_paired_file(paired_ok)
        self.assertTrue(all(c.status in ("PASS", "SKIPPED") for c in checks), checks)
        for m in verify.H3_REQUIRED_METRICS:
            self.assertIn(f"h3_{m}_ratio", metrics)
            self.assertIn(f"h3_{m}_ratio_upper_95", metrics)
        self.assertIn("t4_ratio_upper_95", metrics)

        # Custom override / unknown key is BLOCKED.
        bad_override = {
            "T4": {"candidate": faster, "baseline": blocks, "max_ratio": 99.0}
        }
        c_ov, _ = verify.evaluate_paired_file(bad_override)
        self.assertEqual(c_ov[0].status, "BLOCKED")

        # Extreme values (1e-300 / 1e300), NaN, Inf, <=0, n < 5, and H3 cross-metric mismatch.
        self.assertEqual(
            verify.evaluate_paired_ratio_gate(
                "T4",
                {f"b{i}": 1e-300 for i in range(5)},
                {f"b{i}": 1e300 for i in range(5)},
                max_ratio=1.0,
            ).status,
            "PASS",
        )
        self.assertEqual(
            verify.evaluate_paired_ratio_gate(
                "T4", {"b0": 0.0}, {"b0": 1.0}, max_ratio=1.0
            ).status,
            "BLOCKED",
        )
        self.assertEqual(
            verify.evaluate_paired_ratio_gate(
                "T4",
                {f"b{i}": 9.0 for i in range(4)},
                {f"b{i}": 10.0 for i in range(4)},
                max_ratio=1.0,
            ).status,
            "INCONCLUSIVE",
        )
        self.assertEqual(
            verify.evaluate_paired_ratio_gate(
                "T4", slower, blocks, max_ratio=1.0
            ).status,
            "FAIL",
        )
        h3_mismatch_cand = {m: faster for m in verify.H3_REQUIRED_METRICS}
        h3_mismatch_cand["wall_clock"] = {f"x{i}": 9.0 for i in range(5)}
        h3_mismatch_base = {m: blocks for m in verify.H3_REQUIRED_METRICS}
        h3_mismatch_base["wall_clock"] = {f"x{i}": 10.0 for i in range(5)}
        agg_mm, _ = verify.evaluate_h3_suite(h3_mismatch_cand, h3_mismatch_base)
        self.assertEqual(agg_mm.status, "BLOCKED")

    def test_tb9_paired_h4_disk_savings_gate(self) -> None:
        # Allows 0.0 GiB candidate; positive saving -> PASS.
        cand = {f"b{i}": 0.0 for i in range(5)}
        base = {f"b{i}": 4.5 for i in range(5)}
        res = verify.evaluate_h4_disk_savings(cand, base)
        self.assertEqual(res.status, "PASS", res.detail)
        self.assertAlmostEqual(res.metrics["mean_saving_gib"], 4.5)

        # Negative input -> BLOCKED; non-positive saving -> FAIL; noisy positive -> INCONCLUSIVE.
        self.assertEqual(
            verify.evaluate_h4_disk_savings({"b0": -1.0}, {"b0": 1.0}).status, "BLOCKED"
        )
        self.assertEqual(verify.evaluate_h4_disk_savings(base, cand).status, "FAIL")
        noisy_cand = {"b0": 1.0, "b1": 1.0, "b2": 1.0, "b3": 1.0, "b4": 10.0}
        noisy_base = {"b0": 3.0, "b1": 3.0, "b2": 3.0, "b3": 3.0, "b4": 3.0}
        self.assertEqual(
            verify.evaluate_h4_disk_savings(noisy_cand, noisy_base).status,
            "INCONCLUSIVE",
        )

    def test_tb10_deterministic_ssot_and_output_aliasing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "bundle"
            _make_arm(root, "arm-b", run_id="run-b")
            _make_arm(root, "arm-a", run_id="run-a")
            ssot1 = Path(td) / "ssot1.json"
            ssot2 = Path(td) / "ssot2.json"

            # Swapped --expected-arm order yields identical ssot_core_sha256.
            rc1, out1, _ = _run_cli(
                [
                    "--bundle-dir",
                    str(root),
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "arm-b",
                    "--expected-arm",
                    "arm-a",
                    "--cache-mode",
                    "truly_hot",
                    "--ssot-out",
                    str(ssot1),
                ]
            )
            rc2, out2, _ = _run_cli(
                [
                    "--bundle-dir",
                    str(root),
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "arm-a",
                    "--expected-arm",
                    "arm-b",
                    "--cache-mode",
                    "truly_hot",
                    "--ssot-out",
                    str(ssot2),
                ]
            )
            self.assertEqual(rc1, 0, out1)
            self.assertEqual(rc2, 0, out2)
            self.assertEqual(
                json.loads(out1)["ssot_core_sha256"],
                json.loads(out2)["ssot_core_sha256"],
            )
            self.assertEqual(ssot1.read_bytes(), ssot2.read_bytes())

            # --ssot-out inside --bundle-dir or hardlinked to bundle evidence is rejected (exit 2).
            rc_in, _, _ = _run_cli(
                [
                    "--bundle-dir",
                    str(root),
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "arm-a",
                    "--expected-arm",
                    "arm-b",
                    "--cache-mode",
                    "truly_hot",
                    "--ssot-out",
                    str(root / "ssot.json"),
                ]
            )
            self.assertEqual(rc_in, 2)

            hardlink_out = Path(td) / "hardlink_report.json"
            os.link(root / "arms" / "arm-a" / "report.json", hardlink_out)
            rc_hl, _, _ = _run_cli(
                [
                    "--bundle-dir",
                    str(root),
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "arm-a",
                    "--expected-arm",
                    "arm-b",
                    "--cache-mode",
                    "truly_hot",
                    "--ssot-out",
                    str(hardlink_out),
                ]
            )
            self.assertEqual(rc_hl, 2)

    def test_tb11_offline_gcs_receipt_and_path_security(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_arm(root, "py-arm", run_id="run-py")
            # Valid filename starting with '..' (..foo) and top-level dotfile (.ignore).
            (root / "arms" / "py-arm" / "..foo").write_text("ok\n", encoding="utf-8")
            (root / ".topdot").write_text("ignored\n", encoding="utf-8")

            prefix = "2026-12-30_qwen3.5-35b_r2e-gym_trellis_traced"
            receipt = _build_gcs_receipt(root, prefix=prefix)
            receipt_path = _write_json(root / "gcs_verification_receipt.json", receipt)

            res, sha = verify.verify_gcs_receipt(
                root, receipt_path, bundle_has_traces=True
            )
            self.assertEqual(res.status, "PASS", res.detail)
            self.assertTrue(sha and len(sha) == 64)

            # _traced mismatch fails.
            res_nt, _ = verify.verify_gcs_receipt(
                root, receipt_path, bundle_has_traces=False
            )
            self.assertEqual(res_nt.status, "FAIL")

            # Tampered sha256 fails.
            bad_sha = json.loads(receipt_path.read_text())
            bad_sha["objects"][0]["sha256"] = "0" * 64
            bad_sha_p = _write_json(root / "bad_sha.json", bad_sha)
            self.assertEqual(
                verify.verify_gcs_receipt(root, bad_sha_p, bundle_has_traces=True)[
                    0
                ].status,
                "FAIL",
            )

            # Mixed bucket / unsafe URI prefix fails.
            bad_uri = json.loads(receipt_path.read_text())
            bad_uri["objects"][0]["gcs_uri"] = "gs://other-bucket/x/../y/file"
            bad_uri_p = _write_json(root / "bad_uri.json", bad_uri)
            self.assertEqual(
                verify.verify_gcs_receipt(root, bad_uri_p, bundle_has_traces=True)[
                    0
                ].status,
                "FAIL",
            )

            # Uncovered file fails.
            (root / "arms" / "py-arm" / "extra.txt").write_text(
                "uncovered", encoding="utf-8"
            )
            self.assertEqual(
                verify.verify_gcs_receipt(root, receipt_path, bundle_has_traces=True)[
                    0
                ].status,
                "FAIL",
            )

    def test_tb12_report_linter_visible_drift_and_percent_scaling(self) -> None:
        ssot = {
            "metrics": {
                "t5_infra_fault_rate": 0.015,
                "t4_ratio": 1050.0,
                "tiny_rate": 1e-5,
            }
        }
        good_md = (
            "# Report\n\n"
            "Run: run-1\n"
            "- T5 rate: **1.5%** <!-- ssot:t5_infra_fault_rate=0.015 -->\n"
            "- T4 ratio: `1,050.0` <!-- ssot:t4_ratio=1050.0 -->\n"
            "- Tiny: 1e-05 <!-- ssot:tiny_rate=1e-05 -->\n"
            "```markdown\n"
            "999.0 <!-- ssot:t4_ratio=999.0 -->\n"
            "```\n"
        )
        res = verify.lint_report_against_ssot(good_md, ssot, require_run_ids=["run-1"])
        self.assertEqual(res.status, "PASS", res.detail)

        # Empty report fails.
        self.assertEqual(verify.lint_report_against_ssot("   ", ssot).status, "FAIL")

        # Hidden comment bypass, display:none, tail-match 1,000.42, HTML entity, unicode minus,
        # substring run-10, and visible drift all fail.
        for bad_md in (
            "run-10 <!-- 0.015 <!-- ssot:t5_infra_fault_rate=0.015 -->",
            '<div style="display:none">1.5% <!-- ssot:t5_infra_fault_rate=0.015 --></div>',
            "1,000.015 <!-- ssot:t5_infra_fault_rate=0.015 -->",
            "&#49;0.015 <!-- ssot:t5_infra_fault_rate=0.015 -->",
            "\u22120.015 <!-- ssot:t5_infra_fault_rate=0.015 -->",
            "1.5% <!-- ssot:t5_infra_fault_rate = 0.015 -->",
            "0.015% <!-- ssot:t5_infra_fault_rate=0.015 -->",
            "2.0% <!-- ssot:t5_infra_fault_rate=0.015 -->",
        ):
            self.assertEqual(
                verify.lint_report_against_ssot(
                    bad_md, {"metrics": {"t5_infra_fault_rate": 0.015}}
                ).status,
                "FAIL",
                bad_md,
            )

        # Token-bounded run ID rejects run-10 satisfying run-1.
        self.assertEqual(
            verify.lint_report_against_ssot(
                good_md.replace("run-1", "run-10"), ssot, require_run_ids=["run-1"]
            ).status,
            "FAIL",
        )

    def test_tb13_gate3_audit_receipt_and_publish_gate(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "bundle"
            _make_arm(root, "py-arm", run_id="run-py")
            prefix = "2026-12-30_qwen3.5-35b_r2e-gym_trellis_traced"
            receipt_path = _write_json(
                root / "gcs_verification_receipt.json",
                _build_gcs_receipt(root, prefix=prefix),
            )
            report_path = Path(td) / "REPORT.md"
            report_path.write_text(
                "# Benchmark Report\n\nRun: run-py\nAll arms verified.\n",
                encoding="utf-8",
            )
            ssot_out = Path(td) / "ssot.json"

            # Pass 1 (without --gate3-audit): exits 0 with PUBLISH_GATE_BLOCKED.
            base_args = [
                "--bundle-dir",
                str(root),
                "--profile",
                "standard",
                "--expected-arm",
                "py-arm",
                "--cache-mode",
                "truly_hot",
                "--gcs-receipt",
                str(receipt_path),
                "--report-md",
                str(report_path),
                "--ssot-out",
                str(ssot_out),
            ]
            rc1, out1, _ = _run_cli(base_args)
            self.assertEqual(rc1, 0, out1)
            p1 = json.loads(out1)
            self.assertEqual(p1["publish_gate_status"], "PUBLISH_GATE_BLOCKED")

            # Pass 2 (with valid cross-model Gate 3 audit): exits 0 with PUBLISH_GATE_READY.
            audit_doc = {
                "schema_version": verify.GATE3_AUDIT_SCHEMA_VERSION,
                "verdict": "PASS",
                "auditor_model": "claude-opus-4-6",
                "generator_model": "gemini-3.1-pro",
                "audited_at": "2026-12-30T01:00:00Z",
                "ssot_core_sha256": p1["ssot_core_sha256"],
                "gcs_receipt_sha256": verify.sha256_file(receipt_path),
                "report_sha256": verify.sha256_file(report_path),
            }
            audit_path = _write_json(Path(td) / "gate3_audit.json", audit_doc)
            rc2, out2, _ = _run_cli(base_args + ["--gate3-audit", str(audit_path)])
            self.assertEqual(rc2, 0, out2)
            self.assertEqual(
                json.loads(out2)["publish_gate_status"], "PUBLISH_GATE_READY"
            )

            # Same model via vendor-prefix alias, omitted generator_model, non-UTC audited_at fail.
            ssot_obj = json.loads(ssot_out.read_text())
            for mutated in (
                dict(audit_doc, auditor_model="google/gemini-3.1-pro"),
                {k: v for k, v in audit_doc.items() if k != "generator_model"},
                dict(audit_doc, audited_at="2026-12-30T01:00:00+05:30"),
                dict(audit_doc, ssot_core_sha256="0" * 64),
            ):
                bad_p = _write_json(Path(td) / "bad_audit.json", mutated)
                res_b, _ = verify.verify_gate3_audit_receipt(
                    bad_p,
                    ssot=ssot_obj,
                    expected_gcs_receipt_sha256=audit_doc["gcs_receipt_sha256"],
                    expected_report_sha256=audit_doc["report_sha256"],
                )
                self.assertEqual(res_b.status, "FAIL", mutated)

    def test_tb14_stdlib_only_and_ci_wiring(self) -> None:
        # All Python modules under benchmarking/trellis import Python stdlib (plus internal package) only.
        trellis_dir = REPO_ROOT / "benchmarking" / "trellis"
        allowed_roots = set(sys.stdlib_module_names) | {"benchmarking", "trellis"}
        for py_file in sorted(trellis_dir.glob("*.py")):
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        top = alias.name.split(".", 1)[0]
                        self.assertIn(
                            top,
                            allowed_roots,
                            f"{py_file.name} imports non-stdlib module {alias.name}",
                        )
                elif isinstance(node, ast.ImportFrom):
                    if node.level == 0 and node.module:
                        top = node.module.split(".", 1)[0]
                        self.assertIn(
                            top,
                            allowed_roots,
                            f"{py_file.name} imports non-stdlib module {node.module}",
                        )

        # CI and repo index files reference benchmarking/trellis.
        for rel_path in (
            "nix/ci.nix",
            ".coveragerc",
            "hack/ci/coverage-summary.py",
            "AGENTS.md",
            "benchmarking/README.md",
            "docs/dev/code-layout.md",
        ):
            text = (REPO_ROOT / rel_path).read_text(encoding="utf-8")
            self.assertIn(
                "trellis", text, f"{rel_path} missing benchmarking/trellis wiring"
            )

    def test_regressions_prom_fault_classification_edges_and_mutations(self) -> None:
        """Regression tests for TB-1..TB-13: prom formats, fault classification, exact bounds, and exit-2 UTF-8."""
        # 1. Tab-prefixed .prom (sample-node-cache.sh / measure/k8s.go), sampled-empty node,
        #    ate_imagecache_outcome label, fractional counter rejection, optional JSON bytes_used.
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            arm = _make_arm(
                root, "prom-tab", run_id="run-pt", cache_mode="truly_hot", use_prom=True
            )
            tab_before = (
                "n1\t# sampled 1700000000.000\n"
                'n1\tate_imagecache_requests_total{ate_imagecache_outcome="hit"} 2\n'
                'n1\tate_imagecache_requests_total{outcome="miss"} 0\n'
                'n1\tate_imagecache_requests_total{outcome="error"} 0\n'
                "n1\tprocess_start_time_seconds 1700000000\n"
                "n2\t# sampled 1700000000.000\n"
            )
            tab_after = (
                "n1\t# sampled 1700000010.000\n"
                'n1\tate_imagecache_requests_total{ate_imagecache_outcome="hit"} 5\n'
                'n1\tate_imagecache_requests_total{outcome="miss"} 0\n'
                'n1\tate_imagecache_requests_total{outcome="error"} 0\n'
                "n1\tprocess_start_time_seconds 1700000000\n"
                "n2\t# sampled 1700000010.000\n"
            )
            (arm / "cache_before.prom").write_text(tab_before, encoding="utf-8")
            (arm / "cache_after.prom").write_text(tab_after, encoding="utf-8")
            self.assertEqual(
                verify.verify_cache_state(
                    arm, arm="prom-tab", cache_mode="truly_hot"
                ).status,
                "PASS",
            )
            # Fractional counter rejected.
            (arm / "cache_after.prom").write_text(
                tab_after.replace("} 5", "} 5.5"), encoding="utf-8"
            )
            self.assertEqual(
                verify.verify_cache_state(
                    arm, arm="prom-tab", cache_mode="truly_hot"
                ).status,
                "FAIL",
            )
            # Optional bytes_used in JSON cache snapshot passes.
            (arm / "cache_before.prom").unlink()
            (arm / "cache_after.prom").unlink()
            cb = _make_node_cache_json(["n1", "n2"], hits=1, misses=0, errors=0)
            ca = _make_node_cache_json(["n1", "n2"], hits=3, misses=0, errors=0)
            for node_obj in cb["nodes"] + ca["nodes"]:
                del node_obj["bytes_used"]
            _write_json(arm / "cache_before.json", cb)
            _write_json(arm / "cache_after.json", ca)
            self.assertEqual(
                verify.verify_cache_state(
                    arm, arm="prom-tab", cache_mode="truly_hot"
                ).status,
                "PASS",
            )

            # Duplicate preflight golden / domain / image and incomplete domain/image all fail.
            for mutate_pf in (
                lambda d: d["goldens"].append(dict(d["goldens"][0])),
                lambda d: d["domains"].append(dict(d["domains"][0])),
                lambda d: d["domains"][0]["images"].append(
                    dict(d["domains"][0]["images"][0])
                ),
                lambda d: d["domains"][0].__setitem__("complete", False),
                lambda d: d["domains"][0]["images"][0].__setitem__("complete", False),
            ):
                pf = _make_preflight_coverage(["n1", "n2"])
                mutate_pf(pf)
                _write_json(arm / "preflight-coverage.json", pf)
                self.assertEqual(
                    verify.verify_cache_state(
                        arm, arm="prom-tab", cache_mode="truly_hot"
                    ).status,
                    "FAIL",
                )

        # 2. Exact zero-variance boundary T6 (105/100 == 1.05, strict_less=True) -> FAIL across n=5..50,
        #    plus T4 point-pass / upper-fail -> INCONCLUSIVE, and extra baseline block_id -> BLOCKED.
        for n_rep in range(5, 51):
            self.assertEqual(
                verify.evaluate_paired_ratio_gate(
                    "T6",
                    {str(i): 105 for i in range(n_rep)},
                    {str(i): 100 for i in range(n_rep)},
                    max_ratio=1.05,
                    strict_less=True,
                ).status,
                "FAIL",
                f"n={n_rep}",
            )
        self.assertEqual(
            verify.evaluate_paired_ratio_gate(
                "T4",
                {"b0": 7.0, "b1": 12.0, "b2": 9.0, "b3": 11.5, "b4": 9.5},
                {"b0": 10.0, "b1": 10.0, "b2": 10.0, "b3": 10.0, "b4": 10.0},
                max_ratio=1.0,
            ).status,
            "INCONCLUSIVE",
        )
        self.assertEqual(
            verify.evaluate_paired_ratio_gate(
                "T4",
                {"b0": 9.0, "b1": 9.0},
                {"b0": 10.0, "b1": 10.0, "b2": 10.0},
                max_ratio=1.0,
            ).status,
            "BLOCKED",
        )

        # 3. Trailing newline rejected in is_rfc3339; event ts="invalid", blank event, 1e400 rejected.
        self.assertFalse(verify.is_rfc3339("2026-12-30T00:00:00Z\n"))
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            arm = _make_arm(root, "py-ev", run_id="run-ev")
            rep = json.loads((arm / "report.json").read_text())

            # Remove all reap events while reap_seen=true -> FAIL.
            _write_jsonl(
                arm / "events" / "r2e.jsonl",
                [
                    r
                    for r in (
                        json.loads(ln)
                        for ln in (arm / "events" / "r2e.jsonl")
                        .read_text()
                        .splitlines()
                    )
                    if r["event"] != "reap"
                ],
            )
            _, r_noreap, _ = verify.verify_events_and_traces(
                arm,
                arm="py-ev",
                report=rep,
                allowed_runs={"run-ev"},
                trace_captured=True,
            )
            self.assertEqual(r_noreap.status, "FAIL")

            # Reap metrics.orphan_count=2 contradicts report.orphan_count=0 -> FAIL.
            _write_jsonl(
                arm / "events" / "reap.jsonl",
                [
                    {
                        "ts": "2026-12-30T00:02:05Z",
                        "run": "run-ev",
                        "event": "reap",
                        "dur_ms": 1.0,
                        "ok": True,
                        "metrics": {"orphan_count": 2},
                    }
                ],
            )
            _, r_m_orph, _ = verify.verify_events_and_traces(
                arm,
                arm="py-ev",
                report=rep,
                allowed_runs={"run-ev"},
                trace_captured=True,
            )
            self.assertEqual(r_m_orph.status, "FAIL")

            # Unmatched report.jobs.new_job and float tasks=2.0 -> FAIL.
            rep_extra_job = dict(
                rep, jobs={"r2e": {"tasks": 2}, "new_job": {"tasks": 50}}
            )
            _, r_ej, _ = verify.verify_events_and_traces(
                arm,
                arm="py-ev",
                report=rep_extra_job,
                allowed_runs={"run-ev"},
                trace_captured=True,
            )
            self.assertEqual(r_ej.status, "FAIL")
            rep_float_job = dict(rep, jobs={"r2e": {"tasks": 2.0}})
            _, r_fj, _ = verify.verify_events_and_traces(
                arm,
                arm="py-ev",
                report=rep_float_job,
                allowed_runs={"run-ev"},
                trace_captured=True,
            )
            self.assertEqual(r_fj.status, "FAIL")

            # Event ts="invalid", blank event, and raw trace tags=false / unknown raw op -> FAIL.
            _write_jsonl(
                arm / "events" / "bad.jsonl",
                [
                    {
                        "ts": "invalid",
                        "run": "run-ev",
                        "event": "  ",
                        "dur_ms": 1.0,
                        "ok": True,
                    }
                ],
            )
            _write_jsonl(
                arm / "traces" / "raw.jsonl",
                [
                    {
                        "schema_version": "v1",
                        "ts": "2026-12-30T00:02:01Z",
                        "run": "run-ev",
                        "env": "env-py-ev-1",
                        "op": "unknown_raw_op",
                        "worker": "w0",
                        "tags": False,
                        "dur_ms": 1.0,
                        "ok": True,
                    }
                ],
            )
            s_bad, _, _ = verify.verify_events_and_traces(
                arm,
                arm="py-ev",
                report=rep,
                allowed_runs={"run-ev"},
                trace_captured=True,
            )
            self.assertEqual(s_bad.status, "FAIL")

        # 4. Non-object report.json ([], null, 42) does not crash; malformed report.json exits 2;
        #    cross-arm report.runs collision fails.
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_arm(root, "arm-a", run_id="run-a", runs=["run-a", "run-shared"])
            _make_arm(root, "arm-b", run_id="run-shared")
            r_col, _ = verify.verify_expected_arms(root, ["arm-a", "arm-b"])
            self.assertEqual(r_col.status, "FAIL")

            for raw_val in ("[]", "null", "42", '"str"'):
                (root / "arms" / "arm-b" / "report.json").write_text(
                    raw_val, encoding="utf-8"
                )
                rc_no, _, _ = _run_cli(
                    [
                        "--bundle-dir",
                        str(root),
                        "--profile",
                        "standard",
                        "--expected-arm",
                        "arm-a",
                        "--expected-arm",
                        "arm-b",
                        "--cache-mode",
                        "truly_hot",
                    ]
                )
                self.assertEqual(rc_no, 1)

            (root / "arms" / "arm-b" / "report.json").write_text(
                "{bad json", encoding="utf-8"
            )
            rc_mal, _, _ = _run_cli(
                [
                    "--bundle-dir",
                    str(root),
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "arm-a",
                    "--expected-arm",
                    "arm-b",
                    "--cache-mode",
                    "truly_hot",
                ]
            )
            self.assertEqual(rc_mal, 2)

        # 5. Diagnostic ghost-node, exp_min=0, missing fault_classification, and fault mismatch fail.
        diag_base = {
            "fault_name": "node-kill",
            "target_nodes": ["ghost-node"],
            "expected_infra_faults_min": 0,
            "observed_infra_faults": 7,
            "leaked_reward_zero": 0,
            "leaked_task_errors": 0,
            "leaked_valid_updates": 0,
            "orphan_count": 0,
            "control_run_ids": ["run-ctrl"],
        }
        r_ghost = verify.evaluate_diagnostic_profile(
            diag_base,
            arm_runs={"fault-arm": "run-fault", "ctrl-arm": "run-ctrl"},
            arm_orphans={"fault-arm": 0, "ctrl-arm": 0},
            arm_passing={"fault-arm": True, "ctrl-arm": True},
            arm_infra_fault_counts={"fault-arm": 0, "ctrl-arm": None},
            arm_observed_nodes={"fault-arm": ["n1", "n2"], "ctrl-arm": ["n1", "n2"]},
        )
        self.assertEqual(r_ghost.status, "FAIL")
        self.assertIn("expected_infra_faults_min", r_ghost.detail)
        self.assertIn("ghost-node", r_ghost.detail)
        self.assertIn("missing fault_classification", r_ghost.detail)
        self.assertIn("observed_infra_faults (7) != fault arm", r_ghost.detail)

        # 6. Tampered md5_base64 only, unrelated symlink in bundle, empty report w/ empty metrics,
        #    and duplicate SSOT metric tag all fail.
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _make_arm(root, "py-arm", run_id="run-py")
            prefix = "2026-12-30_qwen3.5-35b_r2e-gym_trellis_traced"
            receipt = _build_gcs_receipt(root, prefix=prefix)
            receipt["objects"][0]["md5_base64"] = "AAAAAAAAAAAAAAAAAAAAAA=="
            bad_md5_p = _write_json(root / "bad_md5.json", receipt)
            self.assertEqual(
                verify.verify_gcs_receipt(root, bad_md5_p, bundle_has_traces=True)[
                    0
                ].status,
                "FAIL",
            )
            good_p = _write_json(
                root / "gcs_verification_receipt.json",
                _build_gcs_receipt(root, prefix=prefix),
            )
            (root / "unrelated_link").symlink_to(
                root / "arms" / "py-arm" / "report.json"
            )
            self.assertEqual(
                verify.verify_gcs_receipt(root, good_p, bundle_has_traces=True)[
                    0
                ].status,
                "FAIL",
            )
            (root / "unrelated_link").unlink()

            # CLI --report-md missing arm run-py fails.
            rep_md = Path(td) / "no_run.md"
            rep_md.write_text("# Report\n\nNo run id mentioned.\n", encoding="utf-8")
            rc_norun, _, _ = _run_cli(
                [
                    "--bundle-dir",
                    str(root),
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "py-arm",
                    "--cache-mode",
                    "truly_hot",
                    "--report-md",
                    str(rep_md),
                ]
            )
            self.assertEqual(rc_norun, 1)

        self.assertEqual(
            verify.lint_report_against_ssot("", {"metrics": {}}).status, "FAIL"
        )
        dup_md = "0.5 <!-- ssot:m=0.5 -->\n0.5 <!-- ssot:m=0.5 -->\n"
        self.assertEqual(
            verify.lint_report_against_ssot(dup_md, {"metrics": {"m": 0.5}}).status,
            "FAIL",
        )

        # 7. Isolated tests: (a) missing join when only task instance differs on a clean arm,
        #    (b) pure SDK trace unknown op (no worker/tags) asserts 'invalid TraceEvent op',
        #    (c) inconsistent fault_classification rate & waived control validity fail,
        #    (d) invalid UTF-8 in system_description, cache_after.prom, preflight, events, traces exits 2.
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            arm_j = _make_arm(root, "join-arm", run_id="run-j")
            rep_j = json.loads((arm_j / "report.json").read_text())
            ev_rows = [
                json.loads(ln)
                for ln in (arm_j / "events" / "r2e.jsonl").read_text().splitlines()
            ]
            ev_rows[0]["instance"] = "inst-unmatched"
            _write_jsonl(arm_j / "events" / "r2e.jsonl", ev_rows)
            _, r_mj, _ = verify.verify_events_and_traces(
                arm_j,
                arm="join-arm",
                report=rep_j,
                allowed_runs={"run-j"},
                trace_captured=True,
            )
            self.assertEqual(r_mj.status, "FAIL")
            self.assertIn("missing matching trace", r_mj.detail)

            arm_sdk = _make_arm(root, "sdk-op-arm", run_id="run-sdk")
            rep_sdk = json.loads((arm_sdk / "report.json").read_text())
            _write_jsonl(
                arm_sdk / "traces" / "w0.jsonl",
                [
                    {
                        "schema_version": "v1",
                        "ts": "2026-12-30T00:02:01Z",
                        "run": "run-sdk",
                        "env": "env-sdk-op-arm-1",
                        "instance": "inst-1",
                        "op": "bogus_sdk_op",
                        "dur_ms": 1.0,
                        "ok": True,
                    }
                ],
            )
            s_sdk, _, _ = verify.verify_events_and_traces(
                arm_sdk,
                arm="sdk-op-arm",
                report=rep_sdk,
                allowed_runs={"run-sdk"},
                trace_captured=True,
            )
            self.assertEqual(s_sdk.status, "FAIL")
            self.assertIn("invalid TraceEvent op", s_sdk.detail)

            # Inconsistent fault_classification rate (infra_dropped=0, rate=1.0) fails.
            arm_fc = _make_arm(root, "fc-arm", run_id="run-fc")
            rep_fc = json.loads((arm_fc / "report.json").read_text())
            rep_fc["fault_classification"] = {
                "all_rollouts": 2,
                "infra_dropped": 0,
                "tier1_dropped": 0,
                "tier2_policy": 0,
                "tier3_dropped": 0,
                "recovered_retries": 0,
                "infra_fault_rate": 1.0,
                "target_rate": 0.02,
                "meets_target": False,
            }
            _, r_fc, _ = verify.verify_events_and_traces(
                arm_fc,
                arm="fc-arm",
                report=rep_fc,
                allowed_runs={"run-fc"},
                trace_captured=True,
            )
            self.assertEqual(r_fc.status, "FAIL")
            self.assertIn("infra_fault_rate", r_fc.detail)

            # Diagnostic control arm with waived Rule 4 invalidity fails.
            r_ctrl_waived = verify.evaluate_diagnostic_profile(
                dict(
                    diag_base,
                    target_nodes=["n1"],
                    expected_infra_faults_min=1,
                    observed_infra_faults=2,
                ),
                arm_runs={"fault-arm": "run-fault", "ctrl-arm": "run-ctrl"},
                arm_orphans={"fault-arm": 0, "ctrl-arm": 0},
                arm_passing={"fault-arm": True, "ctrl-arm": True},
                arm_infra_fault_counts={"fault-arm": 2, "ctrl-arm": 0},
                arm_observed_nodes={"fault-arm": ["n1"], "ctrl-arm": ["n1"]},
                arm_validity_waived={"fault-arm": True, "ctrl-arm": True},
            )
            self.assertEqual(r_ctrl_waived.status, "FAIL")
            self.assertIn(
                "Rule 4 waiver applies to fault arms only", r_ctrl_waived.detail
            )

        # Invalid UTF-8 / malformed JSON across all arm and CLI inputs exits 2.
        for rel_target, use_prom, cache_mode, payload in (
            ("system_description.json", False, "truly_hot", b"\xff\xfe\x00\n"),
            ("cache_after.prom", True, "truly_hot", b"\xff\xfe\x00\n"),
            ("preflight-coverage.json", False, "truly_hot", b"\xff\xfe\x00\n"),
            ("events/r2e.jsonl", False, "truly_hot", b"\xff\xfe\x00\n"),
            ("traces/w0.jsonl", False, "truly_hot", b"\xff\xfe\x00\n"),
            ("run_window.json", False, "truly_hot", b"{bad json"),
            ("measurements.json", False, "truly_hot", b"{bad json"),
            ("trellis_warm_coverage.json", False, "truly_hot", b"{bad json"),
            ("cold_reset_receipt.json", False, "verified_cold", b"{bad json"),
        ):
            with tempfile.TemporaryDirectory() as td_u:
                root_u = Path(td_u)
                arm_u = _make_arm(
                    root_u,
                    "u-arm",
                    run_id="run-u",
                    use_prom=use_prom,
                    cache_mode=cache_mode,
                )
                (arm_u / rel_target).write_bytes(payload)
                rc_u, _, _ = _run_cli(
                    [
                        "--bundle-dir",
                        str(root_u),
                        "--profile",
                        "standard",
                        "--expected-arm",
                        "u-arm",
                        "--cache-mode",
                        cache_mode,
                    ]
                )
                self.assertEqual(
                    rc_u, 2, f"expected exit 2 for bad input in {rel_target}"
                )

        # Invalid UTF-8 --gcs-receipt and --gate3-audit also exit 2.
        with tempfile.TemporaryDirectory() as td_cli:
            root_c = Path(td_cli) / "bundle"
            _make_arm(root_c, "u-arm", run_id="run-u")
            bad_file = Path(td_cli) / "bad.json"
            bad_file.write_bytes(b"\xff\xfe\x00\n")
            for flag in ("--gcs-receipt", "--gate3-audit"):
                rc_f, _, _ = _run_cli(
                    [
                        "--bundle-dir",
                        str(root_c),
                        "--profile",
                        "standard",
                        "--expected-arm",
                        "u-arm",
                        "--cache-mode",
                        "truly_hot",
                        flag,
                        str(bad_file),
                    ]
                )
                self.assertEqual(rc_f, 2, f"expected exit 2 for invalid UTF-8 {flag}")

    def test_r2_blocking_and_before_merge_regressions(self) -> None:
        """Cover schema hijack/jsonschema, multi-shard prefix, overlays[], GCS regexes, .prom, v1 semantics, and fault reconciliation."""
        from benchmarking.trellis import _io as io_mod

        # 1. CWD schema shadowing, invalid date-time, and float-as-int (step=1.0) rejected even with jsonschema disabled.
        with tempfile.TemporaryDirectory() as td:
            old_cwd = os.getcwd()
            try:
                os.chdir(td)
                (Path(td) / "system_description").write_text("{}\n", encoding="utf-8")
                io_mod._LOADED_SCHEMAS.pop("system_description", None)
                with self.assertRaises(Exception):
                    verify.validate_v1_schema({"bogus": 1}, "system_description")
                self.assertIsNone(io_mod._get_schema_module()._jsonschema_mod)
                with self.assertRaises(Exception):
                    verify.validate_v1_schema(
                        {
                            "schema_version": "v1",
                            "ts": "not-a-timestamp",
                            "env": "e1",
                            "op": "exec",
                            "dur_ms": 1.0,
                            "ok": True,
                        },
                        "trace_event",
                    )
                with self.assertRaises(Exception):
                    verify.validate_v1_schema(
                        {
                            "schema_version": "v1",
                            "ts": "2026-12-30T00:00:00Z",
                            "env": "e1",
                            "op": "exec",
                            "dur_ms": 1.0,
                            "ok": True,
                            "step": 1.0,
                        },
                        "trace_event",
                    )
            finally:
                os.chdir(old_cwd)

        # 2. Multi-shard arm accepts exact shared prefix ("bkl-a1") in measurements.json/run_window.json/reap
        #    and rejects shorter ancestor prefix ("bkl").
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            arm = _make_arm(
                root,
                "ms-arm",
                run_id="bkl-a1-r2e",
                runs=["bkl-a1-r2e", "bkl-a1-swe"],
            )
            _write_json(
                arm / "measurements.json",
                {
                    "schema_version": "v1",
                    "run_id": "bkl-a1",
                    "collected_at": "2026-12-30T00:00:05Z",
                },
            )
            _write_json(
                arm / "run_window.json",
                {
                    "schema_version": "v1",
                    "run_id": "bkl-a1",
                    "start_ts": "2026-12-30T00:00:00Z",
                    "end_ts": "2026-12-30T00:00:10Z",
                    "metadata": {"trace_captured": "true"},
                },
            )
            res_ok, _ = verify.verify_expected_arms(root, ["ms-arm"])
            self.assertEqual(res_ok.status, "PASS", res_ok.detail)

            # Shorter ancestor prefix "bkl" must fail.
            _write_json(
                arm / "measurements.json",
                {
                    "schema_version": "v1",
                    "run_id": "bkl",
                    "collected_at": "2026-12-30T00:00:05Z",
                },
            )
            res_short, _ = verify.verify_expected_arms(root, ["ms-arm"])
            self.assertEqual(res_short.status, "FAIL")
            self.assertIn("measurements.json", res_short.detail)

            # Restore valid measurements.json; test invalid run_window timestamps (end < start & bad format).
            _write_json(
                arm / "measurements.json",
                {
                    "schema_version": "v1",
                    "run_id": "bkl-a1",
                    "collected_at": "2026-12-30T00:00:05Z",
                },
            )
            _write_json(
                arm / "run_window.json",
                {
                    "schema_version": "v1",
                    "run_id": "bkl-a1",
                    "start_ts": "2026-12-30T00:00:10Z",
                    "end_ts": "2026-12-30T00:00:01Z",
                },
            )
            res_rw, _ = verify.verify_expected_arms(root, ["ms-arm"])
            self.assertEqual(res_rw.status, "FAIL")
            self.assertIn("end_ts precedes start_ts", res_rw.detail)

            _write_json(
                arm / "run_window.json",
                {
                    "schema_version": "v1",
                    "run_id": "bkl-a1",
                    "start_ts": "not-a-date",
                    "end_ts": "2026-12-30T00:00:10Z",
                },
            )
            res_rw_bad, _ = verify.verify_expected_arms(root, ["ms-arm"])
            self.assertEqual(res_rw_bad.status, "FAIL")
            self.assertIn("start_ts", res_rw_bad.detail)

        # 3. system_description.json plural overlays[] validation (valid vs missing base_recipe_path/hash).
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            arm = _make_arm(root, "ov-arm", run_id="run-ov")
            sd = _make_system_description()
            sd["overlays"] = [
                {
                    "name": "ov1",
                    "base_recipe_path": "recipes/r1.yaml",
                    "base_recipe_hash": "a" * 64,
                }
            ]
            _write_json(arm / "system_description.json", sd)
            self.assertEqual(
                verify.verify_expected_arms(root, ["ov-arm"])[0].status, "PASS"
            )
            sd["overlays"] = [{"name": "ov1"}]
            _write_json(arm / "system_description.json", sd)
            res_ov = verify.verify_expected_arms(root, ["ov-arm"])[0]
            self.assertEqual(res_ov.status, "FAIL")
            self.assertIn("overlays[0]", res_ov.detail)

        # 4. Trailing-newline regexes, unsafe GCS prefix, top-level dot-dir, external receipt, Rule 4 "...".
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "bundle"
            _make_arm(root, "g-arm", run_id="run-g")
            # Top-level dot-directory is excluded like dotfiles.
            (root / ".cache").mkdir()
            (root / ".cache" / "tmp.bin").write_text("x", encoding="utf-8")

            ok_flag, err_nl = verify.check_folder_name("2026-12-30_a-1_b_c_traced\n")
            self.assertFalse(ok_flag)
            self.assertIsNotNone(err_nl)

            objs = []
            for p in sorted(root.rglob("*")):
                if not p.is_file():
                    continue
                rel = p.relative_to(root).as_posix()
                if rel.startswith("."):
                    continue
                sz, sha, md5 = verify.hash_file_digests(p)
                objs.append(
                    {
                        "path": rel,
                        "gcs_uri": f"gs://test-bucket/2026-12-30_a-1_b_c_traced/{rel}",
                        "size_bytes": sz,
                        "sha256": sha,
                        "md5_base64": md5,
                        "generation": "123",
                    }
                )
            good_rcpt = {
                "schema_version": "trellis-gcs-receipt-v1",
                "bucket": "test-bucket",
                "prefix": "2026-12-30_a-1_b_c_traced",
                "objects": objs,
            }
            ext_rcpt = _write_json(Path(td) / "ext_receipt.json", good_rcpt)
            self.assertEqual(
                verify.verify_gcs_receipt(root, ext_rcpt, bundle_has_traces=True)[
                    0
                ].status,
                "PASS",
            )

            # In-bundle gcs_verification_receipt.json is NOT skipped when --gcs-receipt is external.
            (root / "gcs_verification_receipt.json").write_text(
                "{}\n", encoding="utf-8"
            )
            res_inb = verify.verify_gcs_receipt(root, ext_rcpt, bundle_has_traces=True)[
                0
            ]
            self.assertEqual(res_inb.status, "FAIL")
            self.assertIn("gcs_verification_receipt.json", res_inb.detail)
            (root / "gcs_verification_receipt.json").unlink()

            for field, bad_val in (
                ("bucket", "test-bucket\n"),
                ("prefix", "2026-12-30_a-1_b_c_traced\n"),
                ("prefix", "runs/2026-12-30_a-1_b_c_traced"),
                ("prefix", "/2026-12-30_a-1_b_c_traced"),
                ("prefix", "./2026-12-30_a-1_b_c_traced"),
                ("prefix", "sub\x00/2026-12-30_a-1_b_c_traced"),
            ):
                mut = dict(good_rcpt)
                mut[field] = bad_val
                p_mut = _write_json(Path(td) / "bad_rcpt.json", mut)
                self.assertEqual(
                    verify.verify_gcs_receipt(root, p_mut, bundle_has_traces=True)[
                        0
                    ].status,
                    "FAIL",
                    f"expected FAIL for {field}={bad_val!r}",
                )

            mut_gen = json.loads(json.dumps(good_rcpt))
            mut_gen["objects"][0]["generation"] = "123\n"
            p_gen = _write_json(Path(td) / "bad_gen.json", mut_gen)
            self.assertEqual(
                verify.verify_gcs_receipt(root, p_gen, bundle_has_traces=True)[
                    0
                ].status,
                "FAIL",
            )

            # Rule 4 rejects "..." and trailing newline.
            for bad_r4 in (
                "rule 4 (failed_creates): failed create ratio ... > max ... (1/2)",
                "rule 4 (failed_creates): failed create ratio 0.5000 > max 0.0500 (1/2)\n",
            ):
                rep_p = root / "arms" / "g-arm" / "report.json"
                rep = json.loads(rep_p.read_text(encoding="utf-8"))
                rep["validity"] = {"valid": False, "reasons": [bad_r4]}
                _write_json(rep_p, rep)
                self.assertEqual(
                    verify.verify_expected_arms(root, ["g-arm"], profile="diagnostic")[
                        0
                    ].status,
                    "FAIL",
                )

        # 5. .prom kubelet counters, tab-separated metric\tval, unrelated NaN, malformed lines,
        #    one-sided process_start_time_seconds, and mixed .prom/.json pairs.
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            arm = _make_arm(root, "k-arm", run_id="run-k", use_prom=True)
            before_k = (
                "n1\t# sampled 1700000000\n"
                'n1\tkubelet_image_manager_ensure_image_requests_total{present_locally="true"} 2\n'
                'n1\tkubelet_image_manager_ensure_image_requests_total{present_locally="false"} 0\n'
                'n1\tunrelated_gauge{k="v"} NaN\n'
                "n1\tprocess_start_time_seconds 1700000000\n"
                'kubelet_image_manager_ensure_image_requests_total{node="n2",present_locally="true"}\t4\n'
                'process_start_time_seconds{node="n2"} 1700000000\n'
            )
            after_k = (
                'n1\tkubelet_image_manager_ensure_image_requests_total{present_locally="true"} 8\n'
                'n1\tkubelet_image_manager_ensure_image_requests_total{present_locally="false"} 0\n'
                "n1\tprocess_start_time_seconds 1700000000\n"
                'kubelet_image_manager_ensure_image_requests_total{node="n2",present_locally="true"}\t6\n'
                'process_start_time_seconds{node="n2"} 1700000000\n'
            )
            (arm / "cache_before.prom").write_text(before_k, encoding="utf-8")
            (arm / "cache_after.prom").write_text(after_k, encoding="utf-8")
            res_k = verify.verify_cache_state(arm, arm="k-arm", cache_mode="truly_hot")
            self.assertEqual(res_k.status, "PASS", res_k.detail)
            self.assertEqual(res_k.metrics["hits_delta"], 8)

            # One-sided process_start_time_seconds fails.
            after_no_pst = (
                "\n".join(
                    line
                    for line in after_k.splitlines()
                    if "process_start_time_seconds" not in line
                )
                + "\n"
            )
            (arm / "cache_after.prom").write_text(after_no_pst, encoding="utf-8")
            res_pst = verify.verify_cache_state(
                arm, arm="k-arm", cache_mode="truly_hot"
            )
            self.assertEqual(res_pst.status, "FAIL")
            self.assertIn("only one snapshot", res_pst.detail)

            # Malformed target metric line and missing/unknown outcome fail.
            for bad_prom in (
                'n1\tate_imagecache_requests_total{outcome="hit"}\n',
                'n1\tate_imagecache_requests_total{outcome="bogus"} 1\n',
                "n1\tate_imagecache_requests_total 1\n",
                'n1\tkubelet_image_manager_ensure_image_requests_total{present_locally="maybe"} 1\n',
            ):
                (arm / "cache_after.prom").write_text(bad_prom, encoding="utf-8")
                self.assertEqual(
                    verify.verify_cache_state(
                        arm, arm="k-arm", cache_mode="truly_hot"
                    ).status,
                    "FAIL",
                    bad_prom,
                )

            # Bare '{' line in .prom fails cleanly without IndexError.
            (arm / "cache_after.prom").write_text("{\n", encoding="utf-8")
            self.assertEqual(
                verify.verify_cache_state(
                    arm, arm="k-arm", cache_mode="truly_hot"
                ).status,
                "FAIL",
            )

            # Mixed .prom + .json pair fails.
            (arm / "cache_after.prom").unlink()
            _write_json(
                arm / "cache_after.json",
                _make_node_cache_json(["n1", "n2"], hits=15, misses=0, errors=0),
            )
            res_mix = verify.verify_cache_state(
                arm, arm="k-arm", cache_mode="truly_hot"
            )
            self.assertEqual(res_mix.status, "FAIL")
            self.assertIn("mixed or incomplete", res_mix.detail)

        # 6. Semantic v1 checks: preflight GoldenSettled, sub-microsecond ns, Unicode digits,
        #    rawTraceRecord vs TraceEvent+worker/tags, node_cache collected_at, verified_cold bytes_used,
        #    signed prefetch_lead_margin_ms/release_overlap_ms.
        self.assertFalse(verify.is_rfc3339("2026-12-30T00:00:00.123456\u0667Z"))
        self.assertFalse(verify.is_rfc3339("2026-12-30 00:00:00Z"))
        self.assertGreater(
            io_mod.parse_rfc3339_ns("2026-12-30T00:00:00.000000900Z"),
            io_mod.parse_rfc3339_ns("2026-12-30T00:00:00.000000100Z"),
        )
        # Year-0001 positive-offset RFC3339 parses cleanly without OverflowError.
        self.assertIsNotNone(io_mod.parse_rfc3339_ns("0001-01-01T00:00:00+10:00"))

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            arm = _make_arm(root, "sem-arm", run_id="run-s")
            # Preflight: state="none" with non-empty error fails; sub-microsecond reversed fails.
            pf = _make_preflight_coverage(["n1", "n2"])
            pf["goldens"][0] = {
                "image": "img:1",
                "base_template": "tmpl",
                "state": "none",
                "wait_ms": 0,
                "error": "failed",
            }
            _write_json(arm / "preflight-coverage.json", pf)
            res_pf1 = verify.verify_cache_state(
                arm, arm="sem-arm", cache_mode="truly_hot"
            )
            self.assertEqual(res_pf1.status, "FAIL")
            self.assertIn("empty error", res_pf1.detail)

            pf2 = _make_preflight_coverage(["n1", "n2"])
            pf2["started_at"] = "2026-12-30T00:00:00.000000900Z"
            pf2["finished_at"] = "2026-12-30T00:00:00.000000100Z"
            _write_json(arm / "preflight-coverage.json", pf2)
            res_pf2 = verify.verify_cache_state(
                arm, arm="sem-arm", cache_mode="truly_hot"
            )
            self.assertEqual(res_pf2.status, "FAIL")
            self.assertIn("precedes", res_pf2.detail)

            # Invalid collected_at on node_cache.json fails.
            nc_bad = _make_node_cache_json(["n1", "n2"], hits=10, misses=0, errors=1)
            nc_bad["collected_at"] = "not-a-date"
            _write_json(arm / "cache_before.json", nc_bad)
            res_nc = verify.verify_cache_state(
                arm, arm="sem-arm", cache_mode="truly_hot"
            )
            self.assertEqual(res_nc.status, "FAIL")
            self.assertIn("collected_at", res_nc.detail)

            # verified_cold rejects cache_before.json bytes_used > 0.
            arm_c = _make_arm(
                root, "cold-bytes", run_id="run-cb", cache_mode="verified_cold"
            )
            _write_json(
                arm_c / "cache_before.json",
                _make_node_cache_json(
                    ["n1", "n2"], hits=0, misses=0, errors=1, bytes_used=999999
                ),
            )
            res_cb = verify.verify_cache_state(
                arm_c, arm="cold-bytes", cache_mode="verified_cold"
            )
            self.assertEqual(res_cb.status, "FAIL")
            self.assertIn("bytes_used == 0", res_cb.detail)

            # TraceEvent with worker/tags still enforces v1 schema (rejects run: 123 and unknown key);
            # rawTraceRecord checks run_id against allowed_runs.
            arm_t = _make_arm(root, "tr-arm", run_id="run-t")
            _write_jsonl(
                arm_t / "traces" / "w0.jsonl",
                [
                    {
                        "schema_version": "v1",
                        "ts": "2026-12-30T00:00:01Z",
                        "run": 123,
                        "env": "env-0",
                        "op": "exec",
                        "dur_ms": 5.0,
                        "ok": True,
                        "worker": "w0",
                    }
                ],
            )
            rep_t = json.loads((arm_t / "report.json").read_text(encoding="utf-8"))
            sch_bad, _, _ = verify.verify_events_and_traces(
                arm_t,
                arm="tr-arm",
                report=rep_t,
                allowed_runs={"run-t"},
                trace_captured=True,
            )
            self.assertEqual(sch_bad.status, "FAIL")

            _write_jsonl(
                arm_t / "traces" / "w0.jsonl",
                [
                    {
                        "schema_version": "v1",
                        "ts": "2026-12-30T00:00:01Z",
                        "run_id": "other-arm",
                        "env": "env-0",
                        "instance": "inst-0",
                        "op": "grade",
                        "dur_ms": 5.0,
                        "ok": True,
                    }
                ],
            )
            _, rec_bad, _ = verify.verify_events_and_traces(
                arm_t,
                arm="tr-arm",
                report=rep_t,
                allowed_runs={"run-t"},
                trace_captured=True,
            )
            self.assertEqual(rec_bad.status, "FAIL")
            self.assertIn("other-arm", rec_bad.detail)

            # Signed prefetch_lead_margin_ms / release_overlap_ms accepted in events.
            ev_p = arm_t / "events" / "r2e.jsonl"
            ev_rows = [
                json.loads(line)
                for line in ev_p.read_text(encoding="utf-8").splitlines()
                if line
            ]
            ev_rows[0]["prefetch_lead_margin_ms"] = -12.5
            ev_rows[0]["release_overlap_ms"] = -3.0
            _write_jsonl(ev_p, ev_rows)
            _write_jsonl(
                arm_t / "traces" / "w0.jsonl",
                [
                    {
                        "schema_version": "v1",
                        "ts": "2026-12-30T00:00:01Z",
                        "run": "run-t",
                        "env": f"env-tr-arm-{i}",
                        "instance": f"inst-{i}",
                        "op": "exec",
                        "dur_ms": 5.0,
                        "ok": True,
                    }
                    for i in (1, 2)
                ],
            )
            sch_s, rec_s, _ = verify.verify_events_and_traces(
                arm_t,
                arm="tr-arm",
                report=rep_t,
                allowed_runs={"run-t"},
                trace_captured=True,
            )
            self.assertEqual(sch_s.status, "PASS", sch_s.detail)
            self.assertEqual(rec_s.status, "PASS", rec_s.detail)

        # 7. fault_classification reconciliation, categories, reap orphans/fractional, report.jobs non-object,
        #    non-bool trace_captured, go-* trace join, trace-only events/verl.jsonl, 1e400, 10**400/1, NUL paths.
        with self.assertRaises(verify.InputFormatError):
            verify.strict_json_loads('{"x": 1e400}', source="overflow")
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            arm = _make_arm(root, "fc-arm", run_id="run-fc")
            rep = json.loads((arm / "report.json").read_text(encoding="utf-8"))
            # 10**400 infra_dropped with all_rollouts=1 must FAIL cleanly without OverflowError.
            rep["fault_classification"] = {
                "all_rollouts": 1,
                "infra_dropped": 10**400,
                "tier1_dropped": 10**400,
                "tier2_policy": 0,
                "tier3_dropped": 0,
                "infra_fault_rate": 0.0,
                "target_rate": 0.02,
                "meets_target": False,
            }
            _, rec_huge, _ = verify.verify_events_and_traces(
                arm,
                arm="fc-arm",
                report=rep,
                allowed_runs={"run-fc"},
                trace_captured=True,
            )
            self.assertEqual(rec_huge.status, "FAIL")

            # Non-object report.jobs fails even when events have no job field.
            rep_j = json.loads((arm / "report.json").read_text(encoding="utf-8"))
            rep_j["jobs"] = ["bogus"]
            _, rec_j, _ = verify.verify_events_and_traces(
                arm,
                arm="fc-arm",
                report=rep_j,
                allowed_runs={"run-fc"},
                trace_captured=True,
            )
            self.assertEqual(rec_j.status, "FAIL")
            self.assertIn("report.jobs must be an object", rec_j.detail)

            # Non-bool trace_captured fails TB-1.
            rep_tc = json.loads((arm / "report.json").read_text(encoding="utf-8"))
            rep_tc["trace_captured"] = "false"
            _write_json(arm / "report.json", rep_tc)
            res_tc = verify.verify_expected_arms(root, ["fc-arm"])[0]
            self.assertEqual(res_tc.status, "FAIL")
            self.assertIn("trace_captured", res_tc.detail)

            # Reap name="orphans" count & fractional metrics.orphan_count=1.5 fail reconciliation.
            arm_r = _make_arm(root, "reap-arm", run_id="run-reap")
            rep_r = json.loads((arm_r / "report.json").read_text(encoding="utf-8"))
            _write_jsonl(
                arm_r / "events" / "reap.jsonl",
                [
                    {
                        "ts": "2026-12-30T00:00:02Z",
                        "run": "run-reap",
                        "event": "reap",
                        "name": "orphans",
                        "count": 2,
                        "dur_ms": 1.0,
                        "ok": True,
                    }
                ],
            )
            _, rec_o, _ = verify.verify_events_and_traces(
                arm_r,
                arm="reap-arm",
                report=rep_r,
                allowed_runs={"run-reap"},
                trace_captured=True,
            )
            self.assertEqual(rec_o.status, "FAIL")
            self.assertIn("orphan_count", rec_o.detail)

            _write_jsonl(
                arm_r / "events" / "reap.jsonl",
                [
                    {
                        "ts": "2026-12-30T00:00:02Z",
                        "run": "run-reap",
                        "event": "reap",
                        "dur_ms": 1.0,
                        "ok": True,
                        "metrics": {"orphan_count": 1.5},
                    }
                ],
            )
            _, rec_frac, _ = verify.verify_events_and_traces(
                arm_r,
                arm="reap-arm",
                report=rep_r,
                allowed_runs={"run-reap"},
                trace_captured=True,
            )
            self.assertEqual(rec_frac.status, "FAIL")
            self.assertIn("non-negative integer", rec_frac.detail)

            # Trace-only arm with sole events/verl.jsonl keeps rows in logical_tasks.
            arm_v = _make_arm(root, "verl-only", run_id="run-v")
            (arm_v / "events" / "r2e.jsonl").unlink()
            _write_jsonl(
                arm_v / "events" / "verl.jsonl",
                [
                    {
                        "ts": "2026-12-30T00:00:01Z",
                        "run": "run-v",
                        "event": "task",
                        "job": "r2e",
                        "env": f"env-verl-only-{i}",
                        "instance": f"inst-{i}",
                        "dur_ms": 10.0,
                        "ok": True,
                    }
                    for i in (1, 2)
                ]
                + [
                    {
                        "ts": "2026-12-30T00:00:02Z",
                        "run": "run-v",
                        "event": "reap",
                        "dur_ms": 1.0,
                        "ok": True,
                    }
                ],
            )
            rep_v = json.loads((arm_v / "report.json").read_text(encoding="utf-8"))
            _, rec_v, sum_v = verify.verify_events_and_traces(
                arm_v,
                arm="verl-only",
                report=rep_v,
                allowed_runs={"run-v"},
                trace_captured=True,
            )
            self.assertEqual(rec_v.status, "PASS", rec_v.detail)
            self.assertEqual(sum_v["logical_tasks"], 2)

            # Broken events.jsonl symlink detected by find_event_files.
            arm_bl = root / "arms" / "broken-ev"
            arm_bl.mkdir(parents=True)
            (arm_bl / "events.jsonl").symlink_to(root / "nonexistent.jsonl")
            self.assertEqual(len(verify.find_event_files(arm_bl)), 1)

            # NUL path argument exits 2 cleanly.
            rc_nul, _, _ = _run_cli(
                [
                    "--bundle-dir",
                    f"{root}\x00bad",
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "fc-arm",
                    "--cache-mode",
                    "truly_hot",
                ]
            )
            self.assertEqual(rc_nul, 2)

            # Diagnostic 0-rollout control arm fails TB-7.
            res_d0 = verify.evaluate_diagnostic_profile(
                {
                    "fault_name": "kill",
                    "target_nodes": ["n1"],
                    "expected_infra_faults_min": 1,
                    "observed_infra_faults": 2,
                    "leaked_reward_zero": 0,
                    "leaked_task_errors": 0,
                    "leaked_valid_updates": 0,
                    "orphan_count": 0,
                    "control_run_ids": ["run-c"],
                },
                arm_runs={"ctrl": "run-c", "fault": "run-f"},
                arm_orphans={"ctrl": 0, "fault": 0},
                arm_passing={"ctrl": True, "fault": True},
                arm_infra_fault_counts={"ctrl": 0, "fault": 2},
                arm_observed_nodes={"ctrl": ["n1"], "fault": ["n1"]},
                arm_fault_classifications={
                    "ctrl": {
                        "all_rollouts": 0,
                        "infra_dropped": 0,
                        "infra_fault_rate": 0.0,
                    },
                    "fault": {
                        "all_rollouts": 2,
                        "infra_dropped": 2,
                        "infra_fault_rate": 1.0,
                    },
                },
            )
            self.assertEqual(res_d0.status, "FAIL")
            self.assertIn("all_rollouts > 0", res_d0.detail)

    def test_r2_stats_precision_and_edge_cases(self) -> None:
        """Cover fsum H4 overflow/cancellation, n=1 vs n=2..4, mixed keys, subnormal ratios, round6(-0.0), and large-df t_crit."""
        # H4 on five 1e308 - 0 blocks stays finite PASS (no sum overflow).
        cand_big = {f"b{i}": 0.0 for i in range(5)}
        base_big = {f"b{i}": 1e308 for i in range(5)}
        res_big = verify.evaluate_h4_disk_savings(cand_big, base_big)
        self.assertEqual(res_big.status, "PASS", res_big.detail)

        # H4 cancellation [1e16, 1, 1, 1, -1e16] yields exact mean 0.6 (INCONCLUSIVE rather than FAIL).
        cand_c = {"b0": 0.0, "b1": 0.0, "b2": 0.0, "b3": 0.0, "b4": 1e16}
        base_c = {"b0": 1e16, "b1": 1.0, "b2": 1.0, "b3": 1.0, "b4": 0.0}
        res_can = verify.evaluate_h4_disk_savings(cand_c, base_c)
        self.assertEqual(res_can.status, "INCONCLUSIVE", res_can.detail)
        self.assertAlmostEqual(res_can.metrics["mean_saving_gib"], 0.6, places=6)

        # n=1 with failing point estimate returns FAIL (aligned with n=2..4).
        self.assertEqual(
            verify.evaluate_paired_ratio_gate(
                "T4", {"b0": 10.0}, {"b0": 1.0}, max_ratio=1.0
            ).status,
            "FAIL",
        )
        self.assertEqual(
            verify.evaluate_h4_disk_savings({"b0": 10.0}, {"b0": 1.0}).status,
            "FAIL",
        )

        # Mixed non-string keys return BLOCKED without TypeError.
        res_mix_h3, _ = verify.evaluate_h3_suite({1: {}, "a": {}}, {})
        self.assertEqual(res_mix_h3.status, "BLOCKED")
        chk_mix, _ = verify.evaluate_paired_file({1: {}, "T4": {}})
        self.assertEqual(chk_mix[0].status, "BLOCKED")

        # Subnormal ratio falls back to log(c) - log(b), and round6(-1e-9) normalizes -0.0 -> 0.0.
        res_sub = verify.evaluate_paired_ratio_gate(
            "T4",
            {f"b{i}": 1e-308 for i in range(5)},
            {f"b{i}": 3e15 for i in range(5)},
            max_ratio=1.0,
        )
        self.assertEqual(res_sub.status, "PASS", res_sub.detail)
        z0 = verify.round6(-1e-9)
        self.assertEqual(z0, 0.0)
        self.assertFalse(math.copysign(1.0, z0) < 0.0)

        # Large-df t_crit_95_one_sided precision & huge-int wilson_upper_95 without OverflowError.
        self.assertAlmostEqual(
            verify.t_crit_95_one_sided(10**6), 1.64485515072204, places=12
        )
        self.assertAlmostEqual(
            verify.t_crit_95_one_sided(10**12), 1.644853626952999, places=10
        )
        self.assertAlmostEqual(
            verify.t_crit_95_one_sided(10**18), verify.WILSON_Z_95_ONE_SIDED, places=12
        )
        self.assertEqual(
            verify.t_crit_95_one_sided(10**400), verify.WILSON_Z_95_ONE_SIDED
        )
        self.assertEqual(verify.wilson_upper_95(0, 10**400), 0.0)

    def test_r2_report_lint_and_exit_codes(self) -> None:
        """Cover CRLF fences, hidden HTML/comment/boundary bypasses, percent scope, and chmod 000 exit-2."""
        ssot = {
            "metrics": {
                "t5_infra_fault_rate": 0.42,
                "h4_disk_savings_gib_per_node": 4.0,
            }
        }
        # Valid CRLF report with CRLF fenced code block, data-hidden="false" NOT stripped, and ~~~ fence.
        good_crlf = (
            "# Report\r\n"
            "Run: run-1\r\n"
            '<span data-hidden="false">0.42 <!-- ssot:t5_infra_fault_rate=0.42 --></span>\r\n'
            "Disk: **4.0** <!-- ssot:h4_disk_savings_gib_per_node=4.0 -->\r\n"
            "```md\r\n"
            "999.0 <!-- ssot:bogus=999.0 -->\r\n"
            "```\r\n"
            "~~~\r\n"
            "888.0 <!-- ssot:bogus=888.0 -->\r\n"
            "~~~\r\n"
        )
        res_ok = verify.lint_report_against_ssot(
            good_crlf, ssot, require_run_ids=["run-1"]
        )
        self.assertEqual(res_ok.status, "PASS", res_ok.detail)

        # Bypasses that must FAIL.
        ssot_one = {"metrics": {"t5_infra_fault_rate": 0.42}}
        for bad_md in (
            "```md\r\n0.42 <!-- ssot:t5_infra_fault_rate=0.42 -->\r\n```\r\nrun-1\r\n",
            "<div hidden><div></div>0.42 <!-- ssot:t5_infra_fault_rate=0.42 --></div>\nrun-1",
            "<div style=display:none>0.42 <!-- ssot:t5_infra_fault_rate=0.42 --></div>\nrun-1",
            "<div style='opacity:0'>0.42 <!-- ssot:t5_infra_fault_rate=0.42 --></div>\nrun-1",
            "<template>0.42 <!-- ssot:t5_infra_fault_rate=0.42 --></template>\nrun-1",
            "<script>0.42 <!-- ssot:t5_infra_fault_rate=0.42 --></script>\nrun-1",
            "run-1\n10*0.42 <!-- ssot:t5_infra_fault_rate=0.42 -->",
            "run-1\n-*0.42 <!-- ssot:t5_infra_fault_rate=0.42 -->",
            "run-1\n**0.42 <!-- ssot:t5_infra_fault_rate=0.42 -->",
            "run-1\n1:0.42 <!-- ssot:t5_infra_fault_rate=0.42 -->",
            "run-1\n0.42 <!-- ssot:t5_infra_fault_rate=0.42\n-->",
            "run-1\n0.42 <!-- ssot:t5_infra_fault_rate=0.42 > -->",
            "run-1\n`0.42 <!-- ssot:t5_infra_fault_rate=0.42 -->`",
            "run-1\n    0.42 <!-- ssot:t5_infra_fault_rate=0.42 -->",
            "run-1\n\t0.42 <!-- ssot:t5_infra_fault_rate=0.42 -->",
            '<span title="run-1">0.42 <!-- ssot:t5_infra_fault_rate=0.42 --></span>',
        ):
            self.assertEqual(
                verify.lint_report_against_ssot(
                    bad_md, ssot_one, require_run_ids=["run-1"]
                ).status,
                "FAIL",
                f"expected FAIL for {bad_md!r}",
            )

        # tolerance=NaN, comment-only report on empty metrics, and % scaling on H4 GiB all FAIL.
        self.assertEqual(
            verify.lint_report_against_ssot(
                "run-1\n0.42 <!-- ssot:t5_infra_fault_rate=0.42 -->",
                ssot_one,
                tolerance=float("nan"),
            ).status,
            "FAIL",
        )
        self.assertEqual(
            verify.lint_report_against_ssot(
                "<!-- just a comment -->", {"metrics": {}}
            ).status,
            "FAIL",
        )
        self.assertEqual(
            verify.lint_report_against_ssot(
                "run-1\n400% <!-- ssot:h4_disk_savings_gib_per_node=4.0 -->",
                {"metrics": {"h4_disk_savings_gib_per_node": 4.0}},
            ).status,
            "FAIL",
        )

        # Missing CLI files and chmod 000 unreadable files exit 2 consistently across readers.
        if os.geteuid() != 0:
            with tempfile.TemporaryDirectory() as td:
                root = Path(td) / "bundle"
                _make_arm(root, "p-arm", run_id="run-p")
                missing = Path(td) / "does_not_exist.json"
                for flag in (
                    "--attempts-json",
                    "--paired-json",
                    "--gcs-receipt",
                    "--report-md",
                    "--gate3-audit",
                ):
                    rc_m, _, _ = _run_cli(
                        [
                            "--bundle-dir",
                            str(root),
                            "--profile",
                            "standard",
                            "--expected-arm",
                            "p-arm",
                            "--cache-mode",
                            "truly_hot",
                            flag,
                            str(missing),
                        ]
                    )
                    self.assertEqual(rc_m, 2, f"missing {flag} should exit 2")

                for rel in (
                    "arms/p-arm/cache_before.json",
                    "arms/p-arm/events/r2e.jsonl",
                    "arms/p-arm/traces/w0.jsonl",
                ):
                    target = root / rel
                    target.chmod(0o000)
                    try:
                        rc_p, _, _ = _run_cli(
                            [
                                "--bundle-dir",
                                str(root),
                                "--profile",
                                "standard",
                                "--expected-arm",
                                "p-arm",
                                "--cache-mode",
                                "truly_hot",
                            ]
                        )
                        self.assertEqual(rc_p, 2, f"chmod 000 on {rel} should exit 2")
                    finally:
                        target.chmod(0o644)

                unreadable = Path(td) / "unreadable.json"
                unreadable.write_text("{}\n", encoding="utf-8")
                unreadable.chmod(0o000)
                try:
                    for flag in ("--gcs-receipt", "--gate3-audit", "--report-md"):
                        rc_u, _, _ = _run_cli(
                            [
                                "--bundle-dir",
                                str(root),
                                "--profile",
                                "standard",
                                "--expected-arm",
                                "p-arm",
                                "--cache-mode",
                                "truly_hot",
                                flag,
                                str(unreadable),
                            ]
                        )
                        self.assertEqual(rc_u, 2, f"chmod 000 on {flag} should exit 2")
                finally:
                    unreadable.chmod(0o644)

    def test_r2_mutation_kills_and_cli_e2e(self) -> None:
        """Exercise CLI with --attempts-json/--paired-json (with H4)/--ssot-out/Gate 3 and kill remaining gate mutations."""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "bundle"
            # Name arm "scheduled_rollouts" to prove denominators.{arms,t5} never collide.
            _make_arm(root, "scheduled_rollouts", run_id="run-sr")

            attempts_p = _write_json(
                Path(td) / "attempts.json",
                {
                    "scheduled_rollout_ids": [f"r{i}" for i in range(150)],
                    "attempts": [
                        {
                            "rollout_id": f"r{i}",
                            "retry_index": 0,
                            "outcome": "valid_grade",
                        }
                        for i in range(150)
                    ],
                },
            )
            paired_p = _write_json(
                Path(td) / "paired.json",
                {
                    "T4": {
                        "candidate": {f"b{i}": 0.8 for i in range(5)},
                        "baseline": {f"b{i}": 1.0 for i in range(5)},
                    },
                    "H4": {
                        "candidate": {f"b{i}": 10.0 for i in range(5)},
                        "baseline": {f"b{i}": 20.0 for i in range(5)},
                    },
                },
            )
            ssot_out = Path(td) / "ssot.json"

            # Pass 1 via CLI main() with --attempts-json, --paired-json, --ssot-out.
            rc1, out1, _ = _run_cli(
                [
                    "--bundle-dir",
                    str(root),
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "scheduled_rollouts",
                    "--cache-mode",
                    "truly_hot",
                    "--attempts-json",
                    str(attempts_p),
                    "--paired-json",
                    str(paired_p),
                    "--ssot-out",
                    str(ssot_out),
                ]
            )
            self.assertEqual(rc1, 0, out1)
            ssot_doc = json.loads(ssot_out.read_text(encoding="utf-8"))
            self.assertIn("scheduled_rollouts", ssot_doc["denominators"]["arms"])
            self.assertEqual(ssot_doc["denominators"]["t5"]["scheduled_rollouts"], 150)
            self.assertIn("attempts_json", ssot_doc["external_inputs"])
            self.assertIn("paired_json", ssot_doc["external_inputs"])
            self.assertAlmostEqual(
                ssot_doc["metrics"]["h4_disk_savings_gib_per_node"], 10.0, places=6
            )
            self.assertIn("t5_infra_fault_rate", ssot_doc["metrics"])
            self.assertIn("t5_wilson_upper_95", ssot_doc["metrics"])
            self.assertEqual(ssot_doc["metrics"]["t5_infra_fault_rate"], 0.0)

            # Build GCS receipt, report, and Gate 3 audit for Pass 2 -> PUBLISH_GATE_READY.
            objs = []
            for p in sorted(root.rglob("*")):
                if p.is_file():
                    rel = p.relative_to(root).as_posix()
                    sz, sha, md5 = verify.hash_file_digests(p)
                    objs.append(
                        {
                            "path": rel,
                            "gcs_uri": f"gs://bkt/2026-12-30_a-1_b_c_traced/{rel}",
                            "size_bytes": sz,
                            "sha256": sha,
                            "md5_base64": md5,
                            "generation": "42",
                        }
                    )
            rcpt_p = _write_json(
                Path(td) / "gcs_receipt.json",
                {
                    "schema_version": "trellis-gcs-receipt-v1",
                    "bucket": "bkt",
                    "prefix": "2026-12-30_a-1_b_c_traced",
                    "objects": objs,
                },
            )
            rep_lines = ["# Report", "Run: run-sr"]
            for mk, mv in sorted(ssot_doc["metrics"].items()):
                rep_lines.append(f"- {mk}: {mv} <!-- ssot:{mk}={mv} -->")
            rep_p = Path(td) / "report.md"
            rep_p.write_text("\n".join(rep_lines) + "\n", encoding="utf-8")

            audit_doc = {
                "schema_version": "trellis-gate3-audit-v1",
                "verdict": "PASS",
                "auditor_model": "anthropic/claude-4",
                "generator_model": "google/gemini-3.1-pro",
                "audited_at": "2026-12-30T00:00:00Z",
                "ssot_core_sha256": ssot_doc["ssot_core_sha256"],
                "gcs_receipt_sha256": verify.sha256_file(rcpt_p),
                "report_sha256": verify.sha256_file(rep_p),
            }
            audit_p = _write_json(Path(td) / "audit.json", audit_doc)

            rc2, out2, _ = _run_cli(
                [
                    "--bundle-dir",
                    str(root),
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "scheduled_rollouts",
                    "--cache-mode",
                    "truly_hot",
                    "--attempts-json",
                    str(attempts_p),
                    "--paired-json",
                    str(paired_p),
                    "--gcs-receipt",
                    str(rcpt_p),
                    "--report-md",
                    str(rep_p),
                    "--gate3-audit",
                    str(audit_p),
                    "--ssot-out",
                    str(ssot_out),
                ]
            )
            self.assertEqual(rc2, 0, out2)
            self.assertEqual(
                json.loads(out2)["publish_gate_status"], "PUBLISH_GATE_READY"
            )

            # Swapping --attempts-json (even with identical rounded metrics) changes external_inputs
            # and ssot_core_sha256, causing Gate 3 replay to FAIL.
            attempts_swapped = _write_json(
                Path(td) / "attempts_swapped.json",
                {
                    "scheduled_rollout_ids": [f"r{i}" for i in range(150)],
                    "attempts": [
                        {
                            "rollout_id": f"r{i}",
                            "retry_index": 0,
                            "outcome": "infra_fault",
                        }
                        for i in range(150)
                    ]
                    + [
                        {
                            "rollout_id": f"r{i}",
                            "retry_index": 1,
                            "outcome": "valid_grade",
                        }
                        for i in range(150)
                    ],
                },
            )
            rc_swap, _, _ = _run_cli(
                [
                    "--bundle-dir",
                    str(root),
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "scheduled_rollouts",
                    "--cache-mode",
                    "truly_hot",
                    "--attempts-json",
                    str(attempts_swapped),
                    "--paired-json",
                    str(paired_p),
                    "--gcs-receipt",
                    str(rcpt_p),
                    "--report-md",
                    str(rep_p),
                    "--gate3-audit",
                    str(audit_p),
                ]
            )
            self.assertEqual(rc_swap, 1)

            # build_ssot raises ValueError on NaN metric and rounds finite metrics.
            with self.assertRaises(ValueError):
                verify.build_ssot(
                    profile="standard",
                    cache_mode="truly_hot",
                    arms={},
                    denominators={},
                    metrics={"m": float("nan")},
                    checks=[],
                )
            built_m = verify.build_ssot(
                profile="standard",
                cache_mode="truly_hot",
                arms={},
                denominators={},
                metrics={"m": 1.1234567},
                checks=[],
            )
            self.assertEqual(built_m["metrics"]["m"], 1.123457)

            # Gate 3 isolated failures: verdict, gcs_receipt_sha256, report_sha256, stale core, vendor/, ssot={}.
            for field, val, want_msg in (
                ("verdict", "FAIL", "verdict must be 'PASS'"),
                ("gcs_receipt_sha256", "0" * 64, "gcs_receipt_sha256"),
                ("report_sha256", "0" * 64, "report_sha256"),
                ("auditor_model", "vendor/", "non-empty model id"),
            ):
                mut_a = dict(audit_doc)
                mut_a[field] = val
                p_a = _write_json(Path(td) / f"audit_{field}.json", mut_a)
                res_a, _ = verify.verify_gate3_audit_receipt(
                    p_a,
                    ssot=ssot_doc,
                    expected_gcs_receipt_sha256=audit_doc["gcs_receipt_sha256"],
                    expected_report_sha256=audit_doc["report_sha256"],
                )
                self.assertEqual(res_a.status, "FAIL")
                self.assertIn(want_msg, res_a.detail)

            stale_ssot = dict(ssot_doc)
            stale_ssot["ssot_core_sha256"] = "0" * 64
            res_stale, _ = verify.verify_gate3_audit_receipt(
                audit_p,
                ssot=stale_ssot,
                expected_gcs_receipt_sha256=audit_doc["gcs_receipt_sha256"],
                expected_report_sha256=audit_doc["report_sha256"],
            )
            self.assertEqual(res_stale.status, "FAIL")
            self.assertIn("stale", res_stale.detail)

            res_empty_s, _ = verify.verify_gate3_audit_receipt(
                audit_p,
                ssot={},
                expected_gcs_receipt_sha256=audit_doc["gcs_receipt_sha256"],
                expected_report_sha256=audit_doc["report_sha256"],
            )
            self.assertEqual(res_empty_s.status, "FAIL")
            self.assertIn("missing required core keys", res_empty_s.detail)

            # Isolated GCS mutations: gcs_uri, size_bytes, generation.
            for key_name, bad_v, want_sub in (
                ("gcs_uri", "gs://bkt/wrong/path", "gcs_uri"),
                ("size_bytes", 999999, "size_bytes"),
                ("generation", "0", "generation"),
            ):
                m_rcpt = json.loads(rcpt_p.read_text(encoding="utf-8"))
                m_rcpt["objects"][0][key_name] = bad_v
                p_m = _write_json(Path(td) / f"rcpt_{key_name}.json", m_rcpt)
                res_g = verify.verify_gcs_receipt(root, p_m, bundle_has_traces=True)[0]
                self.assertEqual(res_g.status, "FAIL")
                self.assertIn(want_sub, res_g.detail)

            # Isolated cold_reset_receipt.json errors + cold_misses_delta + cache_node_mismatch + counter_reset + warm_set_eq.
            arm_cold = _make_arm(
                root, "cold-iso", run_id="run-ci", cache_mode="verified_cold"
            )
            crr_p = arm_cold / "cold_reset_receipt.json"
            orig_crr = json.loads(crr_p.read_text(encoding="utf-8"))
            crr_p.unlink()
            self.assertIn(
                "missing required cold_reset_receipt.json",
                verify.verify_cache_state(
                    arm_cold, arm="cold-iso", cache_mode="verified_cold"
                ).detail,
            )
            for mut_crr, want_sub in (
                (["not-an-obj"], "expected JSON object"),
                (dict(orig_crr, schema_version="bad"), "schema_version"),
                (dict(orig_crr, reset_completed_at="not-a-date"), "reset_completed_at"),
                (dict(orig_crr, verified_empty_bytes=False), "verified_empty_bytes"),
                (dict(orig_crr, nodes=[]), "non-empty list"),
                (dict(orig_crr, nodes=["n1", "n1"]), "duplicates"),
                (dict(orig_crr, nodes=["n1"]), "receipt nodes"),
                (dict(orig_crr, nodes=["n1", "n2", "n3"]), "receipt nodes"),
            ):
                _write_json(crr_p, mut_crr)
                res_crr = verify.verify_cache_state(
                    arm_cold, arm="cold-iso", cache_mode="verified_cold"
                )
                self.assertEqual(res_crr.status, "FAIL")
                self.assertIn(want_sub, res_crr.detail)
            _write_json(crr_p, orig_crr)

            # cold_misses_delta == 0 fails.
            _write_json(
                arm_cold / "cache_after.json",
                _make_node_cache_json(["n1", "n2"], hits=0, misses=0, errors=1),
            )
            self.assertIn(
                "misses_delta > 0",
                verify.verify_cache_state(
                    arm_cold, arm="cold-iso", cache_mode="verified_cold"
                ).detail,
            )
            _write_json(
                arm_cold / "cache_after.json",
                _make_node_cache_json(["n1", "n2"], hits=0, misses=5, errors=1),
            )

            # Isolated cache_node_mismatch, counter_reset, warm_set_eq.
            arm_hot = _make_arm(root, "hot-iso", run_id="run-hi")
            _write_json(
                arm_hot / "cache_after.json",
                _make_node_cache_json(["n1"], hits=15, misses=0, errors=1),
            )
            self.assertIn(
                "node set mismatch",
                verify.verify_cache_state(
                    arm_hot, arm="hot-iso", cache_mode="truly_hot"
                ).detail,
            )
            _write_json(
                arm_hot / "cache_after.json",
                _make_node_cache_json(["n1", "n2"], hits=5, misses=0, errors=1),
            )
            self.assertIn(
                "counter reset",
                verify.verify_cache_state(
                    arm_hot, arm="hot-iso", cache_mode="truly_hot"
                ).detail,
            )
            _write_json(
                arm_hot / "cache_after.json",
                _make_node_cache_json(["n1", "n2"], hits=15, misses=0, errors=1),
            )
            _write_json(
                arm_hot / "trellis_warm_coverage.json",
                {
                    "expected": [
                        {"node": "n1", "digest": "sha256:aaa", "role": "rollout"},
                        {"node": "n2", "digest": "sha256:aaa", "role": "rollout"},
                    ],
                    "observed": [
                        {"node": "n1", "digest": "sha256:bbb", "role": "rollout"},
                        {"node": "n2", "digest": "sha256:aaa", "role": "rollout"},
                    ],
                },
            )
            self.assertIn(
                "expected != observed",
                verify.verify_cache_state(
                    arm_hot, arm="hot-iso", cache_mode="truly_hot"
                ).detail,
            )

            # Isolated report_jobs_missing, report_jobs_extra, report_jobs_strict_int,
            # raw_tasks, raw_failed, reap_seen, trace_truncated_lines.
            arm_rec = _make_arm(root, "rec-iso", run_id="run-ri")
            base_rep = json.loads((arm_rec / "report.json").read_text(encoding="utf-8"))
            for mut_rep, want_sub in (
                (
                    {k: v for k, v in base_rep.items() if k != "jobs"},
                    "report.jobs is missing",
                ),
                (
                    dict(base_rep, jobs={"r2e": {"tasks": 2}, "extra": {"tasks": 1}}),
                    "unmatched report.jobs",
                ),
                (dict(base_rep, jobs={"r2e": {"tasks": True}}), "report.jobs"),
                (dict(base_rep, jobs={"r2e": {"tasks": 2.0}}), "report.jobs"),
                (dict(base_rep, tasks=99), "raw task events"),
                (dict(base_rep, failed=1), "raw failed task events"),
            ):
                _, r_iso, _ = verify.verify_events_and_traces(
                    arm_rec,
                    arm="rec-iso",
                    report=mut_rep,
                    allowed_runs={"run-ri"},
                    trace_captured=True,
                )
                self.assertEqual(r_iso.status, "FAIL")
                self.assertIn(want_sub, r_iso.detail)

            for field, val, want_sub in (
                ("reap_seen", False, "reap_seen"),
                ("trace_truncated_lines", 1, "trace_truncated_lines"),
            ):
                _write_json(arm_rec / "report.json", dict(base_rep, **{field: val}))
                res_tb1 = verify.verify_expected_arms(
                    root, ["scheduled_rollouts", "cold-iso", "hot-iso", "rec-iso"]
                )[0]
                self.assertEqual(res_tb1.status, "FAIL")
                self.assertIn(want_sub, res_tb1.detail)
            _write_json(arm_rec / "report.json", base_rep)

            # Isolated lint_unknown_key, lint_tag_drift, t5_missing_extra, diag_obs_lt_min, diag_orphan_xcheck.
            self.assertIn(
                "unknown SSOT metric key",
                verify.lint_report_against_ssot(
                    "0.5 <!-- ssot:unknown_k=0.5 -->", {"metrics": {}}
                ).detail,
            )
            self.assertIn(
                "drifts from SSOT",
                verify.lint_report_against_ssot(
                    "0.5 <!-- ssot:t4_ratio=0.9 -->", {"metrics": {"t4_ratio": 0.5}}
                ).detail,
            )
            self.assertIn(
                "missing scheduled rollout IDs",
                verify.evaluate_organic_t5(
                    {"r1", "r2"},
                    [{"rollout_id": "r1", "retry_index": 0, "outcome": "valid_grade"}],
                ).detail,
            )
            self.assertIn(
                "expected_infra_faults_min",
                verify.evaluate_diagnostic_profile(
                    {
                        "fault_name": "f",
                        "target_nodes": ["n1"],
                        "expected_infra_faults_min": 5,
                        "observed_infra_faults": 2,
                        "leaked_reward_zero": 0,
                        "leaked_task_errors": 0,
                        "leaked_valid_updates": 0,
                        "orphan_count": 0,
                        "control_run_ids": ["run-c"],
                    },
                    arm_runs={"c": "run-c", "f": "run-f"},
                    arm_orphans={"c": 0, "f": 0},
                    arm_passing={"c": True, "f": True},
                ).detail,
            )
            self.assertIn(
                "report.json total orphans",
                verify.evaluate_diagnostic_profile(
                    {
                        "fault_name": "f",
                        "target_nodes": ["n1"],
                        "expected_infra_faults_min": 1,
                        "observed_infra_faults": 2,
                        "leaked_reward_zero": 0,
                        "leaked_task_errors": 0,
                        "leaked_valid_updates": 0,
                        "orphan_count": 0,
                        "control_run_ids": ["run-c"],
                    },
                    arm_runs={"c": "run-c", "f": "run-f"},
                    arm_orphans={"c": 0, "f": 1},
                    arm_passing={"c": True, "f": True},
                ).detail,
            )

            # validate_ssot_out_path: symlink, missing-input alias, existing FIFO, and symlinked external arm.
            sym_out = Path(td) / "sym_ssot.json"
            sym_out.symlink_to(Path(td) / "real_target.json")
            with self.assertRaisesRegex(
                verify.InputFormatError, "must not be a symlink"
            ):
                verify.validate_ssot_out_path(sym_out, bundle_dir=root, input_paths=[])

            missing_alias = Path(td) / "missing_both.json"
            with self.assertRaises(verify.InputFormatError):
                verify.validate_ssot_out_path(
                    missing_alias, bundle_dir=root, input_paths=[missing_alias]
                )

            fifo_out = Path(td) / "out.fifo"
            os.mkfifo(fifo_out)
            with self.assertRaises(verify.InputFormatError):
                verify.validate_ssot_out_path(fifo_out, bundle_dir=root, input_paths=[])

            # Symlinked external arm does NOT allow --ssot-out to overwrite outside/report.json.
            outside = Path(td) / "outside"
            outside.mkdir()
            outside_rep = outside / "report.json"
            outside_rep.write_text('{"keep": true}\n', encoding="utf-8")
            sym_bundle = Path(td) / "sym_bundle"
            (sym_bundle / "arms").mkdir(parents=True)
            (sym_bundle / "arms" / "link").symlink_to(outside)
            rc_sym, _, _ = _run_cli(
                [
                    "--bundle-dir",
                    str(sym_bundle),
                    "--profile",
                    "standard",
                    "--expected-arm",
                    "link",
                    "--cache-mode",
                    "truly_hot",
                    "--ssot-out",
                    str(outside_rep),
                ]
            )
            self.assertEqual(rc_sym, 1)
            self.assertEqual(
                outside_rep.read_text(encoding="utf-8"), '{"keep": true}\n'
            )


if __name__ == "__main__":
    unittest.main()
