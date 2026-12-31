# Trellis Parity Benchmark Verifier (`benchmarking/trellis`)

`verify.py` is a Python 3.10+ standard-library CLI that verifies staged multi-arm Trellis parity
benchmark bundles produced by `cmd/benchmarking/bench` and `cmd/benchmarking/swebench-loader`,
evaluates organic `T5` and block-paired `T4`/`T6`/`H3`/`H4` statistical gates, extracts a
deterministic single-source-of-truth summary (`ssot.json`), checks offline GCS archive receipts,
and lints rendered Markdown reports against `ssot.json` under the Gate 3 publish gate.

For the full design and acceptance criteria (`TB-1` to `TB-14`), see
[`docs/plans/trellis-benchmark/README.md`](../../docs/plans/trellis-benchmark/README.md) and
[`docs/plans/trellis-benchmark/acceptance-criteria.md`](../../docs/plans/trellis-benchmark/acceptance-criteria.md).

## CLI Usage and Flags

All 11 CLI flags:

```bash
python3 benchmarking/trellis/verify.py \
  --bundle-dir /path/to/bundle \
  --profile {standard|diagnostic} \
  --expected-arm <arm> [--expected-arm <arm> ...] \
  --cache-mode {truly_hot|verified_cold|natural_mixed} \
  [--attempts-json /path/to/attempts.json] \
  [--diagnostic-json /path/to/diagnostic.json] \
  [--paired-json /path/to/paired.json] \
  [--gcs-receipt /path/to/bundle/gcs_verification_receipt.json] \
  [--report-md /path/to/BENCHMARK_REPORT.md] \
  [--gate3-audit /path/to/gate3_audit.json] \
  [--ssot-out /path/to/outside/ssot.json]
```

- `--bundle-dir`: staged bundle root containing `arms/<arm>/` subdirectories (no symlinks anywhere).
- `--profile`: `standard` (rejects `--diagnostic-json`) or `diagnostic` (requires `--diagnostic-json`
  and waives only exact Rule 4 `failed_creates` validity reasons).
- `--expected-arm` (repeatable): expected arm directory names under `arms/`. Python/fleet arms must
  have `TraceEvent` JSONL records; Go OTLP arms (`go`, `go-none`, `go-direct`, `go-direct-none`,
  `go-*`) may have empty trace sets unless `report.json` sets `trace_captured: true`.
- `--cache-mode`: `truly_hot`, `verified_cold`, or `natural_mixed`.
- `--attempts-json`: optional `T5` rollout attempts file (omitting marks `TB-6:organic_t5` as
  `SKIPPED`).
- `--diagnostic-json`: required in `diagnostic` profile, rejected in `standard` profile.
- `--paired-json`: optional block-paired `T4`/`T6`/`H3`/`H4` gate input (omitting marks
  `TB-8:paired` as `SKIPPED`).
- `--gcs-receipt`: optional offline `gcs_verification_receipt.json` check.
- `--report-md`: optional rendered Markdown report to lint against `ssot.json`.
- `--gate3-audit`: optional `trellis-gate3-audit-v1` receipt for Gate 3 publish evaluation.
- `--ssot-out`: optional output path for canonical `ssot.json`. Must stay outside `--bundle-dir`,
  must not be a symlink, and must not alias any input or bundle file.

## Exit Codes and Two-Step Gate 3 Flow

- `0`: all invoked checks passed. When `--gate3-audit` is omitted (pass 1), `verify.py` exits `0`
  with `publish_gate_status: "PUBLISH_GATE_BLOCKED"` so pass 1 emits `ssot.json` and
  `ssot_core_sha256` for the independent Gate 3 auditor.
- `1`: any invoked verification check failed (`FAIL`, `INCONCLUSIVE`, or `BLOCKED`), or
  `--gate3-audit` was provided and `publish_gate_status` stayed `PUBLISH_GATE_BLOCKED`. Only omitted
  optional gates (`SKIPPED`) are exit-`0` neutral.
- `2`: CLI argument error, unreadable file / `OSError`, invalid UTF-8, malformed JSON, or duplicate
  JSON object keys.

Two-step publish workflow:

1. **Pass 1** (local verification + SSOT emission, without `--gate3-audit`): run `verify.py` with
   `--gcs-receipt`, `--report-md`, and `--ssot-out /tmp/ssot.json`. Exits `0` on local pass and
   prints `ssot_core_sha256` with `publish_gate_status: "PUBLISH_GATE_BLOCKED"`.
2. **Pass 2** (publish gate): have a distinct auditor model review the bundle, report, and
   `ssot.json`, write `gate3_audit.json`, and re-run `verify.py` with `--gate3-audit`. Exits `0`
   with `publish_gate_status: "PUBLISH_GATE_READY"` iff all checks and bindings pass.

## Report SSOT Tag Syntax

Visible rendered numbers in `--report-md` are bound to `ssot["metrics"]` keys using inline HTML
comments on the same line (horizontal whitespace and matched Markdown emphasis only between number
and tag):

```markdown
- T5 infra fault rate: **1.5%** <!-- ssot:t5_infra_fault_rate=0.015 -->
- T5 95% Wilson upper bound: **1.9%** <!-- ssot:t5_wilson_upper_95=0.019 -->
- T4 startup ratio: `0.95` <!-- ssot:t4_ratio=0.95 -->
- T4 95% upper bound: `0.98` <!-- ssot:t4_ratio_upper_95=0.98 -->
```

Exported `ssot["metrics"]` keys include:

- From `--attempts-json` (when `n > 0`): `t5_infra_fault_rate`, `t5_wilson_upper_95`.
- From `--paired-json`: `t4_ratio`, `t4_ratio_upper_95`; `t6_ratio`, `t6_ratio_upper_95`;
  `h3_first_cmd_ratio`, `h3_first_cmd_ratio_upper_95`, `h3_attach_ratio`,
  `h3_attach_ratio_upper_95`, `h3_tool_calls_ratio`, `h3_tool_calls_ratio_upper_95`,
  `h3_task_total_ratio`, `h3_task_total_ratio_upper_95`, `h3_wall_clock_ratio`,
  `h3_wall_clock_ratio_upper_95`; `h4_disk_savings_gib_per_node`,
  `h4_disk_savings_gib_per_node_lower_95`.

Fenced code blocks (` ``` ` and `~~~`), indented code blocks, tags inside inline code (plain
backtick-formatted visible numbers and run IDs outside tags remain visible), `[//]: # (...)`
reference comments, hidden HTML elements (`hidden`, `display:none`, `visibility:hidden`,
`opacity:0`, `<template>`, `<script>`, `<style>`), and non-SSOT HTML comments are ignored. Every
metric in `ssot["metrics"]` must be tagged and match both the visible number (with `%` scaling
allowed only for rate and ratio metrics: `t5_*` and `*_ratio*`) and the tag value within `1e-6`.
Every arm's `report.json` `run` value must also appear as a token-bounded string in visible report
text (after stripping SSOT comments and HTML tags). Untagged prose numbers remain unchecked.

## Custom JSON Schemas

1. `trellis_warm_coverage.json` (required in `arms/<arm>/` for `truly_hot`):

   ```json
   {
     "expected": [{"node": "n1", "digest": "sha256:abc", "role": "rollout"}],
     "observed": [{"node": "n1", "digest": "sha256:abc", "role": "rollout"}]
   }
   ```

2. `cold_reset_receipt.json` (required in `arms/<arm>/` for `verified_cold`):

   ```json
   {
     "schema_version": "trellis-cold-reset-v1",
     "nodes": ["n1", "n2"],
     "reset_completed_at": "2026-12-30T00:00:00Z",
     "verified_empty_bytes": true
   }
   ```

3. `--attempts-json` (`T5`, closed `outcome` enum: `"valid_grade"`, `"infra_fault"`,
   `"policy_timeout"`, `"cancel"`, `"context_cap_skip"`):

   ```json
   {
     "scheduled_rollout_ids": ["r1", "r2"],
     "attempts": [
       {"rollout_id": "r1", "retry_index": 0, "outcome": "infra_fault"},
       {"rollout_id": "r1", "retry_index": 1, "outcome": "valid_grade"},
       {"rollout_id": "r2", "retry_index": 0, "outcome": "valid_grade"}
     ]
   }
   ```

4. `--diagnostic-json` (required when `--profile diagnostic`):

   ```json
   {
     "fault_name": "node-kill",
     "target_nodes": ["n1"],
     "expected_infra_faults_min": 1,
     "observed_infra_faults": 2,
     "leaked_reward_zero": 0,
     "leaked_task_errors": 0,
     "leaked_valid_updates": 0,
     "orphan_count": 0,
     "control_run_ids": ["run-ctrl"]
   }
   ```

5. `--paired-json` (optional keys `T4`, `T6`, `H3`, `H4`; no custom threshold overrides):

   ```json
   {
     "T4": {"candidate": {"b1": 1.0}, "baseline": {"b1": 1.1}},
     "T6": {"candidate": {"b1": 10.0}, "baseline": {"b1": 10.0}},
     "H3": {
       "candidate": {
         "first_cmd": {"b1": 1.0}, "attach": {"b1": 1.0},
         "tool_calls": {"b1": 1.0}, "task_total": {"b1": 1.0}, "wall_clock": {"b1": 1.0}
       },
       "baseline": {
         "first_cmd": {"b1": 1.1}, "attach": {"b1": 1.1},
         "tool_calls": {"b1": 1.1}, "task_total": {"b1": 1.1}, "wall_clock": {"b1": 1.1}
       }
     },
     "H4": {"candidate": {"b1": 1.0}, "baseline": {"b1": 5.0}}
   }
   ```

6. `gcs_verification_receipt.json` (`--gcs-receipt`, offline local-vs-receipt check):

   ```json
   {
     "schema_version": "trellis-gcs-receipt-v1",
     "bucket": "my-bench-bucket",
     "prefix": "2026-12-30_qwen3.5-35b_r2e-gym_trellis_traced",
     "objects": [
       {
         "path": "arms/py-arm/report.json",
         "gcs_uri": "gs://my-bench-bucket/2026-12-30_qwen3.5-35b_r2e-gym_trellis_traced/arms/py-arm/report.json",
         "size_bytes": 123,
         "sha256": "<64-lowercase-hex>",
         "md5_base64": "<base64-md5>",
         "generation": "1"
       }
     ]
   }
   ```

7. `gate3_audit.json` (`--gate3-audit`, unsigned self-attested cross-model audit):

   ```json
   {
     "schema_version": "trellis-gate3-audit-v1",
     "verdict": "PASS",
     "auditor_model": "claude-opus-4-6",
     "generator_model": "gemini-3.1-pro",
     "audited_at": "2026-12-30T01:00:00Z",
     "ssot_core_sha256": "<64-lowercase-hex>",
     "gcs_receipt_sha256": "<64-lowercase-hex>",
     "report_sha256": "<64-lowercase-hex>"
   }
   ```

## Known Limits

- **Offline GCS receipt check**: `--gcs-receipt` verifies local bundle bytes against the manifest
  without querying GCS, checking `metageneration`, `time_deleted`, or remote retention locks.
- **Unsigned Gate 3 receipt**: `trellis-gate3-audit-v1` is an unsigned self-attested JSON receipt;
  cryptographic signing is out of scope.
- **Untagged prose numbers**: `--report-md` linting enforces all `<!-- ssot:... -->` tags and
  requires every metric in `ssot["metrics"]` to be tagged; untagged prose numbers remain unchecked.

## Running Tests

```bash
python3 -m unittest discover -s benchmarking/trellis -p 'test_*.py' -v
python -m pytest benchmarking/trellis -v
ruff check benchmarking/trellis
```
