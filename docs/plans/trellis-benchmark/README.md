# Plan: Trellis Parity Benchmark Verifier (`benchmarking/trellis`)

Status: describes `main` at `bf485b85`. The acceptance criteria are in
[acceptance-criteria.md](./acceptance-criteria.md) (`TB-1` to `TB-14`, all `open`).

## 1. Goal and Definitions

`benchmarking/trellis/verify.py` is a standalone, Python 3.10+ standard-library CLI that verifies
multi-arm parity benchmark bundles, evaluates block-paired non-inferiority gates, extracts a
deterministic single-source-of-truth summary (`ssot.json`), checks offline GCS archive receipts, and
lints rendered Markdown benchmark reports against `ssot.json` before publication.

Terms used across this plan:

- **Trellis**: the 3-tier fault classification taxonomy defined in
  [`docs/glossary.md`](../../glossary.md) and
  [`internal/benchmarking/schema/report.go`](../../../internal/benchmarking/schema/report.go)
  (`tier1_before_episode`, `tier2_policy`, `tier3_during_episode`; tiers 1 and 3 are infrastructure
  faults, while tier 2 is policy/budget).
- **T4, T5, T6, H3, H4**: named parity gates whose exact metrics, formulas, and thresholds are
  defined self-contained in Sections 6 and 8 below (no external or private preregistration document
  is required to implement or test them).
- **SSOT (`ssot.json`)**: deterministic machine-readable summary extracted from verified bundle
  artifacts and gate results.
- **Gate 3**: an independent cross-model audit check (`trellis-gate3-audit-v1`) required to flip
  `publish_gate_status` from `PUBLISH_GATE_BLOCKED` to `PUBLISH_GATE_READY`.

### Reuse and Layering

- `verify.py` is kept as a standalone Python stdlib CLI rather than extending
  [`cmd/benchmarking/bench`](../../../cmd/benchmarking/bench) so multi-arm statistical gates,
  offline archive checks, and report linting remain decoupled from the Go cluster runner.
- It uses Python 3.10+ standard library only (zero third-party runtime packages) and imports nothing
  from `integrations/`, `examples/`, or framework modules (enforced by
  [`hack/verify/layers.py`](../../../hack/verify/layers.py)).
- For native `v1` JSON schema checks, `verify.py` reuses
  [`internal/benchmarking/schema/validate_schema.py`](../../../internal/benchmarking/schema/validate_schema.py)
  and [`internal/benchmarking/schema/v1/`](../../../internal/benchmarking/schema/v1/) (permitted by
  `hack/verify/layers.py`), paired with a `ValidTraceOps` parity test against
  [`internal/benchmarking/schema/trace.go`](../../../internal/benchmarking/schema/trace.go) so
  Python validation cannot drift from Go.

## 2. CLI Contract, Exit Codes, and Error Handling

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
  [--ssot-out /path/to/ssot.json]
```

- **Required flags**: `--bundle-dir`, `--profile`, at least one `--expected-arm`, and
  `--cache-mode`. In `--profile diagnostic`, `--diagnostic-json` is required.
- **Optional flags**: `--attempts-json` (enables `T5`), `--paired-json` (enables
  `T4`/`T6`/`H3`/`H4`), `--gcs-receipt` (enables offline archive receipt checks), `--report-md`
  (enables report linting), `--gate3-audit` (enables Gate 3 publish-gate evaluation), and
  `--ssot-out` (writes `ssot.json`).
- **Output**: writes a single JSON summary object to `stdout` and human-readable diagnostics to
  `stderr`.
- **Exit codes**:
  - `0`: all invoked verification checks pass. When `--gate3-audit` is omitted, `verify.py` still
    exits `0` after local checks pass (with `publish_gate_status: "PUBLISH_GATE_BLOCKED"`) so pass 1
    can emit `ssot.json` and `ssot_core_sha256` for the Gate 3 auditor.
  - `1`: any invoked verification check fails (including `INCONCLUSIVE` or `BLOCKED` on an invoked
    gate), or `--gate3-audit` is supplied and the publish gate remains `PUBLISH_GATE_BLOCKED`. Only
    omitted optional gates reported as `SKIPPED` are exit-`0` neutral.
  - `2`: CLI argument error, unreadable file / `OSError`, invalid UTF-8, malformed JSON, or
    duplicate keys in any JSON object (`object_pairs_hook` rejects duplicate keys).

## 3. Bundle Layout, `report.json`, and `system_description.json` (`TB-1`)

- **Staged arm layout**: callers stage each arm's bundle under `<bundle-dir>/arms/<arm>/` (note that
  single-arm
  [`benchmarking/swebench/run-r2e-swebench.sh`](../../../benchmarking/swebench/run-r2e-swebench.sh)
  and `bench run -overlay a,b` write directly to their output directory or `<targetDir>/<name>`, so
  multi-arm verification requires staging them into `arms/<arm>/`).
- **Path safety and completeness**: `--expected-arm` must be non-empty with no duplicates. Each
  `<arm>` must be a single safe path segment (no `..`, path separators, or NUL). `arms/` must
  contain no symlinks (including aliasing two arms to one directory) and no unexpected extra
  subdirectories beyond `--expected-arm`.
- **Actual `report.json` producer contract**:
  - [`cmd/benchmarking/bench/main.go`](../../../cmd/benchmarking/bench/main.go)
    (`bench report -dest`) writes `benchArtifactReport` embedding `*swebench.Report`, and
    [`cmd/benchmarking/bench/run.go`](../../../cmd/benchmarking/bench/run.go) (`bench run`) and
    [`cmd/benchmarking/swebench-loader/main.go`](../../../cmd/benchmarking/swebench-loader/main.go)
    write `*swebench.Report`
    ([`internal/benchmarking/swebench/report.go`](../../../internal/benchmarking/swebench/report.go)).
    These producers emit JSON key `run` and omit `schema.Report` fields (`schema_version`, `run_id`,
    `scenario_name`, `generated_at`). Because `validate_schema.py` also rejects the external `$ref`
    in `v1/report.schema.json` (which sets `additionalProperties: false`), `verify.py` validates
    `report.json` against the `benchArtifactReport` / `swebench.Report` contract rather than
    `v1/report.schema.json`.
  - Omitted `omitempty` zero fields (`orphan_count`, `trace_truncated_lines`) are treated as `0`,
    and omitted `reap_failed` (`bool`) is treated as `false`. `reap_seen` must be `true`,
    `reap_failed` must be `false`, `orphan_count` must be `0`, and `trace_truncated_lines` must be
    `0`.
  - `bench report -dest` does not populate `validity`; when `validity` is present (from `bench run`
    or `swebench-loader report -validate`), `validity.valid` must be `true` in `standard` profile
    (in `diagnostic` profile, only exact Rule 4 `failed_creates` invalidity reasons are waived).
  - Every arm must have a non-empty `report.json` `run` value that is unique across all arms. If
    `run_window.json` or `measurements.json` is present in an arm, its `run_id` must match the arm's
    `run` (for multi-shard arms whose `swebench.Report.RunID` keeps the primary shard ID, per-shard
    IDs must share the arm prefix and remain disjoint across arms).
- **`system_description.json`**: validated with `validate_schema.py` against
  [`internal/benchmarking/schema/v1/system_description.schema.json`](../../../internal/benchmarking/schema/v1/system_description.schema.json)
  and checked for the required [`ValidateArtifactBundle`](../../../cmd/benchmarking/bench/bundle.go)
  fields (`max_concurrent_sandboxes_cap > 0`, `load.max_concurrent > 0`,
  `load.trajectories_per_step > 0`, `lifecycle_policy.mode`, and overlay `base_recipe_path` /
  `base_recipe_hash` when overlay metadata is present).

## 4. Cache State Verification (`TB-2`, `TB-3`)

- **Accepted snapshot formats**: each arm provides either Prometheus text (`cache_before.prom` and
  `cache_after.prom`, written by `bench measure -sample-node-cache`, `sample-node-cache.sh`,
  `run-in-cluster.sh`, and `run-r2e-swebench.sh`) or JSON (`cache_before.json` and
  `cache_after.json`, validated against
  [`internal/benchmarking/schema/v1/node_cache.schema.json`](../../../internal/benchmarking/schema/v1/node_cache.schema.json)).
- **Counters, gauges, and restarts**:
  - Monotonic non-negative integer counters: `hits`, `misses`, and `errors` (cumulative
    `ate_imagecache_requests_total` with `outcome="error"`). `bytes_used` is a non-negative gauge
    and is not required to be monotonic.
  - Counter resets (`after < before`) fail (matching `measure.ComputeCacheDelta`), and if
    `process_start_time_seconds` is present in `.prom` snapshots, a changed start time between
    before and after fails as a daemon restart.
  - `errors` delta must equal `0`; an omitted `errors` field in JSON is reported as uncollected and
    fails strict cache verification rather than being treated as measured `0`.
  - Node sets in before and after snapshots must be non-empty and identical. Because a node absent
    from both scrapes cannot be detected by before/after equality alone, `truly_hot` also
    cross-checks observed cache nodes against the union of `domains[].nodes_seen` in
    `preflight-coverage.json` and the expected node set in `trellis_warm_coverage.json`.
- **Cache modes**:
  - `truly_hot`: requires `hits_delta > 0`, `misses_delta == 0`, valid `preflight-coverage.json`
    ([`internal/benchmarking/schema/v1/preflight_coverage.schema.json`](../../../internal/benchmarking/schema/v1/preflight_coverage.schema.json):
    `complete == true`, goldens ready or none, every `domains[].images[].undeleted_probes` string
    array absent or empty, union of `domains[].nodes_seen` matching observed cache nodes), and exact
    non-empty unique `(node, digest, role)` set equality between `expected` and `observed` entries
    in `trellis_warm_coverage.json`
    (`{"expected": [{"node": "n1", "digest": "sha256:...", "role": "rollout"}], "observed": [{"node": "n1", "digest": "sha256:...", "role": "rollout"}]}`).
  - `verified_cold`: requires `hits_delta == 0`, `misses_delta > 0`, and a valid
    `cold_reset_receipt.json`
    (`{"schema_version": "trellis-cold-reset-v1", "nodes": [...], "reset_completed_at": "<RFC3339>", "verified_empty_bytes": true}`
    covering every observed node).
  - `natural_mixed`: requires monotonic counters and zero error delta without constraining hit/miss
    direction.

## 5. Events, Traces, and Reconciliation (`TB-4`, `TB-5`)

- **Scanned paths**: events from `events/*.jsonl` and `events.jsonl`; traces from all six
  `FindTraceFiles` patterns in
  [`internal/benchmarking/swebench/validate.go`](../../../internal/benchmarking/swebench/validate.go)
  (`trace.jsonl`, `traces/*.jsonl`, `traces/*/*.jsonl`, `traces/<job>/<pod>/*.jsonl`,
  `verl-live-trace.jsonl`, and `results/traces/*.jsonl`).
- **Arm trace requirement**: traced Python/fleet arms must contain at least one `TraceEvent` record;
  `go` / `go-direct` `swebench-loader` arms export OTLP spans rather than `TraceEvent` JSONL and may
  have an empty trace set unless marked traced.
- **Schema and torn-tail rules**:
  - Authoritative rules distinguish SDK `v1` `TraceEvent` (`v1/trace_event.schema.json`,
    `ValidTraceOps` in `trace.go`) from extended `rawTraceRecord` streams (`worker`, `tags`, and ops
    `grade`/`episode`/`rollout` in `internal/benchmarking/job/telemetry.go`), and validate `Event`
    streams against `event.go` + `validate_schema.py` (`v1/event.schema.json`), allowing optional
    `Event.schema_version` and `source: "cold_start"`, paired with a `ValidTraceOps` parity test.
  - Stricter than `bench report -dest`: any truncated trailing JSONL line, missing trailing newline,
    invalid JSON line, or `report.json` `trace_truncated_lines > 0` fails verification.
- **Join and reconciliation**:
  - When traces are required, every terminal `task` event carrying non-empty `(env, instance)` must
    join to at least one `TraceEvent` with matching `env` (and matching `instance` when present on
    the trace); failed-create `task` events lacking `env` are reconciled against
    `fault_classification` without failing the `(env, instance)` join.
  - Separate raw-producer vs logical reconciliation: because `bench report -dest` synthesizes
    `events/verl.jsonl` and then reads ALL `events/*.jsonl`, raw-producer reconciliation includes
    all `events/*.jsonl` rows to match `report.tasks`, `report.failed` (`EventTask` with `!ok`),
    optional `report.jobs`, and `report.fault_classification`, while logical-event reporting
    separately excludes synthesized `events/verl.jsonl` rows to prevent double-counting in
    `ssot.json`.

## 6. Organic T5 Fault-Rate Accounting (`TB-6`)

- **Input schema (`--attempts-json`)**:
  `{"scheduled_rollout_ids": ["r1", ...], "attempts": [{"rollout_id": "r1", "retry_index": 0, "outcome": "valid_grade"|"infra_fault"|"policy_timeout"|"cancel"|"context_cap_skip"}]}`.
- **Integrity rules**: `scheduled_rollout_ids` must be non-empty and unique; every scheduled ID must
  appear in `attempts` with zero extra unknown IDs; per-rollout `retry_index` values must be
  contiguous 0-based integers (`0, 1, ..., k`) with no duplicates; `outcome` must belong to the
  closed set above.
- **Deduplication and relation to Trellis tiers**:
  - Each logical rollout is classified by its final attempt (`max(retry_index)`).
  - `policy_timeout` and `cancel` belong to `tier2_policy` (matching `schema.FaultClassification`
    and `AC-26`), not `infra_fault`; however, an unattributed timeout-only run with
    `valid_grades == 0` fails.
  - Numerator `k` = count of logical rollouts whose final outcome is `infra_fault`.
  - Denominator `n` = `len(scheduled_rollout_ids) - count(final outcome == context_cap_skip)`. Empty
    denominator (`n == 0`) fails.
- **Wilson bound and status**:
  - Computes the **one-sided 95% Wilson score upper bound** (`z = 1.6448536269514722`, no continuity
    correction) for `k / n` against `schema.DefaultInfraFaultRateTarget = 0.02` (strict `< 0.02`).
  - Status: `FAIL` if `k / n >= 0.02` or `valid_grades == 0`; `PASS` if `wilson_upper_95 < 0.02`;
    `INCONCLUSIVE` if `k / n < 0.02` and `wilson_upper_95 >= 0.02`; `SKIPPED` (exit `0`) when
    `--attempts-json` is omitted.

## 7. Validation Profiles: `standard` vs `diagnostic` (`TB-7`)

- `standard`: all arms must pass `TB-1`, the applicable cache check (`TB-2` for `truly_hot`, `TB-3`
  for `verified_cold` or `natural_mixed`), `TB-4`, and `TB-5` with zero waived validity rules;
  optional gates (`--attempts-json`, `--paired-json`) are evaluated when supplied (exiting `1` on
  `FAIL`, `INCONCLUSIVE`, or `BLOCKED`) and reported as `SKIPPED` (exit `0`) when omitted.
- `diagnostic`: requires `--diagnostic-json` with keys `fault_name` (non-empty string),
  `target_nodes` (non-empty list of non-blank strings), `expected_infra_faults_min` (`int >= 1`,
  rejecting `bool`), `observed_infra_faults` (`int >= expected_infra_faults_min`),
  `leaked_reward_zero` (`int == 0`), `leaked_task_errors` (`int == 0`), `leaked_valid_updates`
  (`int == 0`), `orphan_count` (`int == 0`, cross-checked against `report.json`), and
  `control_run_ids` (non-empty list of non-blank run IDs corresponding to staged control arms under
  `arms/<arm>/`, distinct from fault arm run IDs, with all control arms passing and control infra
  fault rate `== 0`).
- **Validity waiver**: `diagnostic` waives ONLY exact `swebench.Validate` Rule 4 `failed_creates`
  invalidity reasons; every other validity rule remains enforced.

## 8. Block-Paired Non-Inferiority Gates (`TB-8`, `TB-9`)

- **Input schema (`--paired-json`)**: JSON object with optional gate keys `T4`, `T6`, `H3`, `H4`
  (omitted gates report `SKIPPED`):
  - `T4`, `T6`, `H4`:
    `{"candidate": {"<block_id>": <number>, ...}, "baseline": {"<block_id>": <number>, ...}}`.
  - `H3`:
    `{"candidate": {"<metric>": {"<block_id>": <number>, ...}, ...}, "baseline": {"<metric>": {"<block_id>": <number>, ...}, ...}}`.
  - Every `block_id` must be non-empty/non-blank with identical `block_id` sets across `baseline`
    and `candidate` (rejecting `bool`, `NaN`, and `Inf`):
  - `T4` (startup/warm-pool latency ratio `candidate / baseline`): inputs `> 0`, pass requires upper
    bound `<= 1.00`.
  - `T6` (step wall-time ratio `candidate / baseline`): inputs `> 0`, pass requires strict upper
    bound `< 1.05`.
  - `H3` (five required latency/throughput metrics matching `#413`: `first_cmd`, `attach`,
    `tool_calls`, `task_total`, `wall_clock`): inputs `> 0`, pass requires ALL five metrics to
    achieve upper bound `<= 1.00`. Precedence: any `BLOCKED` -> `BLOCKED`, else any `FAIL` ->
    `FAIL`, else any `INCONCLUSIVE` -> `INCONCLUSIVE`, else `PASS`.
  - `H4` (node disk savings `baseline_gib - candidate_gib` in `GiB/node`): inputs `>= 0` (zero disk
    usage allowed), pass requires lower bound `> 0`.
- **Statistical estimator**:
  - Ratio gates (`T4`, `T6`, `H3`): paired log-ratio geometric mean with **one-sided 95% Student-`t`
    upper bound** (`alpha = 0.05`, `df = n - 1`, minimum replicate count `n >= 5`).
  - Difference gate (`H4`): paired arithmetic mean difference with **one-sided 95% Student-`t` lower
    bound** (`alpha = 0.05`, `df = n - 1`, minimum replicate count `n >= 5`).
  - Zero-variance (`sd == 0`, `n >= 5`): exact point-estimate comparison against the threshold.
- **Status mapping**:
  - `BLOCKED`: missing/mismatched `block_id`, missing baseline arm, invalid types
    (`bool`/`NaN`/`Inf`), or domain violation (`<= 0` for ratio gates, `< 0` for `H4`).
  - `INCONCLUSIVE`: `n < 5`, or point estimate satisfies threshold while the 95% bound crosses it.
  - `FAIL`: point estimate violates the threshold.
  - `PASS`: `n >= 5` and the 95% bound satisfies the threshold.

## 9. SSOT Extraction and Offline GCS Receipt Verification (`TB-10`, `TB-11`)

- **Deterministic `ssot.json` (`TB-10`)**:
  - Top-level schema:
    `{"schema_version": "trellis-ssot-v1", "profile": "...", "cache_mode": "...", "arms": {...}, "denominators": {...}, "metrics": {...}, "gates": {...}, "ssot_core_sha256": "<64-hex>", "publish_gate_status": "PUBLISH_GATE_READY"|"PUBLISH_GATE_BLOCKED", "audit": {...}}`.
  - `denominators` records per-arm raw-producer counts (`reported_tasks`, `reported_failed` from
    `report.json`) and logical counts (`logical_tasks`, `logical_failed` excluding synthesized
    `events/verl.jsonl`), plus T5 rollout counts when `--attempts-json` is supplied
    (`scheduled_rollouts`, `eligible_rollouts`, `infra_faults_k`, `valid_grades`,
    `context_cap_skips`).
  - `metrics` records the computed gate values when their inputs are supplied: `t5_infra_fault_rate`
    and `t5_wilson_upper_95` (from `--attempts-json`); `t4_ratio`, `t6_ratio`, `h3_first_cmd_ratio`,
    `h3_attach_ratio`, `h3_tool_calls_ratio`, `h3_task_total_ratio`, `h3_wall_clock_ratio`, and
    `h4_disk_savings_gib_per_node` (from `--paired-json`, each with point estimate and 95% bound).
  - Serialized with `json.dumps(..., sort_keys=True, separators=(",", ":"), ensure_ascii=True)`
    using 6-decimal rounding (`round(x, 6)`), zero wall-clock timestamps, and zero secrets or raw
    error strings. `--ssot-out` must not resolve inside `--bundle-dir` or alias any input file.
- **Offline GCS receipt verification (`TB-11`)**:
  - Explicitly **offline**: `verify.py` verifies `gcs_verification_receipt.json` (produced
    externally to `bench upload`) against local files under `--bundle-dir` without querying GCS or
    verifying remote retention locks.
  - Schema:
    `{"schema_version": "trellis-gcs-receipt-v1", "bucket": "<name>", "prefix": "<folder>", "objects": [{"path": "<rel>", "gcs_uri": "gs://<bucket>/<prefix>/<rel>", "size_bytes": <int>, "sha256": "<64-hex>", "md5_base64": "<b64>", "generation": "<[1-9][0-9]*>"}]}`.
  - `prefix` must satisfy `schema.CheckFolderName` with `_traced` matching actual trace evidence in
    the bundle. Manifest paths must be canonical, unique, relative (no `..` or leading `/`), cover
    every regular file under `--bundle-dir` except top-level dotfiles (matching `bench upload`) and
    `gcs_verification_receipt.json` itself, reject any symlink (file, directory, broken, or
    escaping) anywhere in `--bundle-dir`, and match local file size, bounded-chunk (1 MiB) SHA-256,
    and base64 MD5.

## 10. Report Linting and Gate 3 Publish Gate (`TB-12`, `TB-13`)

- **Report linting (`TB-12`)**:
  - Rejects empty reports or duplicate check keys.
  - Ignores fenced code blocks (` ``` `) and non-SSOT HTML comments; scans visible Markdown for SSOT
    metric tags `<!-- ssot:<metric_key>=<value> -->` adjacent to visible rendered numbers.
  - Every SSOT metric must match its tagged and adjacent visible rendered value within tolerance
    `1e-6` (accepting percent scaling such as `0.015` <-> `1.5%`); unknown keys, untagged numeric
    contradictions, or visible/tag drift fail. Note that
    [`benchmarking/swebench/r2e-swebench/REPORT_TEMPLATE.md`](../../../benchmarking/swebench/r2e-swebench/REPORT_TEMPLATE.md)
    currently contains no SSOT tags; authors add `<!-- ssot:<metric_key>=<value> -->` tags when
    rendering reports for `verify.py`.
- **Gate 3 publish gate (`TB-13`)**:
  - `publish_gate_status` is `PUBLISH_GATE_READY` if and only if local verification,
    `--gcs-receipt`, `--report-md` lint, and `--gate3-audit` all pass; otherwise
    `PUBLISH_GATE_BLOCKED`.
  - `trellis-gate3-audit-v1` schema:
    `{"schema_version": "trellis-gate3-audit-v1", "verdict": "PASS", "auditor_model": "<non-empty>", "generator_model": "<non-empty>", "audited_at": "<RFC3339-UTC>", "ssot_core_sha256": "<64-hex>", "gcs_receipt_sha256": "<64-hex>", "report_sha256": "<64-hex>"}`.
  - Cross-model rule: both `auditor_model` and `generator_model` are required, non-blank, and
    distinct (case-insensitive stripped comparison).
  - Hash rules: all three hashes are lowercase `[0-9a-f]{64}`. `ssot_core_sha256` is the SHA-256 of
    the canonical UTF-8 JSON of the explicit `ssot.json` core allowlist (`schema_version`,
    `profile`, `cache_mode`, `arms`, `denominators`, `metrics`, `gates`, excluding
    `ssot_core_sha256`, `publish_gate_status`, and `audit`); `gcs_receipt_sha256` and
    `report_sha256` are raw-byte SHA-256 digests of the receipt and report files.
  - Caveat: the Gate 3 receipt is unsigned and self-attested (cryptographic signing is out of
    scope).

## 11. Out of Scope and Follow-up CI Wiring (`TB-14`)

- **Out of scope**: live GCS/Kubernetes queries, changing `bench` or `swebench-loader` output
  formats, cryptographic signatures on Gate 3 receipts.
- **Implementation PR (`#413`) wiring**: adds `benchmarking/trellis` to `nix/ci.nix` (`pytest` and
  `ruff check`), `.coveragerc`, `AGENTS.md`, `benchmarking/README.md`, and
  `docs/dev/code-layout.md`.
