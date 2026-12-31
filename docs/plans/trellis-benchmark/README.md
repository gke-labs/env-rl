# Plan: Trellis Parity Benchmark Verifier (`benchmarking/trellis`)

Status: describes `main` at `f914ebe4`. The acceptance criteria are in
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
  [`hack/verify/layers.py`](../../../hack/verify/layers.py)), paired with a `ValidTraceOps` parity
  test against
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
  `--cache-mode`. In `--profile diagnostic`, `--diagnostic-json` is required. In
  `--profile standard`, supplying `--diagnostic-json` is a CLI error (exit `2`).
- **Optional flags**: `--attempts-json` (enables `T5`), `--paired-json` (enables
  `T4`/`T6`/`H3`/`H4`), `--gcs-receipt` (enables offline archive receipt checks), `--report-md`
  (enables report linting), `--gate3-audit` (enables Gate 3 publish-gate evaluation), and
  `--ssot-out` (writes `ssot.json`).
- **Output**: writes a single JSON summary object to `stdout` and human-readable diagnostics to
  `stderr`.
- **Exit codes** (one unambiguous code per error class):
  - `0`: all invoked verification checks pass. When `--gate3-audit` is omitted, `verify.py` still
    exits `0` after local checks pass (with `publish_gate_status: "PUBLISH_GATE_BLOCKED"`) so pass 1
    can emit `ssot.json` and `ssot_core_sha256` for the Gate 3 auditor. Omitted optional gates
    reported as `SKIPPED` are exit-`0` neutral.
  - `1`: any invoked verification check fails, including missing `--bundle-dir`, invalid or
    duplicate `--expected-arm` values (`TB-1:arms`, except NUL bytes in CLI path arguments which
    exit `2`), missing required bundle artifacts (`report.json`, `system_description.json`, cache
    snapshots, etc.), non-regular bundle input files (symlinks, FIFOs, or directories where a
    regular file is expected), truncated or unterminated JSONL lines (missing trailing `\n`, checked
    before JSON decoding), schema/semantic/reconciliation failures, `FAIL`/`INCONCLUSIVE`/`BLOCKED`
    on an invoked gate, or `--gate3-audit` supplied while `publish_gate_status` remains
    `PUBLISH_GATE_BLOCKED`.
  - `2`: CLI argument errors (including `--diagnostic-json` in `standard` profile, NUL bytes in CLI
    path arguments, and `--ssot-out` rejections: resolving inside `--bundle-dir`, aliasing any input
    file, or targeting a symlink, FIFO, or other non-regular file), missing optional CLI input files
    (`--attempts-json`, `--diagnostic-json`, `--paired-json`, `--gcs-receipt`, `--report-md`,
    `--gate3-audit`), unreadable files / `OSError` on any reader, invalid UTF-8, malformed JSON (in
    JSON files or newline-terminated JSONL lines), non-finite JSON tokens (`NaN`, `Infinity`,
    `-Infinity`, or overflowing floats such as `1e400`), or duplicate keys in any JSON object
    (`object_pairs_hook` rejects duplicate keys).

## 3. Bundle Layout, `report.json`, and `system_description.json` (`TB-1`)

- **Staged arm layout**: callers stage each arm's bundle under `<bundle-dir>/arms/<arm>/` (note that
  single-arm
  [`benchmarking/swebench/run-r2e-swebench.sh`](../../../benchmarking/swebench/run-r2e-swebench.sh)
  and `bench run -overlay a,b` write directly to their output directory or `<targetDir>/<name>`, so
  multi-arm verification requires staging them into `arms/<arm>/`).
- **Path safety and completeness**: `--expected-arm` must be non-empty with no duplicates. Each
  `<arm>` must be a single safe path segment: reject `.`, `..`, empty or untrimmed strings, `/`,
  `\`, and NUL. `arms/` must contain no symlinks (including aliasing two arms to one directory) and
  no unexpected extra entries (files or directories) beyond `--expected-arm`.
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
    (in `diagnostic` profile, only exact Rule 4 `failed_creates` invalidity reasons on fault arms
    are waived; `validity.valid == false` with empty `reasons` always fails).
  - Every arm must have a non-empty `report.json` `run` value that is unique across all arms (and
    every shard entry in `report.runs`, when present, must remain disjoint across arms).
  - `TB-1` keeps `measurements.json`, `run_window.json`, and `report.md` optional per arm so minimal
    `swebench-loader report -json` bundles (which omit all three) and `bench report -dest` bundles
    (which write `report.md` and `run_window.json`, omitting only `measurements.json` when no
    measurement file or snapshots exist) pass without them. When `run_window.json` or
    `measurements.json` is present, `verify.py` validates its timestamps (`RFC3339Nano`, with
    `end_ts >= start_ts` on `run_window.json`) and checks its `run_id`: for single-shard arms it
    must equal `report.run`; for multi-shard arms (such as `run-r2e-swebench.sh` shards
    `<prefix>-r2e` and `<prefix>-swe`, where `bundle-telemetry.sh` passes `<prefix>` to
    `bench measure -k8s -run-id` and `<prefix>-` (trimmed to `<prefix>`) to `bench reap -prefix`),
    `measurements.json`, `run_window.json`, and `events/reap.jsonl` may carry either an entry in
    `report.runs` or the exact shared `<prefix>` common to all `report.runs` entries (rejecting
    shorter ancestor prefixes such as `bkl` for `bkl-a1-r2e`/`bkl-a1-swe`, and requiring multi-shard
    arms to emit `event: "run"` rows so `report.runs` is populated).
- **`system_description.json`**: validated with `validate_schema.py` against
  [`internal/benchmarking/schema/v1/system_description.schema.json`](../../../internal/benchmarking/schema/v1/system_description.schema.json)
  and checked for the required [`ValidateArtifactBundle`](../../../cmd/benchmarking/bench/bundle.go)
  fields: `max_concurrent_sandboxes_cap > 0`, `load.max_concurrent > 0`,
  `load.trajectories_per_step > 0`, `lifecycle_policy.mode`, and non-blank
  `overlays[].base_recipe_path` and `overlays[].base_recipe_hash` on every entry in `overlays` when
  present.

## 4. Cache State Verification (`TB-2`, `TB-3`)

- **Accepted snapshot formats and precedence**: each arm provides either a matching Prometheus text
  pair (`cache_before.prom` and `cache_after.prom`) or a matching JSON pair (`cache_before.json` and
  `cache_after.json`, validated against
  [`internal/benchmarking/schema/v1/node_cache.schema.json`](../../../internal/benchmarking/schema/v1/node_cache.schema.json)
  plus RFC 3339 `collected_at`). Mixing `.prom` with `.json` fails. When both pairs exist in an arm,
  `.prom` takes precedence.
- **Tab-prefixed `.prom` format**: `bench measure -sample-node-cache`
  ([`internal/benchmarking/measure/k8s.go`](../../../internal/benchmarking/measure/k8s.go)) and
  [`sample-node-cache.sh`](../../../benchmarking/swebench/sample-node-cache.sh) emit
  `<node>\t<line>` tab-prefixed text. `verify.py` rejects non-blank lines lacking a node name and
  tab, registers sampled-empty nodes (`<node>\t# sampled <unix>`), and parses both counter series
  supported by `ParseNodeCacheSample` in
  [`internal/benchmarking/swebench/report.go`](../../../internal/benchmarking/swebench/report.go):
  - `ate_imagecache_requests_total` with label `ate_imagecache_outcome` or `outcome` (`"hit"`,
    `"miss"`, `"error"`), rejecting malformed request lines and missing or unknown outcome labels.
  - `kubelet_image_manager_ensure_image_requests_total` with label `present_locally` (`"true"` ->
    `hits`, `"false"` -> `misses`).
- **Counters, gauges, and restarts**:
  - Monotonic non-negative integer counters: `hits`, `misses`, `errors`, and optional `evictions`
    (when present in both JSON snapshots, checked for resets). `bytes_used` is a non-negative gauge
    and is not required to be monotonic.
  - Counter resets (`after < before`) fail (matching `measure.ComputeCacheDelta`). If
    `process_start_time_seconds` is present in `.prom` snapshots, it must be present in both before
    and after snapshots (one-sided presence fails) and unchanged between before and after (a changed
    value fails as a daemon restart).
  - `errors` delta must equal `0`. In `.prom` snapshots, an absent `error` series is treated as `0`
    (matching `sample-node-cache.sh` and `measure.go`); in `.json` snapshots, an omitted `errors`
    field is reported as uncollected and fails strict cache verification.
  - Node sets in before and after snapshots must be non-empty and identical. Because a node absent
    from both scrapes cannot be detected by before/after equality alone, `truly_hot` also
    cross-checks observed cache nodes against the union of `domains[].nodes_seen` in
    `preflight-coverage.json` and the expected node set in `trellis_warm_coverage.json`. Note that
    `sample-node-cache.sh` scrapes every `atelet` pod, so unwarmed cluster nodes must be excluded or
    covered by preflight.
- **Cache modes**:
  - `truly_hot`: requires `hits_delta > 0`, `misses_delta == 0`, valid `preflight-coverage.json`
    ([`internal/benchmarking/schema/v1/preflight_coverage.schema.json`](../../../internal/benchmarking/schema/v1/preflight_coverage.schema.json)
    plus all `PreflightCoverage.Validate` invariants in
    [`internal/benchmarking/schema/preflight_coverage.go`](../../../internal/benchmarking/schema/preflight_coverage.go):
    `complete == true`, no duplicate `goldens`/`domains`/`images`, valid RFC 3339 timestamps with
    `finished_at >= started_at`, every golden settled per `schema.GoldenSettled` where `state` is
    `"ready"` or `state == "none"` with `error == ""`, every `domains[].images[].undeleted_probes`
    string array absent or empty, every `report.distinct_images` entry covered when present, and
    union of `domains[].nodes_seen` matching observed cache nodes), and exact non-empty unique
    `(node, digest, role)` set equality between `expected` and `observed` entries in
    `trellis_warm_coverage.json`
    (`{"expected": [{"node": "n1", "digest": "sha256:...", "role": "rollout"}], "observed": [{"node": "n1", "digest": "sha256:...", "role": "rollout"}]}`).
  - `verified_cold`: rejects `preflight-coverage.json` if present (matching `validate.go`), requires
    `hits_delta == 0`, `misses_delta > 0`, `bytes_used == 0` in `cache_before.json` when present
    alongside `verified_empty_bytes: true`, and a valid `cold_reset_receipt.json`
    (`{"schema_version": "trellis-cold-reset-v1", "nodes": [...], "reset_completed_at": "<RFC3339>", "verified_empty_bytes": true}`)
    whose `nodes` set equals the observed cache node set.
  - `natural_mixed`: requires monotonic counters and zero error delta without constraining hit/miss
    direction.

## 5. Events, Traces, and Reconciliation (`TB-4`, `TB-5`)

- **Scanned paths**:
  - Events: match `bench report -dest` by reading `events/*.jsonl` whenever any `events/*.jsonl`
    file exists (ignoring top-level `events.jsonl` if `events/*.jsonl` is present), and fall back to
    top-level `events.jsonl` only when `events/` has no `.jsonl` files.
  - Traces: scan all six `FindTraceFiles` patterns in
    [`internal/benchmarking/swebench/validate.go`](../../../internal/benchmarking/swebench/validate.go)
    (`trace.jsonl`, `traces/*.jsonl`, `traces/*/*.jsonl`, `traces/<job>/<pod>/*.jsonl`,
    `verl-live-trace.jsonl`, and `results/traces/*.jsonl`).
- **Arm trace requirement**:
  - An arm is marked traced if `report.json` `trace_captured == true` (`bool`, rejecting non-bool),
    `run_window.json` `metadata.trace_captured == "true"` (string `"true"` per
    `v1/run_window.schema.json` `additionalProperties: string`, `(*Report).TraceMetadata`
    `strconv.FormatBool`, and `bundleTraceEvidence`), or any trace file contains at least one
    record.
  - Empty trace sets are permitted only on untraced Go OTLP arms: arm directory name is `go` or
    starts with `go-` and the arm is not marked traced. Any non-`go`/`go-*` Python or fleet arm with
    an empty trace set (even with `trace_captured: false`) fails `TB-4`.
- **Schema and torn-tail rules**:
  - `verify.py` disables optional `jsonschema` (`_jsonschema_mod = None` in `validate_schema.py`)
    and loads schemas by absolute path under
    [`internal/benchmarking/schema/v1/`](../../../internal/benchmarking/schema/v1/) to prevent
    current-directory shadowing and `jsonschema` 4.26.0 missing `date-time` / float-as-int gaps. It
    enforces ASCII strict RFC 3339Nano timestamps with 9-digit nanosecond ordering on Python 3.10+.
  - Planned `VL-6` (`#395`,
    [`docs/plans/verl-integration/acceptance-criteria.md`](../verl-integration/acceptance-criteria.md);
    not yet added to `v1/trace_event.schema.json`) introduces optional `worker` (`str`) and `tags`
    (`dict[str, str]`) on `TraceEvent`. Accordingly, `verify.py` never routes on `worker`/`tags`
    alone: on SDK `v1` `TraceEvent` rows it validates optional forward-compatible `worker` (`str`)
    and `tags` (`dict[str, str]`), strips them, and enforces the remaining
    `v1/trace_event.schema.json` schema and `ValidTraceOps`. A row is routed to `rawTraceRecord`
    validation only when its `op` is a Go-only `rawTraceRecord` op (`grade`, `episode`, `rollout`,
    `init_env`, `acquire`, `prewarm`, `destroy`, `close`, `snapshot`, `reap`, `execute`,
    `run_command`, `resume`, `restore`) or it carries a `rawTraceRecord`-only field (`run_id`,
    `size_mb`, `deleted_count`, `orphan_count`, `reward`, `snapshot`) from
    [`internal/benchmarking/job/telemetry.go`](../../../internal/benchmarking/job/telemetry.go).
    Extended `rawTraceRecord` rows are restricted to that exact field/type set; they may carry
    either `run_id` or `run` (or both), and any present run identifier must belong to the arm's
    allowed runs.
  - `Event` streams are validated against `event.go` + `validate_schema.py` (`v1/event.schema.json`)
    after normalizing `source: "cold_start"` and optional `schema_version`, allowing signed finite
    `prefetch_lead_margin_ms` and `release_overlap_ms`, paired with a `ValidTraceOps` parity test.
  - Stricter than `bench report -dest`: `verify.py` checks for the trailing `\n` before JSON
    decoding, so any JSONL line missing a trailing newline (truncated/unterminated) fails
    verification (exit `1`), whereas malformed JSON on a newline-terminated line or invalid UTF-8
    exits `2`; `report.json` `trace_truncated_lines > 0` also fails verification (exit `1`).
- **Join and reconciliation**:
  - Whenever an arm has traces (`trace_count > 0`) or traces are required, every terminal `task`
    event carrying non-empty `(env, instance)` must join to at least one `TraceEvent` with matching
    `env` (and matching `instance` when present on the trace).
  - Raw-producer reconciliation counts all scanned event files to match `report.tasks`,
    `report.failed` (`EventTask` with `!ok`), optional `report.jobs` (rejecting non-object `jobs`),
    `reap` orphan counts (`orphan_count`, `metrics.orphan_count`, and `reap` rows with
    `name == "orphans"` and `count`), and `report.fault_classification`.
  - `fault_classification` is optional in `standard` profile and required on every arm in
    `diagnostic` profile. When present, `verify.py` reconciles `all_rollouts == raw_tasks`,
    `tier1_dropped + tier2_policy + tier3_dropped == raw_failed`,
    `infra_dropped == tier1_dropped + tier3_dropped`, `infra_fault_rate` within `1e-6` of
    `infra_dropped / all_rollouts` (`0` when `all_rollouts == 0`),
    `meets_target == (all_rollouts > 0 and exact_rate < target_rate)`, and `categories[].dropped`
    sums against tier totals (requiring `categories` to be present whenever `raw_failed > 0`).
    Failed-create `task` events lacking `env` are counted in `raw_failed` and reconciled through
    `fault_classification` without failing the `(env, instance)` trace join.
  - Logical-event reporting in `ssot.json` excludes synthesized `events/verl.jsonl` rows only when
    another scanned event file in the arm contains `task` events. On trace-only arms (including arms
    that also carry non-task event files such as `events/reap.jsonl`, `events/prewarm.jsonl`, or
    `events/substrate_lifecycle.jsonl`), `events/verl.jsonl` rows stay in `logical_tasks` and
    `logical_failed`.

## 6. Organic T5 Fault-Rate Accounting (`TB-6`)

- **Input schema (`--attempts-json`)**:
  `{"scheduled_rollout_ids": ["r1", ...], "attempts": [{"rollout_id": "r1", "retry_index": 0, "outcome": "valid_grade"|"infra_fault"|"policy_timeout"|"cancel"|"context_cap_skip"}]}`.
- **Integrity rules**: `scheduled_rollout_ids` must be non-empty and unique. Every scheduled ID must
  appear in `attempts` with zero extra unknown IDs. Per-rollout `retry_index` values must be
  contiguous 0-based `int` values (`0, 1, ..., k`, rejecting `bool`) with no duplicates. Each
  `outcome` must belong to the closed set above.
- **Deduplication and relation to Trellis tiers**:
  - Each logical rollout is classified by its final attempt (`max(retry_index)`).
  - `policy_timeout` and `cancel` belong to `tier2_policy` (matching `schema.FaultClassification`
    and `AC-26`) rather than `infra_fault`. Any run with `valid_grades == 0` (including
    all-`policy_timeout` or all-`cancel` runs) fails.
  - Numerator `k` = count of logical rollouts whose final outcome is `infra_fault`.
  - Denominator `n` = `len(scheduled_rollout_ids) - count(final outcome == context_cap_skip)`. An
    empty denominator (`n == 0`) fails and omits `t5_infra_fault_rate` and `t5_wilson_upper_95` from
    `ssot.metrics`.
- **Wilson bound and status**:
  - Computes the one-sided 95% Wilson score upper bound (`z = 1.6448536269514722`, no continuity
    correction) for `k / n` against `schema.DefaultInfraFaultRateTarget = 0.02` (strict `< 0.02`).
  - Status (evaluated in order): `SKIPPED` (exit `0`) when `--attempts-json` is omitted. Otherwise
    `FAIL` if `n == 0`, `k / n >= 0.02`, or `valid_grades == 0`. Else `PASS` if
    `wilson_upper_95 < 0.02`. Else `INCONCLUSIVE`.

## 7. Validation Profiles: `standard` vs `diagnostic` (`TB-7`)

- `standard`: all arms must pass `TB-1`, the applicable cache check (`TB-2` for `truly_hot`, `TB-3`
  for `verified_cold` or `natural_mixed`), `TB-4`, and `TB-5` with zero waived validity rules.
  Supplying `--diagnostic-json` in `standard` exits `2`. Optional gates (`--attempts-json`,
  `--paired-json`) are evaluated when supplied (exiting `1` on `FAIL`, `INCONCLUSIVE`, or `BLOCKED`)
  and reported as `SKIPPED` (exit `0`) when omitted.
- `diagnostic`: requires `--diagnostic-json` with keys `fault_name` (non-empty string),
  `target_nodes` (non-empty list of unique non-blank strings, every node present in fault-arm
  observed cache nodes), `expected_infra_faults_min` (`int >= 1`, rejecting `bool`),
  `observed_infra_faults` (`int >= expected_infra_faults_min`, equal to the sum of `infra_dropped`
  across fault arms), `leaked_reward_zero` (`int == 0`), `leaked_task_errors` (`int == 0`),
  `leaked_valid_updates` (`int == 0`), `orphan_count` (`int == 0`, cross-checked against
  `report.json`), and `control_run_ids` (non-empty list of non-blank run IDs corresponding to staged
  control arms under `arms/<arm>/`, distinct from fault-arm run IDs, with all control arms passing
  with zero waived rules, required `fault_classification`, `all_rollouts > 0`, `infra_dropped == 0`,
  and `infra_fault_rate == 0`).
- **Validity waiver**: `diagnostic` waives ONLY exact `swebench.Validate` Rule 4 `failed_creates`
  invalidity reasons on fault arms (never on control arms), matching the exact format in
  [`internal/benchmarking/swebench/validate.go`](../../../internal/benchmarking/swebench/validate.go)
  (`rule 4 (failed_creates): failed create ratio %.4f > max %.4f (%d/%d)` with `\d+\.\d{4}` ratios
  and non-negative integers). Every other validity rule (and `validity.valid == false` with empty
  `reasons`) fails.

## 8. Block-Paired Non-Inferiority Gates (`TB-8`, `TB-9`)

- **Input schema (`--paired-json`)**: JSON object with optional gate keys `T4`, `T6`, `H3`, `H4`
  (omitted gates report `SKIPPED`; unknown top-level gate keys return `BLOCKED`):
  - `T4`, `T6`, `H4`:
    `{"candidate": {"<block_id>": <number>, ...}, "baseline": {"<block_id>": <number>, ...}}`.
  - `H3`:
    `{"candidate": {"<metric>": {"<block_id>": <number>, ...}, ...}, "baseline": {"<metric>": {"<block_id>": <number>, ...}, ...}}`.
  - Every `block_id` must be a non-empty/non-blank string with identical non-empty `block_id` sets
    across `baseline` and `candidate` (rejecting `bool`, `NaN`, and `Inf`).
  - `T4` (startup/warm-pool latency ratio `candidate / baseline`): inputs `> 0`, pass requires upper
    bound `<= 1.00`.
  - `T6` (step wall-time ratio `candidate / baseline`): inputs `> 0`, pass requires strict upper
    bound `< 1.05`.
  - `H3` (five required lower-is-better `candidate / baseline` duration metrics: `first_cmd`,
    `attach`, `tool_calls`, `task_total`, `wall_clock`; unknown or missing metric keys return
    `BLOCKED`, and all five metrics must share identical `block_id` sets): inputs `> 0`, pass
    requires all five metrics to achieve upper bound `<= 1.00` (intersection-union test controlling
    family-wise level at `alpha = 0.05`). Precedence: any `BLOCKED` -> `BLOCKED`, else any `FAIL` ->
    `FAIL`, else any `INCONCLUSIVE` -> `INCONCLUSIVE`, else `PASS`.
  - `H4` (node disk savings `baseline_gib - candidate_gib` in `GiB/node`): inputs `>= 0` (zero disk
    usage allowed), pass requires strict lower bound `> 0`.
- **Statistical estimator**:
  - Ratio gates (`T4`, `T6`, `H3`): paired log-ratio geometric mean with one-sided 95% Student-`t`
    upper bound (`alpha = 0.05`, `df = n - 1`, minimum replicate count `n >= 5`).
  - Difference gate (`H4`): paired arithmetic mean difference (`math.fsum`) with one-sided 95%
    Student-`t` lower bound (`alpha = 0.05`, `df = n - 1`, minimum replicate count `n >= 5`).
  - Zero-variance (`sd == 0`, `n >= 5`) and constant-ratio blocks: exact point-estimate comparison
    against the threshold.
- **Status mapping** (evaluated in strict precedence order):
  1. `BLOCKED`: `n == 0`, missing/mismatched `block_id` (including cross-metric `H3` mismatch),
     missing baseline arm, unknown gate or `H3` metric key, invalid types (`bool`/non-number), or
     domain violation (`<= 0` for ratio gates, `< 0` for `H4`).
  2. `FAIL`: `n >= 1` and the point estimate fails the threshold (`> 1.00` for `T4`/`H3`, `>= 1.05`
     for `T6`, `<= 0` for `H4`).
  3. `INCONCLUSIVE`: `1 <= n < 5` (with a passing point estimate), or `n >= 5` where the point
     estimate satisfies the threshold while the 95% bound fails the threshold.
  4. `PASS`: `n >= 5` and the 95% bound satisfies the threshold.

## 9. SSOT Extraction and Offline GCS Receipt Verification (`TB-10`, `TB-11`)

- **Deterministic `ssot.json` (`TB-10`)**:
  - Top-level schema:
    `{"schema_version": "trellis-ssot-v1", "profile": "...", "cache_mode": "...", "arms": {...}, "denominators": {"arms": {...}, "t5": {...}}, "metrics": {...}, "gates": {...}, "external_inputs": {...}, "ssot_core_sha256": "<64-hex>", "publish_gate_status": "PUBLISH_GATE_READY"|"PUBLISH_GATE_BLOCKED", "audit": {...}}`.
  - `denominators` nests per-arm counts under `denominators.arms["<arm>"]` (`reported_tasks`,
    `reported_failed` from `report.json`; `logical_tasks`, `logical_failed`) and T5 rollout counts
    under `denominators.t5` when `--attempts-json` is supplied (`scheduled_rollouts`,
    `eligible_rollouts`, `infra_faults_k`, `valid_grades`, `context_cap_skips`), preventing arm-name
    collisions.
  - `metrics` exports flat float64 keys (gates compare unrounded floats before 6-decimal rounding
    with `-0.0` normalized to `0.0`, raising `ValueError` on non-finite values):
    - From `--attempts-json` (when `n > 0`): `t5_infra_fault_rate`, `t5_wilson_upper_95`.
    - From `--paired-json` (point-estimate keys emitted when `n >= 1`; `*_upper_95` and `*_lower_95`
      Student-`t` bound keys emitted only when `n >= 2`, since `df = n - 1 = 0` at `n == 1`):
      `t4_ratio`, `t4_ratio_upper_95`; `t6_ratio`, `t6_ratio_upper_95`; `h3_first_cmd_ratio`,
      `h3_first_cmd_ratio_upper_95`, `h3_attach_ratio`, `h3_attach_ratio_upper_95`,
      `h3_tool_calls_ratio`, `h3_tool_calls_ratio_upper_95`, `h3_task_total_ratio`,
      `h3_task_total_ratio_upper_95`, `h3_wall_clock_ratio`, `h3_wall_clock_ratio_upper_95`;
      `h4_disk_savings_gib_per_node`, `h4_disk_savings_gib_per_node_lower_95`.
  - `external_inputs` maps each supplied optional local gate input (`attempts_json`,
    `diagnostic_json`, `paired_json`) to its raw-byte lowercase SHA-256 hex digest (default `{}`).
  - Serialized with `json.dumps(..., sort_keys=True, separators=(",", ":"), ensure_ascii=True)`,
    zero wall-clock timestamps, and zero secrets or raw error strings. `--ssot-out` must not resolve
    inside `--bundle-dir`, alias any input file (even when the input path is missing), or target a
    symlink, FIFO, or other non-regular file (all rejected with exit `2`); writing is also skipped
    when `--bundle-dir` contains symlinks (which fail bundle verification with exit `1`).
- **Offline GCS receipt verification (`TB-11`)**:
  - Offline verification only: `verify.py` verifies `gcs_verification_receipt.json` (produced
    externally to `bench upload`) against local files under `--bundle-dir` without querying GCS or
    verifying remote retention locks.
  - Schema:
    `{"schema_version": "trellis-gcs-receipt-v1", "bucket": "<name>", "prefix": "<folder>", "objects": [{"path": "<rel>", "gcs_uri": "gs://<bucket>/<prefix>/<rel>", "size_bytes": <int>, "sha256": "<64-hex>", "md5_base64": "<b64>", "generation": "<[1-9][0-9]*>"}]}`.
  - `prefix` must be a single folder segment (no `/`, control bytes, or whitespace, and not `.` or
    `..`) satisfying `schema.CheckFolderName` (anchored with `\A...\Z` and `re.ASCII`). For
    multi-arm staged bundles, `verify.py` treats `_traced` as required if and only if any staged arm
    has trace evidence (non-empty trace files, `report.trace_captured == true`, or
    `run_window.metadata.trace_captured == "true"`), rejecting `_traced` on untraced bundles and
    noting that `bench upload` checks only the bundle root.
  - Manifest paths must be canonical, unique, relative (no `..` or leading `/`), cover every regular
    file under `--bundle-dir` except top-level dot-entries (both dotfiles and dot-directories,
    matching `gcloudUploadArgs` in
    [`cmd/benchmarking/bench/bundle.go`](../../../cmd/benchmarking/bench/bundle.go)) and
    `gcs_verification_receipt.json` when `--gcs-receipt` points inside `--bundle-dir`, reject any
    symlink (file, directory, broken, or escaping) anywhere in `--bundle-dir`, and match local file
    size, bounded-chunk (1 MiB) SHA-256, and base64 MD5.

## 10. Report Linting and Gate 3 Publish Gate (`TB-12`, `TB-13`)

- **Report linting (`TB-12`)**:
  - Normalizes CRLF to LF; rejects empty visible reports or duplicate check keys.
  - Ignores fenced code blocks (` ``` ` and `~~~`), indented code blocks, hidden HTML
    (`display:none`, `hidden`, `<template>`, `<script>`, `<style>`), reference-link comments
    (`[//]: # (...)`), and non-SSOT HTML comments. Ignores SSOT tags inside inline code while
    keeping plain backtick-formatted run IDs and numbers visible.
  - Scans visible Markdown for SSOT metric tags `<!-- ssot:<metric_key>=<value> -->`. Each rendered
    number must appear immediately before its tag on the same line (horizontal whitespace and
    matched Markdown emphasis only, with no intervening unit words between the number and tag).
  - Every key in `ssot.metrics` must match its tagged and adjacent visible rendered value within
    tolerance `1e-6`. Percent scaling (dividing `%` by `100` before applying the `1e-6` tolerance)
    is accepted only for rate and ratio metrics (`t5_*`, `*_ratio*`). Unknown keys or visible/tag
    drift fail. Untagged prose numbers remain unchecked by `verify.py`.
  - Every arm's `report.json` `run` value must appear as a token-bounded string in visible report
    text (after stripping SSOT tags and comments). When `ssot.metrics` is empty (zero optional gates
    supplied), `TB-12` still requires non-empty visible text, every arm `run` ID, and zero unknown
    or malformed tags; `PUBLISH_GATE_READY` can still pass when all invoked checks pass. Note that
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
    distinct after case-insensitive stripping of whitespace and any vendor prefix before `/` (for
    example, `google/gemini-3.1-pro` normalizes to `gemini-3.1-pro`; an empty normalized ID such as
    `vendor/` is rejected).
  - Hash rules: all three hashes are lowercase `[0-9a-f]{64}`. `ssot_core_sha256` is the SHA-256 of
    the canonical UTF-8 JSON of the explicit `ssot.json` core allowlist (`schema_version`,
    `profile`, `cache_mode`, `arms`, `denominators`, `metrics`, `gates` restricted to local
    verification checks `TB-1` through `TB-9` and excluding pass-2 publish checks `TB-11`, `TB-12`,
    and `TB-13`, plus `external_inputs`; excluding `ssot_core_sha256`, `publish_gate_status`, and
    `audit`). `gcs_receipt_sha256` and `report_sha256` are raw-byte SHA-256 digests of the receipt
    and report files.
  - Caveat: the Gate 3 receipt is unsigned and self-attested (cryptographic signing is out of
    scope).

## 11. Out of Scope and Follow-up CI Wiring (`TB-14`)

- **Out of scope**: live GCS/Kubernetes queries, changing `bench` or `swebench-loader` output
  formats, cryptographic signatures on Gate 3 receipts.
- **Implementation PR (`#413`) wiring**: adds `benchmarking/trellis` to
  [`nix/ci.nix`](../../../nix/ci.nix) (`pytest` and `ruff check` under the
  `Python client and integration tests` CI job), [`.coveragerc`](../../../.coveragerc),
  [`hack/ci/coverage-summary.py`](../../../hack/ci/coverage-summary.py),
  [`AGENTS.md`](../../../AGENTS.md), [`benchmarking/README.md`](../../../benchmarking/README.md),
  and [`docs/dev/code-layout.md`](../../dev/code-layout.md).
