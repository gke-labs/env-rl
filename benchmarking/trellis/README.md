# Trellis Parity Benchmark Verification (`benchmarking/trellis`)

Standard-library verifier, block-paired statistics calculator, SSOT extractor, and report linter
for `cmd/benchmarking/bench report` bundles (`benchArtifactReport` embedding `*swebench.Report`)
alongside native `v1` `Event` and `TraceEvent` streams produced by Trellis MLPerf 6.1 and Nydus
parity runs.

## Checks (`TB-1` to `TB-8`)

- **Arm completeness (`TB-1`)**: Requires distinct `arms/<arm>/` directories, unique `run`
  values, and valid `benchArtifactReport` fields (`reap_seen=true`, `orphan_count=0`,
  `trace_truncated_lines=0`). In `diagnostic` profile, only exact Rule 4 `failed_creates`
  invalidity reasons are waived.
- **Cache state (`TB-2`)**: Validates native `preflight-coverage.json` (`schema.PreflightCoverage`:
  `complete=true`, goldens ready/none, zero `undeleted_probes`, `nodes_seen` matching observed
  nodes), enforces exact `(node, digest, role)` set equality in the separate
  `trellis_warm_coverage.json` sidecar, checks monotonic non-negative typed node cache counters
  with zero scrape errors, and verifies full cold-reset receipts.
- **Native `v1` traces and joins (`TB-3`)**: Validates native `schema.Event`, `schema.TraceEvent`
  (`ValidTraceOps`), and `benchArtifactReport`, joins `(env, instance)` across events and traces,
  and reconciles exact terminal `task` event counts (`==`) against top-level and per-job totals.
- **Organic T5 (`TB-4`)**: Requires explicit scheduled logical rollout IDs, contiguous retry
  indices, `valid_grades > 0`, and checks the one-sided 95% Wilson upper bound against `2%`.
- **Diagnostic fault profile (`TB-5`)**: Validates injected base and streaming fault runs with
  control run IDs, zero leaked reward-0 or task-error escapes, and zero orphans.
- **Block-paired non-inferiority (`TB-6`)**: Enforces preregistered thresholds (`T4 <= 1.00`,
  `T6 < 1.05` strict, `H3` all five metrics `<= 1.00`, `H4` paired GiB/node saving `> 0`), binds
  replicates by `block_id`, rejects `bool`/`NaN`/`Inf`, and returns `INCONCLUSIVE` or `BLOCKED`.
- **SSOT and GCS receipts (`TB-7`)**: Emits deterministic `ssot.json` and verifies full bundle
  manifest coverage, canonical unique paths, matching `gs://` URI suffix, local SHA-256 and base64
  MD5 digests, exact file size, and positive GCS object generations.
- **Report lint and publish gate (`TB-8`)**: Verifies adjacent visible numbers match SSOT tags and
  values, and keeps `publish_gate_status` at `PUBLISH_GATE_BLOCKED` unless local verification,
  `--gcs-receipt`, `--report-md`, and a cross-model `--gate3-audit` receipt
  (`schema_version: "trellis-gate3-audit-v1"`) with exact `ssot_core_sha256`,
  `gcs_receipt_sha256`, and `report_sha256` bindings all pass.

## Usage

```bash
python3 benchmarking/trellis/verify.py \
  --bundle-dir /path/to/bundle \
  --profile standard \
  --expected-arm go-direct-none \
  --expected-arm go-none \
  --cache-mode truly_hot \
  --paired-json /path/to/paired.json \
  --gcs-receipt /path/to/bundle/gcs_verification_receipt.json \
  --report-md /path/to/BENCHMARK_REPORT.md \
  --gate3-audit /path/to/gate3_audit.json \
  --ssot-out /path/to/ssot.json
```

Run tests with:

```bash
python3 -m unittest discover -s benchmarking/trellis -p 'test_*.py' -v
```
