# Plan: Ray and verl integration and framework-agnostic benchmarking seam

Status: proposal against `main` at `74c94c03`. The criteria are rows `VL-1` to `VL-14` of
[acceptance-criteria.md](./acceptance-criteria.md). Issue: #17.

## Goal

Move Ray and verl glue out of `internal/benchmarking/job` and copied example scripts into a
supported `integrations/verl/` package (`ate-env-verl`, module `ate_env_verl`) with a minimal
`examples/verl/` consumer, while making `internal/benchmarking/job` RL-framework-agnostic and
keeping every existing Qwen recipe directly deployable through code and config.

- CUJ 1: As a verl trainer author, I should be able to install `ate-env-verl` and use
  `ate_env_verl.ate_env_tool.AteEnvCodeTool`, Ray `runtime_env` forwarding, the v1 trace writer, and
  gather/hold helpers without copying `ate_env_tool.py` or re-implementing shell snippets from
  `benchmarking/SKILL.md`.
- CUJ 2: As a benchmarking operator, I should be able to run `cmd/benchmarking/bench` against any RL
  framework's Kubernetes Job or external trainer command through generic `JobSpec` fields without
  framework-specific dispatch in `internal/benchmarking/job`.
- CUJ 3: As a recipe maintainer, I should be able to deploy `examples/Qwen3-1.7B-verl`,
  `examples/Qwen3.5-35B-A3B-verl`, and `examples/Qwen3.5-397B-A17B-verl` directly from code and
  config without agent interpretation, with scale-dependent features remaining opt-in per variant.

## Scope guardrails

1. **No bundled behavior changes**: keep this work scoped to extracting shared verl/Ray glue into
   `integrations/verl/` and removing framework-specific coupling from `internal/benchmarking/job`.
   Do not move where tracing runs, alter default rollout or training hyperparameters, or change
   sandbox lifecycle policies as part of the refactor.
2. **Direct config/code deployability**: every recipe remains directly deployable and runnable
   against a cluster with Substrate and `ate-env` through its `deploy.sh` and config files, without
   requiring an agent to interpret instructions.
3. **Opt-in scale features**: features designed for large-scale variants (such as per-step hooks,
   FP8 patches, or 64K patches) stay opt-in per variant and are not forced onto small-scale baseline
   recipes.
4. **No recipe retirement**: `examples/Qwen3-1.7B-verl`, `examples/Qwen3.5-35B-A3B-verl`, and
   `examples/Qwen3.5-397B-A17B-verl` all remain runnable for their distinct purposes.

## Background

On `main` (`74c94c03`), Harbor, NeMo Gym, OpenHands, E2B, and uni-agent each have a supported
distribution under `integrations/` with fake-backed tests and CI jobs, while Ray and verl glue is
split across three places:

- `internal/benchmarking/job/verl.go`: `IsVeRLManifest` matches `Qwen3-1.7B-verl` or
  `job-fully-async.yaml`; `runVeRLManifest` creates ConfigMap `verl-qwen3-1p7b-scripts` from that
  example's `ate_env_tool.py`, `tool_config.yaml`, and `run_fully_async.sh`, archives
  `clients/python` (`archiveClientsPython`), applies the Job, waits on
  `job/verl-qwen3-1p7b-fully-async`, and collects logs. `RealJobDriver` dispatches to it from
  `internal/benchmarking/job/real.go` (`runManifestJob`, `effectiveHeadJob`,
  `validateManifestSpec`).
- `benchmarking/SKILL.md` (section 1, "Hooking Up an RL Recipe"): documents the trainer-side
  contract by hand (set `ATE_ENV_TRACE_DIR`, `ATE_BENCH_RUN_ID`, and `ATE_BENCH_JOB_NAME`, forward
  them into Ray `runtime_env.env_vars`, emit v1 JSONL trace records, tag grading calls with
  `tags={"phase": "grade"}`, gather worker trace files onto the head pod, tee `train.log`, and hold
  for `/tmp/harvested`). `internal/benchmarking/job/telemetry.go` (`rawTraceRecord`,
  `ParseTraceJSONLFileWithStats`) and `internal/benchmarking/job/real.go` (`IngestTraceDir`) ingest
  those v1 JSONL records and name `ate_env_tool.py` and `uni_agent_substrate` as producers, but
  neither writes them on `main`.
- `examples/Qwen3-1.7B-verl/ate_env_tool.py`: defines `AteEnvCodeTool` (`verl.tools.base_tool`
  `BaseTool`) over `ate_env_rl.Client` (`_EnvPool`, `auth_token`, `maybe_print_last_expression`,
  `result_text`) and its tests inside an example directory rather than a supported integration
  package. `examples/Qwen3-1.7B-verl/tool_config.yaml` references `ate_env_tool.AteEnvCodeTool`.

## Design

### 1. `integrations/verl/` (`ate-env-verl`, module `ate_env_verl`)

Create a uv workspace member under `integrations/verl/` matching the `integration-shape` rules in
`hack/verify/layers.py` (`pyproject.toml`, `README.md`, `src/ate_env_verl/`, `tests/`, root
`pyproject.toml` workspace member, `integrations/README.md` row, and CI wiring in `nix/python.nix`,
`nix/ci.nix`, `uv.lock`, and `.github/workflows/ci.yaml`).

Modules under `src/ate_env_verl/`:

- `ate_env_tool.py`: canonical verl `BaseTool` (`AteEnvCodeTool`, `_EnvPool`, `auth_token`,
  `maybe_print_last_expression`, `result_text`) migrated from
  `examples/Qwen3-1.7B-verl/ate_env_tool.py` so `ate_env_tool.py` exists once in the repository.
  Keeps the same tool schema, per-event-loop warm pool (`max_envs`), `SUBSTRATE_ENV_AUTH_TOKEN`
  plumbing, and `atexit` cleanup. When `ATE_ENV_TRACE_DIR` is set, records `create`, `exec`, and
  `delete` operations through `TraceWriter`; when unset, emits no trace files and performs no extra
  disk I/O.
- `runtime.py`: `ray_runtime_env_vars(env=None)` builds the dict of `ATE_*` and auth environment
  variables (`ATE_ENV_TRACE_DIR`, `ATE_BENCH_RUN_ID`, `ATE_BENCH_JOB_NAME`, `ATE_ENV_SERVER`,
  `ATE_ENV_ENDPOINT`, `ATE_ENV_IMAGE_DIGESTS`, `SUBSTRATE_ENV_AUTH_TOKEN`) to merge into Ray's
  `runtime_env.env_vars`, forwarding only non-empty variables and never logging secret values.
- `trace.py`: `TraceWriter` writes v1 JSONL records matching `rawTraceRecord` in
  `internal/benchmarking/job/telemetry.go` (`schema_version: "v1"`, `ts`, `run`, `job`, `worker`,
  `env`, `op`, `dur_ms`, `ok`, optional `exit`, `err`, `command`, `bytes`, `tags`). Supports
  `tags={"phase": "grade"}` so `bench report` separates grading latency from rollout exec calls.
  Writes one newline-terminated JSON record per flush to `$ATE_ENV_TRACE_DIR/<worker>.jsonl` so
  concurrent harvesting can at most observe a torn final line (handled by
  `TraceParseStats.TruncatedTail`). No-op when `ATE_ENV_TRACE_DIR` is empty.
- `lifecycle.py`:
  - `gather_worker_traces(trace_dir, dest_dir)`: collects `*.jsonl` files from Ray worker nodes onto
    the head pod's destination directory, validating filenames strictly (basename only, `.jsonl`
    suffix, rejecting `..` and path separators) to prevent path traversal.
  - `hold_for_harvest(sentinel="/tmp/harvested", timeout_s=1800, poll_s=5.0)`: polls until the
    sentinel file appears or `timeout_s` elapses for manual operator `kubectl cp` harvesting
    (`benchmarking/SKILL.md`), distinct from automated `RealJobDriver` sidecar harvesting
    (`trace_collection.trainer_container`).

### 2. Framework-agnostic `internal/benchmarking/job` seam

Remove `internal/benchmarking/job/verl.go` and all `IsVeRLManifest` / `VeRLHeadJobName` /
`VeRLConfigMapName` references from `internal/benchmarking/job/real.go` and tests:

- **Local `trainer_command` unchanged**: `RealJobDriver.Run` (`real.go:173-177`) keeps running
  `Spec.TrainerCommand` directly as a local synchronous process, parsing its stdout/stderr with
  `ParseTrainerLog`, and ingesting local `ATE_ENV_TRACE_DIR` files (no Kubernetes Job wait or pod
  trace harvesting).
- **Generic `trainer_manifest` launch + wait + harvest**: `RealJobDriver.runManifestJob` dispatches
  every in-cluster manifest uniformly without inspecting recipe names:
  - When `Spec.DeployCommand` is set (or `Spec.TrainerManifest` points to a `.sh` deploy script
    invoked as `bash <script> up`), `RealJobDriver` runs that launch-only deploy hook to create
    recipe-owned ConfigMaps/Jobs, then continues into the existing `awaitJobAndLogs` (waiting on
    `r.Spec.EffectiveHeadJob()`, collecting logs via `r.Spec.EffectivePodSelector()` or
    `trace_collection.trainer_container`) and `collectPodTraces` (when `trace_collection` is set,
    cleaning up the head Job in sidecar mode via `deleteHeadJob`).
  - Otherwise `RealJobDriver` applies `Spec.TrainerManifest` directly with `kubectl apply -f` and
    runs the same `awaitJobAndLogs` + `collectPodTraces` path.
- `RealJobDriver.effectiveHeadJob()` delegates directly to `r.Spec.EffectiveHeadJob()` (no
  `VeRLHeadJobName` fallback).
- `benchmarking/scenarios/qwen3-1.7b-verl.yaml` is migrated from bare
  `examples/Qwen3-1.7B-verl/job-fully-async.yaml` to the generic deploy hook
  (`examples/Qwen3-1.7B-verl/deploy.sh`, plus explicit `head_job` and `pod_selector`) and covered by
  a Go test so the scenario continues to build its ConfigMap and wait/harvest cleanly after
  `verl.go` is removed.
- `grep -rn 'examples/' internal/benchmarking cmd/benchmarking` returns nothing outside tests and
  documentation.
- Existing `RealJobDriver` log parsing (`ParseTrainerLog`, which already supports verl, Slime,
  SkyRL, and MLLog formats) and trace harvesting (`collectPodTraces`, `IngestTraceDir`) remain
  framework-agnostic.

### 3. `examples/verl/` and recipe adoption

- Add a minimal `examples/verl/` example with `README.md` and an `examples/README.md` row: a small
  Ray job that installs `ate-env-verl`, executes tool calls against `ate-env-api` through
  `ate_env_verl.ate_env_tool.AteEnvCodeTool`, and emits v1 JSONL traces that round-trip through
  `bench report`.
- Update `examples/Qwen3-1.7B-verl` (`tool_config.yaml`, `deploy.sh`, `run_fully_async.sh`) to
  import `ate_env_verl.ate_env_tool.AteEnvCodeTool` instead of carrying its own `ate_env_tool.py`
  (deleting the duplicate `examples/Qwen3-1.7B-verl/ate_env_tool.py` and moving its tests into
  `integrations/verl/tests/`).
- Update `examples/Qwen3.5-35B-A3B-verl` and `examples/Qwen3.5-397B-A17B-verl` (via
  `examples/Qwen-common/lib.sh`) to use `ate_env_verl` helpers for Ray env forwarding and optional
  trace gather/hold when `ATE_ENV_TRACE_DIR` is set, keeping both recipes' distinct defaults,
  profiles, and opt-in scale patches intact.

### 4. Security and threat-model impact

- **Credential handling (Boundary 1, `docs/security/threat-model.md`)**: `SUBSTRATE_ENV_AUTH_TOKEN`
  is forwarded into Ray `runtime_env.env_vars` only when set and is never written to trace JSONL
  files, stderr diagnostics, or CLI arguments.
- **TLS defaults (`CA-12`, `CA-22`)**: `ate_env_verl` delegates transport setup to
  `ate_env_rl.Client` without disabling certificate verification or overriding
  `SUBSTRATE_ENV_TLS_*`.
- **Trace gather path safety**: `gather_worker_traces` accepts only plain `.jsonl` basenames and
  rejects path separators, `..`, and symlinks when writing worker files into `dest_dir`.

## Staged PR plan

1. **PR 1 (this PR)**: Land `docs/plans/verl-integration/README.md` and
   `docs/plans/verl-integration/acceptance-criteria.md` (`VL-1` to `VL-14`, all `open`).
2. **PR 2**: Implement `integrations/verl/` (`ate-env-verl`), add the `integrations/README.md` row
   (required by `hack/verify/layers.py`), add fake-backed unit tests, Go/Python v1 trace round-trip
   test against `bench report` / `ParseTraceJSONLFileWithStats`, CI/Nix/uv wiring, and any
   `docs/security/threat-model.md` notes for `integrations/verl` (`VL-1` to `VL-8`).
3. **PR 3**: Remove `internal/benchmarking/job/verl.go`, generalize `RealJobDriver` (including the
   launch-only deploy hook while keeping local `trainer_command` intact), migrate and test
   `benchmarking/scenarios/qwen3-1.7b-verl.yaml`, add `examples/verl/`, migrate the three Qwen
   recipes to `ate_env_verl`, and update `examples/README.md`, `benchmarking/SKILL.md`,
   `cmd/benchmarking/bench/README.md`, and `docs/dev/code-layout.md` (`VL-9` to `VL-14`).
