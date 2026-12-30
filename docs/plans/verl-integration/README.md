# Plan: Ray and verl integration and framework-agnostic benchmarking seam

Status: proposal against `main` at `bf485b85`. The criteria are rows `VL-1` to `VL-20` of
[acceptance-criteria.md](./acceptance-criteria.md). Issue: #17.

## Goal

Move Ray and verl glue out of `internal/benchmarking/job` and copied example scripts into a
supported `integrations/verl/` package (`ate-env-verl`, module `ate_env_verl`) with a minimal
`examples/verl/` consumer, while making `internal/benchmarking/job` RL-framework-agnostic and
keeping every existing Qwen recipe directly deployable through code and config.

- CUJ 1: As a verl trainer author, I should be able to install `ate-env-verl` from this checkout or
  a bundled tarball and use `ate_env_verl.ate_env_tool.AteEnvCodeTool`, Ray `runtime_env`
  forwarding, the v1 trace writer, and gather/hold helpers without copying `ate_env_tool.py` or
  re-implementing shell snippets from `benchmarking/SKILL.md`.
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
4. **No recipe retirement and explicit exclusions**: `examples/Qwen3-1.7B-verl`,
   `examples/Qwen3.5-35B-A3B-verl`, and `examples/Qwen3.5-397B-A17B-verl` all remain runnable for
   their distinct purposes. `examples/verl_swebench/` (KubeRay `RayJob`) stays out of scope. Adding
   `ATE_ENV_TRACE_DIR` trace emission to `integrations/uni-agent` stays out of scope
   (`uni_agent_substrate` cannot import `ate_env_verl` under `integration-isolation`; any shared
   emitter for `uni_agent_substrate` belongs in `ate_env_rl.telemetry.trace_recorder`).

## Background

On `main` (`bf485b85`), Harbor, NeMo Gym, OpenHands, E2B, and uni-agent each have a supported
distribution under `integrations/` with fake-backed tests and CI jobs, while Ray and verl glue is
split across three places:

- `internal/benchmarking/job/verl.go`: defines `VeRLHeadJobName`, `VeRLWorkerJobName`, and
  `VeRLConfigMapName`; `IsVeRLManifest` matches `Qwen3-1.7B-verl` or `job-fully-async.yaml`;
  `runVeRLManifest` creates ConfigMap `verl-qwen3-1p7b-scripts` from that example's
  `ate_env_tool.py`, `tool_config.yaml`, and `run_fully_async.sh`, archives `clients/python`
  (`archiveClientsPython`), applies the Job, waits on `job/verl-qwen3-1p7b-fully-async`, and
  collects logs. `RealJobDriver` dispatches to it from `internal/benchmarking/job/real.go`
  (`runManifestJob`, `effectiveHeadJob`, `validateManifestSpec`, `real.go:112,252-255,347-348`,
  `353-355,360-365`, and `runner.go:16-17`).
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

Create a uv workspace member under `integrations/verl/` matching the `integration-shape`,
`integration-isolation`, and `framework-imports` rules in `hack/verify/layers.py`: `pyproject.toml`,
`README.md`, `src/ate_env_verl/`, `tests/`, root `pyproject.toml` workspace member,
`integrations/README.md` row, and `FRAMEWORKS["verl"] = "verl"` in `hack/verify/layers.py` (keeping
`FRAMEWORKS["ray"] = None` because `integrations/uni-agent/src/uni_agent_substrate/provider.py`
imports `ray`).

**Target `verl` version, Python 3.13 compatibility, and install source:**

- Target `verl` commits: `3efe38c7` (the `uni-agent@174b040` submodule pin used by the Qwen3.5
  recipes), `60546ef2` (used by `examples/Qwen3-1.7B-verl`), and `v0.10.0` where
  `verl.tools.base_tool` exists. Because upstream `verl` commit `4b10abad366a` moved `BaseTool` to
  `verl.experimental.agent_loop.tools.base_tool`, `ate_env_tool.py` imports `verl.tools.base_tool`
  first and falls back to `verl.experimental.agent_loop.tools.base_tool`.
- `verl`, `transformers`, and `ray` are optional extras (`[verl]`, `[ray]`), never core dependencies
  of `ate-env-verl` (matching `nemo-gym`), because PyPI `verl` `0.10.0` declares
  `requires-python = ">=3.10,<3.13"` and 139 `requires_dist` entries (18 core, 121 extra-gated)
  while `nix/python.nix` builds `pythonEnvFull` on Python 3.13 without `ray`. Guard the `[verl]`
  optional dependency with `python_version < '3.13'` (matching
  `integrations/uni-agent/pyproject.toml:62` and `integrations/nemo-gym/pyproject.toml:33`) so
  `uv sync --python 3.13 --all-extras` skips `verl`, `torch`, and `nvidia-*` packages (updating
  `uv.lock` with the marker-gated packages, roughly 40 entries, and adding `ate-env-verl` to
  `members` and `pythonEnvFull` in `nix/python.nix` with `verl` and `ray` extras excluded, matching
  `nemo-gym-substrate` at `nix/python.nix:120`). `runtime.py`, `trace.py`, and `lifecycle.py` import
  cleanly with only `ate-env-rl` and the Python standard library (zero `verl`, `transformers`, or
  `ray` imports at module load).
- `ate-env-verl` installs from this checkout (`pip install -e integrations/verl`) or a bundled
  tarball in Job ConfigMaps (like the other integrations in `integrations/README.md`; only
  `ate-env-rl` is published to PyPI). No new git-pinned dependency is added to `uv.lock`, so
  `.github/dependabot.yml` and `docs/chores/check-pins.md` need no pin-tracker changes.
- CI wiring: `integrations/verl/tests/` uses lightweight `verl`/`transformers`/`ray` stubs plus
  `clients/python/tests/fakes.py` and runs inside `ci-python` (`nix/python.nix`, `nix/ci.nix`,
  `.github/workflows/ci.yaml`, `uv.lock`) on Python 3.13 with no cluster or GPU required.

Modules under `src/ate_env_verl/`:

- `ate_env_tool.py`: canonical verl `BaseTool` (`AteEnvCodeTool`, `_EnvPool`,
  `maybe_print_last_expression`, `result_text`) migrated from
  `examples/Qwen3-1.7B-verl/ate_env_tool.py` so `ate_env_tool.py` exists once in the repository.
  - Default `endpoint` is `https://ate-env-api.ate-env.svc:7777` (matching `CA-22`, `UA-19`, and
    #376 / #386); plaintext clusters running `ate-env manifest --api-tls=off` pass an explicit
    plaintext endpoint (e.g. `ate-env-api.ate-env.svc:7777`) and leave `SUBSTRATE_ENV_TLS_*` unset.
  - Token resolution delegates directly to `ate_env_rl.Client(endpoint)` (which calls
    `ate_env_rl.resolve_auth_token_source` per `CA-15` and `CA-52`), supporting
    `SUBSTRATE_ENV_AUTH_TOKEN_FILE`, rejecting simultaneous `SUBSTRATE_ENV_AUTH_TOKEN` and
    `SUBSTRATE_ENV_AUTH_TOKEN_FILE` with `ValueError`, stripping whitespace, and rejecting control
    or non-ASCII characters.
  - When `ATE_ENV_TRACE_DIR` is set, `AteEnvCodeTool` records `create`, `exec`, and `delete`
    (including `atexit` deletes) via `TraceWriter`. Trace write failures log a warning and never
    fail tool execution; writes run off the event loop or via bounded non-blocking writes. When
    `ATE_ENV_TRACE_DIR` is empty or unset, no trace files or directories are created.
  - **Kept-for-parity limits (deferred follow-ups under guardrail 1)**: `_EnvPool.acquire`/`release`
    `CancelledError` semaphore leak hardening, `InfrastructureError` propagation (vs `SandboxError:`
    text), replacing the `<<'VERL_EOF'` heredoc and unquoted `self.python` with
    `Env.shell(..., stdin=code)`, checking `ShellResult.timed_out` instead of exit code 137,
    cleaning closed event loops from `_POOLS`, bounding `_delete_pools_at_exit` with a timeout, and
    exposing an explicit `egress_policy` knob are documented as follow-ups rather than bundled into
    the extraction PR.
- `runtime.py`: `ray_runtime_env_vars(env=None)` returns a new dict containing only the non-empty,
  non-whitespace values from `ATE_ENV_TRACE_DIR`, `ATE_BENCH_RUN_ID`, `ATE_BENCH_JOB_NAME`,
  `ATE_ENV_SERVER`, `ATE_ENV_ENDPOINT`, `ATE_ENV_IMAGE_DIGESTS`, `SUBSTRATE_ENV_AUTH_TOKEN_FILE`,
  `SUBSTRATE_ENV_TLS_CA_FILE`, `SUBSTRATE_ENV_TLS_SERVER_NAME`, and `SUBSTRATE_ENV_TLS_CLIENT_CERT`
  (omitting unset, empty, and whitespace-only values). It never includes `SUBSTRATE_ENV_AUTH_TOKEN`
  (see Security below) and never mutates the caller's mapping. Forwarded file-path vars
  (`SUBSTRATE_ENV_AUTH_TOKEN_FILE`, `SUBSTRATE_ENV_TLS_CA_FILE`, `SUBSTRATE_ENV_TLS_CLIENT_CERT`)
  require identical mount paths on the head and all worker pods.
- `trace.py`: `TraceWriter` reuses `clients/python/src/ate_env_rl/telemetry/trace_recorder.py`
  (`build_trace_event`, `CANONICAL_TRACE_OPS`) and appends v1 JSONL records to
  `$ATE_ENV_TRACE_DIR/<worker>.jsonl` matching both
  `internal/benchmarking/schema/v1/trace_event.schema.json` and `rawTraceRecord` in
  `internal/benchmarking/job/telemetry.go`. When `ATE_ENV_TRACE_DIR` is empty or unset (and no
  explicit `trace_dir` is passed), `TraceWriter` is a no-op and creates no files or directories.
  - PR 2 extends `internal/benchmarking/schema/v1/trace_event.schema.json` and
    `internal/benchmarking/schema/trace.go` (`TraceEvent`) with optional `worker` (`string`) and
    `tags` (`map[string]string`, matching `telemetry.go:299,316`) fields so `TraceWriter` shards
    validate cleanly in `validate_schema.py`, `swebench-loader convert-trace`,
    `ParseTraceJSONLFileWithStats`, and `bench validate`.
  - Supported subset of `CANONICAL_TRACE_OPS`: `create`, `exec`, `read_file`, `write_file`,
    `suspend`, `wake`, and `delete` (`op: "ttfi"` is not emitted; `ParseTraceJSONLFileWithStats`
    derives `ttfi` and `ttfic` from `create`/`wake` plus the first `exec`/`shell`).
  - Record invariants: span-end RFC3339Nano UTC `ts`, `command` as `list[str]` (when present),
    encoded line length capped at 4 MiB (`4 << 20`, including trailing `\n`, matching
    `telemetry.go:378`), strict `<worker>` basename validation with node-unique default naming
    (`<hostname>-<pid>`), and serialized single-line writes (`threading.Lock` + `fcntl.flock` +
    `flush()`) so concurrent writers never produce mid-file JSONL corruption.
  - Redaction rule: `AteEnvCodeTool` omits raw model code from `command` (recording
    `[self.python, "<snippet>"]`). `TraceWriter` calls `.strip()` on each configured secret value
    (`SUBSTRATE_ENV_AUTH_TOKEN`, current `SUBSTRATE_ENV_AUTH_TOKEN_FILE` contents, and `HF_TOKEN`)
    and skips empty results so newline-terminated secrets are matched and whitespace-only values
    never redact spaces. If `SUBSTRATE_ENV_AUTH_TOKEN_FILE` is missing or unreadable, `TraceWriter`
    skips reading that file without failing trace writes or tool execution, while still redacting
    env-var secrets and `Bearer <token>` patterns. Redaction replaces matching values with
    `<redacted>` across `command`, `err`, and both keys and values of `tags`.
- `lifecycle.py`:
  - `gather_worker_traces(trace_dir, dest_dir, *, max_bytes=256 * 1024 * 1024)`: collects `*.jsonl`
    files from Ray worker nodes into node-scoped subdirectories
    `<dest_dir>/<node_id>/<worker>.jsonl` (avoiding cross-node basename collisions, matching
    `collectPodTraces` in `traces.go:78`). Skips self-copy when `trace_dir == dest_dir` on the head
    node, skips dead/unreachable nodes with a warning, skips any node whose `trace_dir` does not
    exist (returning `[]` only when no files are copied across all nodes, matching
    `traces.go:79-81`), validates `<node_id>` as a single non-empty path segment with no `..` or
    path separators, and rejects `..`, path separators, non-`.jsonl` basenames, oversize files
    (`> max_bytes`), and both source and destination symlinks with `ValueError`.
  - `hold_for_harvest(sentinel="/tmp/harvested", timeout_s=1800.0, poll_s=5.0) -> bool`: raises
    `ValueError` when `timeout_s <= 0` or `poll_s <= 0`, returns `True` within `poll_s` once
    `sentinel` appears, and returns `False` when `timeout_s` elapses. Used only for manual operator
    `kubectl cp` harvesting (`benchmarking/SKILL.md`), never in automated `RealJobDriver` sidecar
    mode.

### 2. Framework-agnostic `internal/benchmarking/job` seam

Remove `internal/benchmarking/job/verl.go` (`VeRLHeadJobName`, `VeRLWorkerJobName`,
`VeRLConfigMapName`, `IsVeRLManifest`, `runVeRLManifest`, `archiveClientsPython`) and remove the
`IsVeRLManifest`/`VeRLHeadJobName` special cases and `examples/` comments from
`internal/benchmarking/job/real.go` (`real.go:112,252-255,347-348,353-355,360-365`) and
`runner.go:16-17`:

- **Local `trainer_command` unchanged**: `RealJobDriver.Run` (`real.go:173-177`) keeps running
  `Spec.TrainerCommand` directly as a local synchronous process, parsing its stdout/stderr with
  `ParseTrainerLog`, and ingesting local `ATE_ENV_TRACE_DIR` files (no Kubernetes Job wait or pod
  trace harvesting).
- **Single generic cluster deploy hook (`deploy_command`)**: add `DeployCommand []string`
  (`json:"deploy_command,omitempty"`) to `schema.JobSpec`
  (`internal/benchmarking/schema/scenario.go`),
  `internal/benchmarking/schema/v1/scenario.schema.json` (with `minItems: 1` rejecting explicit
  `deploy_command: []`), and `cloneScenario` (`cmd/benchmarking/bench/run.go`). Update
  `cmd/benchmarking/bench/run.go:682` so the overlay-flags error message also covers
  `deploy_command` (in addition to `trainer_manifest`).
  - Conflict rules: in `JobSpec.Validate()`, enforce at-most-one of `trainer_command`,
    `trainer_manifest`, or `deploy_command` for both `kind: real` and `mode: real` (preserving
    report-only `kind: real` scenarios for `bench report -scenario` and `bench measure -scenario`).
    At run time, `RealJobDriver.Run` checks mutual exclusion and requires at least one launch field
    before the `switch` at `real.go:172` (so combining `TrainerCommand` + `DeployCommand` +
    `TraceCollection` cannot bypass validation).
  - `RealJobDriver.Run` gates in-cluster dispatch (`real.go:178`) and `collectPodTraces`
    (`real.go:214`) on `r.Spec.TrainerManifest != "" || len(r.Spec.DeployCommand) > 0`.
  - When `len(r.Spec.DeployCommand) > 0`, `RealJobDriver` runs the launch-only command via
    `execRunner.Run`, then continues into `awaitJobAndLogs` (waiting on `r.Spec.EffectiveHeadJob()`,
    collecting logs via `r.Spec.EffectivePodSelector()` or `trace_collection.trainer_container`) and
    `collectPodTraces` (deleting the head Job in sidecar mode via `deleteHeadJob`).
  - When `r.Spec.TrainerManifest != ""`, `RealJobDriver` runs `kubectl -n <ns> apply -f <manifest>`
    and enters the same `awaitJobAndLogs` + `collectPodTraces` path.
  - `RealJobDriver.effectiveHeadJob()` delegates directly to `r.Spec.EffectiveHeadJob()`.
  - `validateManifestSpec` drops the `IsVeRLManifest` branch, rejects a blank `deploy_command[0]`
    when `len(r.Spec.DeployCommand) > 0`, keeps the existing `job-name=<head_job>` default for
    generic `trainer_manifest` sidecar scenarios (preserving `real.go:269-271,369-382`,
    `scenario.go:268-269`, `cmd/benchmarking/bench/README.md:295-297`, and
    `TestRealJobDriverSidecarModeReportsTrainerExitCodeAfterHarvest`), and requires
    `trace_collection.pod_selector` or `pod_selector` when `deploy_command` uses sidecar mode
    without `head_job` (defaulting to `job-name=<head_job>` when `head_job` is set).
- **Archived-bundle compatibility**: legacy fallback filenames in
  `internal/benchmarking/job/ingester.go` (`verl-head.log`, `verl-live-trace.jsonl`,
  `events/verl.jsonl`, default `verl-qwen3-1p7b-fully-async`; note `ingester.go:375` still writes
  `events/verl.jsonl` into `DestDir`), `internal/benchmarking/swebench/validate.go:491`
  (`verl-live-trace.jsonl`), `cmd/benchmarking/bench/bundle.go`, and
  `cmd/benchmarking/bench/main.go` remain for archived run bundle compatibility and are documented
  as legacy fallbacks.
- **`benchmarking/scenarios/qwen3-1.7b-verl.yaml` migration**: switch from bare
  `trainer_manifest: examples/Qwen3-1.7B-verl/job-fully-async.yaml` to
  `deploy_command: ["bash", "examples/Qwen3-1.7B-verl/deploy.sh", "up"]` with
  `sut.namespace: default` (never `ate-env`, which violates `docs/security/threat-model.md:97` and
  breaks `RAY_HEAD_HOST=verl-qwen3-1p7b-fully-async-head.default.svc`; `sut.RenderManifest` reads
  `Substrate.Atespace` while `runner.go:187-188` reads `SUT.Namespace`), explicit `head_job` and
  `pod_selector`, active `kubectl` context fallback in `deploy.sh` only when `KUBE_CONTEXT` and
  `PROJECT_ID`/`ZONE`/`CLUSTER` are all unset (preserving `deploy.sh:36-38`'s
  `gke_${PROJECT_ID}_${ZONE}_${CLUSTER}` derivation), `--server-side --force-conflicts` ConfigMap
  apply (avoiding the 256 KiB annotation cap on `ate-env-rl.tgz`), and logs-only waiting unless a
  keepalive sidecar and `trace_collection` are configured.
- `grep -rn 'examples/' internal/benchmarking cmd/benchmarking` returns zero matches outside
  `*_test.go` and documentation (`*.md`).

### 3. `examples/verl/` and recipe adoption

- Add a minimal `examples/verl/` example with `README.md`, an `examples/README.md` row, and
  `examples/verl/tests/test_example_verl.py` (wired into `nix/ci.nix` `ci-python`): a small Ray job
  that installs `ate-env-verl` from the checkout/tarball, calls
  `ate_env_verl.ate_env_tool.AteEnvCodeTool`, and emits v1 JSONL traces.
- Update `examples/Qwen3-1.7B-verl` (`tool_config.yaml`, `deploy.sh`, `run_fully_async.sh`) to
  import `ate_env_verl.ate_env_tool.AteEnvCodeTool`, delete the duplicate
  `examples/Qwen3-1.7B-verl/ate_env_tool.py`, and move its tests into `integrations/verl/tests/`
  (updating `examples/Qwen3-1.7B-verl/README.md`, `AGENTS.md`, `nix/ci.nix`, `.coveragerc`,
  `hack/ci/coverage-summary.py`, and `docs/chores/coverage.md`).
- Update `examples/Qwen3.5-35B-A3B-verl` and `examples/Qwen3.5-397B-A17B-verl` via
  `examples/Qwen-common/lib.sh` (which merged in #394, with `examples/Qwen-common/tests` running
  under `$uni_agent_env/bin/python` in `nix/ci.nix`; PR 5 ensures `ate-env-verl` is available to
  that test environment) to use `ate_env_verl.runtime.ray_runtime_env_vars` (without forwarding
  `SUBSTRATE_ENV_AUTH_TOKEN` on Hydra CLI args; pods already mount the Secret via `secretKeyRef`).
  To prevent `collectPodTraces` double-counting and `convert-trace` `duplicate event` errors in
  multi-pod sidecar mode, gate both `gather_worker_traces` (before `ray stop --force`) and
  `hold_for_harvest` (after printing `=== DONE rc=$RC ===`) on `ATE_BENCH_HOLD_FOR_HARVEST=1`
  (default `0`), and require a head-only `trace_collection.pod_selector` whenever gathering into
  `ATE_ENV_TRACE_DIR` (or write gathered files outside `trace_collection.remote_dir` when sidecar
  collects all pods). Note that `bench validate` requires non-empty traces
  (`cmd/benchmarking/bench/bundle.go`).

### 4. Security and threat-model impact

- **Credential handling (Boundary 1, `docs/security/threat-model.md`)**: `SUBSTRATE_ENV_AUTH_TOKEN`
  is never passed through `ray_runtime_env_vars()` or Hydra CLI overrides (which upstream `verl`
  logs to stdout/`train.log` and `resolved_cfg.txt`); pods receive credentials via Kubernetes
  `secretKeyRef` or a mounted `SUBSTRATE_ENV_AUTH_TOKEN_FILE` path. `TraceWriter` strips each
  configured secret value, skips empty values and unreadable token files, and redacts matching
  tokens and `Bearer` headers across `command`, `err`, and both keys and values of `tags`.
- **TLS defaults (`CA-12`, `CA-22`)**: `AteEnvCodeTool` defaults to
  `https://ate-env-api.ate-env.svc:7777` and delegates transport and token resolution to
  `ate_env_rl.Client` (`CA-15`, `CA-52`).
- **Trace gather path safety**: `gather_worker_traces` validates `<node_id>` as a single non-empty
  path segment without `..` or separators, writes into node-scoped subdirectories, caps file sizes
  at 256 MiB, accepts only plain `.jsonl` basenames, and rejects path separators, `..`, and both
  source and destination symlinks with `ValueError`.

## Staged PR plan

1. **PR 1 (this PR)**: Land `docs/plans/verl-integration/README.md` and
   `docs/plans/verl-integration/acceptance-criteria.md` (`VL-1` to `VL-20`, all `open`).
2. **PR 2**: Implement `integrations/verl/` (`ate-env-verl`), extend `trace_event.schema.json` and
   `schema.TraceEvent` with optional `worker` (`string`) and `tags` (`map[string]string`), set
   `FRAMEWORKS["verl"] = "verl"` in `hack/verify/layers.py`, add the `integrations/README.md` row
   and `docs/security/threat-model.md` notes, add fake-backed tests, the `cmd/benchmarking/bench` v1
   trace round-trip test, and `nix/python.nix`/`uv.lock`/`nix/ci.nix`/`.github/workflows/ci.yaml`
   wiring (`VL-1` to `VL-11`).
3. **PR 3**: Remove `internal/benchmarking/job/verl.go`, add generic `deploy_command` to
   `schema.JobSpec`/`scenario.schema.json`/`cloneScenario`/`RealJobDriver` (keeping local
   `trainer_command` and generic `trainer_manifest` `job-name=<head_job>` sidecar defaults
   unchanged), and migrate + test `benchmarking/scenarios/qwen3-1.7b-verl.yaml` (`VL-12` to
   `VL-15`).
4. **PR 4**: Add minimal `examples/verl/` + `examples/verl/tests` CI wiring, migrate
   `examples/Qwen3-1.7B-verl` onto `ate_env_verl`, and update test/coverage paths (`AGENTS.md`,
   `nix/ci.nix`, `.coveragerc`, `hack/ci/coverage-summary.py`, `docs/chores/coverage.md`) in the
   same PR so CI has zero missing paths (`VL-16`, `VL-17`, `VL-20`).
5. **PR 5**: Adopt `ate_env_verl` helpers in `examples/Qwen3.5-35B-A3B-verl` and
   `examples/Qwen3.5-397B-A17B-verl` via `examples/Qwen-common/lib.sh` (ensuring `ate-env-verl` is
   available to the `$uni_agent_env/bin/python` `examples/Qwen-common/tests` suite in `nix/ci.nix`)
   and complete remaining documentation updates (`VL-18`, `VL-19`).
