# `bench`: scenario runs and real RL training runs

`bench` orchestrates two kinds of benchmark and writes every artifact into one
directory (`-dest "$ARTIFACT_DIR"`). Scenario runs (`bench run -scenario`,
`benchmarking/scenarios/*.yaml`) run in process against a local scenario
client: provisioning is render-only, `Create` returns `env-N`, `Exec` returns
exit 0, `Snapshot` returns `snap-<name>`; no sandbox is created and no cluster
is called, so they exercise the orchestration and the report, not Substrate.
Real RL training runs are a verl trainer launched from `examples/`, which
`bench` measures around: `spinup`, `measure`, `reap`, `report` run outside the
training Job and read what it writes.

The simulated benchmark, `swebench-loader`, is a separate tool with its own
page: [`benchmarking/swebench/README.md`](../../../benchmarking/swebench/README.md).
It does not use `bench run`. Its documented flow runs `bench measure -k8s`
beside `swebench-loader report` (`benchmarking/swebench/SKILL.md`); `bench
report` reads `events/*.jsonl` under `-dest`, which the loader writes when run
with `-events-dir`.

## Where Ray is

Only the real RL path runs Ray, by two launch paths. `examples/Qwen3-1.7B-verl`
and `examples/Qwen3.5-35B-A3B-verl` run `ray start` inside the training Job
(`run_fully_async.sh`), launched by their `deploy.sh`. `examples/verl_swebench`
is a KubeRay `RayJob` (`ray-job.async-verl.yaml`), applied with `kubectl apply`
or `run-telemetry-e2e.sh`, and KubeRay creates the cluster. In both the
trainer's rollout workers call the ate-env API from Ray tasks. `bench` itself
does not start or depend on Ray: `bench spinup`, `measure`, `reap` and
`report` run outside the Job and read what it writes (`train.log`,
`traces/*.jsonl`). Scenario runs and the simulated loader have no Ray in their
path at all.

## Subcommands

`cmd/benchmarking/bench` is the unified orchestrator for both scenario-driven
synthetic workloads and real RL training recipes (`examples/*-verl`). Every
subcommand communicates through a single artifact directory (`-dest "$ARTIFACT_DIR"`):

| Subcommand | Purpose |
|---|---|
| `bench run` | Runs a declarative `scenario.yaml` in process (resolve -> prewarm -> execute -> measure -> reap -> report) against the local scenario client: no sandbox is created and no cluster is called |
| `bench resolve` | Resolve a `scenario.yaml` and dataset into a deterministic `schedule.json` |
| `bench render` | Render Kubernetes Job manifests from a `scenario.yaml` |
| `bench prewarm` | Prewarm templates prior to the timed run window: ensure each image's derived `ActorTemplate`, which starts its golden snapshot bake, and wait for the goldens (`-golden-wait`, default on); no environment is created, and the nodes' layer caches are the pre-flight's job (`swebench-loader preflight`) |
| `bench spinup` | Scale `WorkerPool` (`0 -> N` `ateworker` pods), wait for `ate-env-api` + all worker pods `Ready` (`-timeout` cap, `-stall-timeout` for no-progress failure), and record `workerpool_spinup_wall_ms` and `worker_pod_*_ms` into `measurements.json` and `events/substrate_lifecycle.jsonl`; on timeout the Ready pods' metrics are still recorded with `ok=false` |
| `bench spindown` | Scale `WorkerPool` (`N -> 0` `ateworker` pods), wait for all worker pods to terminate, and record `workerpool_spindown_wall_ms` and `worker_pod_terminate_ms` into `measurements.json` and `events/substrate_lifecycle.jsonl` |
| `bench measure` | Collect K8s (`-k8s`), Substrate (`-ate-endpoint`), Prometheus (`-prom-url`), node cache (`-sample-node-cache`), and restore timings (`-restore-log`) into `measurements.json` and `system_description.json`; with `-interval` it samples into `measurements_snapshots/` until signalled or `-duration` elapses, then writes both files from the samples; a single pass with a run window (`-window-start`/`-window-end`, or `<dest>/run_window.json`) reads the client and `ate-env-api` histograms across it |
| `bench reap` | Verify zero orphaned environments remain post-run and emit `events/reap.jsonl` |
| `bench report` | Ingest `events/*.jsonl`, `traces/*.jsonl`, `train.log`, `measurements.json`, and `system_description.json` into `report.json` and `report.md` |
| `bench validate` | Validate `report.json`, `measurements.json`, and `system_description.json` against strict `v1` schemas, and with `-folder` the archive folder name |
| `bench upload` | Validate, then copy `$ARTIFACT_DIR` to `gs://<bucket>/<folder>/` |
| `bench compare` | Diff two or more `report.json` files or artifact directories side-by-side |

`bench prewarm` is the one subcommand that calls `ate-env-api`. An `https://`
`-endpoint` dials TLS with the system roots. `-tls-ca-file PATH` replaces them
with a PEM trust bundle, and `-tls-server-name NAME` is the name the
certificate must hold instead of the endpoint's host, for example
`ate-env-api.ate-env.svc` over a port-forward. Either flag with an `http://` or
bare `host:port` `-endpoint` is an error that names `https://` (`CA-12`). Like
`swebench-loader`, it does not read the `SUBSTRATE_ENV_TLS_*` variables.

`-auth-token-file PATH` sends the trimmed content of the file as the bearer
token and reads it again when the file changes, so a kubelet-projected token
keeps working. Replace the file atomically instead of truncating it in place: a
failed reload (such as a truncated or missing file) fails each pending image
permanently with `Unauthenticated`. `SUBSTRATE_ENV_AUTH_TOKEN_FILE` is its default. `-token` sends a literal token
that shows in `ps` output and the shell history. An explicit `-token` or
`-auth-token-file` wins over the variable, and both flags together are an error
(`CA-15`). `bench prewarm` does not read `SUBSTRATE_ENV_AUTH_TOKEN`.

### 1. Synthetic / Scenario-Driven Run

```bash
ARTIFACT_DIR=/tmp/bench-run
go run ./cmd/benchmarking/bench run \
  -scenario benchmarking/scenarios/multi-job-swebench.yaml \
  -dest "$ARTIFACT_DIR"
go run ./cmd/benchmarking/bench validate -dest "$ARTIFACT_DIR"
```

A scenario whose warm footing rests on an image placement pre-flight names
it, and `bench run` puts the coverage into the bundle as
`preflight-coverage.json` instead of the synthetic `prewarm` event it writes
for a warm footing otherwise; the report's `validity.evidence` names it. The
coverage path is relative to the scenario file; a run that acquires cold (a
cold arm of an overlay run, or `sut.pool_enabled: false`) gets no coverage;
when `plan` is given too, the coverage must name it:

```yaml
footing: warm
preflight:
  plan: image-placement.json # what swebench-loader run -placement -preflight ran with
  coverage: runs/pf/preflight-coverage.json # what that pre-flight wrote, next to this file
```

#### Overlays

`bench run -overlay <A>[,<B>]` applies a feature overlay to a deep copy of the
scenario. Two names run both, each in its own `<name>/` directory under
`-dest`, and write `comparison.json` and `comparison.md`. A name is an entry
under `overlays:` (or `variants:`) in the scenario, or a built-in preset:
`pool-off`, `pool-on`, `snapshot-sync`, `snapshot-async`, `cold-only`,
`warm-pool`. An `overlays:` entry takes its name from the map key; an inner
`name` must match it. A name is the arm's directory name under `-dest` in a
pair, so it must not be `.`, `..` or hold `/` or `\`, and a pair needs two
different names. A field the overlay leaves unset keeps the scenario's value.
Where each field lands:

| Overlay field                 | Reaches                                                                                                              |
| ----------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `sut`, `warm_pool_size`       | `sut-manifest.yaml` and `system_description.json`, by a field-by-field merge into `sut`                              |
| `prewarm_policy`              | the footing (`warm`, or `cold`/`none`); not the pool size                                                            |
| `park`, `park_policy`         | every job's park policy and the executed schedule's `park_policy`                                                    |
| `snapshot_mode`               | every job's `snapshot_loop` (`sync`/`async` on, `none` off); not the park policy                                     |
| `prefetch`, `lookahead_steps` | every job's prefetch settings; the executed schedule's prefetch hints are rebuilt with the generator's function      |
| `env_vars`                    | every job's `env_vars`, the trainer environment                                                                      |
| `flags`                       | each real job's `trainer_command`, as `-name=value`; never the ate-env-api arguments, which `sut.extra_args` carries |

An overlay value outside its range is an error when the scenario loads, not a
field that is dropped: `prewarm_policy` takes `warm`, `cold` or `none`;
`snapshot_mode` takes `sync`, `async`, `none`, `off` or `disabled`;
`warm_pool_size` and `lookahead_steps` take 0 or more; `sut` follows the
scenario's `sut` rules (`replicas`, `pool_size_per_image` and
`max_active_pods` take 0 or more); an `env_vars` or `flags` name must not be
empty.
`scenario.schema.json` rejects the same values.

`flags` need a real job with a `trainer_command`: a simulated job runs no
trainer and a `trainer_manifest` job takes no argv, so an overlay with `flags`
fails on a scenario without one. The executed schedule's prefetch hints follow
each job's `prefetch` and `lookahead_steps`, with and without `-overlay`: a
`prefetch: false` job emits no `prefetch_hint` events, while `schedule.json`
on disk stays the generator's base schedule, which holds hints for every job.

The SUT manifest runs `ate-env-api` on `0.0.0.0`. It passes
`-insecure-plaintext` unless `sut.extra_args` sets `tls-cert-file` or
`insecure-plaintext`, and `-insecure-no-auth` unless it sets an authenticator
(`auth-token-file`, `auth-tokens-file`, `tls-client-ca-file`,
`oidc-config-file`) or `insecure-no-auth`. An empty value counts as unset. An
`api_image` older than v0.3.0 does not know the two opt-in flags and exits at
start on them.

A pool size from `warm_pool_size` or `sut.pool_size_per_image` turns
`sut.pool_enabled` on, unless the overlay sets `sut.pool_enabled` itself, so
`pool-on` acquires from its pool on a base that has the pool off. The
acquisition source also sets the footing the run executes with, with and
without `-overlay`: a run that acquires from a pool records one `prewarm`
event and `lifecycle_policy.mode: prewarmed`; a run that acquires cold
(`sut.pool_enabled: false`, or a cold footing with no pool from the overlay)
records none and `mode: ephemeral`. Validity Rule 1 checks that footing.

`schedule.json` on disk stays the base schedule on both sides of a pair, so
the two files match. `system_description.json` `overlays[0]` records the
overlay's hash, its inputs, and the resolved `park_policy`, `snapshot_loop`,
`prefetch` and `lookahead_steps`: `snapshot_loop` from all simulated jobs, the
other three from the closed-loop jobs, because an open-loop job runs no step
schedule; a setting the jobs disagree on stays unset. The inputs sit in three
fields, so an equal key in two of them survives, and an `env_vars` value stays
out of the file that `bench upload` publishes:

| `overlays[0]` field | Holds                                                                          |
| ------------------- | ------------------------------------------------------------------------------ |
| `sut_overrides`     | the overlay's `sut.extra_args`, as `{name: value}`                             |
| `flags`             | the overlay's `flags`, as `{name: value}`                                      |
| `env_var_names`     | the names of the overlay's `env_vars`, sorted; the values never reach the file |

### 2. Real RL Training Run (`examples/*-verl`)

Build the binary once: the sampler in step 3 runs in the background and is
stopped with a signal, and `go run` neither forwards `SIGINT` to its child nor
exits on it (its `signalsToIgnore`), so a `go run` sampler would keep going.

```bash
ARTIFACT_DIR=/tmp/rl-bench-run
go build -o bin/bench ./cmd/benchmarking/bench

# 1. Spin up Substrate WorkerPool (0 -> N ateworker pods) & capture pre-run node image-cache snapshot.
#    -timeout caps the whole wait; -stall-timeout fails fast only when no new pod has gone Ready
#    for that long, so a 0 -> 30 cold autoscale (nodes provisioning for ~10 min) finishes while a
#    stuck pool is reported in minutes. On timeout the Ready pods' metrics are still recorded.
bin/bench spinup -namespace ate-env -workerpool default-template-workerpool -replicas 32 \
  -timeout 40m -stall-timeout 5m -dest "$ARTIFACT_DIR"
bin/bench measure -sample-node-cache "$ARTIFACT_DIR/cache_before.prom"

# 2. Launch the RL recipe (with ATE_ENV_TRACE_DIR=/workspace/results/traces enabled in the Job)
(cd examples/Qwen3-1.7B-verl && ./deploy.sh up)

# 3. Sample live K8s state for the whole training window. A single
#    post-run measure sees an idle cluster (active_sandboxes 0, packing 0%).
#    When the sampler stops it writes system_description.json from its last
#    sample and rolls measurements_snapshots/*.json up into measurements.json
#    (keeping what spinup merged in); bench report rolls them up again.
bin/bench measure -k8s -atespace ate-env -dest "$ARTIFACT_DIR" -interval 30s &
SAMPLER_PID=$!

# 4. After training completes, stop the sampler, copy train.log + traces/*.jsonl into
#    $ARTIFACT_DIR, then list leftover actors, sample post-cache, & spin down WorkerPool (N -> 0)
kill -INT "$SAMPLER_PID"; wait "$SAMPLER_PID"
kubectl ate get actor -a ate-env
bin/bench measure -sample-node-cache "$ARTIFACT_DIR/cache_after.prom"
benchmarking/swebench/harvest-restore-timings.sh <run-id> "$ARTIFACT_DIR/restore_timings.jsonl"
bin/bench spindown -namespace ate-env -workerpool default-template-workerpool -dest "$ARTIFACT_DIR"

# 5. Generate and validate report.json + report.md. Both read only $ARTIFACT_DIR and never touch
#    the cluster: after a failed or stale report, fix the artifact and rerun these two, never `bench run`.
bin/bench report -dest "$ARTIFACT_DIR" -scenario scenario.yaml
bin/bench validate -dest "$ARTIFACT_DIR"
```

`bench measure -ate-endpoint` and `bench reap -ate-endpoint` read Substrate's `ateapi` (`svc/api` port
`443` in `ate-system`) and send no credential. `ateapi` requires a client certificate or a bearer
token on each call and rejects them. `bench measure` ignores the
`Unauthenticated` reply and writes the values it writes without the flag: `active_sandboxes` is the
count of worker pods and `parked_sandboxes` is `0`. `bench reap` exits `1` and writes a `reap` event
with `ok: false` to `events/reap.jsonl`. Thus the steps above do not pass `-ate-endpoint`, and step 4
lists the leftover actors with `kubectl ate`.

Both subcommands skip verification of the `ateapi` certificate by default.
`-ateapi-ca-file PATH` verifies it against a PEM trust bundle (the servicedns bundle) for
`-ateapi-server-name` (default `api.ate-system.svc`, the only name on that certificate), whatever
address `-ate-endpoint` dials. The bundle is re-read when it changes. A bad bundle,
`-ateapi-skip-verify=true` next to it, or any of the three flags without `-ate-endpoint` fails
before the dial. `-ateapi-skip-verify=false` without a bundle verifies against the system roots for
the host of `-ate-endpoint` and ignores `-ateapi-server-name`, so a port-forward address fails the
name check. When verification is on (`-ateapi-ca-file` or `-ateapi-skip-verify=false`),
`bench measure` prints a failed `ListActors` error to stderr and keeps the pod-count values, while
`bench reap` exits `1` with the error. The flags match `swebench-loader run -access direct`
(`SL-29`, `SL-30`).

`bench measure -interval` exits non-zero when every sample failed (a scrape
that never answered), so a broken sampler does not pass as a quiet run; a
sample that fails here and there is reported on stderr and skipped.

A single `bench measure -prom-url` after the run also gives `bench report`
in-window client and `ate-env-api` histograms. It reads the range queries of
`queries.yaml` over the run window: `-window-start` and `-window-end`
(RFC3339), each defaulting to `start_ts` / `end_ts` of
`<dest>/run_window.json`. The step is 15 s, or a thousandth of the window when
longer. Without a window the range queries run as instant queries, which the
report skips. SDK series go stale once the trainer pod exits, so the range
keeps their last sample before that. `-interval` takes no window.

Where the report's load parameters (`tasks_per_step`, `group_size`, `steps`,
`max_concurrent`) come from, in order: the scenario's **first real job** when
it declares them (`-scenario`; a multi-job scenario is described by that job,
declare the aggregate there), then the trainer's resolved config dump in
`train.log` (`'train_batch_size': 64`, the post-override values), then the
last CLI-form occurrence (`data.train_batch_size=64`). A banner or wrapper
that echoes profile defaults at the top of the log therefore never wins;
declare the values in the scenario to make them independent of log format
altogether.

Trace shards copied while a worker was still writing (a `cat` of a live
`trace.jsonl`) end in a torn record. `bench report` and `bench validate` drop
a torn **last** line, count it (`trace_truncated_lines` in `report.json`,
`trace_truncated` in `validation.json`, a stderr note naming file and line)
and carry on; a malformed line anywhere else is corruption and still fails.
Do not pre-filter shards with `grep '}$'`: it hides that corruption and
discards valid records whose last field is not an object.

#### Driving real jobs from `bench run`

A `kind: real` job in `scenario.yaml` is waited on, logged, and traced by
name. Nothing in `bench` assumes a particular Job, RayJob, or JobSet naming
scheme; declare what the manifest creates:

```yaml
jobs:
  - name: job-0
    kind: real
    real_mode: trace
    trainer_manifest: manifests/job-0.yaml
    head_job: trainer-0-head            # Job to wait on; default: name
    pod_selector: ray.io/cluster=trainer-0   # pods for logs; default: job-name=<head_job>
    timeout: 4h                         # bound on the wait; default 1h
    trace_collection:                   # pull traces out of every matching pod
      pod_selector: ray.io/cluster=trainer-0 # default: pod_selector above
      container: keepalive              # container to exec into (shares the trace volume)
      trainer_container: trainer        # wait for this container to exit, then harvest
      remote_dir: /tmp/ate-traces       # absolute in-pod dir holding *.jsonl
    env_vars:
      TOTAL_STEPS: "40"
```

- **Multi-job scenarios must set `head_job` per job.** Every driver waits on
  its own head Job, so `bench run` returns only when the last job finishes.
  Without it the VeRL example falls back to `verl-qwen3-1p7b-fully-async`.
  A Job that ends `Failed` fails the run at once (its logs are still read);
  it is not waited on until the timeout. Set `timeout` for runs longer than
  an hour.
- **`trace_collection` needs the pod to outlive the trainer.** A completed
  pod cannot be exec'd into, so give the Job a keepalive sidecar (for example
  `busybox sleep`) that mounts the same `emptyDir` as the trainer, name it in
  `container`, and name the trainer in `trainer_container`. `bench run` then
  waits for the trainer container to terminate in every pod of the trace
  selector (`trace_collection.pod_selector`, else `pod_selector`, else
  `job-name=<head_job>`; pods under it that do not run the trainer, Ray
  workers for instance, neither block the wait nor are read for logs), reads
  the trainer's logs pod by pod, streams `tar -ch` out of the sidecar (`-h`
  dereferences symlinks so only regular files land), writes
  `traces/<job>/<pod>/*.jsonl`, and deletes the head Job. A pod that is
  `Failed` without a trainer exit code (evicted, OOM-killed) fails the job
  like a non-zero exit. A pod without `remote_dir` is skipped; a `tar` that
  fails (a file changed under it) fails the harvest naming the pod. The
  head Job is deleted on every way out, a timed-out wait or an interrupted
  run included, because the sidecar would otherwise hold it open for ever;
  if that delete itself fails, `bench run` says so and the Job is yours to
  delete. The verl example's pods carry no `job-name` label, so
  `trainer_container` on it needs a `pod_selector`.
  Each job already gets its own `ATE_ENV_TRACE_DIR=<dest>/traces/<job>`;
  wrappers that write their own event files should likewise key the path on
  `$ATE_BENCH_RUN_ID` and `$ATE_BENCH_JOB_NAME`, never a fixed path on a
  shared mount.
- **`env_vars` arrive in the process environment** of `trainer_command` /
  the `kubectl` calls and are meant to win. A wrapper that `source`s a
  profile afterwards must preserve them (save and re-apply, or `: "${VAR:=default}"`).
- **Lifecycle timings come from `bench spinup` / `bench spindown -dest`**,
  which append `events/substrate_lifecycle.jsonl` and merge
  `workerpool_spinup_wall_ms` / `workerpool_spindown_wall_ms` into
  `measurements.json`; `bench run` keeps that file's contents (and refuses
  to run over one it cannot decode). Wrappers that manage the WorkerPool
  themselves should call these instead of injecting numbers afterwards; a
  phase that did not run is omitted, never written as `0`.
- **`-snapshot-interval 30s -k8s [-prom-url …]`** makes `bench run` sample
  telemetry itself for exactly the job window and roll it into
  `measurements.json` before the report is built. When not one sample
  succeeded, `bench run` exits non-zero after writing the run's artifacts: the
  events and report are there to inspect, but a run without its telemetry is
  not a result. `bench measure -interval` with `-dest` writes its samples to
  `<dest>/measurements_snapshots`; a `-snapshots-dir` anywhere else is refused,
  since nothing would read it.

### 3. Archiving Results & Further Guides

Archive completed `$ARTIFACT_DIR` directories to object storage under a
consistent folder name, with `_traced` iff the run captured an SDK trace
(`report.json` `trace_captured: true`; traced latencies include trace overhead):

```text
gs://<YOUR_BENCHMARK_BUCKET>/<YYYY-MM-DD>_<model-family>-<size>_<dataset>_<nickname>/
gs://<YOUR_BENCHMARK_BUCKET>/<YYYY-MM-DD>_<model-family>-<size>_<dataset>_<nickname>_traced/
```

- **Telemetry scopes & feature debug plugins**: [`internal/benchmarking/TELEMETRY_GUIDE.md`](../../../internal/benchmarking/TELEMETRY_GUIDE.md)
- **Agent integration & execution playbook**: [`benchmarking/SKILL.md`](../../../benchmarking/SKILL.md)
