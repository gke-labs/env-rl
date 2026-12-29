# Observability

ate-env has three telemetry layers, the same ones agent-sandbox has, so runs on
either stack can be read side by side:

1. **Run report**: always on, no dependency. Per-phase count, total and max for
   one fleet run, written as a table and as JSON.
2. **Prometheus metrics**: the trainer process (`ate_env_fleet_*`,
   `ate_env_client_*`), ate-env-api (`ate_env_api_*`) and the guest
   (`ate_env_guest_*`).
3. **OpenTelemetry traces**: one trace from the trainer through ate-env-api to
   the Substrate control plane and the guest, exported over OTLP.

Everything except the run report is off by default. With it off, nothing new is
imported, no exporter is created and no collector is registered.

## Enabling it

| Component | Traces | Metrics |
|---|---|---|
| Python client and fleet | `FleetConfig(observability=ObservabilityConfig(enable_tracing=True))`, or `FleetConfig(tracing=TracerConfig(enable_tracing=True))`, or `Client(..., tracer_config=TracerConfig(enable_tracing=True))`; needs the `tracing` extra | `ObservabilityConfig(enable_metrics=None)` (the default: on when the `metrics` extra is installed, else one INFO message; `True` warns when the extra is missing) and `ate_env_rl.observability.serve_metrics(port, addr=...)` |
| ate-env-api | `--enable-tracing` | `--metrics-listen-addr`, for example `:9090` (default empty: metrics off) |
| `ate-env manifest` | `--enable-tracing`, `--otlp-endpoint`, `--otlp-insecure` | `--metrics-port` (adds a `metrics` container and Service port and `prometheus.io` scrape annotations); with it, `--pod-monitoring` (a Managed Prometheus `PodMonitoring` that scrapes every 5 s) |
| ate-env-reporter | `-enable-tracing` (a root span `ate-env-reporter.tick` per tick, with the `ateapi` calls under it) | `-metrics-listen-addr`, for example `:9090` (default empty: metrics off) |
| `ate-env manifest reporter` | `--enable-tracing`, `--otlp-endpoint`, `--otlp-insecure` | `--metrics-port` (adds a `metrics` container port and `prometheus.io` scrape annotations); with it, `--pod-monitoring` (a `PodMonitoring` that scrapes every 5 s) |
| ate-env-guest | `--enable-tracing` in the ActorTemplate's guest arguments | `--enable-metrics` (serves `/metrics` on the guest listener, without authentication; reachable only inside the environment and through the atenet router, see [metrics.md](metrics.md)) |
| Go client ([`clients/go`](../clients/go/README.md)) | `ClientOptions.TracerProvider` (any `trace.TracerProvider`; `env.NewTracerProvider(ctx, name)` is the OTLP default) and `ClientOptions.TraceServiceName` (default `ate-env-go-client`) | `ClientOptions.MetricsRegisterer` (any `prometheus.Registerer`, such as `prometheus.DefaultRegisterer` or `prometheus.NewRegistry()`; nil registers nothing) |
| swebench-loader | `swebench-loader run -enable-tracing` | none (the JSONL events are its record) |

Install the Python extras with:

```bash
pip install './clients/python[tracing,metrics]'
```

Every exporter is configured by the standard OpenTelemetry variables:

| Variable | Meaning |
|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | OTLP/gRPC collector, default `localhost:4317`; an `http://` endpoint also means plaintext |
| `OTEL_EXPORTER_OTLP_INSECURE` | `true` for a plaintext connection |
| `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_EXPORTER_OTLP_TIMEOUT`, ... | the rest of the [OTLP exporter settings](https://opentelemetry.io/docs/specs/otel/protocol/exporter/) |

The `service.name` of each process is fixed: `ate-env-fleet` (or the
`trace_service_name` you set), `ate-env-client` for a client traced on its own,
`ate-env-api`, `ate-env-guest`, `ate-env-reporter`, `ate-env-go-client` and `swebench-loader`. A
Python process that already installed an SDK `TracerProvider` keeps it; the
client adopts it instead of creating an OTLP exporter.

Context crosses process boundaries as W3C Trace Context (`traceparent`,
`tracestate`) in gRPC metadata. Baggage is never sent.

A deployment with everything on:

```bash
ate-env manifest --enable-tracing \
  --otlp-endpoint http://otel-collector.ate-env-telemetry:4317 --otlp-insecure \
  --metrics-port 9090 ... | kubectl apply -f -
```

## What nests under what

One `fleet.run(...)` is one trace. The fleet's phase spans (`ate_env_fleet.*`) hold
the client's spans (`ate_env_client.*`), the client's gRPC calls carry the
trace to ate-env-api, whose otelgrpc server span continues it and whose own
calls continue it to ateapi (`ateapi.Control/*`) and, for process and file
calls, to the guest:

```
ate_env_fleet.run                                          ate-env-fleet
  ate_env_fleet.acquire
    ate_env_client.acquire
      ate_env_client.create_environment
        ateenv.v1alpha.EnvironmentService/CreateEnvironment     ate-env-api (server)
          ateapi.Control/CreateActor                            ate-env-api (client)
            ateapi.Control/CreateActor                          ateapi, when Substrate exports
  ate_env_fleet.process
    ate_env_client.exec
      ateenv.v1alpha.ProcessService/StartProcess                ate-env-api (server)
        ateenv.v1alpha.ProcessService/StartProcess              ate-env-api (client, to the guest)
          ateenv.v1alpha.ProcessService/StartProcess            ate-env-guest (server)
  ate_env_fleet.release
    ate_env_client.release
      ate_env_client.delete_environment
        ateenv.v1alpha.EnvironmentService/DeleteEnvironment     ate-env-api
  ate_env_fleet.teardown
    ate_env_client.reap
```

A Go client's spans take the place of the `ate_env_client.*` ones, named
`<TraceServiceName>.<operation>` (`create_environment`, `get_environment`,
`list_environments`, `suspend_environment`, `delete_environment`,
`set_environment_time_to_live`, `fork_environment`, `create_snapshot`, `get_snapshot`,
`list_snapshots`, `delete_snapshot`, `set_snapshot_time_to_live`, `set_environment_egress_policy`,
`get_environment_egress_policy`, `check_environment_egress`, `probe_environment`, `get_server_info`, `get_image_status`,
`ensure_image_template`, `list_placement_domains`, `warm_image`, `check_image_pull`, `mint_port_capability`, `start_process`, `exec`, `attach` (Go-only), `read_file`, `write_file`), as children
of whatever span the caller's context carries.

The swebench loader writes each event when its operation finishes (the
`ttfi` event when the first command is issued), so with `-enable-tracing`
every event becomes one span recorded after the fact, timed from the event's
`ts` minus `dur_ms` to `ts`, all under one run span:

```
swebench-loader.run          attributes run, mode
  create                     run, env, instance, step, task
  ttfi                       ... attempts
  ttfic                      ... attempts (the ask to the first command's return)
  step                       ... name (the trajectory step), exit, reward
  task
  suspend | delete | wake
  step_barrier | park        steps mode, count
  run                        the whole run, count
  preflight_template | preflight_golden | preflight_probe
                             with run -preflight: the pass's events, before
                             the run's own, from the same recorder shape
```

The span is named after the event (`Event.Event`); its status is Ok when the
event is `ok` and Error with the event's `err` otherwise. The JSONL is byte for
byte the same with tracing on or off.

Span attributes carry ids and sizes, never a command line or file content.
Substrate identities use Substrate's own `ateattr` keys (`ate.actor.name` for
the environment id, `ate.atespace`, `ate.template.name`), so spans join
Substrate's logs and traces without a mapping. ate-env-api's server spans
carry the same keys for the environment or template each call targets, as
ateapi's spans of its actor RPCs do: `ate.atespace` and `ate.actor.name` on the
environment and guest calls, with `ate.actor.uid`, `ate.actor.version`,
`ate.template.name` and `ate.template.atespace` once `CreateEnvironment`,
`GetEnvironment`, `ProbeEnvironment`, or `CreateSnapshot` has the actor (for `CreateEnvironment`
with `source_snapshot`, `ate.template.*` is stamped only after the snapshot resolves);
`ate.atespace` on `ListEnvironments`, `GetSnapshot`, `ListSnapshots`, `DeleteSnapshot`, and `SetSnapshotTimeToLive`;
`ate.atespace` (plus `ate.template.name` and `ate.template.atespace` once resolved, with no
`ate.actor.name`) on `ForkEnvironment` with `source_snapshot`; and
`ate.atespace`, `ate.template.name` and `ate.template.atespace` on the image,
warm, and `CheckImagePull` calls (naming the derived template on image and warm
calls once it is known), and on a `ListPlacementDomains` that names a template
or an atespace. A name Substrate
would refuse (over 63 characters, or not a lowercase DNS label) goes in no
`ate.*` attribute. They carry no caller identity: callers share one token. The
span status of a call that fails with `Unknown`, `DeadlineExceeded`,
`Unimplemented`, `Internal`, `Unavailable` or `DataLoss` carries the gRPC
message (otelgrpc), which can hold caller-supplied text such as an
`x-env-id`. Client-only fields use `ate_env.*` (`ate_env.rootfs_image`,
`ate_env.command.executable`, `ate_env.first_command`, `ate_env.exit_code`,
`ate_env.timed_out`, `ate_env.file.path`, `ate_env.file.size`,
`ate_env.output_resumes`, the reopens of a broken output stream, on Go's
`exec` and `attach` spans, Python's `shell` span and the `exec` span of
`SandboxHandle.exec`, and on failing classified Python spans
`ate_env.fault.tier`, `ate_env.fault.category`, and tier 1 or tier 3 structured
`ate_env.fault.detail`, omitted on tier 2). The loader's spans carry its own
`run`, `env` and `instance`.

## Metrics

- ate-env-api, ate-env-guest and ate-env-reporter families: [metrics.md](metrics.md), generated
  from `internal/telemetry` by `go run ./hack/metrics-docs`. CI fails when it is
  stale.
- Trainer families (`ate_env_fleet_phase_latency_seconds`,
  `ate_env_fleet_task_latency_seconds`, `ate_env_fleet_run_latency_seconds`,
  `ate_env_fleet_claims_total`, `ate_env_fleet_tasks_total`,
  `ate_env_fleet_release_failures_total`, `ate_env_fleet_faults_total`,
  `ate_env_fleet_ttl_late_renewals_total`,
  `ate_env_fleet_ttl_lost_environments_total`, `ate_env_fleet_warm_replicas`,
  `ate_env_client_faults_total`,
  `ate_env_client_{acquire,exec,suspend,warm_claim,release}_seconds`, the
  claim sub-phases `ate_env_client_{slot_wait,wire_claim,ready_to_first_command}_seconds`,
  `ate_env_client_ttfi_seconds` (time to first instruction: the ask for a
  sandbox to the first command being issued) and the per-operation
  `ate_env_client_{grade,read_file,write_file}_seconds`, all with `status` and
  `source` labels, each histogram paired with exact
  `ate_env_client_<op>_{max,min}_seconds` gauges):
  the [Python client README](../clients/python/README.md#observability). In Go,
  `ClientOptions.MetricsRegisterer` registers `ate_env_client_{exec,suspend}_seconds`,
  `ate_env_client_{ready_to_first_command,ttfi,grade,read_file,write_file}_seconds`
  (`source="direct"`) and their `{max,min}` gauges. `Env.Run` and `Env.Shell`
  observe `ate_env_client_exec_seconds` (a non-zero exit code counts as
  `status="ok"`); `Env.StartProcess`, `Process.Wait` and `Process.Attach` do not. `ttfi` runs
  from `Create` or `Fork` to the `Env`'s first command; `Run` with
  `ShellRequest.Phase` `"grade"` also observes `grade`.

Collectors register on the first metrics-enabled `Observer`, never at import,
and the NeMo Gym provider never creates one, so a provider process has no
Prometheus side effects.

During a fleet-wide renewal outage, `ate_env_fleet_ttl_late_renewals_total`
(and `RunReport.ttl_late_renewals`) can lag behind the total number of overdue
environments: shared outage backoff probes one environment at a time, so the
remaining overdue environments record their late event when renewals resume
after recovery.

### The cardinality rule

Labels carry a bounded vocabulary only:

| Label | Values |
|---|---|
| `phase` | the phase names in the glossary below |
| `backend` | `substrate`, `mock` |
| `family` | the task's repo family (`ate_env_rl.observability.repo_family`), never the image tag; at most `MAX_FAMILIES` (64) values per process, then `other` |
| `strategy`, `status` | the fleet strategy; `ok`, `error`, or `cancelled` (a cancelled or interrupted block) |
| `source` | `warm_pool`, `cold_create`, `mock`, `direct` |
| `tier`, `category` | the 13 closed fault-tier pairs (`tier1_before_episode`, `tier2_policy`, `tier3_during_episode`) |
| `operation` | the 14 classified `ate_env_client.<op>` span suffixes (`acquire`, `create_environment`, `get_environment`, `suspend_environment`, `set_environment_time_to_live`, `fork_environment`, `set_environment_egress_policy`, `get_environment_egress_policy`, `check_environment_egress`, `exec`, `read_file`, `write_file`, `shell`, `start_process`) |
| `method`, `code` | registered gRPC full method names and status codes |
| `atespace`, `state`, `outcome`, `exit_class`, `reason` | as documented in [metrics.md](metrics.md); on `ate_env_fleet_ttl_lost_environments_total`, `state` is `held` or `pooled` |

An environment id, actor id, run id, command line, file path or image tag never
becomes a metric label or a span name. They go in span attributes, where a
trace backend indexes them without multiplying series.

## Run report

`fleet.report` holds a `RunReport` after `SandboxFleet.run` and
`AsyncSandboxFleet.run`. `summary()` prints the table, `to_dict()` returns the
JSON keys, and `write(report_dir)` writes both:

```python
fleet.run(process_fn)
print(fleet.report.summary())
fleet.report.write(os.environ["REPORT_DIR"])   # <strategy>_<n>tasks_<YYYYMMDD-HHMMSS>.txt and .json
```

```text
── Run report (strategy=sliding) ──
  environment:
    substrate: atespace=ate-env  endpoint=localhost:7777  strategy=sliding  concurrency=8  tasks=200  images=12
  ----------------------------------------
  ensure_template        0.01s  (n=12, max=0.01s)
  acquire               41.20s  (n=200, max=1.90s)
  process               95.33s  (n=200, max=2.41s)
  release                6.02s  (n=200, max=0.12s)
  teardown               0.31s  (n=1, max=0.31s)
  ----------------------------------------
  TOTAL                 24.87s
  claims=200  tasks=200ok/0err  warm_replicas total=0 peak=0
  faults: infra_fault_rate=0.00% (0/200, target <2%: PASS)  tier1=0  tier2_policy=0  tier3=0
```

```json
{
  "strategy": "sliding",
  "total_s": 24.87,
  "phases": {"acquire": {"count": 200, "total_s": 41.2, "max_s": 1.9}, "...": {}},
  "claims": 200,
  "tasks_ok": 200,
  "tasks_err": 0,
  "release_errors": 0,
  "warm_replicas_total": 0,
  "warm_replicas_peak": 0,
  "environment": {"substrate": {"atespace": "ate-env", "endpoint": "localhost:7777", "...": "..."}},
  "fault_classification": {
    "all_rollouts": 200,
    "infra_dropped": 0,
    "tier1_dropped": 0,
    "tier2_policy": 0,
    "tier3_dropped": 0,
    "infra_fault_rate": 0.0,
    "target_rate": 0.02,
    "meets_target": true,
    "categories": []
  },
  "ttl": {"late_renewals": 0, "lost_held": 0, "lost_pooled": 0}
}
```

Phase totals are summed durations, so under concurrency they exceed the
wall-clock `TOTAL`. The GRPO example (`examples/grpo`, `REPORT_DIR`) and the
NeMo Gym rollout benchmark (`integrations/nemo-gym/benchmarks/rollout_bench.py`,
`REPORT_DIR` or `--report-dir`) write the same report, with strategy `grpo` and
`rollouts`.

### Phase glossary

| Phase | What it times |
|---|---|
| `preflight` | the backend's connectivity, permission and capacity checks |
| `preflight_report` | `fleet.preflight_report()`: the connectivity, image and placement checks; `error` when `strict=True` raises |
| `plan` | sizing the run: one entry per image, resolving its template |
| `preflight_images` | `FleetConfig(preflight=True)`: the whole image pre-flight, from `setup()` or `run()`, before the pools |
| `ensure_template` | resolving or creating the template for an image, once per image |
| `preflight_template` | `PreflightWarmer` (the Go loader's event): ensuring an image's derived template, which starts its golden bake |
| `preflight_golden` | `PreflightWarmer`: from an image's template being ensured to its golden snapshot settling (ready, none, failed, or given up) |
| `preflight_probe` | `PreflightWarmer`: one probe environment, from its create to the node read back |
| `warm_pool` | bringing an image or snapshot warm pool to its size |
| `acquire` | getting a ready environment for a task (create, or claim from the pool) |
| `fork` | forking a live handle or snapshot into registered fleet handles (`fleet.fork`, `fleet.fork_with_snapshot`) |
| `process` | the caller's work on one task (`process_fn`) |
| `recycle` | returning an environment to the warm pool |
| `release` | giving an environment back (delete) |
| `reap` | kept in the table order for agent-sandbox-rl parity; the fleet records its sweep as the `ate_env_client.reap` span inside `teardown` |
| `teardown` | the end-of-run sweep of every environment and run-owned snapshot the run created |
| `suspend`, `wake` | GRPO example only: parking the fleet between steps and the first call after |
| `run` | the whole run (`ate_env_fleet.run`, `ate_env_fleet_run_latency_seconds`) |

## The benchmark harness

The `bench` CLI (`cmd/benchmarking/bench`, see [benchmarking/SKILL.md](../benchmarking/SKILL.md))
builds on the same telemetry rather than a second copy of it:

- `bench measure` scrapes the families above from Prometheus
  ([queries.yaml](../internal/benchmarking/measure/queries.yaml)) next to
  cluster, Substrate and node metrics, and `bench report` / `bench compare`
  turn them into the v1 benchmark report. Which subsystems it collects and
  reports is chosen with `-scopes`; see
  [TELEMETRY_GUIDE.md](../internal/benchmarking/TELEMETRY_GUIDE.md).
- `ENV_BENCH_MODE=trace` turns client tracing on and also writes the
  `ate_env_client.*` spans as v1 `TraceEvent` JSONL, to `ENV_BENCH_TRACE_PATH`
  or `$ARTIFACT_DIR/trace.jsonl`; `swebench-loader convert-trace` turns them into a replayable schedule and trajectories.
  `ENV_BENCH_MODE=measure` writes no per-call lines. An explicit
  `enable_tracing` exports spans over OTLP in either mode.
- Setting `ENV_BENCH_METRICS_SUMMARY_PATH` (file path or directory) exports
  process-lifetime per-family `DDSketch` latency digests (`alpha=0.01`,
  approximate quantiles within 1% relative error, zero extra Prometheus series)
  from `Observer.run` in `ENV_BENCH_MODE=measure` and from
  `benchmarking/swebench/run_fleet_bench.py` (which resets in-memory metrics at
  run start and records client ops/subphases whenever
  `ENV_BENCH_METRICS_SUMMARY_PATH` is configured, even outside
  `ENV_BENCH_MODE=measure`, while `Observer.run` and direct `Env`/`Client`
  recording stay gated on `ENV_BENCH_MODE=measure` or `enable_client_metrics()`).
  Directory targets write `metrics-summary-<worker_id>.json` when a non-empty
  worker ID is passed via `set_bench_context(worker=...)`, `write_metrics_summary(worker_id=...)`,
  or `run_fleet_bench.py --worker` (`get_bench_context()` does not read
  `ENV_BENCH_WORKER`; without a worker ID it writes `metrics-summary.json`).
  `bench report` and `bench run` merge either a single `metrics-summary.json` or
  worker files (`metrics-summary-*.json` and `metrics_summaries/*.json`,
  rejecting mixed merged+worker layouts including `metrics_summaries/metrics-summary.json`
  beside worker files, duplicate non-empty `worker_id`, mismatched non-empty
  `run_id` across files, events, or `measurements.json`, and multi-run reports;
  note `bench spinup`/`spindown`/`measure` default `-run-id` to `"rlb"`). They
  upgrade matching families from bucket-interpolated `source: prom` quantiles to
  `source: client_sketch` whenever sketches are complete and cover at least the
  existing `prom` count.

The two reports answer different questions. `bench report` is the
benchmark-of-record: steady-state windows, percentiles and A/B comparisons
across runs. The [HTML run report](#html-run-report) below is a debugging view
of one run: its run report, its traces and its scrapes on one page.

## Collectors and Cloud Trace

### A collector in the cluster

[`tests/telemetry/otel-collector.yaml`](../tests/telemetry/otel-collector.yaml)
is the collector the telemetry acceptance runs use. It receives OTLP on 4317
and 4318, scrapes ate-env-api's `/metrics`, writes spans and metrics as OTLP/JSON
lines to `/data`, logs spans with the `debug` exporter and forwards them to
another OTLP endpoint. Set `METRICS_TARGET` and `FORWARD_ENDPOINT` in it, then:

```bash
kubectl create namespace ate-env-telemetry
kubectl -n ate-env-telemetry apply -f tests/telemetry/otel-collector.yaml
ate-env manifest --enable-tracing --otlp-endpoint http://otel-collector.ate-env-telemetry:4317 \
  --otlp-insecure --metrics-port 9090 ... | kubectl apply -f -
export OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector.ate-env-telemetry:4317   # trainer in the cluster
```

Copy the files out for the report tool below:

```bash
kubectl -n ate-env-telemetry cp -c files deploy/otel-collector:/data ./otel-data
```

The fixture is for tests, not production: one replica, an `emptyDir`, no auth.

### The fleet collector

`ate-env manifest collector` prints the collector of the
[fleet site plan](plans/sandbox-fleet-site/README.md), one per cluster, in
namespace `ate-env-collector`. Its names differ from the fixture's above, so
the two can run side by side. It receives OTLP traces on 4317 and 4318 and
exports them to Cloud Trace in `--project`, through `telemetry.googleapis.com`,
and as gzip OTLP/JSON files under `v1/traces/year=YYYY/month=MM/day=DD/` in
`--bucket`, one file per batch of up to 30 s. It sets `gcp.project_id` to
`--project` on every span, replacing a value the sender set. It runs on GKE as
the Google service account that `--gcp-service-account` binds through Workload
Identity. That account needs `roles/cloudtrace.agent` in `--project`, and on
the bucket `roles/storage.objectCreator` and `storage.buckets.get` (for example
`roles/storage.legacyBucketReader`): the exporter checks that the bucket exists
before it starts. Enable `telemetry.googleapis.com` in `--project` and in the
project of the Google service account; without it each Cloud Trace export fails
with `SERVICE_DISABLED` and only the bucket gets the spans.

```bash
gcloud services enable telemetry.googleapis.com cloudtrace.googleapis.com --project "$CLUSTER_PROJECT"
ate-env manifest collector --bucket "$BUCKET" --project "$CLUSTER_PROJECT" \
  --gcp-service-account "ate-env-collector@$CENTRAL_PROJECT.iam.gserviceaccount.com" | kubectl apply -f -
ate-env manifest --enable-tracing --otlp-endpoint http://ate-env-collector.ate-env-collector:4317 \
  --otlp-insecure --metrics-port 9090 --pod-monitoring ... | kubectl apply -f -
```

`--pod-monitoring` has Managed Service for Prometheus scrape ate-env-api every
5 s; the series then carry the `project_id`, `location`, `cluster` and
`namespace` labels in Cloud Monitoring. The cluster needs Managed Prometheus,
which Autopilot has on and a Standard cluster gets with
`gcloud container clusters update --enable-managed-prometheus`. The pod keeps
its `prometheus.io` annotations, so a cluster that also runs an
annotation-based scraper scrapes the port twice.

The pod template carries the SHA-256 of the collector's configuration
(`ate-env.dev/config-sha256`): `kubectl apply` of a new `--project` or
`--bucket` restarts the collector, which reads its configuration at start only.
Upstream marks the traces signal of the `google_cloud_storage` exporter as
`development` in 0.165.0; a later image can change it, so move `--image` only
after the check below.

To check the rendered configuration with the collector itself, set
`OTELCOL_CONTRIB` to an `otelcol-contrib` 0.165.0 binary and run
`go test ./cmd/ate-env -run TestManifestCollectorConfigValidates`. CI has no
such binary and skips the test, so this check is manual: run it when the image
or the configuration changes.

### Cloud Trace and GKE managed OpenTelemetry

Cloud Trace accepts OTLP through a collector, the same route agent-sandbox
documents:

- **Local development**: run `otel/opentelemetry-collector-contrib` in Docker
  with a `googlecloud` exporter and Application Default Credentials
  (`gcloud auth application-default login`), and point
  `OTEL_EXPORTER_OTLP_ENDPOINT` at `http://localhost:4317`.
- **GKE**: enable Managed OpenTelemetry for GKE (GKE 1.34.1-gke.2178000 or
  later; it runs a collector in the `gke-managed-otel` namespace) or deploy the
  [Google-Built OpenTelemetry Collector](https://docs.cloud.google.com/stackdriver/docs/instrumentation/opentelemetry-collector-gke),
  and set `--otlp-endpoint` (ate-env-api) and `OTEL_EXPORTER_OTLP_ENDPOINT`
  (trainer, guest) to its Service, for the managed collector
  `http://opentelemetry-collector.gke-managed-otel.svc.cluster.local:4317`. The
  fixture above forwards there by default, so the same traces show in Cloud
  Trace and in its files; without the managed collector, remove `otlp/forward`
  from its traces pipeline.

The node or workload identity needs `roles/cloudtrace.agent` (and
`roles/monitoring.metricWriter` for metrics). When Substrate's ateapi exports to
the same backend, its spans join the trace under ate-env-api's
`ateapi.Control/*` client spans.

## HTML run report

`benchmarking/telemetry_report/build_report.py` (standard library only) turns
any subset of the three layers into one self-contained `report.html` and the
`run.json` behind it:

```bash
python benchmarking/telemetry_report/build_report.py \
  --report "$REPORT_DIR" \
  --spans ./otel-data/spans.jsonl \
  --metrics ./otel-data/metrics.jsonl,./trainer.prom \
  --title my-run --out /tmp/telemetry-report
```

- `--report`: RunReport JSON files or a directory of them (`REPORT_DIR`).
- `--spans`: OTLP/JSON spans, one export request per line, as the collector's
  `file` exporter writes them (hex ids) or as `MessageToDict` of an OTLP
  request gives them (base64 ids).
- `--metrics`: Prometheus text scrapes (`curl .../metrics > x.prom`) or the
  collector's `file` exporter metrics (only the newest point of each series is
  used).

Tabs: overview (phase table, runs, traces per service), caller timeline,
traces with waterfalls, span latency and metric quantiles.
