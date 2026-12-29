# Acceptance criteria: telemetry for sandboxenv-rl

Status: describes `main` at `c0c41ac` (2026-11-03). Each criterion names the test or evidence that
backs it on `main`. Commands are the ones to re-run; [test-plan.md](./test-plan.md) orders them.

Conventions:

- `$VENV_BASE` = a venv with `pip install -e 'clients/python[dev]'`; `$VENV_FULL` = a venv with
  `pip install -e 'clients/python[dev,tracing,metrics]'`. Run from the repository root.
- `$K` = `kubectl -n ate-env`; `$KT` = `kubectl -n ate-env-telemetry` on the acceptance cluster.
- "In-memory exporter" =
  `opentelemetry.sdk.trace.export.in_memory_span_exporter.InMemorySpanExporter` behind a
  `SimpleSpanProcessor` (the `spans` fixture in `clients/python/tests`).
- Names in backticks are the contracts in [interfaces.md](./interfaces.md); a criterion fails if the
  implementation uses another name.
- "Properties (proposed)" names the properties in [properties.md](./properties.md) that would
  validate a criterion over generated inputs. Those tests are not in the repository. "Properties"
  names the ones whose tests are.

| ID    | Title                                                                                                 | PR                                 | Status at `ae29368` with #242                                                                                                                                                                                        |
| ----- | ----------------------------------------------------------------------------------------------------- | ---------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| AC-1  | Base install carries no telemetry dependency and imports clean                                        | 1, 2                               | pass: `pyproject.toml`, `test_registry_import_does_not_load_prometheus`                                                                                                                                              |
| AC-2  | Telemetry enabled without the extras is a logged no-op                                                | 1, 2                               | pass: `test_missing_extra_logs_one_error`, `test_observer_without_layers_is_report_only`                                                                                                                             |
| AC-3  | One in-process trace from `ate_env_fleet.run` to `ate_env_client.*`, sync and async                   | 1, 2                               | partial: `test_nests_*` in `test_telemetry_tracing.py`; 3.4 open (P-14)                                                                                                                                              |
| AC-4  | The W3C context is on the wire for all four gRPC call kinds                                           | 1                                  | pass: `test_metadata_carries_traceparent_on_all_call_kinds`, `test_metadata_has_no_traceparent_when_disabled`                                                                                                        |
| AC-5  | `ate-env-api` continues the client trace and exports it                                               | 3                                  | pass: `internal/apiservice/telemetry_test.go`; #114 and #186 cluster runs                                                                                                                                            |
| AC-6  | `ate-env-api` serves the documented `ate_env_api_*` families                                          | 3                                  | pass: `internal/telemetry/metrics_test.go`, `cmd/ate-env-api/metrics_test.go`, `docs/metrics.md`                                                                                                                     |
| AC-7  | `RunReport` has the agent-sandbox-rl shape                                                            | 2, #189                            | met by #279, updated by #189: `test_report_shape_and_summary_order`, `test_report_summary_order_has_reap`, `test_report_phase_bounds_hold_in_to_dict_for_short_phases`, `test_ttl_observability_counters_and_report` |
| AC-8  | Prometheus series register lazily with exactly the documented labels                                  | 2                                  | pass: `test_registry_*` in `test_observability.py`, `test_telemetry_metrics.py`                                                                                                                                      |
| AC-9  | Labels stay bounded under many images and environments                                                | 2                                  | pass: `test_cardinality_*`                                                                                                                                                                                           |
| AC-10 | swebench loader JSONL is unchanged and every event has a span                                         | 5                                  | pass: `events_test.go` with `testdata/events.golden.txt`                                                                                                                                                             |
| AC-11 | Go client: provider injection, span names, no exporter by default                                     | 4                                  | pass: `clients/go/tracing_test.go`                                                                                                                                                                                   |
| AC-12 | Docs: `docs/observability.md`, generated `docs/metrics.md`, CI freshness check                        | 5                                  | pass: CI step `docs/metrics.md is generated from internal/telemetry`                                                                                                                                                 |
| AC-13 | CI runs the suites with and without the extras; lint and boilerplate pass                             | 1, 2, 5                            | pass: `.github/workflows/ci.yaml`                                                                                                                                                                                    |
| AC-14 | Blast radius: existing tests pass unchanged; telemetry-off overhead under 2%                          | all                                | partial: suites green; overhead not measured                                                                                                                                                                         |
| AC-15 | Warm-pool accounting under concurrent acquire, recycle, `warm_pool` and teardown                      | #221, #238, #239, #240, #242, #276 | pass: 15.1 to 15.10 (`test_warm_pool_accounting.py`, `verify/*.dfy`)                                                                                                                                                 |
| AC-16 | The span and attribute inventory in `interfaces.md` matches the code, checked in CI                   | follow-up                          | not met: the table is hand-written; last checked against `c0c41ac`                                                                                                                                                   |
| AC-17 | The Go and Python clients emit the same span names and keys for shared operations                     | 7                                  | pass: 17.1 to 17.4 on shared vectors (#329, #362) with documented differences                                                                                                                                        |
| AC-18 | No command line, secret or file content in any span attribute value                                   | follow-up                          | pass: example tests and property tests in both clients (#368)                                                                                                                                                        |
| AC-19 | Several fleets in one process share the warm-replica gauge                                            | 2                                  | pass: `test_warm_gauge_adds_up_across_observers_and_resets_only_own_share`                                                                                                                                           |
| AC-20 | CI verifies the Dafny models with the documented counts, and fails when modelled code changes         | follow-up                          | pass: `Dafny models` job, `hack/verify/dafny.py`; 20.2 drift check, `hack/verify/dafny_drift.py`, `hack/verify/test_dafny_drift.py`                                                                                  |
| AC-21 | `ate_env_client_grade_seconds` records only `exec(..., phase="grade")`                                | #90                                | met by #90: 21.1 to 21.4, `*grade*` tests in four files (see below)                                                                                                                                                  |
| AC-22 | One post-run `bench measure` reads the histograms over the run window                                 | #108                               | met by #108: `TestMeasureWindow*`, `TestPrometheusScraperRange*`, `TestDefaultPromQueriesRange*`, `TestWithWindow*`                                                                                                  |
| AC-23 | `RunReport` counts failed tasks by fault tier additively, with Go tier and category names             | #180                               | met by #180: 23.1 to 23.6 (`test_observability.py`, `test_release_errors.py`)                                                                                                                                        |
| AC-24 | `RunReport` gives `infra_fault_rate`, `target_rate` and `meets_target`. Empty runs set rate to `null` | #180                               | met by #180: 24.1 to 24.3 (`test_observability.py`)                                                                                                                                                                  |
| AC-25 | Fault tier and closed category appear on traces and metrics for fleet runs and direct callers         | #181                               | met by #181: 25.1 to 25.4 (`test_observability.py`, `test_telemetry_metrics.py`, `test_telemetry_tracing.py`)                                                                                                        |
| AC-26 | Ordered table classifies by phase and typed error only. Task user errors and cancels are tier 2       | #180                               | met by #180: 26.1 to 26.3 (`test_observability.py`)                                                                                                                                                                  |
| AC-27 | Hypothesis property test checks fault-tier accounting and closed metric labels (`P-25`)               | #181                               | met by #181: 27.1 to 27.2 (`test_observability.py`)                                                                                                                                                                  |
| AC-28 | Client-side DDSketch `metrics-summary*.json` export, multi-worker merge, and report quantile upgrade  | #363                               | met by #363: 28.1 to 28.5 (`test_telemetry_metrics.py`, `test_run_fleet_bench.py`, `client_quantiles_test.go`)                                                                                                       |

## AC-1: Base install carries no telemetry dependency

- Commands: in `$VENV_BASE`: `pip list | grep -iE 'opentelemetry|prometheus'` and
  `python -c "import ate_env_rl, ate_env_rl.observability, ate_env_rl.telemetry; print('ok')"`.
- Expected: the grep prints nothing; the import prints `ok`.
- Pass rule: both as expected; `clients/python/pyproject.toml` base `dependencies` lists only
  `grpcio` and `protobuf`; the extras `tracing` and `metrics` exist.
- On `main`: `dependencies = ["grpcio>=1.84", "protobuf>=7.35"]`; extras `tracing` (three
  `opentelemetry-*>=1.43` packages) and `metrics` (`prometheus-client>=0.20`).

## AC-2: Telemetry enabled without the extras is a no-op

- Command: in `$VENV_BASE`, run the mock-backend quickstart from the test plan with
  `FleetConfig(tracing=TracerConfig(enable_tracing=True), observability=ObservabilityConfig(enable_metrics=True))`.
- Expected: the run completes; one ERROR for the missing `tracing` extra and one WARNING for the
  missing `metrics` extra; `fleet.report.summary()` still prints.
- Pass rule: no exception, the report exists, each message appears once per process.
- Properties (proposed): P-12.

## AC-3: One in-process trace, sync and async

- Command: `pytest clients/python/tests/test_telemetry_tracing.py -k nests` in `$VENV_FULL`.
- Expected: with the in-memory exporter, `SandboxFleet.run` on the mock backend yields
  `ate_env_fleet.run` to `ate_env_fleet.acquire` to `ate_env_client.create_environment`, and
  `ate_env_fleet.process` to `ate_env_client.exec`, each child's `parent.span_id` equal to its
  parent's `span_id`; the same tree under `AsyncSandboxFleet`, through `SubstrateBackendDriver`'s
  `LoopRunner` path against the threaded fake server, and under a user span that parents the run.
- Pass rule: the assertions hold for the sync, async, runner and user-span cases.
- First command: the first exec started on an acquired sandbox, and only that one, carries
  `ate_env.first_command=true`.
  `pytest clients/python/tests/test_telemetry_tracing.py -k first_command` covers sequential execs.
  With execs started concurrently on one handle the marked span is not always the first started,
  because `SandboxHandle.exec` sets the flag before the span starts (P-14, open on `main`).
- Status: partial. 3.1 to 3.3 and 3.5 pass; 3.4 (first command under concurrent execs) is open.
- Properties (proposed): P-13, P-14.

## AC-4: The W3C context is on the wire

- Command: `pytest clients/python/tests/test_telemetry_tracing.py -k 'metadata or baggage'`.
- Expected: the recorder server sees request metadata for one unary-unary, unary-stream,
  stream-unary and stream-stream call; each carries `traceparent` matching the client's current span
  and no `baggage` key; with tracing disabled no `traceparent` is sent.
- Pass rule: four call kinds covered, both states.
- `inject_metadata` keeps the caller's metadata unchanged and in order, and does not add a carrier
  key the caller already set (compared case-insensitively). The code does this; no test on `main`
  covers a caller-set `traceparent`.
- Properties (proposed): P-4, P-5, P-6, P-7, P-15.

## AC-5: `ate-env-api` continues the client trace and exports it

- Setup: `ate-env-api` deployed with
  `ate-env manifest --enable-tracing --otlp-endpoint http://otel-collector.ate-env-telemetry:4317 --otlp-insecure --metrics-port 9090`;
  the collector from `tests/telemetry/otel-collector.yaml`.
- Command: run the quickstart from `$VENV_FULL` with the same `OTEL_*` variables and
  `ObservabilityConfig(enable_tracing=True)`; then
  `$KT cp -c files deploy/otel-collector:/data ./otel-data` and read `./otel-data/spans.jsonl`, or
  `$KT logs deploy/otel-collector | grep -A3 'Trace ID'`.
- Expected: spans from service `ate-env-fleet` (`ate_env_fleet.acquire`,
  `ate_env_client.create_environment`) and from service `ate-env-api`
  (`ateenv.v1alpha.EnvironmentService/CreateEnvironment`) share one trace id; the server span's
  parent id is the client span id. When Substrate exports to the same collector, `ateapi.Control/*`
  spans share the trace id; otherwise record that the join stops at `ate-env-api`.
- Pass rule: one trace id across client and server spans, parent id matching.
- Unit coverage on `main`: `TestTracingContinuesClientTrace` asserts the server span's parent from
  incoming metadata; `TestCreateToReadyUsesRequestedAtHeader` and `TestWakeWaitOutcomes` cover the
  two histograms.

## AC-6: `ate-env-api` serves the documented metric families

- Command: `$K port-forward deploy/ate-env-api 9090:9090 &` then
  `curl -s localhost:9090/metrics | grep -E '^ate_env_api_' | cut -d'{' -f1 | sort -u`.
- Expected: exactly `ate_env_api_requests_total`, `ate_env_api_request_duration_seconds`,
  `ate_env_api_create_to_ready_seconds`, `ate_env_api_wake_wait_seconds`, `ate_env_api_environments`
  and `ate_env_api_build_info` (with the `_bucket`, `_sum` and `_count` series of the histograms);
  after one quickstart run, `requests_total` has increased for `CreateEnvironment` and
  `DeleteEnvironment` and `create_to_ready_seconds_count` is at least 1.
- Pass rule: the family set matches [docs/metrics.md](../../metrics.md); counters moved.

## AC-7: `RunReport` has the agent-sandbox-rl shape

- Status: met by #279, updated by #180 (`fault_classification`) and #189 (`ttl`). `main` at
  `beedf88` failed the bound in `to_dict()`: it rounded `total_s` and `max_s` to 0.01 separately, so
  3 phases of 0.004 s reported `total_s` 0.01 and `max_s` 0.0 (#273). `max_s` now rounds up and
  `total_s` is kept in `[max_s, count * max_s]`.
- Command:
  `pytest clients/python/tests/test_observability.py -k "report or phase_stats_consistent"`,
  `pytest clients/python/tests/test_release_errors.py -k report`, and
  `pytest clients/python/tests/test_ttl_controller.py -k test_ttl_observability_counters_and_report`.
- Expected: `to_dict()` keys are exactly
  `strategy, total_s, phases, claims, tasks_ok, tasks_err, release_errors, warm_replicas_total, warm_replicas_peak, environment, fault_classification, ttl`
  (`fault_classification` added by `AC-23`, and `ttl` with `late_renewals, lost_held, lost_pooled`
  added for #132 / FL-44 and FL-45); `phases` holds `count, total_s, max_s` per phase; `summary()`
  prints one row per phase in `RunReport.ORDER` and a `TOTAL` row, with the rounded `to_dict()`
  values; negative durations clamp to 0, so every phase keeps
  `0 <= max_s <= total_s <= count * max_s`, in `phases` and in the rounded `to_dict()` values; each
  `add_release_error()` adds 1 to `release_errors`, and `summary()` prints a `release_errors=N` line
  while it is nonzero; `write()` produces the `.txt` and `.json` pair without overwriting.
- Pass rule: assertions hold.
  `test_release_errors.py::test_failed_delete_does_not_raise_and_is_counted` checks the
  `release_errors=N` summary line.
- Properties: P-8 (`test_phase_stats_consistent`); proposed: P-16.

## AC-8: Prometheus series register lazily with the documented labels

- Command: `pytest clients/python/tests/test_observability.py -k registry` and
  `pytest clients/python/tests/test_telemetry_metrics.py`.
- Expected: importing `ate_env_rl` and `ate_env_rl.observability` adds nothing to
  `prometheus_client.REGISTRY` and does not import `prometheus_client`; constructing an `Observer`
  with metrics on registers the `ate_env_fleet_*` families once; a second `Observer` and a new
  registry do not raise or lose samples; each family's label names are exactly those in
  [interfaces.md](./interfaces.md); `ate_env_client_*` histograms register on first use only;
  `serve_metrics(port)` answers `/metrics`.
- Pass rule: assertions hold.
- Properties (proposed): P-17.

## AC-9: Labels stay bounded

- Command: `pytest clients/python/tests/test_observability.py -k cardinality`.
- Expected: a mock run over 50 distinct images from 5 repo families and 200 tasks produces at most 5
  distinct `family` values; no label value contains an environment id, actor id, run id or image
  tag; no label named `env_id`, `instance`, `image` or `run_id` on any family; a repo named `other`
  or `unknown` does not collide with the overflow and no-family values; more than `MAX_FAMILIES`
  families collapse into `other`. The registry holds at most `MAX_FAMILIES` (64) names, and a
  process emits at most `MAX_FAMILIES + 2` distinct `family` values: the registered families,
  `other` and `unknown`, neither of which counts toward the cap.
- Pass rule: assertions hold.
- Properties (proposed): P-1, P-2, P-3, P-18.

## AC-10: swebench loader JSONL unchanged, one span per event

- Command: `go test ./internal/benchmarking/swebench/... -run 'Event|Recorder|Golden' -v`.
- Expected: the `Recorder` output for the fixed event sequence equals `testdata/events.golden.txt`
  byte for byte with tracing off and on; with a test exporter, each event yields one span named
  after `Event.Event`, start `ts - dur_ms` and end `ts`, status `Ok` when `OK`, else `Error` with
  `Err` (or `not ok`). Attributes: `run`, `step` and `task` always; `job`, `worker`, `env`,
  `instance` and `name` when non-empty; `attempts` and `count` when above 0; `exit` and `reward`
  when set.
- Pass rule: golden file identical; span count equals event count.
- Properties (proposed): P-19.

## AC-11: Go client provider injection and span names

- Command: `go test ./clients/go/... -run Trac -v`.
- Expected: with `ClientOptions{TracerProvider: tp}` and an in-memory exporter, calls produce
  `ate-env-go-client.create_environment`, `.exec`, `.read_file`, `.write_file` with the `Attr*`
  attributes; without a provider no span is recorded and no exporter is constructed;
  `TraceServiceName` changes the prefix; a caller-supplied `GRPCConn` still carries `traceparent`.
- Pass rule: assertions hold.
- Properties (proposed): P-20.

## AC-12: Docs

- Commands: `go run ./hack/metrics-docs | diff -u docs/metrics.md -`; open
  [docs/observability.md](../../observability.md).
- Expected: the diff is empty; the guide covers enabling flags and variables, what nests under what
  with a span-tree example, the metric families or a link to `docs/metrics.md`, the cardinality
  rule, the run report format and phase glossary, the collector and Cloud Trace routes, and the HTML
  report tool; `clients/python/README.md` has an Observability section; `CHANGELOG.md` lists the
  user-visible additions.
- Pass rule: all present; CI runs the diff.

## AC-13: CI

- Expected: `.github/workflows/ci.yaml` runs the Python client suite once with `[dev]` and once with
  `[dev,tracing,metrics]`, `ruff check`, the boilerplate check, `go test ./...`, and the
  metrics-docs diff; all green on each PR. The job names `Go build, vet, test and license headers`
  and `Python client and integration tests` stay as the `main` ruleset requires.
- Pass rule: the workflow shows the steps; the PR's checks are green.

## AC-14: Blast radius and overhead

- Commands: `pytest clients/python/tests -q` in `$VENV_BASE` (telemetry off); the overhead script
  from the test plan (200 tasks, mock backend, `max_concurrent=8`) three times each with telemetry
  off, with the report only, and with tracing and metrics on into the in-memory exporter.
- Expected: every pre-existing test passes unchanged; the three wall-clock medians are recorded.
- Pass rule: the telemetry-off median is within 2% of the same run on the parent of `4f3f51d` (#93,
  the series' first commit), and the report-only median within 5% of telemetry off.
- Status: the suites are green in CI on every PR of the series. No overhead measurement is recorded
  in the pull requests; the procedure stays in [test-plan.md](./test-plan.md) section 7.

## AC-15: Warm-pool accounting under concurrency

`SubstrateBackendDriver` coroutines share one event loop and interleave at every `await`.

- Status: met by #221. Added after the series from a model of the driver's warm-pool bookkeeping;
  `main` at `9b2148a` failed it.
- 15.1: after every step of any interleaving of acquire, recycle, `warm_pool` and teardown, the
  `ate_env_fleet_warm_replicas{backend}` gauge equals the number of actors in the driver's warm
  pool.
- 15.2: a recycle, `warm_pool` call or failed warm claim paused in an `await` while teardown runs
  deletes its actor when it resumes; after teardown no environment from the run is alive on
  Substrate or tracked by the driver. This includes a fleet waiting for a recycle reset or
  verification command (#390, `test_fl12_teardown_during_recycle_command`). Met by #276 for a cold
  `acquire` cancelled while its `create()` is in flight (by its own `timeout_s` or by its caller):
  the driver owns the actor under `WARM_POOL_RUN_ID`, so any run's reap deletes it, and if a reap
  ran since the acquire started, starts its delete in a background task; `reap_async`, `close()` and
  `close_async()` join the pending background deletes up to `background_delete_timeout_s` (`0`: no
  wait) without cancelling any still running at the deadline, and the reap names those, and any
  joined delete that failed since the last join (a fast `Unavailable`, say; `NotFound` counts as
  gone), in the `InfrastructureError` it raises, while `close()` logs them. Before #276, an actor
  whose create landed stayed alive and untracked (#273).
- 15.3: overlapping `warm_pool(template, replicas=R)` calls create at most `R` warm actors in total
  for one pool key.
- 15.4: `unwarm_pool`, and a `resize_pool` below what is pooled plus in flight, cancel the
  `warm_pool` calls in flight for that pool: they delete the actors they create instead of pooling
  them, and a `warm_pool` call after the cancel is not counted against the cancelled ones.
- 15.5: an actor whose delete fails after a teardown, or after `unwarm_pool` or `resize_pool`
  drained it, stays tracked by the driver, and the next `reap` of any run deletes it. This covers
  the deletes that start after the teardown (`warm_pool`, a failed warm claim, a recycle that saw
  the teardown, a drain); 15.9 covers the rest. A `release` first retries its failed delete once in
  a background task (15.9). A late failure of the original reap preserves the tracking restored by
  that release (#390, `test_fl13_late_reap_observes_restored_owner`).
- 15.6: a direct `reap` (outside a fleet, with no `warm_reset`) leaves the gauge equal to the pool.
- 15.7: a warm claim returns a live environment, and leaves no actor it popped alive and unpooled.
  Met by #239: a claim whose `get()` succeeds after an overlapping reap deletes the popped actor if
  it is still owned and claims or creates another; before it, the claim returned the deleted one
  (`ClaimOkReturnsLive`). A claim cancelled in `get()` (by `timeout_s`, the caller, or a close) puts
  the actor back in the pool, or, if a teardown ran since the pop, owns it under `WARM_POOL_RUN_ID`
  and deletes it in a background task that `reap` and `close()` join (#320); before it, the actor
  stayed live and unpooled under the run id it had, which for an actor an earlier run recycled no
  later reap matched.
- 15.8: a `warm_pool` call cancelled during its `create()` calls, or one of whose actors fails to
  suspend, leaves no live actor untracked. Met by #240: a cancelled call owns the actors it sent a
  `create()` for under `WARM_POOL_RUN_ID`, so any run's reap deletes them, and deletes them itself
  in background tasks if a reap ran since it planned (that reap may have missed them; `reap_async`
  and `close()` join those background deletes up to `background_delete_timeout_s`, and a reap names
  one that failed or still runs), and an actor whose `suspend()` fails is owned the same way and
  deleted at once; before it, those actors leaked.
- 15.9: a post-teardown unpooled delete that is cancelled outside `close()` (in `_delete_unpooled`,
  `_delete_unpooled_after_teardown`, or `_delete_abandoned`) starts a deduplicated background delete
  (at most one pending per actor) and leaves the actor for the next `reap` of any run if that
  background delete fails. A `release` that is cancelled (in its `suspend()` or its `delete()`), or
  whose delete fails, after a teardown began since it started (a reap of any run that ran or still
  runs, or a close) deletes the actor in a background task, which a reap still running, `close()`
  and `close_async()` join; if that delete fails too, the actor stays tracked for the next `reap` of
  any run. With no teardown since the release started, the actor stays tracked under its run id and
  no delete starts. Met by #238 for the tracking; before it both kept the reaped run id, so no later
  reap deleted the actor (`DeleteCancelledSafe`, `ReleaseDeleteFailSafe`). The background delete is
  #320's: before it, a `release` lost across a reap left the actor live until a later reap, where a
  cancelled `acquire` in the same window deleted at once. No reap follows `close()` or
  `close_async()`: a delete of an unpooled actor that they cancel starts a background delete too,
  which they join before the channels close (#320). So does a `reap` still in flight that they
  cancel, or whose deletes their channel close cuts off, for each actor it had not deleted (#320).
  `close_async()` cancels no task of the caller's: a part of a `reap` or `warm_pool` call that
  waited on the call's semaphore stops when the channel close frees its slot, deletes in the
  background too, and sends no create; `close_async()` joins again while a client that a delete
  dialed is open (#320). An `unwarm_pool` or a shrinking `resize_pool` tracks the actors it takes
  out of the pool for the next `reap` of any run from the pop, so one that is cancelled leaves each
  of them there, also those whose delete had not started; cut off by `close()` or `close_async()`,
  it starts a background delete for each actor it had not deleted, and so do the deletes of a
  `warm_pool` call that finished after a teardown (#320).
- 15.10: an `acquire` whose cold create (including a cold fallback after a warm claim paused in
  `get()` across its own run's reap) overlaps its own run's reap, or whose retried warm claim pops
  an actor another run pooled after that reap, leaves its environment where a later `reap` finds it.
  Met by #242 for direct cold creates and extended by capturing `entry_teardowns` once on entry to
  `_acquire_internal`: the driver owns that environment under `WARM_POOL_RUN_ID` (the caller's
  handle keeps its run id, and its release deletes the environment as usual); before it, the
  environment stayed under the reaped run id, and if the caller never released it, `reap` of a later
  run skipped it (`AcquireCommitBeforeSafe`). Found in review of #239 and #276 (#273).
- Commands: in `$VENV_BASE` (the `dev` extra carries `hypothesis`):
  `python -m pytest clients/python/tests/test_warm_pool_accounting.py`; with Dafny 4.11:
  `dafny verify docs/plans/telemetry/verify/warm_pool.dfy`,
  `dafny verify docs/plans/telemetry/verify/warm_pool_generations.dfy` and
  `dafny verify docs/plans/telemetry/verify/warm_pool_drain.dfy`.
- Expected: the pytest run passes (124 plain tests and the stateful `test_warm_pool_accounting`).
  15.2: `test_cold_acquire_cancelled_in_create_leaves_the_actor_for_any_reap` (cancelled by
  `timeout_s`, and by the caller),
  `test_cold_acquire_cancelled_in_create_after_its_runs_reap_deletes_the_actor`,
  `test_warm_claim_paused_across_own_runs_reap_then_cancelled_in_cold_create_deletes_actor`,
  `test_reap_waits_for_background_delete_from_cancelled_cold_acquire` (cancelled just before reap
  and during reap), `test_sync_reap_and_close_completes_background_delete_before_stopping_loop`,
  `test_sync_close_joins_background_delete_from_acquire_cancelled_after_reap`,
  `test_sync_close_cancels_an_acquire_in_create_after_reap_and_deletes_its_actor` (with
  `tests/test_loop_runner.py` for the `LoopRunner.stop` rounds), and on an in-process `grpc.aio`
  server with the driver owning its channel,
  `test_sync_close_deletes_the_actor_of_an_acquire_in_create_on_an_owned_channel`,
  `test_close_async_deletes_the_actor_of_an_acquire_in_create_on_an_owned_channel`,
  `test_sync_close_deletes_the_actor_of_an_acquire_in_create_with_no_reap_since_it_started` and
  `test_close_async_deletes_the_actor_of_an_acquire_in_create_with_no_reap_since_it_started` (a reap
  before the acquire, and no reap at all),
  `test_reap_bounds_wait_on_hung_background_delete_without_cancelling_it`,
  `test_reap_names_the_actor_of_a_background_delete_that_fails_during_it`,
  `test_close_logs_the_actor_of_a_background_delete_that_fails_after_the_reap`,
  `test_background_delete_timeout_zero_names_the_pending_delete_without_waiting`,
  `test_background_delete_timeout_must_be_a_finite_number_of_seconds` (a bool, NaN, infinity,
  negative infinity, a negative number and a string) and the machine's `start_acquire`,
  `finish_acquire` and `cancel_acquire` rules. 15.4: `test_unwarm_cancels_a_warm_pool_in_flight`,
  `test_shrinking_resize_cancels_a_warm_pool_in_flight`,
  `test_warm_pool_after_unwarm_ignores_the_cancelled_call` and the machine's `unwarm` rule. 15.5:
  `test_failed_delete_after_teardown_leaves_warm_actors_for_any_later_reap`,
  `test_failed_recycle_delete_after_teardown_leaves_the_actor_for_any_later_reap`,
  `test_failed_delete_of_drained_actors_keeps_them_for_the_next_reap`. 15.6:
  `test_direct_reap_moves_the_gauge_with_the_pool`. 15.7:
  `test_warm_claim_overlapping_a_reap_returns_a_live_environment` (reap finished or still running;
  popped actor matched by the reap, `run-0`, or skipped by it, `run-1`; in the still-running cases
  the gate pauses the reap's delete of the popped actor for `run-0`, and the claim's own delete of
  it for `run-1`, where the reap deletes nothing),
  `test_warm_claim_cancelled_in_get_returns_the_actor_to_the_pool` (cancelled by `timeout_s`, and by
  the caller), `test_warm_claim_of_an_earlier_runs_actor_cancelled_in_get_across_a_reap_deletes_it`
  (cancelled during the reap, and after it), and on the in-process `grpc.aio` server with the driver
  owning its channel,
  `test_sync_close_deletes_the_warm_actor_of_an_acquire_in_get_on_an_owned_channel` and
  `test_close_async_deletes_the_warm_actor_of_an_acquire_in_get_on_an_owned_channel`, and the
  machine's `no_warm_actor_is_lost_before_teardown` invariant with acquires drawn from `run-0` and
  `run-1` (it fails on the code before the cancelled-claim fix). 15.8:
  `test_cancelled_warm_pool_leaves_its_actors_for_any_reap` (which also checks the reap counts only
  the 2 actors that exist), `test_warm_pool_cancelled_in_suspend_leaves_its_actors_for_any_reap`,
  `test_warm_pool_cancelled_just_before_the_runs_reap_deletes_its_actors`,
  `test_reap_waits_for_background_deletes_from_cancelled_warm_pool` (cancelled just before reap and
  during reap), `test_warm_actor_whose_suspend_fails_is_deleted_or_left_for_any_reap` (delete
  succeeds, and fails), `test_sync_close_during_a_warm_pool_on_an_owned_channel_deletes_its_actors`
  and `test_close_async_during_a_warm_pool_on_an_owned_channel_deletes_its_actors` (2 replicas with
  one create held in `CreateEnvironment` when the channel closes, and 18 with 16 held and one call
  on the semaphore, which sends no create). 15.9:
  `test_cancelled_delete_after_reap_leaves_warm_actors_for_any_later_reap`,
  `test_release_lost_across_a_reap_deletes_the_actor` (cancelled in `suspend()`, cancelled in
  `delete()`, and a failed delete; during the reap, which joins the delete, and after it),
  `test_release_lost_across_a_reap_whose_background_delete_fails_leaves_the_actor_for_any_later_reap`
  (cancelled and failed),
  `test_release_cancelled_without_a_teardown_keeps_the_run_id_and_starts_no_delete` (recycling or
  not), the machine's `cancel_recycle` rule,
  `test_warm_pool_cancelled_before_its_deletes_start_leaves_actors_for_any_later_reap`,
  `test_warm_pool_cancelled_before_its_deletes_start_deletes_actors_in_background`,
  `test_ac15_9_cancelled_delete_unpooled_after_teardown_retries_in_background`,
  `test_ac15_9_cancelled_delete_unpooled_after_teardown_in_ttl_removal_retries_in_background`,
  `test_ac15_9_cancelled_warm_pool_abandoned_delete_retries_in_background`,
  `test_ac15_9_warm_pool_failed_suspend_cancelled_delete_spawns_single_background_delete`, on the
  in-process `grpc.aio` server with the driver owning its channel,
  `test_sync_close_during_a_release_on_an_owned_channel_deletes_its_actor` and
  `test_close_async_during_a_release_on_an_owned_channel_deletes_its_actor` (held in
  `SuspendEnvironment` for a recycle, and in `DeleteEnvironment`),
  `test_sync_close_during_a_warm_pool_delete_after_teardown_on_an_owned_channel_deletes_its_actor`
  and
  `test_close_async_during_a_warm_pool_delete_after_teardown_on_an_owned_channel_deletes_its_actor`,
  `test_sync_close_during_a_reap_on_an_owned_channel_deletes_its_actors` and
  `test_close_async_during_a_reap_on_an_owned_channel_deletes_its_actors` (1 actor, and 18, of which
  2 wait on the reap's semaphore),
  `test_close_async_during_a_reap_joins_the_deletes_of_the_actors_on_its_semaphore` (18 actors; the
  2 that waited have the slow deletes),
  `test_close_async_joins_the_delete_of_a_call_cut_off_on_a_channel_it_redialed`,
  `test_cancelled_drain_leaves_every_actor_for_the_next_reap_of_any_run` (`unwarm_pool` and
  `resize_pool`; 18 actors of which 2 wait on the drain's semaphore, and 2 whose delete tasks never
  ran), `test_sync_close_during_a_drain_on_an_owned_channel_deletes_its_actors` and
  `test_close_async_during_a_drain_on_an_owned_channel_deletes_its_actors` (18 actors, both calls),
  `test_close_cancelling_a_drain_before_its_deletes_start_deletes_its_actors` and
  `test_close_cancelling_a_warm_pool_before_its_deletes_after_teardown_start_deletes_its_actors`
  (the shutdown started at each of several loop iterations of the call),
  `test_close_cancelling_a_reap_before_its_deletes_start_deletes_its_actors`, and
  `test_release_delete_failure_without_a_reap_keeps_the_run_id` for the path that must not change.
  15.10: `test_cold_acquire_overlapping_its_runs_reap_leaves_the_actor_for_any_later_reap` (reap
  finished, and still running),
  `test_warm_claim_paused_across_own_runs_reap_tags_cold_fallback_for_any_reap` (`get()` raising
  `NotFoundError`, and `get()` succeeding),
  `test_warm_claim_retried_after_own_runs_reap_owns_the_refilled_actor_for_any_reap` (the retry pops
  an actor another run pooled after the reap), and
  `test_cold_acquire_keeps_its_run_id_without_an_overlapping_reap_of_its_run` (another run's reap
  during the create, or the run's own reap before it) plus
  `test_warm_claim_paused_across_another_runs_reap_keeps_own_run_id_on_cold_fallback` for the paths
  that must not change. `warm_pool.dfy`: 16 verified, 3 errors, all in `WarmPoolBefore` (the code
  before #221). `warm_pool_generations.dfy`: 32 verified, 3 errors, in `PlanFirstCovers` and
  `ClaimFailPutBackSafe` (#221's first version) and `ClaimOkReturnsLive` (the code before 15.7's
  fix). `warm_pool_drain.dfy`: 65 verified, 10 errors, in `CommitStaleBeforeSafe`,
  `ResizeBeforeSafe` and `DeleteFailBeforeSafe` (the code before 15.4 and 15.5),
  `WarmCancelledBeforeSafe` and `WarmSuspendFailedBeforeSafe` (before 15.8's fix) and
  `WarmCommitDrainedBeforeSafe`, `RecycleSuspendCancelledBeforeSafe`, `DeleteCancelledSafe` and
  `ReleaseDeleteFailSafe` (the code before 15.9's fix) and `AcquireCommitBeforeSafe` (before 15.10's
  fix). [verify/README.md](./verify/README.md) explains each.
- Pass rule: pytest green; Dafny output matches. CI runs both (the Dafny check is AC-20).
- Status: 15.1 to 15.10 pass. The 15.9 tests fail on the code before #238 (the release tests that
  expect a delete, the reap-during-close tests and the machine with `cancel_recycle` on the code
  before #320's last two fixes), the 15.7 test on the code before #239, the 15.8 test on the code
  before #240, the 15.10 test on the code before #242, the 15.2 cancelled-acquire tests on the code
  before #276.
- Properties: P-9 (15.1, 15.6), P-10 (15.2, 15.5, 15.8, 15.9, 15.10), P-11 (15.3, 15.4), P-24
  (15.7).

## AC-16: The span inventory matches the code

- 16.1: a test drives every `Client`, `SandboxHandle`, `Env` and `SubstrateBackendDriver` operation,
  and a fleet run, into the in-memory exporter with tracing on, and collects each span name with the
  attribute keys it carried.
- 16.2: the collected set equals the span table in [interfaces.md](./interfaces.md) (or a generated
  file that the table links to), and CI fails on a difference, as it does for `docs/metrics.md`
  (AC-12).
- Status: not met. The table is hand-written; review of #220 found three entries the code never
  emitted (`ate_env_client.wake`, `ate_env.env_id`, mock-driver spans) and two spans missing
  (`ensure_template`, `warm_pool`). `ef307ed` corrected it by hand against `c0c41ac`.
- Properties: P-13.

## AC-17: The Go and Python clients agree

- 17.1: for each operation both clients have (`create_environment`, `get_environment`,
  `list_environments`, `suspend_environment`, `delete_environment`, `set_environment_time_to_live`,
  `set_environment_egress_policy`, `get_environment_egress_policy`, `check_environment_egress`,
  `get_server_info`, `get_image_status`, `ensure_image_template`, `list_placement_domains`,
  `warm_image`, `start_process`, `exec`, `read_file`, `write_file`), the span names are
  `<service>.<op>` with the same `<op>`.
- 17.2: for the same inputs, both clients record the same `ate.*` and `ate_env.*` keys and values,
  except the differences [decisions.md](./decisions.md) records (`ate_env.run_id` is Python
  fleet-only; the `exec` span name pairs `Env.Run` with `SandboxHandle.exec` while Python's direct
  `Env.shell` uses `shell`; on a timeout Go's `exec` records `ate_env.exit_code` 137 while Python's
  omits `ate_env.exit_code`; Go's `Create`, `ImageStatus` and `EnsureImageTemplate` also backfill
  server-resolved `ate.template.*` from the response; Python's `get`, `suspend` and `delete` default
  `atespace` to `ate-env` and record `ate.atespace` while Go omits `ate.atespace` when `atespace` is
  empty).
- 17.3: under each `OTEL_SEMCONV_STABILITY_OPT_IN` value (unset, `rpc/old`, `rpc/dup`), both clients
  record the same `rpc.*`, `server.address` and `server.port` keys and values for the same call, and
  the `rpc.*` keys and values are the ones otelgrpc records for that value.
- 17.4: `executable` (Go) and `executable_attr` (Python) agree on every case of one shared table.
- Command: `go test ./clients/go -run Parity` and
  `pytest clients/python/tests/test_parity_vectors.py`, which read the same files in
  `proto/testdata/client-parity/`: `semconv_mode.json` and `rpc_attrs.json` for 17.3,
  `executable.json` for 17.4, `spans.json` for 17.1 and 17.2. `spans.json` lists each shared
  operation's span name and `ate.*` / `ate_env.*` attributes; a recorded difference is a `go_only`
  or `python_only` entry on that operation, so a new difference fails a suite.
- Status: pass. 17.1 to 17.4 pass on the shared vectors (#329, #362): a changed value fails a test
  in each suite.
- Properties: P-22.

## AC-18: No secrets or content in attribute values

- 18.1: for generated command lines (leading `NAME=value` and `NAME+=value` assignments, quoting,
  `sh -c` strings, tokens in arguments), `ate_env.command.executable` is the executable's base name
  or absent, never an argument or an assignment value, in both clients.
- 18.2: no span attribute value contains file content, an auth token, or an image tag
  (`image_ref_attr` keeps the repository and digest and drops the tag).
- Status: pass. Example tests: `test_executable_attr_skips_env_assignments` and the
  `executable.json` vector. Property tests in both clients (`TestExecutableNeverRecordsAssignments`,
  `test_executable_never_records_assignments_prop`) draw assignment values, redirection prefixes,
  and command arguments with spaces inside `$(...)`, `${...}`, backticks and `$'...'`, unspaced
  chained digit or close-fd redirections (`2>&1<<<...`, `2>&-cmd ...`, `<&-cmd ...`), a
  here-document operator split by a line continuation (`<<\<newline>- ...`), arithmetic commands
  (`((...))`), brace expansions (`{cmd,-p...}`, `cmd{,-p...}`) and array subscripts with spaces
  (`A[... +1]=x`) (#368); an assignment or redirection target whose value holds `$` or a backtick,
  or a redirection with no target or an operator target, records nothing. Quoted or escaped
  characters are never syntax (`"A=b" x`, `2''>out x`, `'(' x`), a carriage return is part of a
  word, and a name longer than 255 bytes records nothing. An arithmetic command, or a command word
  longer than one character that holds `{` or `[`, records nothing. A reserved word that starts the
  line (`!`, `time`, `if`) is recorded as the executable; it is not an argument (`executable.json`).
- Properties: P-21.

## AC-19: Several fleets share the warm-replica gauge

- 19.1: with several `Observer`s in one process, `ate_env_fleet_warm_replicas{backend}` is the sum
  of their pools.
- 19.2: one `Observer`'s `warm_reset` removes only its own share.
- Command: `pytest clients/python/tests/test_observability.py -k across_observers` in `$VENV_FULL`.
- Status: pass (`test_warm_gauge_adds_up_across_observers_and_resets_only_own_share`).
- Properties: P-23.

## AC-20: The Dafny models verify in CI

- 20.1: a CI step runs `dafny verify` on each file in [verify/](./verify/) with the version the
  README names, and fails unless the verified and error counts, and the failing lemmas, are the ones
  [verify/README.md](./verify/README.md) lists.
- Command: `make ci-dafny` (the `.#dafny` devShell runs `hack/verify/dafny.py`).
- Expected: `telemetry.dfy` 14 verified, 0 errors; `warm_pool.dfy` 16 verified, 3 errors;
  `warm_pool_generations.dfy` 32 verified, 3 errors; `warm_pool_drain.dfy` 65 verified, 10 errors;
  `output_resume.dfy` 76 verified, 0 errors; `warm_pool_ttl.dfy` 104 verified, 0 errors; the failing
  lemmas are the ones the README's table lists; the script prints
  `All 6 Dafny models match docs/plans/telemetry/verify/README.md.`
- Status: pass. CI's `Dafny models` job runs the check with the pinned nixpkgs' Dafny 4.11.0.
  Changing a README count, making a listed lemma verify, or adding an unlisted `.dfy` file each
  fails it (checked locally on copies of the directory).
- 20.2: a CI step fails when a function, method or constant that
  [verify/modelled-code.json](./verify/modelled-code.json) lists for a model has a source
  fingerprint other than the recorded one, when a listed file or symbol no longer exists, when a
  `.dfy` file is named by no entry, or when the manifest has a key twice or an entry that names no
  `.dfy` file of the directory. A change of only comments, docstrings or blank lines passes. Go
  declarations are read with `go/parser` (`hack/verify/godecls`).
- Command: `make verify-dafny-drift` (`hack/verify/test_dafny_drift.py`, then
  `hack/verify/dafny_drift.py`).
- Expected: `Checked 78 modelled symbols in modelled-code.json.`
- Status: pass. The Go CI job runs it. Tests: `test_changed_symbol_fails_and_names_its_models`,
  `test_removed_symbol_fails_also_with_update`, `test_missing_file_fails`,
  `test_model_with_no_entry_fails`, `test_comments_docstring_and_blank_lines_keep_it`,
  `test_update_writes_nothing_when_a_problem_remains`,
  `test_models_must_be_a_list_of_bare_dfy_names`, `test_a_key_that_is_there_twice_fails`,
  `test_a_code_change_changes_only_its_declaration` (Go).

## AC-21: Grade latency comes only from an explicit phase

- 21.1: `SandboxHandle.exec` and `exec_async` record `ate_env_client_grade_seconds` for
  `phase="grade"` only. `SandboxHandle.DEFAULT_GRADE_COMMAND_MARKERS` is empty, so a command naming
  `run_tests.sh` or `/eval.sh` without a `phase` records none; markers a caller sets on the class
  still count, and `phase=""` opts out.
- 21.2: the R2E-Gym adapter (`ate_env_rl.adapters.r2egym`) runs the commands of
  `RepoEnv.compute_reward` with `phase="grade"`, and the agent's commands without a `phase`.
- 21.3: `benchmarking/swebench/run_fleet_bench.py` runs each step with the trajectory's `phase` when
  any step of the rollout names one (`swebench-gold`'s `run_tests`, see swebench-loader `SL-18`),
  and otherwise runs the reward step with `phase="grade"`. Its other steps run without a `phase`.
- 21.4: `SweBenchAdapter` (`ate_env_rl.adapters.swebench`) in `evaluate` and `evaluate_async` runs
  its test command step with `phase="grade"` (recording `ate_env_client_grade_seconds` through
  `handle.exec` and `handle.exec_async`), and keeps patch apply, test file restore, test patch apply
  and reset without a `phase`.
- Command: `pytest -k grade` on `clients/python/tests/test_telemetry_metrics.py`,
  `clients/python/tests/test_r2egym.py`, `clients/python/tests/test_adapters.py` and
  `benchmarking/swebench/test_run_fleet_bench.py` in `$VENV_BASE`.
- Status: met by #90: `test_grade_needs_explicit_phase_unless_markers_are_set`,
  `test_compute_reward_execs_with_grade_phase`,
  `test_compute_reward_failure_clears_the_grade_phase`,
  `test_swebench_evaluate_records_grade_latency_only_for_test_cmd`,
  `test_swebench_evaluate_async_records_grade_latency_only_for_test_cmd`,
  `test_reward_step_records_grade_and_other_steps_do_not`; 21.3 for trajectories that name a phase
  met by #100: `test_swebench_gold_grades_the_test_run_not_the_log_parser`,
  `test_rendered_swebench_gold_plan_carries_the_grade_phase`,
  `test_reward_step_falls_back_to_grade_when_no_step_names_a_phase`.

## AC-22: One post-run `bench measure` reads the histograms over the run window

- 22.1: `queries.yaml` marks every `ate_env_client_*` query and the `ate_env_api_*` histogram
  queries (`request_duration`, `create_to_ready` and `wake_wait`) `range: true`.
- 22.2: `bench measure` reads those queries with `query_range` over `-window-start` to `-window-end`
  (RFC3339). Each defaults to `start_ts` or `end_ts` of `<dest>/run_window.json`, and a flag
  overrides it. The step is 15 s, or a thousandth of the window when that is longer. Without a
  window they run as instant queries. One end alone, an end before the start, or a window with
  `-interval` or without `-prom-url` fails; without `-prom-url` and no window flags,
  `<dest>/run_window.json` is not read.
- 22.3: a range series whose first point comes after the window start is led by `0` (a cumulative
  series or a `_max_seconds` gauge) or `-1` (a `_min_seconds` gauge), as the snapshot roll-up does.
- 22.4: `bench report` on the `measurements.json` of that one `bench measure` takes the client
  latency stats from the histograms (`source: prom`), with the counts of the window, instead of the
  trace. When valid `metrics-summary*.json` files are also present in `<dest>`, matching families
  upgrade to process-lifetime DDSketch quantiles (`source: client_sketch`) per `AC-28`.
- Command:
  `go test ./internal/benchmarking/measure/ ./cmd/benchmarking/bench/ -run 'Range|WithWindow|MeasureWindow'`.
- Status: met by #108: `TestDefaultPromQueriesRangeTheClientAndAPIHistograms`,
  `TestWithWindowSetsRangeQueriesOnly`, `TestPrometheusScraperRangeQueryLeadsSeriesBornInTheWindow`,
  `TestMeasureWindowDefaultsFromRunWindowAndFeedsTheReport`,
  `TestMeasureWindowFlagsOverrideRunWindow`, `TestMeasureWindowRejectsAnIncompleteWindow`,
  `TestMeasureWindowSkippedWithoutPromURL`.

## AC-23: Run report counts failed tasks by fault tier (extending AC-7)

- 23.1: `RunReport.to_dict()` keeps all ten `AC-7` keys unchanged (`tasks_ok` and `tasks_err` stay
  intact for `internal/fleetsite/runpages.go`) and adds one top-level `fault_classification` object
  (`all_rollouts`, `infra_dropped`, `tier1_dropped`, `tier2_policy`, `tier3_dropped`,
  `infra_fault_rate`, `target_rate`, `meets_target`, `categories`). This object is an intentional
  subset of `internal/benchmarking/schema/report.go`. Each task attempt is one rollout, the SDK
  omits retry recovery fields (`recovered_retries`, per-category `recovered`, per-category
  `events`), and teardown errors stay in top-level `release_errors` instead of
  `post_rollout_errors`, as recorded in [decisions.md](./decisions.md). The implementing pull
  request updates `AC-7`'s ten-key sentence, coordinating with `#145`.
- 23.2: `fault_classification` emits only the thirteen `(tier, category)` pairs that Go's
  `ClassifyEventFault` emits: `tier1_before_episode` with `create_timeout`, `no_capacity`,
  `image_pull_unpack`, `transport_error`, or `other`, `tier2_policy` with `nonzero_exit`,
  `command_timeout`, or `guest_oom`, and `tier3_during_episode` with `wake_resume_failure`,
  `sandbox_crash`, `snapshot_restore_failure`, `eviction_preemption`, or `other`. Each `categories`
  entry carries `tier`, `category`, `dropped`, and optional single-line `example_err` (at most 200
  characters), sorted by `(tier, category)` with
  `sum(dropped) == tier1_dropped + tier2_policy + tier3_dropped`. For tier 1 and tier 3,
  `example_err` comes strictly from structured fields (exception class name plus optional `reason`,
  `status`, gRPC `code`, or `__cause__` class and code) and never from raw `str(exc)`. For tier 2,
  `example_err` is always omitted so command lines, stdout, stderr, and user exception messages
  never enter reports.
- 23.3: `Observer.task_done(backend, family, status, seconds, *, exc=None, phase=None)` and
  `RunReport.add_task(status, *, exc=None, phase=None)` accept optional `exc` and `phase`
  parameters. Whenever `status != "ok"` and `exc is not None`, `phase` must be `"before_episode"` or
  `"during_episode"`. Passing `exc` with `phase=None` or an unknown phase string raises `ValueError`
  before changing any counter or report field (`tasks_err`, `all_rollouts`, `fault_classification`,
  `ate_env_fleet_tasks_total`, or `ate_env_fleet_faults_total`), so an invalid call has zero side
  effects (matching Go's required `inEpisode` flag). In `fleet.run()` (sync and async), an `acquire`
  failure passes `phase="before_episode"` and a `process_fn` failure passes
  `phase="during_episode"`. Both `fleet.run()` and direct callers passing `exc` with a valid `phase`
  populate `fault_classification` identically. Every report satisfies
  `infra_dropped == tier1_dropped + tier3_dropped`, `all_rollouts == tasks_ok + tasks_err`, and
  `tier1_dropped + tier2_policy + tier3_dropped <= tasks_err`, with equality whenever every failed
  task passes `exc`. A legacy direct caller (such as
  `integrations/nemo-gym/benchmarks/rollout_bench.py`) passing `status != "ok"` with `exc=None`
  increments `tasks_err` while leaving the failure unclassified outside the three tiers and outside
  `ate_env_fleet_faults_total`.
- 23.4: In `strategies.py` and `async_fleet.py`, `release(handle)` runs outside the task-status
  error handler so when a task succeeds and only `release(handle)` raises, the task counts in
  `tasks_ok`, `release_errors` increments by 1, and `AC-23.3`'s equality holds when every failed
  task passes `exc`. Teardown failures (`release`, `recycle`, `reap`) stay in `release_errors` only
  and never enter `task_done` fault tiers or increment `tier1_dropped`, `tier2_policy`,
  `tier3_dropped`, or `infra_dropped`.
- 23.5: `RunReport.summary()` includes a fault-tier line alongside the existing phase and
  `release_errors` lines.
- 23.6: `docs/glossary.md` updates the **Trellis** entry under `## Benchmark reporting` to name both
  the benchmark `report.json` and the SDK `RunReport`, including the empty-run `null` difference
  recorded in [decisions.md](./decisions.md).
- Command: `pytest clients/python/tests/test_observability.py -k ac23` in `$VENV_BASE`.
- Status: met by #180: `test_run_report_fault_classification_additive_ac23`,
  `test_run_report_direct_caller_fault_tiers_ac23`, `test_task_done_with_exc_requires_phase_ac23`,
  `test_legacy_task_done_without_exc_stays_unclassified_ac23`,
  `test_tier2_omits_example_err_and_tier13_uses_structured_fields_ac23`,
  `test_release_errors_excluded_from_fault_tiers_ac23`,
  `test_fault_names_match_go_report_schema_ac23`.
- Properties: P-25.

## AC-24: Run report computes infra fault rate and target status, with null on empty runs

- 24.1: When `all_rollouts > 0`, `fault_classification.infra_fault_rate` equals
  `infra_dropped / all_rollouts` (rounded to 6 decimal places in `to_dict()`, matching
  `internal/benchmarking/swebench/faults.go`). `tier2_policy` counts never enter `infra_dropped`.
- 24.2: `fault_classification.target_rate` defaults to `0.02` (matching
  `DefaultInfraFaultRateTarget`) and is configurable on `RunReport` and `ObservabilityConfig`.
  `target_rate` must be a finite float in `(0.0, 1.0]`. Non-finite values, values `<= 0.0`, or
  values `> 1.0` raise `ValueError`. When `all_rollouts > 0`, `fault_classification.meets_target` is
  `True` iff the unrounded `infra_dropped / all_rollouts < target_rate` (strict `<`, so `2 / 100` at
  `target_rate=0.02` yields `False`).
- 24.3: When `all_rollouts == 0`, `fault_classification.infra_fault_rate` is `None` (`null` in JSON)
  and `fault_classification.meets_target` is `None` (`null` in JSON). Empty runs never report `0`,
  `0.0`, `NaN`, or `True`. `RunReport.summary()` prints `n/a` for the rate when `all_rollouts == 0`.
  [decisions.md](./decisions.md) records this difference from Go's `0` and `false`.
- Command: `pytest clients/python/tests/test_observability.py -k ac24` in `$VENV_BASE`.
- Status: met by #180: `test_infra_fault_rate_and_target_boundary_ac24`,
  `test_empty_run_report_has_null_infra_fault_rate_ac24`.
- Properties: P-25.

## AC-25: Fault tier and closed category appear on traces and metrics for fleet runs and direct callers (extending AC-8, AC-9, AC-18)

- 25.1: Lazy `Observer` metrics registration adds `ate_env_fleet_faults_total` (Counter, labels
  `strategy, backend, tier, category`), incremented once per classified failed task in `fleet.run()`
  or direct `Observer.task_done(..., exc=...)`. Existing `ate_env_fleet_*` collector label sets
  (`AC-8`) remain unchanged. Because cancellations (`asyncio.CancelledError`, `KeyboardInterrupt`)
  keep `status="cancelled"` on `ate_env_fleet_tasks_total` and classify as
  `(tier2_policy, nonzero_exit)`, every run where all failed tasks pass `exc` satisfies
  `sum(ate_env_fleet_faults_total{strategy=S}) == ate_env_fleet_tasks_total{strategy=S, status="error"} + ate_env_fleet_tasks_total{strategy=S, status="cancelled"}`,
  and `<=` when legacy callers omit `exc`.
- 25.2: Lazy client metrics registration in `ate_env_rl.telemetry.metrics` adds
  `ate_env_client_faults_total` (Counter, labels `operation, tier, category`), incremented after
  `enable_client_metrics()` on every failing client or handle call across fleet runs and direct
  callers: `SandboxFleet.acquire`, `AsyncSandboxFleet.acquire`, `SandboxHandle` (`exec`,
  `exec_async`, `read_file_bytes`, `read_file_bytes_async`, `write_file`, `write_file_async`),
  `Client` (`create`, `get`, `suspend`, `set_time_to_live`, `fork`, `set_egress_policy`,
  `get_egress_policy`, `check_egress`), and `Env` (`shell`, `start_process`, `read_file`,
  `read_file_bytes`, `write_file`, `info`, `suspend`, `set_time_to_live`, `fork`,
  `set_egress_policy`, `egress_policy`, `check_egress`). Method calls map 1:1 to the
  `ate_env_client.<op>` span suffixes in the closed `operation` label set:
  - `SandboxFleet.acquire`, `AsyncSandboxFleet.acquire` -> `acquire`
  - `Client.create` -> `create_environment`
  - `Client.get`, `Env.info` -> `get_environment`
  - `Client.suspend`, `Env.suspend` -> `suspend_environment`
  - `Client.set_time_to_live`, `Env.set_time_to_live` -> `set_environment_time_to_live`
  - `Client.fork`, `Env.fork` -> `fork_environment`
  - `Client.set_egress_policy`, `Env.set_egress_policy` -> `set_environment_egress_policy`
  - `Client.get_egress_policy`, `Env.egress_policy` -> `get_environment_egress_policy`
  - `Client.check_egress`, `Env.check_egress` -> `check_environment_egress`
  - `SandboxHandle.exec`, `SandboxHandle.exec_async` -> `exec`
  - `SandboxHandle.read_file_bytes`, `SandboxHandle.read_file_bytes_async`, `Env.read_file`,
    `Env.read_file_bytes` -> `read_file`
  - `SandboxHandle.write_file`, `SandboxHandle.write_file_async`, `Env.write_file` -> `write_file`
  - `Env.shell` -> `shell`
  - `Env.start_process` -> `start_process`

  One failure produces at most one increment per `operation` value. Nested calls with distinct
  `operation` values (for example `SandboxFleet.acquire` invoking `Client.create`) increment each
  distinct `operation` once, whereas thin `Env` wrappers delegating to `Client` with the same
  `operation` (for example `Env.fork` invoking `Client.fork`) increment that `operation` once only.
  Nested client and handle calls inherit `before_episode` from an enclosing before-episode scope
  (`acquire`, `warm_pool`, `preflight`, or `ensure_template`), and default to `during_episode` for
  direct or mid-episode calls (`create_environment` always uses `before_episode`). Calling `exec`
  with `check=False` that returns an `ExecResult` (non-zero exit or `timed_out=True`) without
  raising records no fault.

- 25.3: On both `ate_env_fleet_faults_total` and `ate_env_client_faults_total`, `(tier, category)`
  stays strictly inside the thirteen permitted Go pairs (`AC-23.2`). Free-form error text never
  becomes a Prometheus label (`AC-9`). Base installs without `metrics` or `tracing` extras stay a
  logged no-op (`AC-1`, `AC-2`). The implementing pull request adds both counters, their labels, and
  the `ate_env.fault.*` span attributes to [interfaces.md](./interfaces.md).
- 25.4: Failing spans carry `ate_env.fault.tier` and `ate_env.fault.category`, plus
  `ate_env.fault.detail` for tier 1 and tier 3 only (built strictly from the structured allowlist of
  `AC-23.2`, never raw `str(exc)`, and omitted on tier 2 spans). This applies to
  `ate_env_fleet.acquire` and `ate_env_fleet.process` spans during `fleet.run()`, client spans
  nested inside `fleet.run()`, and direct-caller spans (`ate_env_fleet.acquire`,
  `ate_env_client.acquire`, `ate_env_client.create_environment`, `ate_env_client.get_environment`,
  `ate_env_client.suspend_environment`, `ate_env_client.set_environment_time_to_live`,
  `ate_env_client.fork_environment`, `ate_env_client.set_environment_egress_policy`,
  `ate_env_client.get_environment_egress_policy`, `ate_env_client.check_environment_egress`,
  `ate_env_client.exec`, `ate_env_client.read_file`, `ate_env_client.write_file`,
  `ate_env_client.shell`, and `ate_env_client.start_process`). `ate_env.fault.*` is a Python-only
  span attribute difference under `AC-17.2`, recorded in [decisions.md](./decisions.md).
- Command:
  `pytest clients/python/tests/test_observability.py clients/python/tests/test_telemetry_metrics.py clients/python/tests/test_telemetry_tracing.py -k fault`
  in `$VENV_FULL`.
- Status: met by #181: `test_fleet_and_client_fault_metrics_closed_labels_ac25`,
  `test_fault_metrics_missing_extra_is_noop_ac25`,
  `test_direct_caller_acquire_and_handle_fault_spans_and_metrics_ac25` (covering `read_file_bytes`,
  `read_file_bytes_async`, `write_file`, and `write_file_async`),
  `test_before_episode_scope_classifies_nested_client_faults_as_tier1_ac25`,
  `test_nonstrict_exec_result_records_no_fault_ac25`,
  `test_fault_detail_allowlist_and_tier2_omission_ac25`,
  `test_verify_teardown_suppresses_all_client_faults_ac25`,
  `test_suppressed_handle_acquire_and_sync_read_file_fault_ac25`,
  `test_fault_classification_error_never_replaces_caller_exception_ac25`.
- Properties: P-25.

## AC-26: Ordered table classifies faults from execution phase and typed error only

- 26.1: The classifier receives only `(exc, phase)`, requires `phase` in
  `{"before_episode", "during_episode"}` (else raises `ValueError`), and matches rows in priority
  order with `isinstance`. Phase `before_episode` covers `SandboxFleet.acquire`,
  `AsyncSandboxFleet.acquire`, `Client.create`, `ensure_template`, `warm_pool`, and `preflight`.
  Phase `during_episode` covers `process_fn`, `SandboxHandle` calls, `Env` calls, and mid-episode
  `Client` calls (`get`, `suspend`, `set_time_to_live`, `fork`, `set_egress_policy`,
  `get_egress_policy`, `check_egress`). Teardown (`release`, `recycle`, `reap`, `Env.delete`,
  `Client.delete`) stays in `release_errors` outside classification.
- 26.2: The first matching row in the ordered table below decides `(tier, category)`:

  | Priority | Phase            | Error type                                                                                                       | Structured field or `__cause__`                                                                                                                                                                                     | Tier                   | Category              |
  | -------- | ---------------- | ---------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------- | --------------------- |
  | 1        | any              | `asyncio.CancelledError`, `KeyboardInterrupt`                                                                    | any                                                                                                                                                                                                                 | `tier2_policy`         | `nonzero_exit`        |
  | 2        | any              | `CommandTimeoutError`                                                                                            | any                                                                                                                                                                                                                 | `tier2_policy`         | `command_timeout`     |
  | 3        | any              | `CommandExecutionError`                                                                                          | `result` present, `not result.timed_out`, `result.exit_code == 137`                                                                                                                                                 | `tier2_policy`         | `guest_oom`           |
  | 4        | any              | `CommandExecutionError`                                                                                          | any other                                                                                                                                                                                                           | `tier2_policy`         | `nonzero_exit`        |
  | 5        | any              | `CommandStartError`                                                                                              | any                                                                                                                                                                                                                 | `tier2_policy`         | `nonzero_exit`        |
  | 6        | any              | `SandboxStartError`                                                                                              | `reason == START_FAILURE_NO_CAPACITY`                                                                                                                                                                               | `tier1_before_episode` | `no_capacity`         |
  | 7        | `before_episode` | `SandboxStartError`                                                                                              | `reason is None` and (`__cause__` is `TimeoutError`, `asyncio.TimeoutError`, `concurrent.futures.TimeoutError`, or `RpcError` with `code == DEADLINE_EXCEEDED`, or `status == "grpc DEADLINE_EXCEEDED"`)            | `tier1_before_episode` | `create_timeout`      |
  | 8        | `before_episode` | `TimeoutError`, `asyncio.TimeoutError`, `concurrent.futures.TimeoutError`, `RpcError`, `SandboxUnavailableError` | `TimeoutError`, `asyncio.TimeoutError`, `concurrent.futures.TimeoutError`, `RpcError.code == DEADLINE_EXCEEDED`, or `status == "grpc DEADLINE_EXCEEDED"`                                                            | `tier1_before_episode` | `create_timeout`      |
  | 9        | `before_episode` | `SandboxStartError`                                                                                              | `reason is None` and (`__cause__` is `RpcError` with `code == UNAVAILABLE`, or `status == "grpc UNAVAILABLE"`)                                                                                                      | `tier1_before_episode` | `transport_error`     |
  | 10       | `before_episode` | `SandboxUnavailableError`, `RpcError`                                                                            | `SandboxUnavailableError` (non-deadline) or `RpcError.code == UNAVAILABLE`                                                                                                                                          | `tier1_before_episode` | `transport_error`     |
  | 11       | `before_episode` | `BaseException`                                                                                                  | any other (including `reason == START_FAILURE_CRASHED`, non-`UNAVAILABLE` `RpcError` such as `RESOURCE_EXHAUSTED` or `UNIMPLEMENTED`, `PreflightError`, `SandboxProtocolError`, `EnvError`, and non-SDK exceptions) | `tier1_before_episode` | `other`               |
  | 12       | `during_episode` | `SandboxStartError`                                                                                              | `reason == START_FAILURE_CRASHED`                                                                                                                                                                                   | `tier3_during_episode` | `sandbox_crash`       |
  | 12a      | `during_episode` | `SandboxLostError`                                                                                               | `reason == START_FAILURE_CRASHED`                                                                                                                                                                                   | `tier3_during_episode` | `sandbox_crash`       |
  | 13       | `during_episode` | `SandboxStartError`                                                                                              | any other (including `reason is None`)                                                                                                                                                                              | `tier3_during_episode` | `wake_resume_failure` |
  | 14       | `during_episode` | `InfrastructureError`                                                                                            | not `SandboxStartError`, `SandboxUnavailableError`, or `PreflightError`, and `__cause__` is `PermissionDeniedError`, `InvalidArgumentError`, or `FailedPreconditionError`                                           | `tier2_policy`         | `nonzero_exit`        |
  | 15       | `during_episode` | `InfrastructureError`, `RpcError`                                                                                | any other                                                                                                                                                                                                           | `tier3_during_episode` | `other`               |
  | 16       | `during_episode` | `BaseException`                                                                                                  | any other (including `FileNotFoundError`, `NotFoundError`, `InvalidArgumentError`, `PermissionDeniedError`, `FailedPreconditionError`, `ProcessExitedError`, and non-SDK exceptions)                                | `tier2_policy`         | `nonzero_exit`        |

- 26.3: Mutating only an exception's free-form message text (`str(exc)`) never changes its
  classified `(tier, category)` or emitted structured detail. For `SandboxStartError`, unwrapping
  `__cause__` checks `TimeoutError`, `asyncio.TimeoutError`, `concurrent.futures.TimeoutError`, and
  `RpcError.code` (never `RpcError.status`, which does not exist). Handle call sites in
  `runtime/substrate_env_client.py` keep `raise ... from e` so row 14 sees the typed `__cause__`.
- 26.4: The Python SDK currently has no distinct typed error or structured signal for
  `image_pull_unpack`, `snapshot_restore_failure`, or `eviction_preemption`, so those three Go
  categories are unemitted today. Mid-episode `sandbox_crash` relies on `#138` and `#149`
  (`START_FAILURE_CRASHED` fast-fail). Two known limits stay open for deleted or `DELETING`
  environments (`WF-15`): `Env` calls raise `NotFoundError` (row 16, `(tier2_policy, nonzero_exit)`)
  and `SandboxHandle.read_file_bytes` converts every `NotFoundError` into `FileNotFoundError` (row
  16, `(tier2_policy, nonzero_exit)`), because `NotFoundError` carries no typed field separating a
  missing guest file from a missing environment. Closing both limits depends on `#140` (a typed
  lost-sandbox error or distinct server signal). Separately, `concurrent.futures.CancelledError` is
  distinct from `asyncio.CancelledError` and is not in row 1 (matching `status_of`), so before the
  episode it falls through to row 11 (`(tier1_before_episode, other)`) and counts in
  `infra_fault_rate`.
- Command: `pytest clients/python/tests/test_observability.py -k ac26` in `$VENV_BASE`.
- Status: met by #180: `test_classify_fault_depends_on_phase_and_error_type_ac26` (covering
  `SandboxStartError` wrapping `TimeoutError`, `asyncio.TimeoutError`,
  `RpcError(DEADLINE_EXCEEDED)`, and `RpcError(UNAVAILABLE)`, `RpcError(RESOURCE_EXHAUSTED)` and
  `RpcError(UNIMPLEMENTED)` plus non-SDK exceptions in `before_episode`,
  `SandboxHandle.read_file_bytes` raising `FileNotFoundError`, and handle-wrapped
  `InfrastructureError` or `SandboxProtocolError` with `__cause__=PermissionDeniedError`),
  `test_classify_fault_ignores_error_message_text_ac26`,
  `test_user_exceptions_and_cancellations_are_tier2_policy_ac26`.
- Properties: P-25.

## AC-27: Hypothesis property-based test verifies fault-tier accounting and closed labels

- 27.1: A Hypothesis property-based test in `clients/python/tests/test_observability.py` generates
  task-outcome sequences of length `0..N` mixing successes, legacy unclassified calls (`exc=None`),
  tier 1 before-episode failures (including `TimeoutError`, `asyncio.TimeoutError`, wrapped
  `SandboxStartError.__cause__`, `RpcError(RESOURCE_EXHAUSTED)`, `RpcError(UNIMPLEMENTED)`, and
  non-SDK exceptions in `before_episode`), tier 2 policy outcomes (`CommandExecutionError` including
  `exit_code=137`, `CommandTimeoutError`, `CommandStartError`, `FileNotFoundError`, handle-wrapped
  `InfrastructureError` with `__cause__=PermissionDeniedError`, non-SDK task exceptions such as
  `ValueError` in `during_episode`, `asyncio.CancelledError`, and `KeyboardInterrupt`), and tier 3
  during-episode typed errors, each carrying arbitrary misleading error strings (including
  `"no capacity"`, `"crashed"`, `"OOM"`, `STDOUT`/`STDERR` fragments, and secret-like strings), plus
  checks that `phase=None` with `exc` raises `ValueError`.
- 27.2: For every generated sequence, the test asserts:
  - `infra_dropped == tier1_dropped + tier3_dropped`,
  - `tier1_dropped + tier2_policy + tier3_dropped <= tasks_err` (and `== tasks_err` when every
    failed task passes `exc`) and `all_rollouts == tasks_ok + tasks_err`,
  - `infra_fault_rate is None` and `meets_target is None` iff `all_rollouts == 0`,
  - replacing any `ok` task with any `tier2_policy` outcome leaves `infra_dropped`,
    `infra_fault_rate`, and `meets_target` unchanged, and a non-empty sequence with only `ok` and
    `tier2_policy` outcomes yields `infra_fault_rate == 0.0` and `meets_target is True`,
  - mutating only exception message strings produces identical `(tier, category)` classifications,
    counts, and structured detail strings,
  - every emitted `(tier, category)` on `RunReport`, `ate_env_fleet_faults_total`, and
    `ate_env_client_faults_total` belongs strictly to the thirteen Go pairs (`AC-23.2`),
  - tier 2 entries and spans never carry `example_err` or `ate_env.fault.detail`, and tier 1 and
    tier 3 details never include arbitrary exception message text.
- Command:
  `pytest clients/python/tests/test_observability.py -k test_fault_tier_accounting_properties_ac27`
  in `$VENV_FULL`.
- Status: met by #181: `test_fault_tier_accounting_properties_ac27`.
- Properties: P-25.

## AC-28: Client-side DDSketch metrics summaries upgrade report quantiles without extra Prometheus series

- 28.1: `ate_env_rl.telemetry.metrics` (re-exported from `ate_env_rl.telemetry`) provides
  `DDSketch`, `write_metrics_summary`, and `merge_metrics_summaries`. Each recorded operation and
  sub-phase family keeps a process-lifetime `DDSketch` (`alpha=0.01`, `min_value=1e-9`) giving
  approximate quantiles within relative error `alpha` with bin count bounded per latency range.
  Non-finite observations (`NaN`, `+/-Inf`) are ignored before updating in-memory entries,
  `write_metrics_summary` serializes strict JSON (`allow_nan=False`) atomically with mode
  `0o644 & ~umask`, rejects `worker_id` values containing `/`, `\`, `..`, or `os.sep` (`SL-22`), and
  `render_prometheus()` emits zero new series.
- 28.2: In `ENV_BENCH_MODE=measure`, `Observer.run` calls `write_metrics_summary()` alongside
  `flush_step_events()`, and `benchmarking/swebench/run_fleet_bench.py` resets recorded metrics per
  run, binds `set_bench_context(worker=...)` from `--worker` (`get_bench_context()` does not read
  `ENV_BENCH_WORKER`), and writes `metrics-summary-<worker>.json` (or `metrics-summary.json` when no
  worker is set) whenever `ENV_BENCH_METRICS_SUMMARY_PATH` is configured (without calling
  `enable_client_metrics()`).
- 28.3: `swebench.LoadClientMetricsSummaries` scans `<dest>` (`metrics-summary.json`,
  `metrics-summary-*.json`) and `<dest>/metrics_summaries/*.json` with `os.ReadDir` (ignoring only
  `os.ErrNotExist`, skipping directories, and preserving literal `[` in paths), decodes strictly via
  `schema.DecodeJSONStrict`, fails when `metrics-summary.json` (at root or under
  `metrics_summaries/`) coexists with worker files, and rejects unsupported `schema_version`,
  duplicate non-empty `worker_id`, mismatched non-empty `run_id` (across files, events,
  `measurements.json`, and `Report.RunID`), multi-run reports, missing `max_s` when `count > 0`,
  `error > count`, reversed `min_s > max_s`, non-finite or overflowed values, and malformed
  sketches.
- 28.4: `MergeClientMetricsSummaries` and `merge_metrics_summaries` merge only sketches with
  matching `(alpha, min_value)` (relative tolerance `1e-12`), normalize sub-phase `(phase, source)`
  keys identically across Go and Python, drop the merged sketch when any contributing entry with
  `count > 0` lacks a complete sketch (`sketch.Count() != count`), and populate `p50_s`..`p99_s`.
- 28.5: `(*Report).ApplyClientMetricsSummary` (called by both `bench report` and `bench run`)
  upgrades matching families to `source: client_sketch` (populating `Stat.P99MS`, combining disjoint
  `ops` and `subphases` for `read_file`/`write_file`, recomputing `EventSuspend.CheckpointMBS`, and
  refreshing `Report.Headline` while preserving event-only `SDKSlotWait*`), and skips replacing an
  existing `source: prom` stat or `CustomMetrics` entry whose count exceeds the client summary
  count.
- Command: `go test -race ./internal/benchmarking/swebench/ ./cmd/benchmarking/bench/ -run TestAC28`
  and
  `pytest clients/python/tests/test_telemetry_metrics.py benchmarking/swebench/test_run_fleet_bench.py -k ac28`.
- Status: met by #363: `TestAC28DDSketchAccuracyAndMerge`,
  `TestAC28DDSketchRejectsMismatchedParamsMerge`, `TestAC28DDSketchValidationAndEdgeCases`,
  `TestAC28LoadAndApplyClientMetricsSummaries`, `TestAC28LoadMetadataAndConflictErrors`,
  `TestAC28LoadDirectoryEdgeCasesAndIOErrors`, `TestAC28PartialSketchesAndPromCountGuard`,
  `TestAC28SubphaseNormalizationParity`, `TestAC28SuspendCheckpointMBSAndPreservedSlotWaitHeadline`,
  `TestAC28MultiRunAndNumericGuardEdgeCases`,
  `TestAC28ReportPrefersClientMetricsSummaryQuantilesOverBuckets`,
  `TestAC28BenchRunAppliesClientMetricsSummaries`,
  `TestAC28BenchReportRejectsMeasurementsVsClientSummaryRunMismatch`,
  `TestAC28BenchReportRunIDEdgeCases`, `TestAC28BenchRunIDEdgeCases`,
  `test_ddsketch_quantiles_and_merge_ac28`, `test_ddsketch_edge_cases_and_validation_ac28`,
  `test_observe_ignores_non_finite_and_writes_strict_json_ac28`,
  `test_write_metrics_summary_worker_id_traversal_and_mode_ac28`,
  `test_write_and_merge_metrics_summary_no_extra_prom_series_ac28`,
  `test_observer_run_writes_metrics_summary_ac28`,
  `test_ac28_merge_missing_max_s_and_fractional_counts`,
  `test_run_fleet_bench_writes_metrics_summary_ac28`,
  `test_run_fleet_bench_summary_export_off_mode_and_error_cleanup_ac28`.
