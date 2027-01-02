# Changelog

User-visible changes. GitHub release notes are generated from the merged pull requests (see
[docs/release.md](docs/release.md)); this file collects what a user needs to know across them.

## Unreleased

### Added

- `ate-env-api`: added `-probe-running-budget` (default `3s`, `0` or less ends the process at start)
  to configure `Server.ProbeRunningBudget` server-wide (`AE-51`, Ref #429). Values `<= 200ms` run
  one guest probe attempt with no retry and no `AE-31` `GetActor` re-read; DNS, TCP, TLS, and
  HTTP/2 setup count against the budget while the initial `GetActor` is excluded.
- `integrations/openhands`: added `AteEnvWorkspace.attach_health_timeout` (strict bounded `/health`
  wait on attach), `HealthTimeoutError(SandboxStartError, RuntimeError)` (health-wait timeouts now
  raise `HealthTimeoutError` instead of bare `RuntimeError` so `except InfrastructureError` and
  `classify_fault` match them, chained from `TimeoutError` with `pickle`/`copy` cause preservation),
  opt-in `AteEnvWorkspace.probe_on_persistent_5xx`, and `assert_alive()` /
  `ensure_alive_for_grading()` for pre-grading liveness and identity checks (`OH-46` to `OH-49`,
  #411).
- `proto`, `ate-env-guest`, `ate-env-api`: added SHA-256 digests and verified writes to
  `FileSystemService` (`ReadFileResponse.sha256`, `WriteFileRequest.expected_sha256`,
  `WriteFileResponse.sha256`) and advertised `"file_sha256"` in `GetServerInfoResponse.features`
  (`SH-1` to `SH-12`, Ref #308). `ReadFile` now emits one trailing empty-chunk message carrying the
  lowercase 64-character hex SHA-256 of all bytes read (including 0-byte files; omitted on error).
  `WriteFile` always returns `WriteFileResponse.sha256` over the bytes streamed in that RPC,
  validates `seek_offset < 0` and malformed `expected_sha256` before creating directories, stages
  verified `seek_offset == 0` writes through `os.Root` into a `0600` sibling `.sha256-*` temporary
  file with `f.Chmod` and atomic rename on match (preserving an existing regular file's permission
  bits (`0777`), replacing `0444` files in writable directories, FIFOs, and symlinks rather than
  following them, rejecting the sandbox root and existing directories with `INVALID_ARGUMENT`,
  applying umask to new files, and removing the temporary file on `DATA_LOSS` mismatch, cancel, or
  error), and checks `expected_sha256` in place without rollback when `seek_offset > 0`.
- `clients/python`: added snapshot and fork orchestration to the fleet SDK (`FL-80` to `FL-87`,
  `FL-110`, Ref #13, Ref #69). `SandboxHandle.snapshot` and `snapshot_async` create snapshots
  through `BackendDriver`, track `shared=False` snapshots for teardown, and merge
  `FLEET_RUN_ID_LABEL` and `FLEET_OWNER_LABEL` when `FleetConfig.label_environments=True` (omitting
  `FleetConfig.labels`, and omitting run labels when `shared=True` or `label_environments=False`).
  `SandboxFleet` and `AsyncSandboxFleet` add `acquire(..., source_snapshot=...)` (plus
  `acquire_batch(..., source_snapshot=...)`), `fork` and `fork_with_snapshot` (returning
  `FleetForkResult`, recording the `fork` phase on `Observer`, reserving `max_running_per_pool`
  slots atomically, and leaving `snapshot_id` caller-managed and copies without labels or TTL),
  paginated `list_snapshots`, `delete_snapshot`, and `ensure_task_snapshot` (backed by
  `FleetConfig.task_setup_snapshot` and `task_setup_snapshot_ttl_s`). Cold snapshot-seeded and
  forked handles delete on `recycle`, while handles claimed from a snapshot-keyed warm pool return
  to that pool. `teardown()` deletes run-owned snapshots with `force=False` after reaping
  environments and warm pools, and `TeardownReport` gains `snapshot_delete_failures` (an unaliased
  `dict`, included in `clean`). `LookaheadWarmer` and `set_pool_replicas`, `unwarm_image`,
  `pool_size`, `acquired_count`, and `wait_pools_ready` support `SnapshotPoolKey` (`warm_image` and
  `warm_images` reject it with `ValidationError`, and `LookaheadWarmer` async methods await
  `AsyncSandboxFleet` on the caller's loop). Adds `reap_snapshots_by_label` and
  `reap_snapshots_by_label_async` (requiring `snapshot_policy`), non-abstract `BackendDriver`
  defaults, and `MockBackendDriver` snapshot and fork support.
- `ate-env-api`: added opt-in server-side mid-stream resume for `StreamProcessOutput` behind
  `-stream-output-resume` (`ATE_ENV_STREAM_OUTPUT_RESUME`, off by default; `RS-33` to `RS-36`,
  `RS-43`, `RS-44`, #375). When enabled, a resumable guest failure (`RS-C`, or guest EOF without
  `exit` when `follow=true`) after at least one forwarded message waits a jittered backoff, evicts
  any `-reactive-wake` cache entry (`WF-12`), and reopens the guest stream through `guestSession`
  with a wake from `request_offset + forwarded_bytes` (saturating at `MaxInt64`), stopping after 3
  consecutive reopens that forward no non-empty output or `exit`, never reopening after `exit` or
  on `follow=false` EOF, and ending with `Canceled` or `DeadlineExceeded` and zero further guest
  calls when the caller context ends.
- `ate-env`: `ate-env manifest` now supports `--api-oidc-config-file` together with
  `--network-policy` (`CA-17`, `MH-6`, `MH-10`, `MH-17`, #377, #387). Cluster-issuer OIDC providers
  (`discoveryTokenFile: /var/run/secrets/ate-env-oidc/token`) reuse `--network-policy-kube-api`
  without requiring `--environment-metadata`, and external OIDC providers require explicit `ipBlock`
  peers via `--network-policy-oidc-issuer` (`IP:port`, `CIDR:port`, `[IPv6]:port`, or
  `[IPv6 CIDR]:port`, deduplicated across both flags; mixed configs require both flags, and unused
  or missing peer flags fail with no output). The `CA-21` Kind e2e phase now exercises OIDC with
  `--network-policy` and `--network-policy-kube-api` enabled.
- `ate-env-api`, `ate-env`, `clients/go`, `clients/python`: added snapshot labels, snapshot time to
  live, `SetSnapshotTimeToLive`, the `snapshot_policy` feature flag, and the
  `-max-snapshots-per-atespace` soft quota (`SN-9`, `SN-10`, `SN-11`, `SN-17`, Ref #13). Under
  `--environment-store=configmaps`, `GetServerInfo` lists `snapshot_policy`,
  `CreateSnapshot` accepts `time_to_live` and immutable `labels` (same `EM-4` limits as
  `CreateEnvironment`), `ListSnapshots` accepts `label_selector` (paging matching snapshot IDs from
  the informer in ascending order with zero Kubernetes API calls), `ForkEnvironment` accepts
  `snapshot_time_to_live` with `id` and `snapshot_id` (rejected even when zero with
  `source_snapshot` or an empty `snapshot_id`), and `SetSnapshotTimeToLive` sets or clears a
  snapshot's deadline (refusing golden, non-`TAG_SCOPE_ATESPACE`, and deleting or failed snapshots
  with `FailedPrecondition`). `internal/snapstore` stores `labels` and `expire_time` in
  `ate-snap.<atespace>.<id>` with `ate-env.dev/snapshot-deadline` (`true` or `failed`, omitted when
  unset) using only `envstore.Verbs`. `SweepSnapshots` re-reads expired active records from the API
  server (`EM-F`) and transitions them into borrower-safe deferred deletion, capped at half the
  remaining sweep deadline when due-deleting records exist, and marks both
  `ate-env.dev/snapshot-state=failed` and `ate-env.dev/snapshot-deadline=failed` after 5 counted
  refusals. `-max-snapshots-per-atespace` (default 0, unlimited; rendered by
  `ate-env manifest --max-snapshots-per-atespace`) works with or without the store and caps
  non-golden tags per atespace before suspending or tagging (`ResourceExhausted`;
  `ForkEnvironment` with `source_snapshot` is not blocked). The Go SDK adds
  `Client.SetSnapshotTimeToLive`, the Python low-level SDK adds
  `Client.set_snapshot_time_to_live` and the new keyword arguments on `Client` and `Env`, and the
  CLI adds `ate-env snapshot create --ttl`/`--label`, `ate-env snapshot list --label-selector`,
  `ate-env snapshot ttl <id> <duration>`, and `ate-env fork --snapshot-ttl`.
- `ate-env-api`: added `internal/snapstore`, borrower-safe deferred snapshot deletion, and
  automatic garbage collection of ephemeral `fork-*` tags under `--environment-store=configmaps`
  (`SN-7`, `SN-8`, `SN-16`, Ref #13). Snapshot records live in `ate-snap.<atespace>.<id>`
  ConfigMaps labeled `ate-env.dev/snapshot-atespace` and `ate-env.dev/snapshot-state` (`active`,
  `deleting`, or `failed`), isolated from `envstore` and `TemplateStore`, using only
  `envstore.Verbs` (no `get` or `patch`, no RBAC change) and sharing the existing
  `--environment-store-qps` and `--environment-store-burst` client. With the store on,
  `DeleteSnapshot(force=false)` always marks the snapshot `SNAPSHOT_STATUS_DELETING` (even with
  zero borrowers) so replicas reject new `source_snapshot` clones with `FailedPrecondition`, and
  `ForkEnvironment` from `id` without `snapshot_id` records its `fork-*` tag as
  `SNAPSHOT_STATUS_DELETING` (rejecting new `source_snapshot` clones with `FailedPrecondition`)
  once the last coalesced holder finishes and at least one caller succeeded. That write runs in a
  bounded pool of up to 64 detached goroutines (10 s timeout each); `ForkEnvironment` waits at most
  1 s (stopping at least 1 s before the caller's deadline) and logs a warning while keeping copies
  if the write fails or is dropped (unrecorded `fork-*` tags stay untouched). Each replica's 30 s
  sweep runs `SweepSnapshots` (after `DefaultSnapshotDeleteGrace`, 60 s, rotating atespaces and
  shuffling candidates with per-atespace and prepare-phase sub-deadlines, reading `GetTag` before
  scanning `ListActors` once per atespace, re-reading the ConfigMap for unborrowed candidates, and
  calling `DeleteTag` with `DeleteOptions.uid` and `DeleteOptions.version` once zero actors borrow
  the tag) and
  `snapstore.Store.SweepOrphans` (after `envstore.OrphanGrace`, 1 min). Permanent refusals
  (`FailedPrecondition`, golden, or non-`TAG_SCOPE_ATESPACE`) stop after 5 counted tries at least
  15 s apart, mark `ate-env.dev/snapshot-state=failed`, log once, and increment the new
  `ate_env_api_snapshot_delete_failed_total{atespace}` counter; a repeat
  `DeleteSnapshot(force=false)` keeps an earlier `deleting_since` when `deleting` and resets a
  `failed` record with a fresh `deleting_since`. `DeleteSnapshot(force=true)` deletes the tag
  directly and removes any matching-UID ConfigMap afterward (returning `OK` if removal fails).
- `swebench-loader`: added `-snapshot-after-setup` (and `Snapshotter` on `EnvBackend`) for the step
  loop on `-backend substrate -access ate-env-api`. The first fresh rollout of each instance, image,
  trajectory, and rendered `Trajectory.Setup` digest runs `Setup`, calls `CreateSnapshot` (bounded
  by `-create-timeout`), and wakes into `Steps`. Later fresh rollouts create from that snapshot via
  `CreateEnvironment.source_snapshot` (skipping `Setup`, preserving `atespace` and `-placement`
  worker selectors) without holding `-width`, `-create-width`, or `-wake-width` slots while waiting.
  Teardown deletes created and cut-off snapshots with `force=false` after every environment delete
  finishes, unless `-keep` is set. Adds `snapshot_create` and `snapshot_delete` events,
  `PhaseSnapshotWake` (`phase=snapshot_wake` on leader post-snapshot `wake` events),
  `snapshot_resume` in `event.schema.json`, `snapshot_after_setup` in `LoaderLabelKeys` and
  `run_fleet_bench.py`'s `LOADER_LABEL_KEYS`, seeded/unseeded create counts in text and Markdown
  reports, and fault classification for snapshot events (`SL-37` to `SL-40`, Ref #13).
- `ate-env-api`: when `--environment-store=configmaps` is enabled, failed derived-template recreates
  (`AE-5`) now coordinate across replicas via a guard ConfigMap
  (`ate-env-recreate.<atespace>.<name>`, labeled `ate-env.dev/recreate-guard=true`) using only
  `envstore.Verbs` (no new RBAC and no extra AE-5 guard Kubernetes calls on templates with a stable
  ready or disabled golden snapshot without an error message). Replicas coalesce in-flight readers
  per replica into one refcounted, renewed reader entry across `rootfs_image` creates, direct-name
  `CreateEnvironment` (tracked names when `--template-gc-idle` is on; derived names when off), and
  `WarmImage` on derived templates whose golden snapshot is pending or failed, share the recreate
  write lock (90 s TTL with a 60 s best-effort client-side deadline, 30-60 s for coalesced readers,
  for 30 s inter-replica clock-skew tolerance; reader-table overflow at 256 entries, CAS contention
  after 16 attempts, or Kubernetes outages return `Unavailable`; reader deadline expiry returns
  `DeadlineExceeded`), and share the 10-minute `failedRepos` backoff (capped at 64 entries per
  template; effective 9m30s minimum under ±30 s skew, swept after 10m30s), and `Server.Sweep`
  deletes expired guard ConfigMaps. Substrate has no server-side fencing token on `CreateActor` or
  `DeleteActorTemplate`, `ForkEnvironment` takes no direct `AE-5` reader lease (`SN-5` protects
  retained non-golden tags, while concurrent tag deletion still has the documented gap), and
  mixed-version rolling upgrades lack cross-replica protection until all replicas run the guard
  (Ref #26, #373).
- `ate-env`: added `ate-env snapshot` (`create <id> --from <env-id>`, `get <id>`, `list`, and
  `delete <id>`), `ate-env create <id> --from-snapshot <snapshot>`, and `ate-env fork` flags
  `--from-snapshot`, `--snapshot-id`, and `--json` over the Go client's stateless snapshot methods
  (`SN-18`, #13, #69). `snapshot` joins the reserved environment IDs that `ate-env create` rejects,
  and all four `snapshot` subcommands reject an explicit empty `--atespace` before dialing.
  `snapshot create` and `snapshot get` print snapshot fields as text or protobuf JSON (`--json`).
  `snapshot list` supports `--include-internal`, `--page-size`, `--page-token`, and `--json`. It
  follows `next_page_token` across every page by default (1000 tags per page, including empty
  filtered pages), and reads one page when `--page-size` or `--page-token` is set. `snapshot delete`
  accepts `--force` to skip the borrower check (golden tags and tags outside `TAG_SCOPE_ATESPACE`
  stay refused). `ate-env create --from-snapshot` rejects `--template`, `--template-atespace`,
  `--rootfs-image`, and an empty value before dialing, and `ate-env create` now checks
  `--worker-selector` before dialing. `ate-env fork` rejects conflicting or empty `<id>`,
  `--from-snapshot`, and `--snapshot-id` arguments, or a missing source, before dialing, keeps
  printing one copy ID per line by default, and prints `ids` and `source_tag` with `--json`.
- `benchmarking`, `clients/python`: add process-lifetime per-family mergeable `DDSketch` latency
  digests (`alpha=0.01`, approximate quantiles within 1% relative error, bin count bounded per
  latency range, zero extra Prometheus series) in `ate_env_rl.telemetry.metrics` (`DDSketch`,
  `write_metrics_summary`, `merge_metrics_summaries`, re-exported from `ate_env_rl.telemetry`).
  Setting `ENV_BENCH_METRICS_SUMMARY_PATH` exports `metrics-summary*.json` from `Observer.run` in
  `ENV_BENCH_MODE=measure` and from `benchmarking/swebench/run_fleet_bench.py`. `bench report` and
  `bench run` merge either a single `metrics-summary.json` or worker files (`metrics-summary-*.json`
  and `metrics_summaries/*.json`), reject mixed merged+worker files, duplicate `worker_id`,
  mismatched `run_id`, and mismatched sketch parameters, skip partial sketches, and upgrade
  matching latency families from bucket-interpolated `source: prom` quantiles to
  `source: client_sketch` when the summary count covers at least the `prom` count (`AC-28`, #363).
- `clients/python`: added opt-in `FleetConfig.max_running_per_pool` (`int` or per-pool `dict[str, int]`,
  default `None`; unsorted comma-separated `k=v` keys are canonicalized) and `running_per_pool()`
  (capped, non-zero pools by canonical selector, or `{}` when disabled) on `SandboxFleet` and
  `AsyncSandboxFleet` so fleets can conservatively cap in-flight acquires and checked-out handles
  per placement pool (including not-yet-woken checked-out handles, while excluding unclaimed
  warm-pool replicas, recycled handles, and released handles; external processes are not tracked).
  `release()`, `recycle()`, `teardown()` (for pre-reap handed-out handles, preserving still-in-flight
  acquire reservations), acquire/setup failures, partial batch failures, and cancellations free
  slots cleanly, and waits that exceed `timeout_s` / `acquire_timeout_s` fail fast without calling
  `backend.acquire`, raising a retryable `no-capacity` `SandboxStartError` chained to `TimeoutError`
  (`FL-115` to `FL-119`, Ref #295). Also hardened sync `acquire([...])`, `acquire_batch`, and
  `to_thread` cancellation/error rollback across both fleets.
- `integrations/e2b`: implemented `Sandbox.get_host(port)` and `AsyncSandbox.get_host(port)`
  (synchronous instance methods matching `e2b.Sandbox.get_host` and `e2b.AsyncSandbox.get_host`)
  using `SUBSTRATE_ENV_E2B_HOST_SUFFIX` to format the port proxy's hostname form
  (`<port>-<id>.<suffix>` for the default atespace and `<port>-<id>.<atespace>.<suffix>` for named
  atespaces, matching `PP-4` to `PP-12` including port 80 refusal, ASCII-only validation before
  lowercasing, and 63/253 byte DNS bounds). Documented the file-scoped capability signature design
  for `download_url` and `upload_url` in `docs/plans/e2b-runtime-support/README.md`, while keeping
  both methods refused until server-side file-scoped capabilities land (`E2B-24`, `E2B-33`, #76).
- `ate-env-api`, `clients/go`, `clients/python`: added stateless named snapshot RPCs
  (`CreateSnapshot`, `GetSnapshot`, `ListSnapshots`, `DeleteSnapshot`),
  `CreateEnvironmentRequest.source_snapshot`, `ForkEnvironmentRequest.source_snapshot`, and
  `ForkEnvironmentRequest.snapshot_id`, advertised as `GetServerInfo` feature `snapshots` (`SN-1` to
  `SN-6`, `SN-12` to `SN-15`, #13, #69). Snapshot RPCs expose `TAG_SCOPE_ATESPACE` tags only,
  register in `authzRules` with `requestAtespace`, hide Substrate golden tags and tags with any
  scope other than `TAG_SCOPE_ATESPACE` from reads and refuse to delete them (even with
  `force=true`), hide internal `fork-*` tags from `ListSnapshots` unless `include_internal` is
  true, refuse `source_snapshot` when its resolved template has `delete_time` set, and check
  borrowers synchronously on `DeleteSnapshot(force=false)` when `--environment-store=configmaps` is
  off before calling `DeleteTag` with
  `DeleteOptions.uid` and `DeleteOptions.version` (`force=true` skips the borrower scan).
  `ForkEnvironment` with `source_snapshot` applies `--default-egress-policy-file` when it has rules
  (or denies all egress otherwise), and `ForkEnvironment` with `snapshot_id` skips `AE-45`
  coalescing. Failed-template recovery now keeps a derived template when any non-golden tag
  references its UID (listing tags before and after `ListActors` via `ListAllTags`, falling back to
  `ListTags(atespace)` on `PermissionDenied`). The Go client adds `ForkResult`,
  `Client.ForkWithSnapshot`, `CreateSnapshot`, `GetSnapshot`, `ListSnapshots`, and `DeleteSnapshot`
  while keeping `Client.Fork` returning `[]*Env`. The Python client adds `SnapshotStatus`,
  `SnapshotOrigin`, `SnapshotInfo`, `SnapshotPage`, `ForkResult`, `Client.create_snapshot`,
  `get_snapshot`, `list_snapshots`, `delete_snapshot`, `fork_with_snapshot`, `Env.snapshot`, and
  `Env.fork_with_snapshot`, and extends `Client.create`, `Client.fork`, and `Env.fork` while
  keeping `Client.fork` returning `list[Env]`.
- `ate-env-guest`, `clients/go`, `clients/python`: added `StartProcessRequest.wait_for_output_eof`
  (`ShellRequest.WaitForOutputEOF` in Go; `wait_for_output_eof` on `Env.start_process`,
  `Env.shell`, `SandboxHandle.exec`, and `SandboxHandle.exec_async` in Python) so callers can wait
  until stdout and stderr reach EOF before reporting exit on non-PTY processes instead of stopping
  after `--output-exit-grace` (250 ms default). The wait is bounded by the command's effective
  timeout, floored at `OutputExitGrace` after leader exit, and unbounded when both timeouts are
  zero. Added `reason="timeout"` to `ate_env_guest_process_output_detached_total`, switched
  `pruneExpired` retention and `MaxRetainedProcesses` eviction order to exit-recording time, ignored
  `os.ErrClosed` in `CloseInput` during EOF waits, and stopped `kill(-pid, sig)` after `ESRCH` once
  the leader is reaped (`WF-26`, `WF-28`, #301).
- `ate-env-api --template-gc-idle=D` (default `0`, off; at least `1h`, requires
  `--environment-store=configmaps`) adds the opt-in derived-template garbage collection sweep, with
  `--template-gc-failed-idle=F` (default `1h`, at least `20m`) for failed and stuck-baking
  templates and `--template-gc-dry-run` (default `false`) to log and count would-be deletes without
  deleting any template or record. `ate-env manifest` adds `--api-template-gc-idle` (requires
  `--environment-metadata`), `--api-template-gc-failed-idle`, and `--api-template-gc-dry-run`,
  rendering `--template-gc-*` flags with no change to the Kubernetes Role (`envstore.Verbs`). The
  sweep runs at startup and every 5 minutes with ±10% jitter, marks candidates in batches of at most
  25 with 30 s `gc_time` renewal, keeps templates referenced by any non-golden actor in their
  atespace, any non-golden tag in any atespace, or a same-atespace template named
  `<name>-<12 lowercase hex>` in a template list taken after each batch is marked, fails closed on
  list errors, updates `gc_time` before calling `DeleteActorTemplate` with a `uid` precondition and
  60 s timeout, resumes interrupted
  `delete_time` deletes, and marks `gc=failed` after 5 counted `FailedPrecondition` or 60 s timeout
  failures (deduplicated within 15 s via `delete_failure_time` on each replica's clock, so clock skew
  between replicas can count two close failures twice). A derivation from a tracked derived base
  checks and refreshes the base's record like any other use, so the sweep never deletes a base
  under a successful derivation. Registers
  `ate_env_api_template_gc_deleted_total{atespace,reason,dry_run}`,
  `ate_env_api_template_gc_delete_failed_total{atespace}`, and
  `ate_env_api_template_gc_sweep_failed_total{step}`. Requires global `ListActorTemplates` and
  `ListTags` (global `viewer`) and `DeleteActorTemplate` (atespace `editor`) on the Substrate token
  (docs/plans/ate-env-api/template-gc.md, `TG-16`, `TG-19`, `TG-21`, `TG-23` to `TG-38`, `TG-40` to
  `TG-43`, #44).
- `integrations/harbor`: `AteEnvEnvironment.attach()` now runs
  `ate-env <id> attach --api <url> --atespace <atespace>` as a child process inheriting stdin,
  stdout, and stderr, waits for it, and returns for any exit code so Harbor's `finally` still runs
  `stop(delete=True)`. Previously it always raised `RuntimeError` naming `ate-env <id> shell`. It
  passes `--cwd` using the same default precedence as `exec()` (task `workdir`, else Dockerfile
  `WORKDIR`, else `workdir` kwarg), and with `tool_paths` passes `-- /bin/sh -c` with the
  `tool_paths` prefix before the CLI's default shell script. The shell runs as the guest user
  without switching to `default_user`. When the provider holds a token, the child gets a copy of
  `os.environ` with `SUBSTRATE_ENV_AUTH_TOKEN` set and `SUBSTRATE_ENV_AUTH_TOKEN_FILE` removed.
  Without a token, the child gets an unchanged copy of `os.environ`, and no argument carries the
  token. It ignores `SIGINT` and `SIGHUP` while the child runs, restores the previous handlers on
  return or error, and on cancellation sends `SIGTERM` (then `SIGKILL` after 10 s or on a second
  cancellation) and waits. It raises `RuntimeError` before `start` or after `stop`, and
  `NotImplementedError` naming `https://github.com/gke-labs/env-rl/releases` when `ate-env` is
  absent from `PATH`. Users need an `ate-env` CLI from a release after `v0.3.0` that includes
  `ate-env <id> attach` (or built from source). `docs/security/threat-model.md` records the
  child-environment token handoff under "Harbor integration" (interactive-attach plan, `AT-29` to
  `AT-32`, `AT-42`, and Harbor plan, `HB-5`).
- `ate-env-api --derived-templates-per-atespace=N` (default `0`, no limit) adds an opt-in soft
  quota on derived `ActorTemplate`s without `delete_time` per atespace, and
  `ate-env manifest --api-derived-templates-per-atespace=N` renders
  `--derived-templates-per-atespace=N` when positive (both reject negative values). When an
  atespace holds `N` or more counted templates, `CreateEnvironment`, `EnsureImageTemplate`, and
  `WarmImage` refuse to create a new derived template with `ResourceExhausted` (no
  `ate-env-start-failure` trailer), log the refusal, and increment
  `ate_env_api_template_quota_refused_total{atespace}`. Existing templates and failed-template
  recreates (`AE-5`) still succeed, and `CheckImagePull`'s ephemeral `pull-probe-<16 hex>`
  templates stay outside the quota. Each replica caches the paginated `ListActorTemplates` count
  for 10 s per atespace, coalesces concurrent cache misses per atespace, and raises the count for
  each new derived template it creates, so concurrent creates and other replicas can pass the limit
  within one window. The refusal message names `--template-gc-idle`, which ships in a later PR of
  the template GC plan (docs/plans/ate-env-api/template-gc.md, `TG-1` to `TG-7`, #44).
- `ate-env-api`: register the unlabeled Prometheus counter
  `ate_env_api_template_last_use_write_failed_total` (stays 0 while template GC is off), alongside
  internal template GC record storage (`envstore.TemplateStore`), epoch handling, adoption, orphan
  record sweeping (`Server.SweepTemplateRecords`), write-on-use, create-side `gc=deleting` and
  `gc=failed` mark handling, tracked direct-name checks, and the 10-minute record-check-to-create
  cap behind `Server.TemplateGCIdle`, `Server.TemplateGCFailedIdle`, and `Server.TemplateStore`.
  `cmd/ate-env-api` is unchanged; the `--template-gc-idle` CLI and manifest flags and the deleting
  sweep land in a follow-up PR (#44, `TG-9` to `TG-22`, `TG-44`, `TG-45`; `TG-16`, `TG-19`, and
  `TG-21` partial).

- `ate-env-api`: concurrent `ForkEnvironment` calls on the same `(atespace, source_id)` now
  coalesce their `SuspendLocal` / `CreateTag` pass into a single tag while keeping per-caller
  source and egress-policy reads, and fan out copy creation in parallel instead of failing with
  `Aborted` on Substrate's per-actor lease, preserving per-caller deadlines, per-call
  all-or-nothing undo, shared tag refcounting, and a per-source waiter cap
  (`Server.MaxForkWaitersPerSource` Go field, default 64, returning `ResourceExhausted` when full)
  (#69).
- `ate-env <id> attach [flags] [-- command...]` opens an interactive PTY session in an environment
  over `Process.Attach`. It requires a terminal on stdin (pointing scripts to `shell -i`) and a
  server whose `GetServerInfo` lists `pty`. Without `--`, it runs `bash` when available and falls
  back to `sh`. After `--`, it passes the argument list directly without shell joining. It reads
  the initial and `SIGWINCH` window sizes from stdin, copies only `TERM` (`xterm-256color` when
  unset or empty), and accepts `--timeout` (0 leaves the guest default, 1h) and `--cwd` alongside
  the per-environment `--api`, `--atespace`, auth, and TLS flags. It puts stdin in raw mode after
  `StartProcess` succeeds, restores the terminal on exit, error, or signal, exits with the
  process's exit code (reporting `timed_out` with `--timeout` on stderr), and on `SIGINT`,
  `SIGTERM`, or `SIGHUP` restores the terminal, sends `SIGNAL_HUP` (waiting at most 5s), and exits
  with 128 plus the signal number. On `Attach` failure it prints the process ID and error on stderr
  and exits 1, noting on a spent resume budget that the process can keep running until its timeout.
  `docs/security/threat-model.md` gains an "Interactive attach" section, and `golang.org/x/term`
  and `golang.org/x/sys` become direct dependencies in `go.mod` at their existing versions
  (interactive-attach plan, `AT-15` to `AT-28`, `AT-36`, `AT-37`, `AT-41`).
- `clients/go`: `Process.Attach`, `AttachOptions`, and `TerminalSize` drive an interactive process
  session until exit. `Attach` follows output from offset 0 with the same resume loop, 4-minute
  window, and 11-attempt budget as `Run`, splits stderr for processes without a TTY (a nil `Stdout`
  or `Stderr` discards that stream while advancing its offset), and stops without reopening on a
  write error. It opens `WriteProcessInput` lazily, rotates it with `CloseAndRecv` after the window,
  drops any open input stream on a resumable output failure, sends input at most once, and sends
  `close` at `io.EOF` (retrying a close-only message on resumable failures and disconnect drops
  within the 11-attempt budget, without resending data). It clamps `Resize` dimensions to 65535,
  cancels any in-flight `ResizeProcess` on a resumable output failure or reconnect, and resends the
  latest size after an output stream reopened following a resumable failure delivers its response
  headers or first message. It opens a Go-only `attach` span with `ate_env.output_resumes` when
  above zero (interactive-attach plan, `AT-1` to `AT-14`, `AT-35`, `AT-38` to `AT-40`).
- `ate-env manifest --api-port-capability-secret <name>` mounts key `keys.yaml` of that Secret into
  `ate-env-api` as a directory, so a key rotation reaches the pod, and passes
  `-port-capability-key-file`. It fails with `--insecure-no-auth`, and the pod starts once the
  Secret exists. `ate-env manifest port-capability-secret` prints a Secret with one new key
  (caller-auth plan part 3, `CA-75`).
- `MintPortCapability` returns a `v2` port capability for one environment port, bound to the
  caller's principal (`token:static`, `token:<name>`, `mtls:` or `oidc:`) and, for a `token:`
  principal, to the bearer token of the call. `time_to_live` is whole seconds from 60 to 604500, one
  hour by default. The policy check uses the request's atespace, and the call makes no control-plane
  call. With `-port-capability-key-file`, `GetServerInfo` lists `port_capability_mint`. The Go
  `Client.MintPortCapability` and Python `Client.mint_port_capability` call it (caller-auth plan
  part 3, `CA-60` to `CA-62`, `CA-67`, `CA-68`, `CA-72`, `CA-77`, `CA-78`).
- Python `Env.mint_port_capability(port, ttl=None)` mints a port capability for the handle's
  environment. The Go and Python mint calls record a `mint_port_capability` span with the
  environment id and, when set, the atespace, and no capability.
  `proto/testdata/client-parity/mint_port_capability.json` drives both clients (caller-auth plan
  part 3, `CA-73`).
- `ate-env manifest --auth-tokens-secret <name>` mounts key `tokens` of that Secret into
  `ate-env-api` as a directory, so an update reaches the pod, and passes `-auth-tokens-file`. It
  fails with `--insecure-no-auth` (docs/plans/caller-auth/authentication.md, CA-50).
- `ate-env-api -port-capability-key-file` accepts `v2` port capabilities at the port proxy. A `v2`
  capability carries a principal (`token:static`, `token:<name>`, `mtls:` or `oidc:`), is signed
  with the first key of the file and verified with each, and is authorized as that principal on each
  use while the server can still authenticate it. A token rotation, a removed key or an explicit
  empty `keys` list revokes it. `v1` capabilities still authenticate as `token:static`.
  `MintPortCapability` mints them (caller-auth plan part 3, `CA-63` to `CA-67`, `CA-69` to `CA-71`,
  `CA-78`).
- `benchmarking/swebench/run-in-cluster.sh`: add `BUILD_ONLY=1` (build and push the loader image
  without launching a Job) and `LOADER_IMAGE=<image>` (launch a Job from a prebuilt image without
  `KO_DOCKER_REPO` or `ko` on the client, and without `go` when `SKIP_REPORT=1`).
- `ate-env manifest template` takes `--snapshot-fidelity memory|rootfs` and
  `--golden-snapshot enabled|disabled`, and renders the template's
  `snapshotConfig.preferredFidelity` and `goldenSnapshotConfig.mode` from them. With `rootfs`, an
  environment boots again on the first call after a suspend, with the files of its root filesystem
  and without its processes or the files in `/tmp`; a fork does the same to its source and its
  copies. Use it for a workload that cannot take a memory checkpoint. With `rootfs`, each such boot
  gives the guest a new guest boot ID, so `Env.is_alive` (Python) and `Env.IsAlive` (Go) on an `Env`
  that probed the environment before the suspend answer false while it runs after the wake,
  `lost_sandbox_error` returns `SandboxLostError` with the reason `restarted`, and the Python fleet
  deletes the sandbox on recycle. The liveness check is unchanged: do not use it across a suspend of
  a `rootfs` environment. Without the flags the template is unchanged (#216).
- `clients/python`: `SandboxFleet.preflight_report()` and `AsyncSandboxFleet.preflight_report()` add
  opt-in worker pull-permission probes (`check_pull=True`, one representative image per unique
  repository scope and worker selector, capped at 4 in flight) and node image-cache disk headroom
  checks (`node_disk_budget_bytes`, `image_sizes` and `Task.metadata["image_bytes_compressed"]`,
  `unpack_factor=2.5`, `disk_headroom_fraction`, and `PlacementDomain.node_cache_bytes` when
  reported by the server). Disk headroom checks are not opt-in: with default arguments, reports for
  loaded digest-pinned derived images now include a `disk` or `disk:<domain>` check (`skipped` when
  no budget or server capacity is available), which callers comparing the full
  `PreflightReport.checks` list will observe. `MockBackendDriver` gains `fail_pull=False` for
  pull-check simulation (#286, issue #230).
- `EnvironmentService.CheckImagePull` RPC, Go client (`Client.CheckImagePull`), and Python client
  (`Client.check_image_pull`, `PullCheckStatus`, `PullCheckResult`) to verify worker-node registry
  pull access for a digest-pinned `rootfs_image` via a bounded ephemeral probe without starting a
  golden snapshot bake or leaving derived templates behind; and `PlacementDomain.node_cache_bytes`
  across the proto, Go/Python clients, `ImagePlacement.from_dict`, and `ate-env placement-domains`
  (both the JSON integer field and a `CACHE` table column) (#285, issue #230).
- `integrations/openhands`: add `AteEnvWorkspace.api_token_file` and `ClusterConfig.auth_token_file`
  backed by `ate_env_rl.resolve_auth_token_source`, with `SUBSTRATE_ENV_AUTH_TOKEN` and
  `SUBSTRATE_ENV_AUTH_TOKEN_FILE` fallback (opt out with `api_token=""` or
  `ClusterConfig(auth_token=SecretStr(""))`) and `CA-14` conflict checks against
  `SUBSTRATE_ENV_TLS_CLIENT_CERT`. HTTP requests (via a per-request `httpx` hook, `proxy_headers()`,
  `_wait_for_health`, and `alive`), shared gRPC clients (keyed by
  `(api_url, api_token, api_token_file, SUBSTRATE_ENV_TLS_*)`), and `renew_ws_capability()` /
  `resume()` reload atomically replaced token files without recreating the workspace or clients.
  Fleet handle adapters forward `auth_token_file` and `auth_token=""` and drop both handle auth
  defaults when callers pass either `api_token` or `api_token_file`, and `FleetConfig.to_ate_env()`
  preserves file-backed auth (`docs/plans/openhands/acceptance-criteria.md`, OH-37 to OH-42; Ref
  #226).
- `integrations/uni-agent`: route `AteEnvSandbox` with the default
  `auth_token_env="SUBSTRATE_ENV_AUTH_TOKEN"` through `ate_env_rl.resolve_auth_token_source()` so
  `SUBSTRATE_ENV_AUTH_TOKEN_FILE` works and reloads on atomic replace across `_client_for` (keyed by
  `(endpoint, token or "", token_file)`) and the detached Ray `_SandboxCoordinator` actor (receiving
  plain-`str` keyword-only `token_file`), while keeping custom `auth_token_env` values isolated from
  both default variables (`docs/plans/uni-agent/acceptance-criteria.md`, UA-16 to UA-18; Ref #226).
- `clients/python`: export `resolve_auth_token_source` and `AuthTokenSource` from `ate_env_rl` and
  `ate_env_rl.client` to back `Client` and downstream integrations with one bearer-token and
  token-file resolution path (thread-safe atomic-replace reload, redacted `repr`/`str`, and
  `deepcopy` returning `self`), and add `auth_token_file` support to `FleetConfig` (validated and
  normalized to `str` without disk I/O), `SandboxFleet` / `AsyncSandboxFleet`,
  `SubstrateBackendDriver` (eager validation when `client` is omitted), and all six sync and async
  `reap_by_label`, `reap_orphans`, and `verify_by_label` helpers
  (`docs/plans/caller-auth/acceptance-criteria.md`, CA-52 to CA-55; Ref #226).
- `examples/gpu-rl-eval`: two-episode GPU RL evaluation loops that run the unmodified RSI-bench
  `tasks/improve-pdhg` and MLE-bench images through `ate_env_rl` on a single-GPU `gvisor`
  `WorkerPool`, with a script that registers `ROOTFS` `ActorTemplate`s. It needs a Substrate build
  with the `ActorGPUs` preview gate (#272).
- `ate-env manifest` takes `--wake-no-capacity-grace` and renders `ate-env-api`'s
  `-wake-no-capacity-grace` from it. With it, a guest call to an environment that no worker has room
  for fails after the grace with `ResourceExhausted` and `ate-env-start-failure: no-capacity`.
  Before, the operator had to add the flag to the Deployment by hand. Use it on a pool where a full
  pool is a normal state, for example one actor per worker. Without the flag, or with `0`, the
  manifest is unchanged and the server waits the whole wake budget (#217).
- `integrations/uni-agent/scripts/resolve_images.sh` and `benchmarking/swebench/mirror-images.sh`
  now share `hack/util/crane-mirror.sh` to mint one `gcloud` OAuth token into a private temporary
  `DOCKER_CONFIG` for target Google registries (refreshed every `CRANE_TOKEN_TTL` seconds and on
  HTTP 401, stripping `gcloud` helpers to avoid concurrent `docker-credential-gcloud` races) and
  retry transient `crane` errors with exponential backoff (`CRANE_MAX_ATTEMPTS`,
  `CRANE_RETRY_BASE_SEC`). `resolve_images.sh` adds `MIRROR_SOURCE_PREFIX` (preserving original
  trimmed references as keys in `OUT_JSON`) and skip-if-present digest checks across
  multi-repository lists in `MODE=mirror`, deduplicates inputs in `proxy` and `mirror` modes while
  preserving order, writes `OUT_JSON` atomically in all modes, and checkpoints `OUT_JSON` every
  `CHECKPOINT_INTERVAL` resolved images and on `INT`/`TERM` in `mirror` and `proxy` modes (#260,
  issue #227).
- `integrations/openhands/hack/setup.sh`: single-command OpenHands setup helper that builds and
  pushes `integrations/openhands/layer` (with `--layer-repo`, defaulting to
  `linux/amd64,linux/arm64` and supporting single-arch `--platform linux/amd64` or `linux/arm64`) or
  reuses an existing digest-pinned image (`--layer-image`), reads the session key from
  `OH_SESSION_KEY` or `--session-key-file`, and registers (or prints with `--print-manifest`) the
  `oh-agent-server` base `ActorTemplate` via `ate-env manifest template` and `kubectl-ate`. Decision
  D-5 (no published layer image) is unchanged (`docs/plans/openhands/acceptance-criteria.md`, OH-32
  to OH-36; Ref #230).
- `clients/python`: fleet liveness checks, identity tracking, and lost-sandbox detection
  (`SandboxHandle.is_alive`, `SandboxHandle.is_alive_async`, `RuntimeGuestHook.is_alive` /
  `is_alive_async`, `SubstrateEnvClientRuntime.is_alive` / `is_alive_async`,
  `MockBackendDriver.lose`, `MockBackendDriver.replace`). `SandboxFleet.acquire` and
  `AsyncSandboxFleet.acquire` on Substrate probe once (10 s deadline) to record the sandbox's
  initial identity without waking suspended sandboxes, and successful guest calls run one coalesced
  fill probe until a probe answers `GUEST_PROBE_REACHABLE`. Failed guest calls hitting
  `SandboxUnavailableError` or `ProcessLostError` probe once via `lost_sandbox_error` and raise
  `SandboxLostError` from the first error when the sandbox is confirmed lost; after any automatic
  probe gets `UNIMPLEMENTED`, the runtime stops automatic probes while explicit `is_alive` calls
  still probe. Recycling a handle after `is_alive` / `is_alive_async` returns `False` deletes the
  sandbox instead of pooling it (sticky for the handle's lifetime). `classify_fault` maps
  `SandboxLostError(reason="crashed")` in `during_episode` to
  `(tier3_during_episode, sandbox_crash)` (extending `AC-26.2`), `format_fault_detail` emits
  allowlisted `reason=<reason>`, and the R2E-Gym adapter latches `SandboxLostError` of any reason
  (`docs/plans/fleet-sdk/acceptance-criteria.md`, FL-89 to FL-99;
  `docs/plans/ate-env-api/acceptance-criteria.md`, AE-33;
  `docs/plans/telemetry/acceptance-criteria.md`, AC-26.2; Ref #140).
- Harbor provider (`integrations/harbor`): `start` runs a best-effort 10 s liveness probe after
  readiness (outside `create_timeout_sec`) so `Env` records the sandbox's `uid` and guest boot ID.
  If that probe fails, the first later probe records the identity instead.
  `await AteEnvEnvironment.lost(timeout=10.0)` delegates to `lost_sandbox_error` without waking a
  suspended sandbox. It returns `SandboxLostError` (`reason`, `crash_reason`) when the sandbox is
  lost, and `None` when it is alive, on a transient probe failure, or before `start` and after
  `stop` (with no RPC). Permanent client errors (`UNIMPLEMENTED`, `UNAUTHENTICATED`,
  `PermissionDeniedError`, `FailedPreconditionError`, `InvalidArgumentError`, and other
  non-transient errors) raise `SandboxProtocolError`. Cancellation and invalid `timeout` values
  propagate unchanged. The provider's raised error classes and Harbor 0.26 `override_error_policy`
  names stay unchanged, and it never raises `SandboxLostError`
  (`docs/plans/harbor/acceptance-criteria.md`, HB-55 to HB-57; Ref #140).
- `ate-env-api` serves `ProbeEnvironment`, which reports whether the guest of an environment answers
  and returns an identity (the actor `uid` and a guest boot ID) without resuming a suspended
  environment (unless a suspend races between the state read and router delivery). The Go client
  adds `Client.Probe`, `Env.Probe`, and `Env.IsAlive`. The Python client adds `Client.probe`,
  `Env.probe`, `Env.is_alive`, `ProbeResult`, `GuestProbe`, `SandboxLostError`, and
  `lost_sandbox_error`. The guest boot ID needs a guest image built from this release; an older
  guest sends none and the identity is the actor `uid` alone
  (`docs/plans/ate-env-api/acceptance-criteria.md`, AE-23 to AE-29, AE-31, AE-32, and AE-33 partial:
  helper and five of six tests; `docs/plans/fleet-sdk/acceptance-criteria.md`, FL-88; Ref #140).
- `ate-env-api -auth-tokens-file`: one bearer token per caller in `<name>: <token>` lines, each
  authenticating as `token:<name>`, alone or next to `-auth-token-file` (whose token stays
  `token:static`). The file reloads on change and keeps the last good tokens on an error.
  `-authz-policy-file` accepts `token:<name>` members, the port proxy refuses to forward a named
  token, and port capabilities stay keyed with the static token
  (docs/plans/caller-auth/authentication.md, CA-44 to CA-49).
- `FleetConfig.time_to_live_s` (`clients/python`): sets an environment time to live (minimum 90 s,
  `ate_env_rl.config.MIN_TIME_TO_LIVE_S`, up to `ate_env_rl.config.MAX_TIME_TO_LIVE_S`) on every
  cold and warm create and renews owned environments (active, warm-pooled, and during `suspend`) in
  the background on a staggered `T / 3` schedule with jittered capped backoff retries and fleet-wide
  shared outage backoff. `preflight()`, `setup()`, `preflight_report()`, and the first create or
  warm require `GetServerInfo` to list `time_to_live`
  (`ate-env-api --environment-store=configmaps`), sharing one `GetServerInfo` RPC with
  `label_environments` when both are enabled. Adds the `ate_env_fleet_ttl_late_renewals_total` and
  `ate_env_fleet_ttl_lost_environments_total` Prometheus counters and the additive `"ttl"` object
  (`late_renewals`, `lost_held`, `lost_pooled`) in `RunReport.to_dict()`
  (docs/plans/fleet-sdk/time-to-live.md, FL-36 to FL-52, FL-63, #132).
- `swebench-loader convert-trace` and trajectory replayability improvements
  ([docs/plans/swebench-loader/acceptance-criteria.md](docs/plans/swebench-loader/acceptance-criteria.md),
  `SL-24` to `SL-28`, #170): preserve POSIX `argv` quoting (including single-element paths with
  spaces and empty args) and escape literal `{{` braces for `text/template` rendering; support
  `Step.Read` (`read: {path}`) over `FileReader` on Substrate backends (refused up front on
  `-backend agent-sandbox` and `render-plan`); add opt-in `-safe-replay-writes` (cleaning paths
  before `/tmp/` checks, preserving compound `/r2e_tests` commands with warnings, and reporting
  stats to stderr and `convert-stats.json`) and `-pace-start-to-start` (also available on
  `run -convert-trace`, refused by `render-plan`); and accept multi-shard inputs via repeatable
  `-in`, positional arguments, directories, or globs (checking literal paths first, deduplicating by
  cleaned absolute path, naming files on schema errors, and rejecting duplicate events across
  shards).
- `clients/python`: `ate-env-fleet` CLI (`reap`, `reap-orphans`, `verify`, `check`, `runs`, with
  `--deadline-s` and `SIGINT`/`SIGTERM` exits `130`/`143` with verify guidance) plus server setup
  and reap/verify documentation for fleet labeling and cross-process cleanup; `Client` also rejects
  control or non-ASCII characters in `SUBSTRATE_ENV_AUTH_TOKEN` with `ValueError` at construction,
  matching `auth_token_file` and `SUBSTRATE_ENV_AUTH_TOKEN_FILE`
  (`docs/plans/fleet-sdk/reap-by-label.md`, FL-75 to FL-77, FL-79, #137).
- Python SDK fault-tier Prometheus counters and OpenTelemetry span attributes
  (`ate_env_fleet_faults_total`, `ate_env_client_faults_total`,
  `ate_env.fault.{tier,category,detail}`): `Observer` registers lazy
  `ate_env_fleet_faults_total{strategy,backend,tier,category}`, and `ate_env_rl.telemetry.metrics`
  registers lazy `ate_env_client_faults_total{operation,tier,category}` across the 14 classified
  `ate_env_client.<op>` operations (`CLIENT_FAULT_OPERATIONS`), recording at most one increment per
  operation per failure. Failing `ate_env_fleet.{acquire,process}` and classified
  `ate_env_client.<op>` spans attach Python-only `ate_env.fault.tier`, `ate_env.fault.category`, and
  tier 1/3 structured-only `ate_env.fault.detail` (omitted on tier 2), with `before_episode` phase
  scopes (`fault_phase_scope`) propagated across `LoopRunner` via contextvars. Non-strict
  `exec(check=False)` results without raising, teardown and teardown verification, and expected
  `NotFoundError` liveness probes stay outside fault counting; `ate_env_rl.telemetry.metrics` also
  exports `CLIENT_FAULT_OPERATIONS`, `record_client_fault`, `fault_phase_scope`,
  `current_fault_phase`, and `ate_env_rl.telemetry.tracing` exports `set_fault_attributes`
  (docs/plans/telemetry/acceptance-criteria.md, AC-25, AC-27, #141, #181).
- Python client: `Env.shell()`, `Process.wait()` (and `Process.kill()` through it) and the argv path
  of `SubstrateEnvClientRuntime.exec_async` (so `SandboxHandle.exec` with a list) reopen a broken
  `StreamProcessOutput` from the bytes received per stream, as the Go client does: the same retried
  codes, budget of 11 attempts in a row without a message, 50 ms to 2 s jittered backoff and
  4-minute window that ends a stream only once its response headers arrived. Until `ate-env-api`
  sends response headers on open, a silent command or `wait()` has no window and fails after 11
  route timeouts (55 minutes by default). A `SandboxStartError` and a closed client are not retried,
  `asyncio.CancelledError` always propagates, `exec_async` keeps its outer `timeout_s + 5` deadline,
  and `StartProcess` is still sent once. The `kill()` that `exec_async` sends when that deadline
  fires now waits at most 30 s, resumes included, then logs a warning and still returns
  `timed_out=True`. A reopen wakes a suspended environment, so a call without a deadline can wait up
  to 11 wake budgets. A guest `NOT_FOUND` for the process raises the new `ProcessLostError`, a
  retryable `InfrastructureError` and `NotFoundError`, where `shell()` and `wait()` raised
  `NotFoundError` and `SandboxHandle.exec` the non-retryable `CommandStartError`. `classify_fault`
  thus puts a lost process during an episode in `tier3_during_episode`, `other` (an infrastructure
  fault in `ate_env.fault.tier` and the fault counters) where it was `tier2_policy`, `nonzero_exit`.
  A client closed during the call now raises its `CANCELLED` `RpcError` where it raised
  `asyncio.CancelledError`. The `shell` span, or the handle's `exec` span, adds
  `ate_env.output_resumes`. `Process.output()` is unchanged (RS-18 to RS-27, RS-29, RS-38, RS-40 to
  RS-42, RS-45, Ref #44).
- Go client: `Env.Run` (streamed, and the output read of `ShellRequest.Poll`) and `Process.Wait`
  (and `Process.Kill` through it) reopen a broken `StreamProcessOutput` from the bytes received per
  stream, so the router's route timeout, a suspend and resume or an `ate-env-api` restart no longer
  fail the call while the stream delivers output or response headers. They retry `Unavailable`,
  `DeadlineExceeded`, `Internal`, `Aborted`, `Canceled`, `Unknown` and a follow stream without an
  exit message, at most 11 attempts in a row without a message with a 50 ms to 2 s jittered backoff,
  and end each follow stream themselves 4 minutes after the open, once its response headers have
  arrived. Until `ate-env-api` sends response headers on open, a stream with no output receives no
  headers and has no 4-minute window, so a silent command or `Process.Wait` fails after 11 route
  timeouts (55 minutes by default); `ShellRequest.Poll` has no such limit. A `StartError`, a closed
  `Client` and the caller's cancel or deadline are not retried, and `StartProcess` is still sent
  once. A reopen wakes a suspended environment, so a caller without a deadline can wait up to 11
  wake budgets. A guest `NotFound` for the process returns the new `*ProcessLostError`, which
  matches `ErrNotFound` and is `Retryable`. The exec span adds `ate_env.output_resumes`.
  `Process.Wait`, and `Process.Kill` during its wait, now return `ctx.Err()` when the caller's
  context ends, as `Run` does, where they returned the mapped `Canceled` or `DeadlineExceeded`
  status error. The `SignalProcess` call of `Process.Kill` still returns the mapped status error.
  `Process.Output` is unchanged (RS-3 to RS-17, RS-28, RS-38, RS-39, Ref #44).
- `bench prewarm -auth-token-file` sends the trimmed content of a token file as the bearer token of
  its client and reads it again when the file changes. `SUBSTRATE_ENV_AUTH_TOKEN_FILE` is its
  default (so a stale variable naming a missing or invalid file now stops `bench prewarm` at start),
  an explicit `-token` or `-auth-token-file` wins over it, and both flags together are an error
  (CA-15, #193).
- `bench measure -ate-endpoint` and `bench reap -ate-endpoint` take `-ateapi-ca-file`,
  `-ateapi-server-name` (default `api.ate-system.svc`) and `-ateapi-skip-verify` (default `true`),
  the flags of `swebench-loader run -access direct`. With `-ateapi-ca-file` they verify the control
  plane's certificate for `-ateapi-server-name` and re-read the bundle when it changes. A bad
  bundle, `-ateapi-skip-verify=true` next to it, or any of the three flags without `-ate-endpoint`
  fails before the dial. Without the bundle they skip verification as before, and
  `-ateapi-skip-verify=false` verifies against the system roots for the host of `-ate-endpoint`.
  When verification is on, `bench measure` prints `ListActors` errors to stderr and continues with
  pod-count values while `bench reap` exits `1` (SL-29, SL-30).
- `bench prewarm -tls-ca-file` and `-tls-server-name` set the trust bundle and the expected server
  name of its client for an `https://` `-endpoint`, as in `swebench-loader`. Either flag with a
  plaintext `-endpoint` is an error that names `https://` (CA-12, #187).
- Python SDK fault tiers and `infra_fault_rate` reporting (`ate_env_rl.faults`,
  `RunReport.fault_classification`, `ObservabilityConfig.target_rate`): `RunReport.to_dict()` adds
  `fault_classification` with the three fault tiers (`tier1_before_episode`, `tier2_policy`,
  `tier3_during_episode`), the thirteen Go benchmark `(tier, category)` pairs, structured-only
  `example_err` on tier 1 and tier 3 (omitted on tier 2), half-away-from-zero 6-decimal
  `infra_fault_rate`, validated `target_rate` (default `0.02`, finite `(0.0, 1.0]`), strict `<`
  `meets_target`, `null` for `infra_fault_rate` and `meets_target` on empty runs, and a fault-tier
  line in `RunReport.summary()`. `classify_fault(exc, phase)` classifies failures strictly by phase
  (`before_episode` or `during_episode`) and typed exception / `__cause__` without reading
  `str(exc)` (docs/plans/telemetry/acceptance-criteria.md, AC-23, AC-24, AC-26, #141).
- E2B classes (`integrations/e2b`): map `create(timeout=...)`, `connect(timeout=...)`,
  `set_timeout(...)`, `pause()`, and `get_info()` / `list()` (`started_at`, `end_at`) onto
  `ate-env-api`'s environment time to live (`time_to_live` feature,
  `-environment-store=configmaps`), with no default deadline. On a server without `time_to_live`,
  `timeout` and `set_timeout` emit `TimeoutNotEnforcedWarning` at the caller line before any RPC;
  invalid `timeout` values raise `InvalidArgumentException` before any RPC on every server. Changes
  for existing programs: `set_timeout` is now mapped instead of raising `SandboxException`,
  `get_info()` / `list()` now report `end_at` from `expire_time` (or `datetime.max` in UTC when
  there is no deadline) and `started_at` from `create_time` instead of the Unix epoch, and `pause()`
  makes one extra `SetEnvironmentTimeToLive(0)` call on a server with `time_to_live` (plus
  `GetServerInfo` once per process and endpoint) (docs/plans/e2b-runtime-support, E2B-31, E2B-51 to
  E2B-64, E2B-83, EM-16, #75, #185).
- `ate-env manifest --api-client-ca=podidentity` passes the podidentity ClusterTrustBundle to
  `ate-env-api -tls-client-ca-file`, so caller pods authenticate with their pod identity
  certificates, and `--api-oidc-config-file` deploys OIDC providers: the manifest checks the file as
  `ate-env-api` does at start, fetches no discovery document, renders ConfigMap
  `ate-env-api-oidc-config`, passes `-oidc-config-file`, and puts the file's SHA-256 in a pod
  annotation, so a changed file restarts the pods. A provider whose `discoveryTokenFile` is
  `/var/run/secrets/ate-env-oidc/token` also gets a projected ServiceAccount token,
  `kube-root-ca.crt`, and a ClusterRoleBinding of `system:service-account-issuer-discovery`. Both
  flags need `--api-authz-policy-file` and refuse `--insecure-no-auth`. `--api-client-ca` needs
  `--api-tls` podcert or secret, and `--api-oidc-config-file` with `--network-policy` requires
  `--network-policy-kube-api` for cluster issuers and `--network-policy-oidc-issuer` for external
  issuers (docs/plans/caller-auth/authentication.md, CA-17, CA-34, #387).
- `clients/python`: opt-in `FleetConfig.label_environments` and `owner`, `SandboxFleet` and
  `AsyncSandboxFleet` `run_id` and `owner` properties, `reap_by_label`, `reap_orphans`, and
  `verify_by_label` (sync and async) with `ReapReport`, and `timeout` on `Client.server_info`,
  `Client.list_environments`, and `Client.delete` (`docs/plans/fleet-sdk/reap-by-label.md`, #137).
- `ate-env manifest --api-authz-policy-file` deploys `ate-env-api` with a per-caller authorization
  policy. It reads a local YAML or JSON file, validates it as `ate-env-api` does at start (`CA-7`),
  fails with no output when invalid or larger than a ConfigMap holds (1 MiB), renders it into
  ConfigMap `ate-env-api-authz-policy`, mounts it read-only as a directory without `subPath`, and
  passes `-authz-policy-file`. It adds no pod annotation, so `ate-env-api` reloads kubelet updates
  to the ConfigMap without a pod restart. A file larger than about 256 KiB needs
  `kubectl apply --server-side`. When binding atespaces other than `ate-env`, widen
  `--list-environments-atespaces` and `--port-proxy-atespaces` too. Without the flag the manifest is
  unchanged (docs/plans/caller-auth/authorization.md, CA-18).
- Bearer token files with reload for the clients of `ate-env-api`: Go `ClientOptions.AuthTokenFile`,
  Python `Client(..., auth_token_file=...)`, and `SUBSTRATE_ENV_AUTH_TOKEN_FILE` (read by Python
  `Client`, `FleetConfig`, Harbor, and the `ate-env` CLI's `--auth-token-file` default; NeMo Gym and
  E2B read it on gRPC only and send no `X-Env-Authorization` on port-proxy requests; OpenHands,
  `uni-agent`, `swebench-loader`, `run_fleet_bench.py`, and `examples/mcp` do not read it). Each
  reads the trimmed token at construction and reloads it when the file's stat changes (for example a
  kubelet-projected ServiceAccount token); writers must replace the file atomically rather than
  truncating in place, and tokens containing control or non-ASCII characters are rejected. The
  `ate-env` CLI now also trims surrounding whitespace from `SUBSTRATE_ENV_AUTH_TOKEN`. Explicit
  arguments override both `SUBSTRATE_ENV_AUTH_TOKEN` and `SUBSTRATE_ENV_AUTH_TOKEN_FILE`. Setting a
  token alongside a token file, or setting both environment variables with neither argument, fails
  at construction (docs/plans/caller-auth, CA-15).
- `ate-env manifest` takes `--router-pool-size` and `--reactive-wake` and renders `ate-env-api`'s
  `-router-pool-size` and `-reactive-wake` from them. A deployment from the manifest can now pool
  its router connections and skip the wake probe on environments cached as awake, with no edit of
  the Deployment. Without the two flags the manifest is unchanged, leaving the server's defaults
  (`-router-pool-size=4`, `-reactive-wake=false`; Ref #142). With `--api-replicas` above 1, read
  the limits of `-reactive-wake` for an environment that another replica suspends or recreates
  (docs/security/threat-model.md).
- OpenHands: `AteEnvWorkspace` reaches the port proxy over TLS for an `https://` `api_url` or
  `proxy_url`, with the `SUBSTRATE_ENV_TLS_*` variables. Without the variables, the health wait,
  `alive` and the SDK's REST client verify against Python's default system roots instead of the
  `certifi` bundle. Bad TLS settings fail before the create, and a TLS handshake that a retry cannot
  fix stops the health wait at once. The SDK's event WebSocket keeps Python's default TLS context
  (docs/plans/openhands, OH-22 to OH-27).
- `ate_env_rl.tls_context_from_env(endpoint)` returns an `ssl.SSLContext` from the
  `SUBSTRATE_ENV_TLS_*` variables, with the checks and errors of `Client`, for HTTP and WebSocket
  clients of the port proxy, or `None` for a plaintext endpoint. With
  `SUBSTRATE_ENV_TLS_SERVER_NAME`, the context sends and verifies that name on each connection, so
  httpx, websockets and aiohttp need only the context (docs/plans/caller-auth, CA-42).
- `ate-env-api -oidc-config-file` turns on the OIDC authenticator, with providers in Substrate's
  `jwtProviders` format read once at start. A bearer token that is not the static token is verified
  as an RS256 or ES256 JWT of a provider (issuer, audience, `exp`, `nbf` and `iat` with 60 s of
  skew, non-empty `sub`) against the keys of the issuer's discovery `jwks_uri`, and authenticates
  gRPC, MCP and the port proxy as `oidc:<provider>:<sub>`. Keys refresh hourly and on an unknown
  `kid` at most once per minute, and the last keys serve for 24 hours while refreshes fail. The port
  proxy answers 401 when an `Authorization` it would forward is a JWT whose `iss` and `aud` match a
  provider. The server does not start with the flag without `-authz-policy-file`
  (docs/plans/caller-auth, CA-6, CA-13, CA-23 to CA-27, CA-33, CA-35).
- `ate-env-api -tls-client-ca-file` turns on the mTLS authenticator: the TLS listener requests a
  client certificate, a client may send none, and one that does not chain to the bundle fails the
  handshake. A certificate with exactly one valid `spiffe://` URI SAN (standard SPIFFE trust domain
  and non-empty path, at most 2,048 bytes, no port, user info, query or fragment) authenticates
  gRPC, MCP and the port proxy as `mtls:<that URI>`. A request with a certificate and an API
  credential is refused, and on the port proxy its `Authorization` reaches the daemon. The bundle
  reloads on change for new and resumed handshakes, keeping the last good bundle if a file does not
  parse completely; open connections keep their principal until they close, with no CRL or OCSP
  check. The server does not start with the flag without `-authz-policy-file`, and the flag needs
  `-tls-cert-file` (docs/plans/caller-auth, CA-5, CA-14, CA-32).
- `ate-env-api -authz-policy-file` binds principals (`token:static`, `anonymous`,
  `mtls:<SPIFFE ID>`, `oidc:<provider>:<sub>`, with a `*` prefix form for `mtls:` and `oidc:`) to
  atespaces. With it, each gRPC call, MCP request and port-proxy request (header, path and hostname
  forms, with port capabilities authorized as `token:static` on each use and `anonymous` when no
  authenticator is set) needs a binding of its principal and the atespace it acts in, else
  `PermissionDenied` or 403 before `-port-proxy-atespaces`, `-list-environments-atespaces`, any
  control-plane call, wake or router dial. `GetServerInfo` and `ListPlacementDomains` without a
  template or atespace need a principal that one binding names. An atespace, guest `x-env-id`, or
  MCP `id` or `atespace` (also after `%2F` unescaping) that is not a DNS label gets
  `InvalidArgument` or 400 before the policy lookup. A gRPC method missing from the check's table is
  denied. The file reloads on change: open gRPC streams and port-proxy WebSockets stay open until
  they end, and a change that fails to validate keeps the last valid policy. Without the file
  nothing changes. `GET /healthz` needs no credential (docs/plans/caller-auth, CA-7 to CA-11, CA-20,
  CA-28 to CA-31, CA-36, CA-38 to CA-40; replaces CA-41).
- `ate_env_e2b` works against an `ate-env-api` that serves TLS. For an `https://`
  `SUBSTRATE_ENV_API`, its gRPC channel and its own envd requests (`/health`, `/init`, the root
  check) read `SUBSTRATE_ENV_TLS_CA_FILE`, `SUBSTRATE_ENV_TLS_SERVER_NAME` and
  `SUBSTRATE_ENV_TLS_CLIENT_CERT`, as does an `https://` `sandbox_url`. One of them with a plaintext
  endpoint or `sandbox_url`, or `SUBSTRATE_ENV_TLS_CLIENT_CERT` with `SUBSTRATE_ENV_AUTH_TOKEN`
  (`CA-14`), raises `InvalidArgumentException` and creates nothing. Without them, its own envd
  requests verify against Python's default store (system roots) instead of the `certifi` bundle. A
  server certificate failure on an envd request raises `SandboxException` at once, while a refused
  client certificate can fail either at once or at the deadline (`TimeoutException`, naming the TLS
  variables on an `https://` URL after a transport error). The SDK's data plane reads none of them
  and gets no access from a client certificate: it needs the CA in the system store (system roots
  plus the CA in `SSL_CERT_FILE` on Linux), the caller token, and a URL host on the certificate
  (docs/plans/e2b-runtime-support, E2B-84 to E2B-86).
- With `--enable-tracing`, the server span of each authenticated gRPC call carries the caller's
  principal as `enduser.id`: `token:static`, `mtls:<SPIFFE ID>` or `anonymous` (CA-37).
- `Environment.crash_reason` (`proto/ateenv/v1alpha/env.proto`, field 10): `GetEnvironment` and
  `ListEnvironments` return the control plane's `status.crash.message` when the environment is
  `CRASHED`, and an empty string in all other states. Both the Go client (`GetCrashReason()`) and
  Python client (`EnvironmentInfo.crash_reason`) expose it, and `ate-env get` displays the crash
  reason in human-readable output (with control characters escaped) when crashed and includes
  `crash_reason` in `--json` output (docs/plans/ate-env-api/acceptance-criteria.md, AE-20 to AE-22,
  #138).
- Environment labels and `label_selector` behind `--environment-store=configmaps`:
  `CreateEnvironmentRequest.labels` attaches up to 32 immutable labels (1–63 byte printable ASCII
  keys, <= 256 byte valid UTF-8 values), returned on `Environment.labels` by `CreateEnvironment`,
  `GetEnvironment`, `ListEnvironments`, and `SetEnvironmentTimeToLive` (and preserved across
  deadline updates). `ListEnvironmentsRequest.label_selector` filters by exact key/value match in
  ascending environment ID order with ID-based `page_token` / `next_page_token`, skips missing or
  UID-mismatched orphans, and applies `statuses` afterwards. `GetServerInfo` lists `labels`
  alongside `time_to_live` when the store is on; without it, setting `labels` or `label_selector`
  fails with `FailedPrecondition`. Includes Go client (`Labels`, `LabelSelector`) and Python client
  (`labels`, `label_selector`, `EnvironmentInfo.labels`) support
  (docs/plans/ate-env-api/environment-metadata.md, EM-1, EM-3, EM-4, EM-5, EM-8, #29).
- E2B classes (`integrations/e2b`): `create(metadata=...)`, `get_info` `metadata`, and
  `Sandbox.list` / `AsyncSandbox.list` (re-exporting `SandboxQuery`, `SandboxPaginator` and
  `AsyncSandboxPaginator` from `ate_env_e2b`). `metadata` stores up to 31 caller labels (1 to 63
  byte printable ASCII keys, <= 256 byte valid UTF-8 values, never truncated), reserves the
  `ate-env.dev/e2b-` prefix (stripped on reads) and requires a server advertising the `labels`
  feature. `list` returns paginators built on public SDK names, filters by
  `SandboxQuery(metadata=..., state=...)`, excludes `CRASHED` and `DELETING`, supports `limit` and
  `next_token`, works without `labels` when unfiltered by metadata, and refuses `order`,
  `SandboxQuery.started_after` and `SandboxQuery.template`. Also enables `--environment-metadata` on
  the Kind E2E deployment (docs/plans/e2b-runtime-support, E2B-32, E2B-66 to E2B-82, #29).
- `ate-env manifest --network-policy` adds a NetworkPolicy, `ate-env-api`, that admits only the
  flows its flags turn on: the API port from any source, or with
  `--network-policy-ingress-namespaces` from the non-worker pods of those namespaces;
  `--metrics-port` from any source; egress to `ate-api-server` on 443, the router's `https` and
  `connect-tls` ports, DNS on port 53, the Kubernetes API addresses of `--network-policy-kube-api`
  (required with `--environment-metadata` or a cluster-issuer OIDC provider), external OIDC issuer
  addresses of `--network-policy-oidc-issuer` (required with an external OIDC provider, #387), and
  the `--otlp-endpoint` port with `--enable-tracing`. It fails with `--api-router-tls=false` and
  with an `--otlp-endpoint` that names no port or that the trace exporter would ignore. Off by
  default, and effective only where the network plugin enforces NetworkPolicy
  (docs/plans/manifest-hardening, MH-6 to MH-12, MH-15).
- Python fleet: `LookaheadWarmer(fleet, egress_policy=P)` sizes only the image pools of `P` and
  counts only the acquires of those pools. With `egress_policy=None` or omitted it sizes and counts
  the pools of `FleetConfig.egress_policy` when the fleet has one, or of tasks without a policy
  otherwise. A trainer with several policies runs at most one warmer for each policy key
  (docs/plans/fleet-sdk/egress-policy.md, FL-33).
- TLS options for the clients of `ate-env-api` (CA-12): Go `ClientOptions.TLSConfig`; the Python
  variables `SUBSTRATE_ENV_TLS_CA_FILE`, `SUBSTRATE_ENV_TLS_SERVER_NAME` and
  `SUBSTRATE_ENV_TLS_CLIENT_CERT`; the CLI's `--tls-ca-file`, `--tls-server-name` and
  `--tls-client-cert`, with those variables as defaults; `swebench-loader -tls-ca-file` and
  `-tls-server-name`. Each sets the roots, the expected server name or the client certificate of an
  `https://` endpoint, and is an error with a plaintext one.
- `ate-env manifest --default-egress-policy-file` deploys `ate-env-api` with a default egress
  policy. It reads a local file, checks it as `ate-env-api` does at start, and renders it into a
  ConfigMap that the Deployment mounts read-only and passes as `--default-egress-policy-file`. A pod
  annotation carries a hash of the file, so applying a changed file restarts the Deployment. A file
  that the server would refuse, or one larger than a ConfigMap holds (1 MiB), fails the command and
  prints no manifest. A file larger than about 256 KiB needs `kubectl apply --server-side`, because
  client-side apply copies the ConfigMap into an annotation limited to 256 KiB. Without the flag the
  manifest is unchanged (docs/plans/egress-policy/default-policy.md).
- `ate-env-api -tls-cert-file` and `-tls-key-file` serve gRPC, MCP, the port proxy and `/healthz`
  over TLS 1.2 or later on the one listener. Each handshake checks the files, so a rotation needs no
  restart, and a change that does not load keeps the last good certificate. The key file can be the
  cert file. Plaintext stays the default. On a non-loopback address the server now also warns when
  it serves plaintext. `-insecure-plaintext` and `-insecure-no-auth` silence the two warnings.
  `-insecure-plaintext` is an error with `-tls-cert-file`, and `-insecure-no-auth` with
  `-auth-token-file`. `ate-env manifest` and the CLI do not use TLS yet. The Go client uses it with
  transport credentials in `ClientOptions.DialOptions`, and the Python client with `credentials`
  (docs/plans/caller-auth, CA-1, CA-2).
- `ate-env-api` closes a connection that does not finish the TLS handshake, or send the headers of
  an HTTP/1.1 request, within 10 s, in TLS and in plaintext. Streams have no time limit after their
  headers (CA-1).
- `ate-env manifest --api-tls` picks the serving certificate of `ate-env-api`. `podcert` projects a
  servicedns PodCertificate (it needs `--api-router-tls`), and `secret` mounts the
  `kubernetes.io/tls` Secret of `--api-tls-secret`. Both mount it read-only, pass `-tls-cert-file`
  and `-tls-key-file`, and switch the readiness probe to HTTPS. `off` serves plaintext. The default
  is `podcert` (see Changed) (docs/plans/caller-auth, CA-16).
- Harbor provider: `--ek dynamic_network_policy=true` declares Harbor's `dynamic_network_policy`, so
  the network policy can change between the agent and verifier phases of one environment. `start`
  then needs a server that lists `egress_policy_wait`. Each change writes the mapped policy with
  `set_egress_policy(..., wait=True)` and checks the added hostnames with `check_egress`, both under
  `network_policy_timeout_sec` (default 30). A change that removes a host, or follows another within
  about 15 seconds, takes about 15 seconds. Connections opened before a change stay open. After a
  failed change, `exec` and the uploads fail with its error until a later change succeeds, so a
  verifier after a failed change back to the baseline gets no reward. A `public` phase on a
  `no-network` or `allowlist` baseline needs `public_policy=allow-all` (docs/plans/harbor, HB-41 to
  HB-46).
- `GetEnvironmentEgressPolicy` returns `matches_server_default`: true when the environment's policy
  allows what the server's default egress policy allows now. The two are compared as sets of
  protocol, hostname and port, after the port defaults, so the split of hostnames into rules and the
  order do not count. It compares rules and does not record where the policy came from: it is true
  for a policy a caller set with the same rules, and false for an environment created under a
  default that the operator changed since. False on a server with no default. The Go and Python
  clients do not return it yet (docs/plans/egress-policy/default-policy.md).
- Python fleet: `FleetConfig.egress_policy` is the egress policy of every task without its own
  `Task.egress_policy`, on `SandboxFleet` and `AsyncSandboxFleet`. Such a task is created with it
  and claims from and recycles to its pools, `plan()` and the strategies count it there, and the
  pool calls without `egress_policy=` act on those pools. It overrides the server's default policy,
  and a task's own policy overrides it. The config keeps the policy's canonical form. It also takes
  a dict in the protobuf JSON of an `EgressPolicy` (the format of `--default-egress-policy-file`),
  and `to_dict()` writes the policy in that format, so the config round-trips through JSON. Any
  other value, or a rule with two protocols, raises `ValidationError`. Unset, nothing changes
  (docs/plans/fleet-sdk/egress-policy.md, FL-27, FL-31, FL-35).
- Python fleet: warm pools per egress policy. The Substrate driver keys its pools by template, image
  and policy key, and a warm create sends the policy. `plan()` has one `PlanEntry` per image and
  policy key, with a new `egress_policy` field, and `setup()` warms each with its policy.
  `warm_images`, `warm_image`, `set_pool_replicas`, `unwarm_image`, `pool_size` and `acquired_count`
  take `egress_policy=`, and `FleetPlan.for_image` takes it too. Without it they act on the pool of
  tasks without a policy. A claim takes only from the pool of its task's policy, a recycle returns
  the sandbox to that pool, and `wait_pools_ready` waits for each pool of an image. `plan().entries`
  can hold an image once per policy. After `SandboxHandle.set_egress_policy`, a recycle deletes the
  sandbox. The `sliding` and `pipelined` strategies warm each window's pools per policy, sized
  together and in parallel (up to `warm_parallelism` pools at once), through `warm_images`. Each
  different policy is a pool with at least one replica, which `max_concurrent` does not limit. Four
  changes of current behavior are under Changed. `BackendDriver.warm_pool`, `resize_pool`,
  `unwarm_pool` and `pool_size` take an `egress_policy` keyword, which the fleet passes only for a
  pool with a policy (docs/plans/fleet-sdk/egress-policy.md, FL-22 to FL-29, FL-34, FL-35).
- Python fleet: `Task.egress_policy` is sent as the `egress_policy` of the task's create, on
  `SandboxFleet` and `AsyncSandboxFleet`. A rule with more than one protocol raises `ValueError` at
  acquire, before the task's create. Tasks without a policy create as before
  (docs/plans/fleet-sdk/egress-policy.md, FL-20, FL-21).
- Go client: `ClientOptions.MetricsRegisterer` also registers the Python client's
  `ate_env_client_ttfi_seconds`, `ate_env_client_grade_seconds`, `ate_env_client_read_file_seconds`
  and `ate_env_client_write_file_seconds` (`{status,source}`, `source="direct"`), and the
  `ate_env_client_<op>_{max,min}_seconds` gauges of every client histogram. The first command of an
  `Env` from `Create` or `Fork` records `ttfi` from that call. `ShellRequest.Phase` `"grade"` makes
  `Run` record `grade`. `ReadFile` records `read_file` when the reader ends, `WriteFile` and
  `WriteFileAt` record `write_file`. `metric_families.json` lists the gauges, and both clients'
  parity tests check them (#109).
- Python SDK: `SandboxHandle.set_egress_policy(policy, wait=, timeout=)` and `get_egress_policy()`,
  with `_async` forms, store and read the egress policy of the handle's environment through its
  runtime (`Env.set_egress_policy`, `Env.egress_policy`). The set returns an `EgressPolicyUpdate`
  and the get the stored policy, both with the port defaults, and both raise the client's errors.
  `SandboxHandle.check_egress(hostnames, timeout=)` and `check_egress_async` call
  `Env.check_egress`. The mock runtime raises `NotImplementedError`
  (docs/plans/fleet-sdk/egress-policy.md, FL-30, and docs/plans/egress-policy/enforcement.md,
  EG-46).
- `SetEnvironmentEgressPolicy` accepts `wait_for_enforcement`. The call then returns once the access
  the change removes is enforced: each removed hostname answers NXDOMAIN inside the environment, and
  the egress gateway's policy cache has expired, `max(TTL + 5s, 7s)` after the write (15 seconds
  with the default TTL). A change that removes nothing returns after the write. The probes do not
  wake a suspended environment. The wait ends with `DeadlineExceeded` at 60 seconds or 1 second
  before the caller's deadline, and with `FailedPrecondition` on a guest without `NetworkService`.
  The policy stays written in both cases. Connections opened before the change stay open. The
  response reports the probed hostnames and the time waited. `GetServerInfo` lists the feature
  `egress_policy_wait`. `ate-env-api --egress-policy-cache-ttl` (default 10s) sets the gateway's
  TTL, and `ate-env manifest --egress-policy-cache-ttl` renders it
  (docs/plans/egress-policy/enforcement.md, EG-35 to EG-43, EG-49, EG-50).
- `ate-env-api --default-egress-policy-file` names a file with one egress policy, as the protobuf
  JSON of an `EgressPolicy`. `CreateEnvironment` without `egress_policy` then writes that policy
  before the environment's first wake, so callers that never build the create request (the Python
  fleet, its warm pools, the grading environment of the R2E-Gym adapter) get network with no client
  change. A request's `egress_policy` replaces the default, also one with no rules. `GetServerInfo`
  lists the feature `default_egress_policy`. The server reads the file once at start, and a file
  that is missing or not valid ends the process. `WarmImage` probes do not get the default. A
  `ForkEnvironment` copy gets the rules of its source, thus the default's when its source got them.
  Without the flag nothing changes (docs/plans/egress-policy/default-policy.md).
- E2B classes: `allow_internet_access` and `network` of `create` set the environment's egress
  policy. `allow_internet_access=False` denies all egress. A `network` that denies `ALL_TRAFFIC` and
  allows hostnames allows HTTP on port 80 and TLS on port 443 (passthrough on the SNI) to them. A
  create with neither argument gets the server's default policy, where E2B allows the internet.
  `allow_internet_access=True` needs a server default. On a server without one,
  `SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all` allows ports 80 and 443 to every host for both;
  unset, the first gets no egress and the second is refused. IP addresses, CIDR blocks, deny entries
  other than `ALL_TRAFFIC` and the other `network` keys stay refused (see
  `integrations/e2b/README.md`, E2B-38 to E2B-45).
- E2B classes: `update_network` replaces the environment's egress policy, in the instance form and
  the class form of `Sandbox` and `AsyncSandbox`. Its dict maps as the arguments of `create` do,
  with `allow_internet_access` as a key. It calls `SetEnvironmentEgressPolicy` with
  `wait_for_enforcement` and returns once the change is enforced, so it needs a server that lists
  `egress_policy_wait`. `request_timeout` (60 s by default) is the deadline of the wait; a wait that
  ends first raises `TimeoutException` with the server's message, and the policy is written only
  when that message says so. An allow-all update (`{}`, empty lists, or
  `allow_internet_access=True`) needs `SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all` on a server
  without a default. An explicit `*` in `allow_out` needs no setting. It does not wake a paused
  sandbox, and open connections stay open (`integrations/e2b/README.md`, E2B-46 to E2B-50).
- Harbor provider: `network_mode` `no-network` and `allowlist` run on ate-env. `start` writes the
  policy on the create: `no-network` denies all egress, and `allowlist` allows TLS on port 443
  (passthrough on the SNI) and HTTP on port 80 to the allowed hostnames, exact or `*.<name>`. Harbor
  refuses IP and CIDR entries. A hostname env-rl refuses fails `start` before the image build. Both
  modes need a server that lists the feature `egress_policy`. A separate verifier environment gets
  its own policy. `public` changed (see Changed). The policy does not change after start, so Harbor
  refuses a task whose phases need different policies in one environment (see `docs/plans/harbor`,
  HB-31 to HB-36 and HB-40).
- `ate-env-guest` serves `NetworkService.ResolveHosts`: A and AAAA lookups sent straight to the
  nameservers of the environment's `/etc/resolv.conf`, without `/etc/hosts` or a cache, so the
  answer is the one the sandbox's DNS relay gives now. It tells NXDOMAIN from an empty answer and
  from a failure, and asks again over TCP after a truncated UDP reply. The wait for an egress policy
  change builds on it (docs/plans/egress-policy/enforcement.md).
- `ate-env-api -ateapi-ca-file` verifies the control plane's TLS certificate against a PEM trust
  bundle (the servicedns bundle), for `-ateapi-server-name` (default `api.ate-system.svc`). It
  re-reads the file when its size or modification time changes, and new connections use it.
  `ate-env manifest` passes it with router TLS on (the default), so a deployment it generates no
  longer skips verification. Without the flag, `-skip-verify` decides as before, and the server logs
  a warning when it skips verification. `-skip-verify=true` set next to `-ateapi-ca-file` fails at
  startup.
- `ate-env-reporter` takes `-ateapi-ca-file` and `-ateapi-server-name` and verifies the control
  plane's certificate as `ate-env-api` does. `ate-env manifest reporter` mounts the servicedns trust
  bundle and passes `-ateapi-ca-file`, so a reporter it deploys no longer skips verification. The
  cluster must serve that bundle as a ClusterTrustBundle, as `ate-env manifest` with router TLS on
  already requires. Rebuild the reporter image from this release: an older reporter exits on the new
  flag.
- `CheckEnvironmentEgress` resolves hostnames from inside an environment with the guest's
  `ResolveHosts` and returns one result per hostname: addresses, `nxdomain` (the egress policy
  blocks the name, or it does not exist), `no_records` or an error. It checks DNS only. It wakes a
  suspended environment, but checks the hostnames first, so a bad request or an empty list does not
  wake it. A guest that predates `NetworkService` is `FailedPrecondition`. The Go client gains
  `CheckEgress` (and `Env.CheckEgress`), and the Python client `check_egress` on `Client` and `Env`,
  which returns the frozen dataclass `EgressHostCheck` and takes an optional `timeout=` (seconds or
  a `timedelta`), sent as the gRPC deadline.
- `CreateEnvironment` takes an optional `egress_policy` and writes it as the actor's Substrate
  egress policy before `CreateEnvironment` returns, while the actor is suspended. Each rule allows
  `http`, `https` (intercepted: the task image must trust the egress gateway CA) or
  `tls_passthrough` to hostnames and ports, and a policy with no rules denies all egress. A rule
  Substrate would refuse is `InvalidArgument` and creates nothing. A failed write deletes the actor
  again. `GetServerInfo` lists the feature `egress_policy`. Without the field nothing changes:
  Substrate denies all egress.
- `SetEnvironmentEgressPolicy` replaces an environment's egress policy, or gives it one, without
  waking a suspended environment, and `GetEnvironmentEgressPolicy` reads it. The Go client gains
  `SetEgressPolicy` and `GetEgressPolicy` (and `Env.SetEgressPolicy`, `Env.EgressPolicy`).
  `SetEgressPolicy` returns the `SetEnvironmentEgressPolicyResponse`. Its option
  `WaitForEnforcement()` sends `wait_for_enforcement`, and the response's `Enforcement` then lists
  the probed hostnames and the time waited (feature `egress_policy_wait`, EG-44). The Python client
  gains `egress_policy` on `create`, `set_egress_policy` and `get_egress_policy` (and the same on
  `Env`), which take and return the frozen dataclasses `EgressPolicy`, `EgressRule`, `HttpRule`,
  `HttpsRule`, `TlsPassthroughRule` and `Ports` from `ate_env_rl`. `set_egress_policy` returns an
  `EgressPolicyUpdate` with the stored `policy`. With `wait=True` it sends `wait_for_enforcement`
  and its `enforcement` (an `EgressEnforcement`) holds the probed hostnames and the time waited. It
  does not call `GetServerInfo`: check the feature `egress_policy_wait` first, since an older server
  refuses `wait=True` with `InvalidArgumentError`. An optional `timeout=` (seconds or a `timedelta`)
  is sent as the gRPC deadline. When the server ends the wait with `DEADLINE_EXCEEDED`, its message
  says that the policy is written, and a second call probes nothing: confirm with `check_egress`. A
  `DEADLINE_EXCEEDED` from the client's own deadline gives no information about the write: read the
  stored policy with `get_egress_policy`. `set_egress_policy` and `get_egress_policy` are part of
  the feature `egress_policy`.
- swebench-loader trajectories take an optional `phase` on a run step. The only value is `grade`,
  and `render-plan` carries it to `run_fleet_bench.py`, which passes it to `SandboxHandle.exec` so
  the step lands in `ate_env_client_grade_seconds`. `swebench-gold` sets it on `run_tests`, and
  `command-default` and `r2e-gold` on their reward step. A trajectory that names no phase keeps its
  reward step as the grade step.
- `bench measure -window-start/-window-end` (RFC3339) set the window that the client and
  `ate-env-api` histogram queries read. They are now range queries in `queries.yaml`, and the window
  defaults to `start_ts`/`end_ts` of `<dest>/run_window.json`. One `bench measure` after the run
  thus gives `bench report` in-window histograms, and the report takes those latency stats from
  Prometheus instead of the traces. A series that first appears inside the window counts from zero.
  Without a window the queries run as instant queries as before, and `-interval` takes no window.

### Changed

- `ate-env-api`: `-router-pool-size` now defaults to `4` (was `0`), pooling persistent
  `round_robin` gRPC connections to the `atenet` router by default (`WF-9`, Ref #142).
  `-reactive-wake` stays `false` by default (opt-in; see `docs/deployment.md` and
  `docs/security/threat-model.md` for multi-replica caveats). Operators who prefer one connection
  per guest call can opt out with `-router-pool-size=0` (or `ATE_ENV_ROUTER_POOL_SIZE=0`, or
  `ate-env manifest --router-pool-size=0`); operators running more than 4 `atenet-router` replicas
  behind `ClusterIP` should size `-router-pool-size` to at least their router replica count (see
  `docs/deployment.md`).
- `ate-env-api`: with `-router-pool-size` above `0`, a pooled router connection that cannot
  reconnect gets no guest call while another one is usable. Before, each call that came to it in the
  rotation waited or failed with `Unavailable`, and `ProbeEnvironment` could report a healthy guest
  as unreachable (`WF-9`, Ref #142).
- `ate-env-api` exits at start on an argument that is not a flag. Before, `-reactive-wake false`
  turned the setting on and dropped each flag after it, `-authz-policy-file` included. Write
  `-reactive-wake=false`.
- `ate-env-api`: during a rolling upgrade, an older replica no longer deletes the snapshot records
  of a newer release. `snapstore.Store.SweepOrphans` leaves a record with a tag `uid` and an
  `ate-env.dev/snapshot-state` or `origin` value it does not know in place, whatever its tag, so
  the newer release keeps its tombstones, labels and time to live, and its `fork-*` tags stay
  collectable. Records with no state, origin or `uid` are still deleted after `OrphanGrace`
  (`SN-22`, Ref #415).
- Go module (breaking for Go importers): the module path is now `github.com/gke-labs/env-rl`, the
  repository's own path, instead of `github.com/agent-substrate/env` (D8 of the Go client parity
  plan, #118). `go get github.com/gke-labs/env-rl/clients/go` works without a `replace` directive.
  Importers update their import paths and drop the
  `replace github.com/agent-substrate/env => github.com/gke-labs/env-rl` line:
  `git grep -l 'github.com/agent-substrate/env' -- '*.go' | xargs sed -i 's#github.com/agent-substrate/env#github.com/gke-labs/env-rl#g'`,
  then `go mod edit -dropreplace github.com/agent-substrate/env && go mod tidy`. A `.ko.yaml`
  `baseImageOverrides` key for `ate-env-guest` takes the new path too. Move every importer in one
  binary at once. If one binary links both paths (for example, a dependency still imports
  `github.com/agent-substrate/env`), both copies register `ateenv/v1alpha/env.proto` and
  `guest.proto`, and Go protobuf panics at startup with `proto: file ... is already registered`.
  `GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn` avoids the panic for the time of the move. The wire
  protocol does not change (the proto package stays `ateenv.v1alpha`). Clients and servers of the
  two paths work together, and the Python SDK, the images and the manifests do not change.
- `ate-env-guest`: `MaxRetainedProcesses` now holds at every recorded exit. The exit that takes the
  history past the limit forgets the oldest exited process and removes its spool, so a loop of short
  commands no longer keeps up to two minutes of exited processes and spools until the pruner's tick
  (`WF-31`, Ref #415).
- `examples/Qwen-common`, `examples/Qwen3.5-35B-A3B-verl`, `examples/Qwen3.5-397B-A17B-verl`:
  extracted the shared deploy, purge, install/patch, topology check, probe, Ray, and verl override
  logic into `examples/Qwen-common/lib.sh` (bundled into each Job ConfigMap as `/workspace/cfg/lib.sh`)
  and parameterized `examples/Qwen-common/job-fully-async.yaml.tmpl` and
  `examples/Qwen-common/task_config.yaml.tmpl`, removing the duplicated manifests and task configs
  while preserving each recipe's distinct defaults, profiles, `JOB_SUFFIX` isolation, validated pins,
  and self-contained README (Fixes #15).
- `integrations/uni-agent`: `DEFAULT_ENDPOINT` and `AteEnvSandbox` now default `endpoint` to
  `https://ate-env-api.ate-env.svc:7777` (TLS) instead of plaintext `ate-env-api.ate-env.svc:7777`,
  matching the default `ate-env manifest` (`--api-tls=podcert`) deployment. Callers still running
  `ate-env manifest --api-tls=off` must pass an explicit plaintext `endpoint` (for example
  `ate-env-api.ate-env.svc:7777`) and leave `SUBSTRATE_ENV_TLS_*` unset (`UA-19`, Ref #376).
- `clients/python`: `SubstrateBackendDriver` (used by `SandboxFleet` and `AsyncSandboxFleet`) now
  stops retrying `CreateEnvironment` on any unmarked `RpcError` with code `RESOURCE_EXHAUSTED`
  (including `--derived-templates-per-atespace` quota refusals) and raises `SandboxStartError` with
  `retryable=False`, keeping the server message and `__cause__` and recording one `wire_claim` error
  sample on `acquire`. Previously `acquire` made 4 attempts and raised a retryable
  `SandboxStartError`, and `warm_pool` logged and skipped each replica. `warm_pool` now stops
  starting queued creates in that call, prefers a non-retryable `SandboxStartError` over any
  concurrent retryable one in the same call, owns and pools any already-created sibling actors once
  `suspend()` succeeds (in the background for `wait=False`, or deletes them on a failed
  `suspend()`, teardown, or drain), and raises `SandboxStartError` with `retryable=False`. Under
  `naive`, `sliding` (default), and `pipelined`, a `warm_pool` refusal tears down and raises out of
  `SandboxFleet.run()` before `acquire` (discarding earlier windows' results) without counting in
  `fault_classification`. On a `gc=failed` `FailedPreconditionError` (`TG-45`, matching DNS-1123
  `<name>` and `<atespace>` and positive ASCII `<N>`), `acquire` and `warm_pool` now keep the server
  message (naming the template and `ate-env-tmpl.<atespace>.<name>` record) instead of prefixing
  `"ActorTemplate '...' invalid or does not exist"`, raise `SandboxStartError` with
  `retryable=False`, and stop queued warm creates in that call (checked before the store/feature
  check so template or atespace names containing `labels` stay non-retryable). Both classify as
  `(tier1_before_episode, other)` under `AC-26`. Start failures carrying `ate-env-start-failure`,
  store/feature refusals, and missing-template and `TG-44` direct-name-gone errors stay unchanged.
  `acquire` retries `UNAVAILABLE` across up to 4 attempts (up to four 30 s server waits, about 2
  minutes, within `timeout_s`, default 180 s) whatever its message (an `UNAVAILABLE` whose message
  contains `already exists` no longer counts as a created actor) and records 4 failures as
  `(tier1_before_episode, transport_error)` against `infra_fault_rate`, while `warm_pool` logs and
  skips after one attempt per replica. `clients/python/README.md` and `docs/deployment.md` document
  this behavior (docs/plans/ate-env-api/template-gc.md PR 7, `FL-111` to `FL-114`, #44).
- `ate_env_openhands.AteEnvWorkspace` mints the port capability of the event WebSocket with
  `MintPortCapability` when `GetServerInfo` lists `port_capability_mint`, for each bearer token
  source (static, named or OIDC token) and for `SUBSTRATE_ENV_TLS_CLIENT_CERT` without a bearer
  source, at construction, in `renew_ws_capability()` and in `resume()`. Thus OIDC and mTLS callers
  can open a `RemoteConversation`. `ws_capability_ttl` is then rounded up to whole seconds, and a
  value of 59 seconds or less raises the server's `InvalidArgumentError`. A mint error is raised without a
  fallback. On a server without the feature the workspace computes a `v1` capability from the
  bearer token as before (caller-auth plan part 3, `CA-74`).
- `ate-env-api`: `StreamProcessOutput` sends its response headers once the wake and the guest stream
  open succeed, before the first output message. The 4-minute window of Go `Run` and `Process.Wait`
  and Python `shell()` and `wait()` then covers a command that prints nothing, so under the router's
  default five-minute route timeout such a command no longer fails after 11 route timeouts. A call
  that fails before the guest stream opens sends no headers (RS-37).
- `ate-env-api` (breaking: upgrading from v0.3.0 or v0.2.1): on a `-listen` address that is not
  loopback, the server exits before it listens without `-tls-cert-file` unless `-insecure-plaintext`
  is set, and without an authenticator (`-auth-token-file`, `-auth-tokens-file`,
  `-tls-client-ca-file` or `-oidc-config-file`) unless `-insecure-no-auth` is set. The errors name
  the flags. They replace the start warnings of v0.3.0. A loopback address needs neither flag. A
  Deployment from the v0.3.0 `ate-env manifest` already passes the flags it needs. A hand-written
  deployment that v0.3.0 started with a warning now exits: add `-tls-cert-file` and `-tls-key-file`
  or `-insecure-plaintext`, and an authenticator or `-insecure-no-auth`. A Deployment from the
  v0.2.1 `ate-env manifest` has no TLS flag, and the v0.2.1 binary does not know the two flags.
  Thus, in the same edit that changes only its image, add `-insecure-plaintext` to the `ate-env-api`
  container's `args`, and also `-insecure-no-auth` if it was deployed with `--insecure-no-auth`.
  `bench`'s rendered SUT manifest passes both unless `sut.extra_args` sets TLS, an authenticator or
  the opt-in flag, so a benchmark of an `api_image` older than v0.3.0, which does not know them,
  exits at start. A fresh `ate-env manifest` renders the flags it needs
  (docs/plans/caller-auth/authentication.md, `CA-3`, `CA-4`, #44).
- `ate-env-guest` reports the exit of a process when the process itself has ended, and no longer
  waits for a child that still holds its stdout or stderr (`server &` with no redirection). Before,
  `StreamProcessOutput` and `shell` returned only when that child ended or the timeout killed it,
  and the process kept its concurrency slot until then. Now the guest waits for the output for at
  most 250 ms after the exit, which covers a short-lived child such as the reader of
  `exec > >(tee log) 2>&1`. It drops what a child writes to that stdout or stderr later: redirect
  the output of a background service to a file. Once the exit is reported, the timeout of the
  command is stopped and `SignalProcess` returns `FailedPrecondition`, so neither kills such a
  child: run a command that kills it. A PTY process is unchanged. Output that a child carries for
  longer than the 250 ms is thus missing from a result with exit code 0: the reader of
  `exec > >(slow-filter)`, or the child of a command that forks and exits (`setsid` as the command).
  The guest makes that visible. For each stdout or stderr that is still open when it reports the
  exit, it logs the process ID, the stream and the reason, and with `--enable-metrics` it counts the
  stream in the new `ate_env_guest_process_output_detached_total{reason}` (`grace`, or `drain_limit`
  when the last read stopped at 1 MiB). A stream that a background service holds and never writes to
  counts too. The new `ate-env-guest` flag `--output-exit-grace` sets the 250 ms on a deployed guest
  (`guest.Config.ProcessOutputExitGrace`, which sets `TrackerConfig.OutputExitGrace` in
  `guest/process`); a process keeps its concurrency slot during the wait. Environments get this with
  a guest image from this release; a golden snapshot keeps the guest it was baked with (`WF-22` to
  `WF-24`, `WF-26`, `WF-27`, #43).
- `swebench-loader convert-trace -safe-replay-writes` (also on `run -convert-trace`) keeps a command
  that only creates archives under `/tmp/` with supported `tar` short options (`-c`, one `-f`, `-C`,
  and `z`, `j`, `J`, `a`, `Z`, `v`, `h`, `p`, `P`, `S`), such as
  `tar -czf /tmp/r2e_tests.tar.gz /r2e_tests` or `tar -czf/tmp/r2e_tests.tar.gz /r2e_tests`. Clauses
  with other options, empty option bundles, duplicate `-f`, pipes, redirections (`<`, `>`), `&`,
  backslashes, parentheses, braces, `#`, or substitutions are classified as before and are not
  tracked as archive producers. It removed create-only commands before and kept the `read_file` of
  the archive, which a fresh sandbox cannot serve. When it removes a hide command that created an
  archive with a matching `tar` clause, it now removes a later `read_file` of that archive too,
  until a kept `write_file` or matching `tar` clause writes the archive again. The stderr line and
  `convert-stats.json` report the count as `removed_dependent_reads` (#315, #337).
- `ate-env-api` (breaking: upgrading from v0.3.0 or v0.2.1): on a `-listen` address that is not
  loopback, the server exits before it listens without `-tls-cert-file` unless `-insecure-plaintext`
  is set, and without an authenticator (`-auth-token-file`, `-auth-tokens-file`,
  `-tls-client-ca-file` or `-oidc-config-file`) unless `-insecure-no-auth` is set. The errors name
  the flags. They replace the start warnings of v0.3.0. A loopback address needs neither flag. A
  Deployment from the v0.3.0 `ate-env manifest` already passes the flags it needs. A hand-written
  deployment that v0.3.0 started with a warning now exits: add `-tls-cert-file` and `-tls-key-file`
  or `-insecure-plaintext`, and an authenticator or `-insecure-no-auth`. A Deployment from the
  v0.2.1 `ate-env manifest` has no TLS flag, and the v0.2.1 binary does not know the two flags.
  Thus, in the same edit that changes only its image, add `-insecure-plaintext` to the `ate-env-api`
  container's `args`, and also `-insecure-no-auth` if it was deployed with `--insecure-no-auth`.
  `bench`'s rendered SUT manifest passes both unless `sut.extra_args` sets TLS, an authenticator or
  the opt-in flag, so a benchmark of an `api_image` older than v0.3.0, which does not know them,
  exits at start. A fresh `ate-env manifest` renders the flags it needs
  (docs/plans/caller-auth/authentication.md, `CA-3`, `CA-4`, #44).
- `ate-env-guest` reports the exit of a process when the process itself has ended, and no longer
  waits for a child that still holds its stdout or stderr (`server &` with no redirection). Before,
  `StreamProcessOutput` and `shell` returned only when that child ended or the timeout killed it,
  and the process kept its concurrency slot until then. Now the guest waits for the output for at
  most 250 ms after the exit, which covers a short-lived child such as the reader of
  `exec > >(tee log) 2>&1`. It drops what a child writes to that stdout or stderr later: redirect
  the output of a background service to a file. Once the exit is reported, the timeout of the
  command is stopped and `SignalProcess` returns `FailedPrecondition`, so neither kills such a
  child: run a command that kills it. A PTY process is unchanged. Output that a child carries for
  longer than the 250 ms is thus missing from a result with exit code 0: the reader of
  `exec > >(slow-filter)`, or the child of a command that forks and exits (`setsid` as the command).
  The guest makes that visible. For each stdout or stderr that is still open when it reports the
  exit, it logs the process ID, the stream and the reason, and with `--enable-metrics` it counts the
  stream in the new `ate_env_guest_process_output_detached_total{reason}` (`grace`, or `drain_limit`
  when the last read stopped at 1 MiB). A stream that a background service holds and never writes to
  counts too. The new `ate-env-guest` flag `--output-exit-grace` sets the 250 ms on a deployed guest
  (`guest.Config.ProcessOutputExitGrace`, which sets `TrackerConfig.OutputExitGrace` in
  `guest/process`); a process keeps its concurrency slot during the wait. Environments get this with
  a guest image from this release; a golden snapshot keeps the guest it was baked with (`WF-22` to
  `WF-24`, `WF-26`, `WF-27`, #43).
- `ate-env-rl` (`PreflightWarmer`, `PW-44`) and `ate-env-harbor` (`warm_dataset`, `PW-45`) (#298):
  - `PlacementEntry` and `image_placement.schema.json` gain optional `template` for multi-template
    `(base_template, image)` passes; `GoldenRecord`, `ImageCoverage`, and
    `preflight_coverage.schema.json` gain optional `base_template`.
  - `PreflightWarmer` gains `pairs`, `golden_outcomes`, `warm_rpc_errors`, and the options
    `on_probe`, `allow_server_defaults`, `probe_on_ensure_error`, `probe_on_golden_timeout`,
    `fail_poll_on_non_transient`, `retry_transient`, `golden_timeout_resets_on_progress`, and
    `golden_poll_width`.
  - `ate_env_harbor.warm.warm_dataset` now runs through `PreflightWarmer` (keeping per-pair
    `golden_timeout` per `--parallel` slot, reporting the derived `template` name on golden timeout,
    and retaining partial `coverage` after a mid-stream `WarmImage` error); removed
    `ate_env_harbor.warm.wait_for_golden`.
- `ate-env-api`: `CreateEnvironment` and `ForkEnvironment` skip `CreateActorEgressPolicy` when the
  effective egress policy has no rules (Substrate denies all egress when no policy row is stored).
  `GetEnvironmentEgressPolicy` now returns an empty deny-all `EgressPolicy` for any existing
  environment with no stored policy row instead of `NotFound` (`NotFound` is still returned for
  unknown environments). Callers can no longer distinguish an explicit deny-all policy from an
  environment that never had a policy; both deny all egress (#289).
- `ate-env-api`: `WarmImage` and `CheckImagePull` probe polling (`waitRunning`) now stops
  immediately on control-plane `PermissionDenied` or `Unauthenticated` errors instead of retrying
  until the probe timeout (#285).
- OpenHands (`integrations/openhands`): `AteEnvWorkspace` now probes sandbox liveness and identity
  via `Client.probe` alongside `/health`. After its first health wait succeeds, the workspace probes
  once with a 10 s deadline to keep the first `uid` and first non-empty `guest_boot_id` (recorded
  only when no `uid` is kept yet or `uid` matches the kept one). Probe failures do not fail start,
  and the first later probe records identity. Both `model_copy()` and `model_copy(deep=True)` keep
  those values, and `resume()` keeps them without probing again. `AteEnvWorkspace.alive` checks TLS
  settings first and raises `ValueError` on invalid `proxy_url` or `api_url` TLS settings. Calling
  it on the shared loop thread raises `RuntimeError`. It probes with a 5 s deadline and answers
  `False` without calling `/health` on `CRASHED`, `DELETING`, `NotFound`, `GUEST_PROBE_UNREACHABLE`,
  identity mismatch, client errors, or `TimeoutError`. On `Unimplemented`, it falls back to
  `/health` alone. Otherwise it returns `/health`, waking a suspended workspace, for up to 10 s
  total. Ambiguous HTTP error checks on `workspace.client` probe with `Client.probe` within
  `min(STATE_READ_TIMEOUT, req_read)` (or `STATE_READ_TIMEOUT` when no read timeout is set).
  `CRASHED`, `DELETING`, and `NotFound` keep `SandboxStartError` and `SandboxUnavailableError`
  precedence. Identity mismatch or a dead guest behind a `RUNNING` actor raises `SandboxLostError`
  (`reason` `"replaced"`, `"restarted"`, or `"unreachable"`) and caches that lost state on the
  transport. On `Unimplemented`, the check falls back to `GetEnvironment` within the remaining
  `OH-17` budget (`docs/plans/openhands/acceptance-criteria.md`, `OH-28` to `OH-31`, Ref #140).
- `clients/python`: guest calls on a Substrate `SandboxHandle` / `SubstrateEnvClientRuntime`
  (`exec`, `exec_async`, `write_file`, `write_file_async`, `read_file_bytes`,
  `read_file_bytes_async`, and `initialize` with a script) now raise `SandboxLostError`
  (`reason="crashed"`, a subclass of `SandboxUnavailableError`) instead of `SandboxStartError` when
  the environment crashes, chaining the original `SandboxStartError` as `__cause__` and probing once
  (10 s deadline) to populate `crash_reason`. Direct `Env` and `Client` calls and `acquire` still
  raise `SandboxStartError` (`docs/plans/fleet-sdk/acceptance-criteria.md`, FL-93; Ref #140).
- `integrations/uni-agent` (breaking for callers catching `SandboxStartError` after `start`):
  `AteEnvSandbox.is_alive()` calls `Env.is_alive(timeout=10.0)` instead of reading actor status
  alone. It detects a dead guest behind a `RUNNING` actor and a replaced or restarted sandbox
  without waking a suspended environment. On `Unimplemented`, it falls back to reading status with
  the same 10 s deadline. `AteEnvSandbox.start()` probes once with a 10 s deadline after readiness
  succeeds and after releasing the startup slot, outside `start_wait_s`, so
  `SANDBOX_STARTUP_TIMEOUT` must cover `start_wait_s` plus 10 s. On post-start `exec`,
  `AteEnvShell.run`, `read_file`, `write_file`, `upload_file`, and `download_file`,
  `SandboxUnavailableError` (after retries) and a lost-process `CommandStartError` on an output
  stream probe once with `lost_sandbox_error` and raise `SandboxLostError` when the sandbox is lost.
  Transient and permanent probe errors keep the first error unchanged. A crashed environment
  (`ate-env-start-failure: crashed`) after `start` raises `SandboxLostError(reason="crashed")` with
  `crash_reason` from one probe instead of `SandboxStartError`. `start()` keeps `SandboxStartError`
  and sends no lost-sandbox probe. To upgrade, update callers that catch `SandboxStartError` for a
  crash after `start` to catch `SandboxLostError` (`docs/plans/uni-agent/acceptance-criteria.md`,
  `UA-7` to `UA-11`, Ref #140).
- Built against Agent Substrate `v1.1.0` (`16a64bfc`, released 2026-12-15), from `v1.0.0`
  (`b34fbee7`), and updated `make check-substrate-head` to track `release-1.1` by default
  (`ARGS=main` checks upstream `main`). Upgrading also raises `k8s.io/{api,apimachinery,client-go}`
  to `v0.38.0` in `go.mod` (above the `v0.38.0-beta.0` minimum set by `go.ate.dev/substrate@v1.1.0`,
  alongside `go.yaml.in/yaml/v3` `v3.0.6`). In Substrate `v1.1.0`, each WorkerPool's NetworkPolicy
  restricts egress to `atenet-egress` (TCP 443 and 8443) and DNS (port 53), default `SandboxConfig`
  versions move to `gvisor-default` `v9` and `microvm` `v3` (suspended actors on `v2`/`v6`/`v7`
  resume without memory, keeping files), and `gs://` `storage_location` bucket-plus-path length is
  capped at 338 characters. When an actor is larger than every eligible worker, Substrate `v1.1.0`
  returns `the actor is larger than every eligible worker` instead of
  `no worker has room for the actor`.
- `integrations/harbor`: guest filesystem `PermissionDeniedError` and `InvalidArgumentError`
  rejections on file operations and guest concurrent-process limit `RESOURCE_EXHAUSTED` rejections
  on command calls now stay raw non-infrastructure exceptions instead of mapping to
  `SandboxProtocolError` (`docs/plans/harbor/acceptance-criteria.md`, `HB-48`, `HB-49`, `HB-53`,
  `HB-54`, #139, #228).
- OpenHands (`integrations/openhands`, breaking for callers catching `RuntimeError` from health
  waits or expecting failed results on a dead sandbox): `AteEnvWorkspace` now classifies lost
  sandboxes on its shared HTTP client and in `_wait_for_health`, raising
  `SandboxStartError(reason="crashed")` on `410`, `X-Env-State: CRASHED`, or control-plane
  `CRASHED`, and `SandboxUnavailableError` (`retryable=True`) on `X-Env-State: DELETING`,
  control-plane `DELETING`/`NotFound`, or peer transport drops (`httpx.NetworkError`,
  `httpx.RemoteProtocolError`, excluding fatal TLS errors). Ambiguous `text/plain`
  `404`/`502`/`503`/`504` and empty-body `500` responses confirm control-plane state within
  `STATE_READ_TIMEOUT` (5 s), sharing one in-flight read and throttling for `STATE_CHECK_INTERVAL`
  (5 s) after a non-final read, RPC error, or full-budget timeout (a caller-shortened timeout below
  `STATE_READ_TIMEOUT` does not arm the throttle, and a concurrent waiter with a larger budget
  retries once within its remaining time). Workspace catch-all methods propagate these errors,
  `RemoteConversation.run()` attaches them as `ConversationRunError.__cause__`, in-guest failures
  and timeouts stay `CommandResult` values, and `release_runtime()` suppresses lost-sandbox errors
  (`docs/plans/openhands`, `OH-15` to `OH-21`, #139, #198).
- `ate-env manifest` (breaking for clients): `--api-tls` defaults to `podcert`, so `ate-env-api`
  serves TLS with a servicedns certificate for `ate-env-api.<namespace>.svc` only. To upgrade, point
  clients at `https://ate-env-api.<namespace>.svc:7777`, or at `https://127.0.0.1:<port>` over a
  port-forward with `SUBSTRATE_ENV_TLS_SERVER_NAME=ate-env-api.<namespace>.svc` (CLI
  `--tls-server-name`). Unless the servicedns ClusterTrustBundle is in their system roots, also set
  `SUBSTRATE_ENV_TLS_CA_FILE` to it (CLI `--tls-ca-file`, `swebench-loader` and `bench prewarm`
  `-tls-ca-file`, Go `ClientOptions.TLSConfig`). The README gives the `kubectl` command that writes
  it. A plaintext client fails its first call (with
  `Unavailable ... error reading server preface: EOF` on gRPC). Pass `--api-tls=off` to keep
  plaintext. `--api-router-tls=false` now needs `--api-tls=off` or `--api-tls=secret`. The hostname
  form of `--port-proxy-host-suffix` needs `--api-tls=secret` with a certificate for its names, or a
  TLS proxy in front (and `ate-env manifest` prints a stderr note when combined with
  `--api-tls=podcert`). In-cluster Jobs and defaults that dial `ate-env-api.<namespace>.svc:7777` or
  `.svc.cluster.local:7777` in plaintext (including `benchmarking/scenarios/qwen3-1.7b-verl.yaml`,
  `examples/Qwen-common/job-fully-async.yaml.tmpl`, and `examples/verl_swebench` with default
  `ate-env-api.ate-env.svc.cluster.local:7777`) need `--api-tls=off` or an explicit `https://`
  endpoint with the trust bundle until they move to `https://`. `integrations/uni-agent` defaults to
  `https://` (see the entry above), and the in-cluster Jobs of
  `benchmarking/swebench/run-in-cluster.sh` and `run-r2e-swebench.sh` dial `https://` by default
  (see their entry below). The Kind e2e job and `hack/ci/test_smoke.py` run over TLS
  (docs/plans/caller-auth, CA-22, CA-43, CA-19).
- `clients/python`: recycling a fleet handle (`SandboxFleet.recycle`, `AsyncSandboxFleet.recycle`,
  `SandboxHandle.recycle`, `SandboxHandle.recycle_async`) now deletes the sandbox instead of pooling
  it and records a `release` phase after any guest call raises a sandbox-loss error
  (`SandboxUnavailableError`, `SandboxStartError`, or an unmapped `check_egress` `NotFoundError` or
  loss transport `RpcError`), even when `suspend` would still succeed. The lost state stays sticky
  across later successful calls on the handle. `read_file_bytes` and `read_file_bytes_async` now
  raise `SandboxUnavailableError` instead of `FileNotFoundError` when `ate-env-api` returns
  `NotFoundError` for a deleted or deleting environment or actor, while missing guest files
  (including paths containing `actor` or `environment`) keep raising `FileNotFoundError` and
  pooling. `write_file` and `read_file_bytes` now map `RpcError` status codes with the same
  retryable code set as `exec` (`SandboxUnavailableError` vs `SandboxProtocolError`).
  `CommandStartError`, `SandboxProtocolError`, timeouts, and cancellations still pool, and a failed
  delete keeps the actor owned for reap
  ([docs/plans/fleet-sdk/acceptance-criteria.md](docs/plans/fleet-sdk/acceptance-criteria.md),
  `FL-58`, #139, #194).
- `benchmarking/swebench/run-in-cluster.sh` and `run-r2e-swebench.sh` (breaking against a plaintext
  `ate-env-api`): their in-cluster loader Jobs dial `https://<service>.<namespace>.svc:7777` and
  trust the servicedns ClusterTrustBundle, which each Job projects at
  `/run/servicedns-ca/trust-bundle.pem` (`swebench-loader -tls-ca-file`, or
  `SUBSTRATE_ENV_TLS_CA_FILE` for the Python loader). Against a deployment rendered with
  `ate-env manifest --api-tls=off`, set `API_TLS=off` (`run-r2e-swebench.sh --api-tls off`) to keep
  plaintext (docs/plans/swebench-loader, SL-31, SL-32).
- `ate-env-api` `StartProcess` retries bounded pre-guest router `Unavailable` errors carrying
  `AssignWorker prerequisite not met` (when no `x-ate-env-guest-caps` guest trailer is present) up
  to three times with jittered context-aware backoff and a forced wake probe before each retry,
  covering `-reactive-wake=false` as well as cold and older-guest calls under `-reactive-wake=true`
  ([docs/plans/ate-env-api/acceptance-criteria.md](docs/plans/ate-env-api/acceptance-criteria.md),
  `WF-19`, #165).
- Python client (`ate_env_rl.Client`): targets whose normalized form starts with the exact lowercase
  prefix `dns:///` (including `http://dns:///...` and `https://dns:///...`) now automatically set
  `("grpc.lb_policy_name", "round_robin")` unless `channel_options` already specifies
  `grpc.lb_policy_name` or `grpc.service_config`. Bare `host:port`, `http://host:port`,
  `dns:host:port`, and `DNS:///` keep `pick_first`. Each `round_robin` channel opens one connection
  per resolved pod (`O(clients * pods)` across processes) (#164).
- Python fleet `release` error isolation and `Observer.task_done` keywords: in `SandboxFleet.run`
  and `AsyncSandboxFleet.run`, `release(handle)` now runs outside the task-status error handler so a
  task whose `process_fn` succeeds and fails only in `release` counts in `tasks_ok` and
  `release_errors` (never in `tasks_err` or `fault_classification`), and `SandboxFleet.run` returns
  the task's result instead of the release exception. `Observer.task_done` and `RunReport.add_task`
  now accept optional keyword-only `exc` and `phase` arguments (`phase` is required whenever
  `status != "ok"` and `exc is not None`, validated before mutating counters); `Observer` subclasses
  that override `task_done` must accept `exc` and `phase`
  (docs/plans/telemetry/acceptance-criteria.md, AC-23.3, AC-23.4, #141).
- `swebench-loader run -schedule`: honor per-task `ScheduledTask.Trajectory` YAML files from the
  sibling `trajectories/<name>.yaml` directory next to `schedule.json` (precedence over
  `-trajectory`, trimmed lookup, `schedule_trajectories` run label, fail-fast on
  missing/unreadable/mismatched files when `trajectories/` exists, warning when falling back without
  `trajectories/`, and inclusion in `-set`, grading, and `-dry-run` validation)
  ([docs/plans/swebench-loader/acceptance-criteria.md](docs/plans/swebench-loader/acceptance-criteria.md),
  `SL-21` to `SL-23`, #169).
- Guest calls and egress checks fail fast on crashed or deleting environments
  ([docs/plans/ate-env-api/acceptance-criteria.md](docs/plans/ate-env-api/acceptance-criteria.md),
  `WF-15` to `WF-17`): under `-reactive-wake`, a fast-path `Unavailable` runs a bounded read-only
  actor-state check before any wake probe so `CRASHED` returns `FailedPrecondition` with
  `ate-env-start-failure: crashed` and `DELETING` or deleted returns `NotFound` without a second
  router probe (`SignalProcess` and old-guest `StartProcess` never replay on other states or read
  failures). `CheckEnvironmentEgress` with non-empty `hostnames` fails fast when `CRASHED` or
  `DELETING` from its initial actor read before calling `guestSession`, and `awaitWake` fails fast
  with `FailedPrecondition` and `ate-env-start-failure: crashed` when the router returns
  `ACTOR_STATE_CRASHED` and the follow-up state read fails transiently.
- `integrations/nemo-gym`: an `https://` `api_url` uses the `SUBSTRATE_ENV_TLS_CA_FILE`,
  `SUBSTRATE_ENV_TLS_SERVER_NAME` and `SUBSTRATE_ENV_TLS_CLIENT_CERT` variables on the provider's
  gRPC calls. It trusted only the system roots before. With one of the variables set, a plaintext
  `api_url` or `endpoint_url` fails when the provider is built. `api_url` now follows
  `ate_env_rl.Client`'s target rules: `http://` and `https://` must be lowercase (an uppercase
  scheme such as `HTTPS://` raises `ValueError` on the first call), and a path after `host:port` is
  no longer stripped (docs/plans/nemo-gym, NG-35).
- `integrations/nemo-gym`: a `SUBSTRATE_ENV_TLS_CA_FILE` or `SUBSTRATE_ENV_TLS_CLIENT_CERT` file
  that is missing or does not parse raises `ValueError` when the provider is built, with the Python
  client's message. It failed the provider's first call before. A caller-owned `client` is unchanged
  (docs/plans/nemo-gym, NG-36, NG-37).
- Clients of `ate-env-api` (breaking for callers using `https://` against a plaintext server): the
  Go and Python clients, and the tools built on them (`ate-env`, `swebench-loader`, `bench`), dial
  TLS for an `https://` endpoint, with the system roots. They used plaintext for it before, thus a
  caller that writes `https://` for a plaintext `ate-env-api` must switch to `http://` or a bare
  `host:port`. Endpoints with an unknown scheme (for example `HTTPS://` or `grpcs://`) or an empty
  target fail at construction. `http://` and `https://` must be lowercase, while gRPC resolver
  schemes are matched case-insensitively. Go accepts `http://`, `https://`, bare `host:port` and
  globally registered gRPC resolver schemes (for a resolver given only via `grpc.WithResolvers` in
  `DialOptions`, prefix the target with `http://` for plaintext or `https://` for TLS). Python
  accepts `http://`, `https://`, bare `host:port` and the C-core gRPC schemes (`dns`, `unix`,
  `unix-abstract`, `xds`, `ipv4`, `ipv6`, `google-c2p`). Explicit transport credentials (Go
  `DialOptions`, Python `credentials`) keep working (CA-12).
- The port proxy answers 401 when an `Authorization` it would forward to a daemon is the
  `-auth-token-file` token, for example next to `X-Env-Authorization`. Before, it forwarded that
  token (CA-13).
- Go and Python clients: raise the default gRPC max receive message size on client-created
  connections to 32 MiB per message across all RPCs (including streams) so a full 1,000-item
  `ListEnvironments` page of crashed environments succeeds; callers can override the default via
  `DialOptions` in Go or `channel_options` in Python (a caller-supplied `GRPCConn` or `channel`
  keeps its own receive limit) (AE-21, #138).
- `ate-env manifest` (breaking for an older `--api-image`): the generated Deployment passes
  `-insecure-plaintext` to `ate-env-api` unless `--api-tls` is `podcert` or `secret`, and
  `--insecure-no-auth` also passes `-insecure-no-auth`. Both silence the start warnings. An
  `ate-env-api` image older than this release exits at start on the unknown flag (CA-16).
- R2E-Gym adapter (breaking): `fresh_eval_env` acquires the grading environment with a deny-all
  egress policy, `EgressPolicy()`, whatever the task's policy. It takes an `egress_policy` keyword:
  `egress_policy=P` grades with `P`, and `egress_policy=None` acquires the task as it is, as before.
  Because the default grade now sends a policy on create, it needs an `ate-env-api` server that
  lists the feature `egress_policy` (an older server refuses the create and the acquire raises
  `SandboxStartError`) and a custom `BackendDriver` whose `acquire` accepts the `egress_policy`
  keyword (`egress_policy=None` avoids both). When the image's deny-all pool is empty, the acquire
  is a cold create: warm the pool with `fleet.warm_image(image, egress_policy=EgressPolicy())`, or,
  for a trainer that uses `LookaheadWarmer`, run a second
  `LookaheadWarmer(fleet, egress_policy=EgressPolicy())` and exclude grades from the first warmer's
  demand. When `FleetConfig.egress_policy` is `EgressPolicy()` (deny-all), `LookaheadWarmer(fleet)`
  and `LookaheadWarmer(fleet, egress_policy=EgressPolicy())` share one pool key, so such a fleet
  uses a single warmer whose demand includes grades (docs/plans/fleet-sdk/egress-policy.md, FL-32).
- `ate-env manifest` and `ate-env manifest reporter` (breaking for images that run as root): the
  `ate-env-api` and `ate-env-reporter` pods run with `runAsNonRoot`, the `RuntimeDefault` seccomp
  profile, a read-only root filesystem, no privilege escalation and all capabilities dropped, and
  meet the Pod Security Standard `restricted`. The image's own user runs. An `--api-image` or
  reporter `--image` that runs as root or names its user by name fails at container create. The
  README's "Upgrading a live deployment" keeps your own Deployment changes with a kustomize patch or
  a `kubectl patch` of the context alone (MH-1 to MH-5).
- Python fleet, with the warm pools per egress policy above (docs/plans/fleet-sdk/egress-policy.md,
  FL-24 to FL-26, FL-29): `PoolReadiness.ready` from `wait_pools_ready` caps each pool's count at
  that pool's target, also for an image with one pool, where it reported the whole pool before.
  `acquired_count(image)`, `pool_size(image)` and `FleetPlan.for_image(image)` without
  `egress_policy=` count only the tasks without a policy. A create that sends a policy and that the
  server refuses with `InvalidArgumentError` raises `SandboxStartError` at once: the acquire after
  one create, and the warm fill without starting more creates. A create without a policy keeps its
  retries. `plan()`, `setup()` and the strategy windows count each task by its `image` and
  `egress_policy` as `load_tasks` or `add_tasks` read them. They used to read `image` at each call:
  after a change to a loaded task, call `load_tasks` again.
- Harbor provider (breaking): a `public` task gets the server's default egress policy. On an
  `ate-env-api` that does not list the feature `default_egress_policy`, `start` now fails before the
  image build and the create, and the error names `--default-egress-policy-file` and
  `public_policy="allow-all"`. On such a server, `public` used to create the environment with no
  policy, and Substrate denied all its egress. A separate verifier environment that is `public`
  fails at its own `start`, after the agent ran. Either start `ate-env-api` with
  `--default-egress-policy-file`, or pass `--ek public_policy=allow-all`, which writes TLS on port
  443 (passthrough on the SNI) and HTTP on port 80 to every host (`*`). `allow-all` needs the
  feature `egress_policy`. Another `public_policy` value is a `ValueError`, in `preflight` on Harbor
  0.26 before a trial is queued (see `docs/plans/harbor`, HB-37 to HB-39).
- `swebench-loader run -access direct -ateapi-ca-file` verifies the control plane's certificate for
  `-ateapi-server-name` (default `api.ate-system.svc`), as `ate-env-api` does, whatever address
  `-control-addr` dials. Before, it checked the host of `-control-addr`, which the servicedns
  certificate does not carry for `api.ate-system.svc.cluster.local`. It re-reads the bundle when it
  changes. `-ateapi-skip-verify=true` set next to `-ateapi-ca-file` now fails before the run.
- `bench run` streams each pod's `trace_collection` archive into the extractor instead of buffering
  it, so harvest memory stays near one copy buffer rather than the size of the archive. A failed
  extraction kills the `kubectl exec`, and its exit error carries kubectl's stderr.
- Python client: `Client` without `auth_token` reads the bearer token from
  `SUBSTRATE_ENV_AUTH_TOKEN`, as the `ate-env` CLI does, so `FleetConfig` and the GRPO example work
  against an `ate-env-api` that requires a token. An explicit `auth_token` wins, and `auth_token=""`
  sends no token.
- Python client (behavior change): `ate_env_client_grade_seconds` records only commands run with
  `exec(..., phase="grade")`. `SandboxHandle.DEFAULT_GRADE_COMMAND_MARKERS` is now empty, so a
  command naming `run_tests.sh` or `/eval.sh` without a `phase` no longer counts as grading: an
  agent's own test run counted before. The R2E-Gym adapter passes `phase="grade"` on the commands of
  `compute_reward`, `SweBenchAdapter` passes it on its test command step (keeping patch apply,
  restore and reset unphased), and `benchmarking/swebench/run_fleet_bench.py` on each step whose
  trajectory names `phase: grade` (on its reward step when no step names a phase). For
  `swebench-gold` that is `run_tests`, the eval run, not the grader that parses its log. Callers
  that relied on the markers pass `phase="grade"`, or set
  `SandboxHandle.DEFAULT_GRADE_COMMAND_MARKERS = ("run_tests.sh", "/eval.sh")`.
- `ate-env-fleet-site`: the Run page's trace waterfall labels each bar with its span name (the
  method of an RPC name), inside the bar or next to it, so a trace of a few hundred spans reads
  without hovering. Bars are colored by service with a legend. Error bars stay red, now hatched and
  outlined, and their label starts with a cross.
- `ate-env-fleet-site`: the Fleet page summarizes each cluster's WorkerPools: the caption counts the
  pools, the ready and desired workers and the short pools, and the table lists at most ten pools,
  short ones first, with a link to the Cluster page for the rest. A cluster with 125 pools listed
  all of them before. Tables side by side keep their own height, so the `ate-env-api` deployments
  table no longer stretches beside a long WorkerPools table and shows every deployment row.
- `ate-env-fleet-site`: the Cluster page shows at most 200 rows of each list and says how many the
  snapshot has and how many match. Before, it listed every template, tag and worker: 16 MB of HTML
  that took a browser 14 to 22 s to load on a cluster with 37,255 templates and 49,703 tags; the
  page is now 264 KB and loads in 0.2 s. Templates are summarized by base template with counts by
  golden state, and new filters select workers by WorkerPool (`?pool=<namespace>/<name>`) and
  templates by base template and golden state (`?base=`, `?golden=`). The actor list shows 200 rows
  instead of 1,000. The JSON API still returns the whole snapshot.
- `ate-env manifest template` now defaults `--cpu` to `1` and `--memory` to `2Gi` (previously `2`
  and `4Gi`). Substrate books both limits directly against worker capacity, so 1 CPU and 2 GiB
  double default worker slot density and cap noisy-neighbor CPU bursts while keeping room for
  typical sandbox commands. Pass `--cpu 2 --memory 4Gi` explicitly for workloads or sidecars that
  need the previous limits, or `--cpu 500m --memory 1Gi` for higher-density RL rollouts.
- `swebench-loader preflight` refuses `-probes-per-node`, `-max-rounds` or `-image-concurrency`
  below 1, and a `-probe-timeout`, `-golden-timeout` or `-golden-poll` that is not positive. Until
  now it ran such a pass with the default of that knob and did not say so; `run -preflight` already
  refuses its `-preflight-*` knobs the same way. A value above the range (more than 8 probes per
  node, more than 10 rounds) is now refused with the other flag checks, before the command reads the
  plan or the token.
- Harbor provider: `exec` runs each command under `bash -c` when the image has bash, as Harbor's
  Docker and GKE environments do, and the user switch wraps the command in bash as well. Before,
  every command ran under `sh`, which is dash on Debian and Ubuntu images: a task script whose
  shebang is not on its first line (the `solve.sh` and `test.sh` of `swebench-verified@1.0`) stopped
  at `set -o pipefail`, and the trial ended without a reward. An image without bash keeps `sh`.
  `start` checks for bash once per environment (see `docs/plans/harbor`, HB-30).
- `ate-env manifest` and `ate-env manifest template`: validate existing template, WorkerPool and
  namespace flags up front instead of printing objects with empty or invalid names. Both commands
  refuse an explicit empty or whitespace `--template` or `--workerpool` and a `--workerpool` outside
  DNS-1123 subdomain syntax. `ate-env manifest` also refuses a `--namespace` outside DNS-1123 label
  syntax and a negative `--replicas`. `--node-selector` splits on commas directly and does not parse
  CSV-quoted entries (e.g. `--node-selector='"a=1","b=2"'` is refused with an invalid key error).
- Harbor provider: `ate-env-harbor` accepts Harbor 0.26 next to 0.25 (`harbor>=0.25,<0.27`). On
  0.26, `preflight` passes the job's `--ek` kwargs to Harbor's base hook, and refuses an `api_url`
  or `api_token` kwarg that is not a string with `ValueError`. The repository's lock, and thus the
  "Harbor integration" CI job, stays on Harbor 0.25 (see `docs/plans/harbor`, HB-27). The new
  `harbor-drift` workflow (`hack/ci/harbor-drift.sh`) runs the provider's tests on the newest Harbor
  inside the bounds, outside the uv workspace: on a pull request that changes the provider or the
  Python client, each week, and on demand (HB-29).
- Python client: `SandboxHandle.release()` and `recycle()` (and their async forms) run once per
  handle: a call after a release or recycle that succeeded, or while another caller releases the
  handle, does nothing, and the fleet records no `release` phase for it. Before, each call went to
  the backend again. A release that failed, was interrupted or was cancelled can be called again.
- The repository moved from `ai-on-gke/sandboxenv-rl` to `gke-labs/env-rl` and is public. Container
  images are published under `ghcr.io/gke-labs/env-rl/*` from the next release, and the Go client
  install steps in `clients/go/README.md` replace the module with `github.com/gke-labs/env-rl@main`
  and no longer need `GOPRIVATE`.
- Python client: the `Env.shell` span (`ate_env_client.shell`) records `ate_env.timed_out`, as Go's
  `Env.Run` span does. The span keeps its name.
- `bench prewarm` ensures each image's derived template through `EnsureImageTemplate`, which starts
  its golden snapshot bake, and waits for the goldens to settle (`-golden-wait`, default on;
  `-golden-poll`) instead of creating and deleting one environment per image. `events/prewarm.jsonl`
  keeps one `prewarm` event per image, now with the template, the golden state and its tag as
  labels; a failed golden fails the image. The time and `dur_ms` of an event are those of its own
  image, up to the moment the image settled. `-images` counts distinct images, not task rows, and a
  count of zero or less is refused. The `-timeout` default is `30m`, up from `5m`, because it now
  bounds each ensure and each golden wait; a command that cannot reach the endpoint fails after 30
  minutes unless `-timeout` is set lower. The layers of an image reach a node only when an
  environment boots there: that is the pre-flight's job (`swebench-loader preflight`), not the
  prewarm's.

### Added

- `bench run` scenario fields for real jobs: `head_job` (the Job each driver waits on, so a
  multi-job scenario ends when its last job does), `pod_selector`, `timeout`, and `trace_collection`
  (`pod_selector`, `container`, `trainer_container`, `remote_dir`), which pulls
  `traces/<job>/<pod>/*.jsonl` out of every matching pod through a keepalive sidecar. With
  `trainer_container`, the wait, the trainer logs and the harvest read the same pods
  (`trace_collection.pod_selector`, else `pod_selector`); a pod that is `Failed` without a trainer
  exit fails the job; and the head Job is deleted on every exit, a timeout or an interrupt included.
  A job declared by `kind: real` or `kind: simulated` without `mode` runs as that kind.
- `bench measure -interval` (with `-duration`, `-snapshots-dir`) and
  `bench run -snapshot-interval -k8s -prom-url -atespace`: sample cluster telemetry through the job
  window into `measurements_snapshots/`; the sampler writes `system_description.json` and a
  rolled-up `measurements.json` when it stops. When no sample succeeded, `bench measure` fails and
  `bench run` exits non-zero after writing the run's artifacts. A `-snapshots-dir` outside
  `<dest>/measurements_snapshots` is refused, and an existing `measurements.json` that does not
  decode is an error rather than a file to overwrite.
- `bench spinup -stall-timeout`: fail when no new worker pod has gone Ready for that long; on any
  timeout the Ready pods' metrics are still recorded.
- `bench report`: a torn last line in a trace shard is dropped and counted
  (`trace_truncated_lines`); load parameters come from the scenario's first real job, then the
  trainer's resolved config, then its command line.
- `ate-env-api` serves `ForkEnvironment`, which copies one environment 1 to 64 times: it suspends
  the source locally, tags its snapshot with Substrate's `CreateTag` and creates each copy from the
  tag under the source's template, so every copy resumes from the source's memory and files. Copies
  are born suspended and wake on their first call. All or nothing: a failed copy deletes the others
  and the tag. The tag of a fork that succeeds stays and is returned in `source_tag`. Copies get no
  labels and no deadline from the source. Each copy gets the rules of the source's egress policy,
  read once before the suspend and written right after the copy's actor is created; a failed write
  fails the fork like any failed copy. A source with no policy gives copies with none, thus
  Substrate denies all their egress (#101). `GetServerInfo` lists `fork_environment`. The Go client
  adds `Client.Fork` and `Env.Fork`, the Python client `Client.fork` and `Env.fork`, and the CLI
  `ate-env fork <id> --count N`.
- `ate-env-api` with `--enable-tracing` stamps the environment or template each call targets on its
  server span, under the `ateattr` keys `ateapi` stamps on its actor RPCs: `ate.atespace` and
  `ate.actor.name` (the environment id), plus `ate.actor.uid`, `ate.actor.version`,
  `ate.template.name` and `ate.template.atespace` when the call has them. A name Substrate would
  refuse (over 63 characters, or not a lowercase DNS label) goes in no `ate.*` attribute. One trace
  query on `ate.actor.name` now finds an environment's `ate-env-api` spans and `ateapi`'s spans of
  its actor. No caller identity and no token go on a span; of the metadata, only `x-env-id` and
  `x-env-atespace` do, as the environment's id and atespace.
- `ate-env-reporter` takes `-enable-tracing`, which exports a root span `ate-env-reporter.tick` per
  tick over OTLP/gRPC with the control-plane calls under it, and `-metrics-listen-addr` (default
  empty: off), which serves `ate_env_reporter_poll_duration_seconds{status}` (`ok` or `error`) at
  `/metrics` on a listener of its own, without authentication. `ate-env manifest reporter` renders
  them with `--enable-tracing`, `--otlp-endpoint`, `--otlp-insecure` (both refused without
  `--enable-tracing`) and `--metrics-port`, and `--pod-monitoring` adds a `PodMonitoring` that
  scrapes the reporter every 5 s. `docs/metrics.md` has an `ate-env-reporter` section.
- `ate-env-api` takes `-router-pool-size` (`ATE_ENV_ROUTER_POOL_SIZE`, default `4`, `0` for one
  connection per guest call) to pool persistent `round_robin` gRPC connections to the `atenet`
  router instead of opening one connection per guest call, and `-reactive-wake`
  (`ATE_ENV_REACTIVE_WAKE`, default `false`) to skip the pre-flight `ensureAwake` probe for
  environments cached as awake. `StartProcessRequest` gains an
  optional `request_id` field deduplicated in `ate-env-guest` (`16,384` entries, `15m` TTL, up to
  `128` printable ASCII bytes, SHA-256 request fingerprinting). When an environment cached as awake
  is suspended outside the server under `-reactive-wake`, idempotent calls and `StartProcess` to a
  guest advertising `start-request-id` wake and retry, whereas `SignalProcess` and `StartProcess` to
  an older guest evict the cache entry and return `Unavailable`.
- `ate-env manifest --domains N`, `--node-selector key=value` and `ate-env manifest workerpool`
  (with `--domain-offset`): render one `WorkerPool` per placement domain (`<workerpool>-d0` ..
  `<workerpool>-d<N-1>`, `1 <= N <= 10000`) sharing `ate-env/workerpool=<workerpool>` in
  `metadata.labels` so one base `ActorTemplate` selects every domain and bakes one shared golden
  snapshot per image, while setting `ate-env/domain=d<i>` in `metadata.labels` and
  `spec.template.nodeSelector`. `ate-env manifest workerpool` prints `WorkerPool` manifests alone
  and advances `--domain-offset` (`offset + domains <= 10000`) across heterogeneous node pools.
  `--node-selector` refuses `ate-env/domain` and empty entries. Per-domain `WorkerPool` objects are
  a client-side workaround while Substrate's `WorkerPoolSyncer` copies only `WorkerPool` labels onto
  `Worker.labels`.
- `swebench-loader run -preflight` takes the pre-flight's knobs: `-preflight-probes-per-node`,
  `-preflight-max-rounds`, `-preflight-probe-timeout`, `-preflight-golden-timeout` and
  `-preflight-golden`. Without them the pass runs with the defaults of the `preflight` subcommand,
  as before. A `-preflight-*` flag without `-preflight`, `-preflight` without `-placement`, or a
  value out of range ends the command before it creates a file: the converted trace of
  `-convert-trace` and the schedule of `-resolve-out` included.
- `swebench-loader preflight -golden` and `run -preflight-golden` take a golden policy, with the
  meanings of `FleetConfig.preflight_golden` in the Python client: `wait` (the default, and the
  behavior until now) probes an image after the golden wait whether or not its golden is ready;
  `skip` does not wait, probes at once and records the goldens still baking as `pending`; `fail`
  waits and does not probe an image whose golden is not ready (its pairs are short with
  `golden not ready`), and `run` then ends with an error before the first task, after it wrote the
  coverage file.
- OpenHands integration: `ate_env_openhands.agent_sandbox_rl.FleetConfig` takes `preflight=True`, an
  ate-env-only field. The fleet's `run()` then puts the tasks' images on the nodes of the pools
  once, before its first pass, as `ate_env_rl.FleetConfig.preflight` does. Until now this fleet's
  own `run()` skipped the pre-flight for every strategy but `naive`.
- Python client: `FleetConfig.warm_create_budget` caps the warm creates in flight across all images
  that `setup()` and `warm_images()` warm at once, on `SandboxFleet` and `AsyncSandboxFleet`; unset
  keeps each pool's own limit. A create that waits for a slot (under `warm_create_budget` or a
  pool's own limit of 16) does not start after a teardown, `unwarm_image`, or a shrinking
  `set_pool_replicas`. `fleet.wait_pools_ready(timeout_s)` waits until each warmed image's pool
  holds its target replicas, or the timeout, and returns the ready and target counts per image
  (`PoolReadiness`) without raising (FL-14 to FL-17).
- Port proxy: a hostname form, off by default. With `ate-env-api --port-proxy-host-suffix <domain>`
  (on the Deployment: `ate-env manifest --port-proxy-host-suffix`), a request whose `Host` is
  `<port>-<id>.<domain>`, or `<port>-<id>.<atespace>.<domain>` outside the default atespace, goes to
  that environment port with its whole path and query. The caller checks are those of the path form:
  the token, or a port capability on a WebSocket handshake, `--port-proxy-atespaces`, and the
  cross-origin check, which also separates one environment port from another. The domain and each
  name below it serve environment ports only: another name there gets 400, and so does a request
  that also carries `X-Env-Id`, `X-Env-Atespace` or `X-Env-Port`. The operator provides wildcard DNS
  and TLS for the domain in front of `ate-env-api`; the manifest renders none. The domain has two
  labels or more: `com` is refused. Use a domain that serves nothing else: the ports of all
  environments are one site for a browser's cookies, and `ate-env-api` does not start when the
  domain covers `localhost`, a name of its Service or a name in `--allowed-hosts`, or when the port
  proxy is off (`--atenet-connect` empty).
- Python client: `teardown(verify=True)` on both fleets returns a `TeardownReport`: the environments
  that the reap targeted (the ones the fleet created, warm-pool ones included) and that still exist,
  with counts per status. It reads them with `ListEnvironments`, or with `GetEnvironment` per id on
  a server without it. When the reap raises, the error carries the report as `teardown_report`, or
  the verify's error as `teardown_report_error`. An environment whose delete failed stays in each
  later report of the run until a verify reads it as gone (FL-18, FL-19).
- `ListEnvironments` on `EnvironmentService`: the environments of one atespace, one page per call.
  `page_size` defaults to 100, and the server lowers a value above 1000 to 1000. `page_token` is
  Substrate's token. An optional `statuses` filter applies to each page after the server reads it,
  thus a page can hold fewer environments than `page_size`, or none, while `next_page_token` is set:
  follow the token until it is empty. Go client: `Client.List`. Python client:
  `Client.list_environments()`, which returns an `EnvironmentPage`. Labels and a label filter are
  not part of it (#29). The server reads only the atespaces that `--list-environments-atespaces`
  names (default `ate-env`; `*` means any) and answers `PermissionDenied` for another atespace.
  `ate-env manifest --list-environments-atespaces` sets the flag on the Deployment (#32).
- `Environment.create_time`: when Substrate created the environment's actor, on `CreateEnvironment`,
  `GetEnvironment` and `ListEnvironments`. Python: `EnvironmentInfo.create_time`, a UTC `datetime`,
  or `None` from a server that predates the field.
- ate-env-api: the environment store, off by default (`--environment-store=configmaps`;
  `ate-env manifest --environment-metadata` adds the flag, a Role and a RoleBinding on the
  ConfigMaps of the namespace, and the Kubernetes API token in the pod). It is where the labels and
  the deadline of an environment go, which Substrate has no field for: one ConfigMap for each such
  environment. This release has the store, the delete of the object with its environment, a sweep
  that removes an object whose actor is gone or has another uid, and the time to live (the next
  entry). No API field writes labels yet. The Role grants `list`, `watch`, `create`, `update` and
  `delete`, the calls the store makes. The store's Kubernetes client has a rate limit of its own,
  `--environment-store-qps` (default 50) and `--environment-store-burst` (default 100), not the 5
  per second of client-go's default.
- A time to live on an environment (#386), with the environment store on.
  `CreateEnvironmentRequest.time_to_live` gives an environment a deadline, its create time plus the
  value, and the new `EnvironmentService.SetEnvironmentTimeToLive` moves the deadline, counted from
  the call, or removes it with zero. `Environment.expire_time` reports the deadline on create, get
  and list. Each `ate-env-api` replica deletes the environments whose deadline is past, every 30 s,
  in any status, also suspended ones. Without `--environment-store=configmaps` a time to live is
  refused with `FailedPrecondition` and nothing is created or changed; `GetServerInfo` lists the
  feature `time_to_live` when it is on. An environment that never had a time to live has no
  ConfigMap and costs no call to Kubernetes. One sweep deletes 16 environments at a time for 30 s; a
  larger backlog is deleted by the next sweeps. A delete by deadline that Substrate refuses
  (`FailedPrecondition`) 5 times stops: the environment is not deleted, its ConfigMap gets the label
  `ate-env.dev/deadline=failed`, and one log line and the new counter
  `ate_env_api_deadline_delete_failed_total` report it. Go: `Client.SetTimeToLive`,
  `Env.SetTimeToLive`, and `TimeToLive` in the request of `Client.Create`. Python:
  `create(time_to_live=...)`, `Client.set_time_to_live`, `Env.set_time_to_live` and
  `EnvironmentInfo.expire_time`. `ate_env_e2b` does not use it yet.
- `examples/e2b-envd-layer`: an E2B-compatible sandbox from any image, with upstream envd as an
  added runtime layer. `demo.sh` builds the layer, registers the base template and runs an E2B SDK
  program on two images. `integrations/README.md` and `integrations/e2b/README.md` explain that the
  framework daemons are layers next to an unmodified root filesystem image.
- CI: the weekly workflow `e2b-drift` runs the tests of `integrations/e2b` and the Kind test of the
  E2B classes against the newest `e2b` below 3, not the version in `uv.lock`. It is not a required
  check.
- Python client: `FleetConfig(exit_hooks=True)` tears a `SandboxFleet` down once at interpreter exit
  or on `SIGINT`/`SIGTERM`, then calls the handler that was installed before (FL-5 to FL-7). Off by
  default. All such fleets share one handler per signal, and a forked child does not tear down its
  parent's run. A failed teardown keeps the `atexit` hook to retry on interpreter exit, and signals
  with disposition `SIG_IGN` are not intercepted. `AsyncSandboxFleet` refuses the option with a
  `ValueError` (#398).
- Python client: `AsyncSandboxFleet.recycle()`, and `release_all()` on both fleets, which releases
  each handle not yet released or recycled and returns how many it released; a handle whose release
  fails stays for the next call (FL-8, FL-9).
- Python client: `SandboxFleet.preflight_report()` and `AsyncSandboxFleet.preflight_report()` return
  a `PreflightReport`: a `connectivity` check, one check per loaded image's derived template and
  golden snapshot (`GetImageStatus`), and a `placement` check (`ListPlacementDomains`, narrowed by
  `node_selector` and `placement`). An RPC that the server does not serve makes its check `skipped`.
  `preflight_report(strict=True)` raises `PreflightError` naming the failed checks. `preflight()`
  does not change (FL-1 to FL-4).
- `integrations/e2b`: the package `ate-env-e2b` (e2b 2.63 to below 3, Python 3.11 or newer).
  `ate_env_e2b.Sandbox` and `ate_env_e2b.AsyncSandbox` are subclasses of `e2b.Sandbox` and
  `e2b.AsyncSandbox`: a program changes its import line and its sandboxes are environments on the
  E2B base template. `create`, `connect`, `pause`, `kill`, `get_info` and `is_running` go to
  `ate-env-api`, each with a deadline; `commands`, `files` and `pty` are the SDK's own code on envd.
  The classes override public SDK names only. Each other public method, and each argument with no
  meaning on ate-env, raises `SandboxException`, also one that a newer SDK adds. `create` refuses an
  image that does not run as root. envd has no access token, and nothing ends an environment after a
  time. The Kind E2E job runs the classes against real envd
  (`integrations/e2b/tests/test_sandbox_e2e.py`).
- `integrations/e2b`: a runtime layer with envd 0.10.2, the daemon the E2B SDK talks to inside a
  sandbox, from upstream's release binary with a checked sha256, and `hack/base-template.sh`, which
  prints the base template that runs it as a sidecar on port 49983 with the capabilities it needs.
  The task image must run as root (its `USER` is root or not set). The Kind E2E job checks the layer
  in a glibc and a musl image, over a suspend, with a file written for another user and without the
  API token, and records what envd does in an image with a non-root `USER`.
- `ate-env manifest template --add-capability NAME` (repeatable): adds a Linux capability, named
  without the `CAP_` prefix, to the container of the template's actors, on top of Substrate's
  default set. A runtime layer whose daemon starts processes as another user needs `SETUID` and
  `SETGID`. The flag accepts the names that Substrate accepts at the pin in `go.mod`
  (`ate-env manifest template --help` lists them) and fails for another name, such as `SYS_ADMIN` or
  `ALL`. A repeated name is in the template once. The capabilities are effective only for a
  container that runs as root. A derived template keeps the capabilities.
- ate-env-api: a port-proxy caller can ask the proxy to wait while a suspended environment wakes,
  with `X-Env-Wake-Wait: <seconds>` (a whole number in decimal) on the request, in the header form
  and the path form. The proxy wakes the environment before it forwards anything, with the wait of
  guest gRPC calls, and forwards the request once when the guest answers. The wait lasts at most the
  header's value or the new `-port-proxy-wake-wait-cap` (default `1m`; `0` turns it off). A longer
  wake gets the 503 with `Retry-After: 1` as before, a crashed environment 410 and a deleting one
  404 at once, and an invalid value 400. The proxy strips the header. Without the header nothing
  changes (#382).
- `ate-env-reporter` (`cmd/ate-env-reporter`): a per-cluster daemon that writes the fleet inventory
  snapshot of `internal/inventory` every `-interval` (default 5 s) to
  `gs://<-bucket>/v1/inventory/<project>/<cluster>/latest.json`, or under `-out-dir`, and keeps one
  copy per `-snapshot-interval` (default 1 h) under `v1/snapshots/`. It lists actors, workers,
  atespaces, templates and tags from the Substrate control plane (global `viewer` role) and lists
  WorkerPools and `ate-env-api` Deployments from the Kubernetes API (`list`). `/healthz` and
  `/readyz` are on `-health-listen-addr` (default `:9091`). `ate-env manifest reporter` prints its
  namespace, ServiceAccount, ClusterRole and Deployment, and with `--access-policy` the global
  `viewer` binding to merge. No image is published yet. The snapshot schema v1 gains
  `workers[].labels` and `actors[].worker_selector`, and requires `project` and `cluster` to be one
  path segment each (no `/` or `\`, not `.` or `..`); the reporter refuses such a `-project` or
  `-cluster` at start, and `-out-dir` writes stay under the directory.
- `ate-env-fleet-site`: the Runs page (`/runs`, `/runs/trainer/{id}`, `/runs/bench/{bucket}/{id}`,
  and the same under `/api/v1/runs`): trainer runs under `v1/runs/<run_id>/` in the inventory
  bucket, with their RunReport tables, the Cloud Trace link (the span's `gcp.project_id`, else
  `FLEET_TRACE_PROJECT`) and a waterfall of the run span's trace from `spans.jsonl`; and the
  benchmark bundles of the buckets in `FLEET_BENCH_BUCKETS` (`-bench-buckets`), with
  `run_window.json`, `report.json` and `system_description.json` and a mark on `_traced` folders.
  Run files, `report.html` too, download from `.../files/{name}`. The bundle folder check is now
  `schema.CheckFolderName`; `bench`'s `ValidateGCSFolderName` calls it.
- `ate-env-fleet-site`: the Actor page (`/actors/{uid}`: the actor in the snapshots, its transitions
  with a Cloud Trace link each, its crash record), the Live page (`/live` and `/api/v1/live`: the
  newest 200 transitions of the last hour, reloading every 10 s), and `/api/v1/metrics/{name}`,
  which runs one of six named PromQL queries (`requests_rate`, `create_to_ready_p50`,
  `wake_wait_p95`, `environments`, `workers`, `crashes_rate`) against Cloud Monitoring in
  `FLEET_METRICS_PROJECT`, with `project`, `cluster`, `namespace` and `window` (15m, 1h, 6h, 24h)
  filters; each query groups by project and location as well as cluster. The Cluster page links each
  actor to its page.
- `ate-env-fleet-site` (`cmd/ate-env-fleet-site`): the read-only fleet site for Cloud Run behind
  Identity-Aware Proxy. It serves the Fleet page (every cluster's `ate-env-api` deployments,
  WorkerPools, actors by state and snapshot age, stale after three reporter intervals), the Cluster
  page (deployments, WorkerPools with capacity and allocation, workers, actors filtered by atespace,
  template, state and node, templates, atespaces, tags) and a JSON API: `/api/v1/clusters`,
  `/api/v1/clusters/{project}/{cluster}` (`?nocache=1` revalidates at once) and
  `/api/v1/actors/{uid}/events` from the BigQuery view `FLEET_EVENTS_TABLE`. It verifies the IAP
  assertion against `FLEET_IAP_AUDIENCE` on every request, serves `GET` and `HEAD` only, and reads
  the snapshots from `FLEET_BUCKET`, or `-dir` for a local run with `-insecure-no-iap` on a loopback
  address. No image is published yet.
- `ate-env manifest collector` prints the fleet telemetry collector, one per cluster in namespace
  `ate-env-collector`: OTLP traces in on 4317 and 4318, out to Cloud Trace in `--project` through
  `telemetry.googleapis.com` and as gzip OTLP/JSON files under `v1/traces/` in `--bucket`. It runs
  `otel/opentelemetry-collector-contrib` 0.165.0, pinned by digest, as the Google service account
  that `--gcp-service-account` binds through Workload Identity. `ate-env manifest --pod-monitoring`,
  with `--metrics-port`, adds a Managed Prometheus `PodMonitoring` that scrapes `ate-env-api` every
  5 s.
- Pre-flight knobs on `FleetConfig` (they apply with `preflight=True`): `preflight_probes_per_node`
  (2, at most 8), `preflight_rounds` (3, at most 10), `preflight_probe_timeout_s` (600, at least a
  microsecond and at most 315,576,000,000), `preflight_golden_timeout_s` (1800) and
  `preflight_golden`: `"wait"` (the default, as before), `"skip"` (no golden wait: the images are
  probed at once and the goldens keep baking) or `"fail"` (an image whose golden is not ready is not
  probed and `run()` raises `PreflightError` before any task; the error's `coverage` is the pass's
  `PreflightCoverage`, which the fleet also records in `fleet.preflight_coverage` and the run
  report). `PreflightError` has a `coverage` attribute (None unless a pass set it) that survives
  pickling. `FleetConfig` and `PreflightWarmer` refuse the values that ate-env-api's `WarmImage`
  refuses (more than 8 probes per node, more than 10 rounds, a probe timeout below a microsecond),
  which until now showed only as a short coverage, and `PreflightWarmer` refuses a bool or a string
  for `golden_timeout` and `golden_poll` and a value that is not a bool for `golden_wait` and
  `probe_without_golden`; `swebench-loader preflight` refuses the same `-probes-per-node` and
  `-max-rounds`. `PreflightWarmer` gains `golden_wait` and `probe_without_golden`. The golden wait
  of both warmers ends at its timeout also when that is shorter than the poll interval (it ended at
  the next poll, 10 s by default). The run report's pre-flight summary gains `waited_ms` (time spent
  waiting for probe slots other passes held) and `goldens_not_ready`.
  `benchmarking/swebench/run_fleet_bench.py` gains `--preflight` and `--preflight-probes-per-node`,
  `--preflight-rounds`, `--preflight-probe-timeout`, `--preflight-golden-timeout`,
  `--preflight-golden`.
- `FleetConfig(preflight=True)`: `SandboxFleet.run()` and `AsyncSandboxFleet.run()` put every loaded
  task's digest-pinned image on every node of the pools their environments can land on (the base
  template's pools, narrowed by `node_selector` and the image's `placement` labels) through
  ate-env-api's `WarmImage`, before the strategy starts. The coverage is `fleet.preflight_coverage`;
  the run report carries its summary under the backend's `environment` block and the phases
  `preflight_images`, `ensure_template`, `preflight_golden` and `preflight_probe`. An incomplete
  pre-flight is logged and the run goes on; without the global viewer binding
  (`ate-env manifest access-policy --global`) `run()` raises `PreflightError` up front (a transient
  failure of the pool listing is repeated twice first). Tasks with `Task.template`, images routed
  through `image_templates` and images not pinned by digest are skipped; a pool's `node_slots`
  bounds the probes per node. `BackendDriver.preflight_images()` is the hook (the mock backend has
  nothing to warm). The Kind E2E grants the binding and runs a `sliding` fleet with the flag on.
- `swebench-loader plan-placement` takes the output of
  `ate-env placement-domains --template <base> --json` as its `-domains` file: `workers` and
  `worker_namespace` are kept in the plan (and read by `ate_env_rl.ImagePlacement`, which now
  refuses a domain field of the wrong type where it read a falsy one as absent), a domain with
  `workers` gets a per-node `node_slots` of `min(the worker's capacity, 3) x workers per node` (a
  stand-in until Substrate reports what a node sustains), and `-node-cache-bytes` supplies the cache
  budget for domains that carry none (a zero budget is refused). `image-placement.json` (schema v1)
  gains the two optional domain fields.
- `swebench-loader plan-placement` skips a pool of `ate-env placement-domains --json` that no
  selector addresses: workers that share no label, a shared label with an empty value, workers that
  report no node. It prints each as `skipped pool <namespace>/<name>: <reason>` and plans over the
  rest; a file whose pools are all skipped is an error. A hand-written domain with the same fault is
  refused, and so is a malformed entry (a negative count, a planner field set, an empty label key, a
  worker count that overflows `node_slots`) in a skipped pool.
- Python client: `Client(credentials=...)` connects to ate-env-api over TLS with the given
  `grpc.ChannelCredentials`, as the Go client can with `DialOptions`. Without it the channel stays
  plaintext.
- `swebench-loader run -domain-width N`: in eval mode with `-placement`, runs N tasks at a time in
  each placement domain, a closed loop per domain, in place of `-width` across the run. Replay k of
  an image goes to the k-th of its domains (`EnvBackend` `DomainFor` and `CreateInDomain`). The run
  records the `domain_width` label, so `report -arm` keeps runs with different domain widths apart,
  and no `width` label, so reps may differ in `-width`. `load_max_concurrent` is the sum over the
  domain queues of N, or of a queue's tasks when it has fewer. `run_fleet_bench.py` refuses
  `--label placement` and `--label domain_width`, as the loader does.
- `swebench-loader run -preflight`: with `-placement`, runs the pre-flight over the plan inside the
  same command before the run (the `preflight` subcommand's defaults), writing
  `preflight-events.jsonl` and `preflight-coverage.json` next to the run's events (above an
  `events/` directory, never in it); an incomplete pre-flight is logged and the run goes on, as it
  does after a complete one that could not delete all its probes (the log then says so and counts
  them), a cancelled one ends the command with an error.
- Reports carry `validity.evidence`: the inputs Validity Rule 1 held on (a complete pre-flight
  coverage, the prewarm events, the node cache delta), in `report.json` and `report.md`.
- `bench` scenarios take `preflight: {plan, coverage}` (the coverage path relative to the scenario
  file): for a warm footing `bench run` puts the named coverage into the bundle as
  `preflight-coverage.json`, writes no synthetic `prewarm` event, checks that the coverage names the
  plan when both are given, and the report's evidence names the coverage by its place in the bundle.
  `scenario.schema.json` takes `preflight` (at least one non-empty path) and `footing` (`warm` or
  `cold`), and `Scenario.Validate` refuses any other `footing` too, so `bench` fails on one at load.
- `bench validate -preflight-coverage PATH` gives single-file validation (`-report`) a coverage
  file; a bundle's own (`-dest`) was already found.
- Harbor provider (`integrations/harbor`): `python -m ate_env_harbor.warm <tasks-dir>` (and
  `examples/harbor/run-tb2.sh warm`) warms a dataset's images before a run: it ensures the derived
  template of each (class template, image) pair the tasks use, waits for the golden snapshots and
  puts the images on every node of a placement domain (`--selector` or `--domain`) with `WarmImage`;
  one line per pair, `--json` for the report, exit 1 when a pair is not on every node, 2 for a usage
  error.
- Harbor provider (`integrations/harbor`): `--ek worker_selector=key=value,...` (the
  `worker_selector` kwarg; a string in the syntax of `ate-env create --worker-selector`, or a
  mapping) pins a job's environments to a worker pool. Substrate ANDs the labels with the template's
  own selector, and `ate_env.json` records them.
- `run-in-cluster.sh` bakes a `-placement` plan into the loader image next to the dataset (under the
  plan's own file name, so the run's `placement` label tells plans apart) and rewrites the flag to
  the baked path; relative paths resolve against the caller's directory.
- Go client: `clients/go/README.md` covers the Go client API and operations in the Python README's
  section order, with compiled examples in `clients/go/example_test.go` (`go test` runs
  `ExampleNewClient`, which needs no server).
- guest: `Process.timed_out` (`optional bool`, set on every exited process) is true when the guest
  killed the process at `StartProcessRequest.timeout` or its default timeout, and false for any
  other exit, so an OOM kill at the deadline no longer reads as a timeout. The Go client
  (`ShellResponse.TimedOut`), the Python client (`ProcessInfo.timed_out`, `ShellResult.timed_out`,
  `ExecResult.timed_out`) and the swebench loader use it, and fall back to the exit-137 heuristic
  only for a guest that predates the field.
- Go client: `ClientOptions.MetricsRegisterer` registers the Prometheus histograms
  `ate_env_client_exec_seconds{status}`, `ate_env_client_suspend_seconds{status}` and
  `ate_env_client_ready_to_first_command_seconds{status,source}` (`source="direct"`, shared
  `0.05`–`600` s buckets), idempotently per registerer (importing `clients/go` now links
  `github.com/prometheus/client_golang/prometheus`). `Env.StartProcess` emits a
  `<TraceServiceName>.start_process` span (`Env.Run` keeps `exec` without nesting `start_process`),
  the first `Run` or `StartProcess` on an `Env` sets `ate_env.first_command=true`
  (`AttrFirstCommand`), `exec` sets `ate_env.timed_out` (`AttrTimedOut`), and `WriteFile` /
  `ReadFile` record `ate_env.file.size` only when the transfer completes without error, matching
  `ate_env_rl.Env`.
- `swebench-loader report` and `bench report`: `fault_classification` in `report.json` (top level
  and per job), in `stats.jsonl` (an `infra_fault_rate` measurement on the trial row and a
  `fault_classification` row) and in `comparison.md` (an `Infra Fault Rate` column). Each failed
  rollout lands in one of three tiers: infrastructure before the episode (`create_timeout`,
  `no_capacity`, `image_pull_unpack`, `transport_error`, `other`), policy during it (`nonzero_exit`,
  `command_timeout`, `guest_oom`, left out of the rate) and infrastructure during it
  (`wake_resume_failure`, `sandbox_crash`, `snapshot_restore_failure`, `eviction_preemption`,
  `other`), with the faults a retry recovered and one example error per category; an `other` row is
  an error no matcher names yet. `infra_fault_rate` is the infrastructure drops over all rollouts,
  held against a `target_rate` of 2%. A report written before the field exists has no classification
  and the renderers say so. `swebench-loader report -thresholds` takes `max_infra_fault_rate`, which
  fails the comparison at or above the rate, and when the candidate has no classification.
- ate-env-api: `-wake-state-read-cap` (default 5 s) bounds each control-plane state read during a
  wake; 0 or less means the default.
- Go client: end-to-end suites in `clients/go/e2e_test.go`, gated by `ATE_ENV_GUEST_TARGET`
  (`TestE2EGuestDaemon`, the 24 guest-daemon cases of `test_guest_daemon.py`, run in `ci-go`) and
  `ATE_ENV_API_TARGET` (`TestE2EFullStack`, the 5 client cases of `test_full_stack.py`, run in
  `e2e-kind`).
- Go client: `env.DefaultAtespace`. The client no longer imports `internal/ate`, and with it
  `internal/routertls` and Substrate's API package (`go.ate.dev/substrate/api/ateapi/v1`);
  `hack/verify/go-client-deps.sh` keeps it that way in the Go CI job.
- Go client: a guest call (a process or file call) that failed because the environment cannot start
  returns a `*env.StartError` with the `Reason` (`env.StartFailureCrashed`,
  `env.StartFailureNoCapacity`), the status `Code` and the `EnvID`, from the `ate-env-start-failure`
  trailer ate-env-api sets, as the Python client's `SandboxStartError`. It is read on unary and
  streaming calls (the `Recv` of `Process.Output` included), on the client's own connection and on a
  `GRPCConn`. `env.Retryable(err)` reports whether the work can succeed on a fresh environment, with
  the Python client's table. New sentinels `env.ErrInvalidArgument`, `env.ErrPermissionDenied` and
  `env.ErrFailedPrecondition` (an `ErrProcessExited` error also wraps `ErrFailedPrecondition`).
- Python client: `SweBenchSource` (a SWE-bench-style Hugging Face dataset, default
  `R2E-Gym/SWE-Bench-Verified`; reads only the `limit`/`offset` slice into memory, and an `offset`
  past the end reads no tasks; `name=` picks a config; `keep_row=True` keeps the row under
  `metadata["ds"]`; needs `pip install datasets`, imported on `load()`), `ImageListSource` (an image
  manifest, one task per image) and `read_bytes()`. `JsonlSource` and `ImageListSource` read `gs://`
  objects through `google-cloud-storage` when installed, else `gcloud storage cat` or `gsutil cat`.
  No new dependency.
- Python client: task sources and dataset-row parsing. `load_tasks()` and `add_tasks()` (and their
  `AsyncSandboxFleet` forms) take `image_field=` and `id_field=` (a dotted path, several paths tried
  in order, or a callable), or a `TaskSource`: `ListSource` and `JsonlSource` (a UTF-8 JSON-lines
  file, local or `gs://`; a bad row names its file and line). By default a row's image is read from
  `image`, then the R2E-Gym and SWE-bench keys (`docker_image`, `image_name`, under `metadata` and
  `env_config.entry` too), and its id from `task_id`, `id` or `instance_id`, so SWE-bench rows load
  without mapping. An id is never made up from a row's position. `extract_image`, `row_to_task`,
  `to_tasks` and `FieldSpec` are public. What changes for an existing dict row is under Changed.
- `ate-env manifest template --sidecar-env NAME=VALUE`: a variable that only the `--sidecar`
  processes get. The container carries it as `ATE_SIDECAR_ENV_NAME`; the guest takes it out of its
  own environment before it starts anything and gives `NAME` to the sidecars only, thus the commands
  that ate-env-api starts do not inherit it (`internal/sidecarenv`). Needs a guest image with this
  change: the template also carries the guest flag `-sidecar-env-required`, thus an older guest
  exits at start instead of running the sidecars without the values. The OpenHands base template
  passes `OH_SESSION_API_KEYS_0` this way; a base registered with the key in `--env`, and each
  template derived from it, must be deleted and registered again (`RECREATE=1` in
  `examples/openhands/demo.sh`).
- ate-env-api: `ListPlacementDomains` (the worker pools a worker selector can address: labels,
  nodes, workers, slots per node, from Substrate's workers; with a `template`, only the pools its
  worker selector matches) and `WarmImage` (server-streaming: puts one `rootfs_image` on every node
  of one domain with probe environments it creates, resumes, holds until `RUNNING`, reads the node
  of and deletes, round after round; a probe event each, then the coverage). Features
  `placement_domains`, `warm_image`. `ate-env placement-domains`,
  `ate-env warm-image <image> --worker-selector k=v`; `ate-env manifest access-policy --global`
  prints the global viewer binding listing workers takes; Go client `ListPlacementDomains`,
  `WarmImage`; Python `list_placement_domains()`, `warm_image()`, `PlacementDomain`, `WarmProbe`,
  `WarmImageCoverage`; an `ImagePlacement` plan's domains are `PlacementDomain` too, thus a plan can
  carry what `list_placement_domains()` returns. A `nodes` above the distinct nodes of the workers
  the selector matches is `InvalidArgument` when the server can list them, the per-node cap
  multiplies the count the workers report for every call on the selector, and only the missing
  global viewer binding leaves a request's `nodes` trusted. A probe's create and resume are retried
  within the probe's timeout on the transient failures of a loaded control plane (`Unavailable`,
  `DeadlineExceeded`, a derived template not visible yet), its delete on `Aborted`, `Unavailable`
  and `ResourceExhausted`; the probes a call could not delete (a `CRASHED` one cannot be, today) are
  listed in the coverage's `undeleted_probes` for a sweep, which `ate-env warm-image` prints and
  exits non-zero on. `ate-env-api -warm-max-probes-per-node` (default 2) caps the probes in flight
  per node of one worker selector across calls; a request's `probes_per_node` above it is refused,
  and the coverage's `waited` is the time its rounds waited for slots.

- `benchmarking/swebench/run-r2e-swebench.sh`: the mixed R2E-Gym + SWE-bench recipe, with
  `make-r2e-dataset.py` (R2E-Gym `CommandAdapter` manifests), `run_fleet_bench.py` (the Python
  `SandboxFleet` arm) and the `r2e-swebench` skill and `REPORT_TEMPLATE.md`;
  `swebench-loader run -strategy none|naive|sliding|pipelined` and `-window-size`,
  `swebench-loader render-plan`, `swebench-loader report -md` over several runs (the arm table), and
  the `-atenet-*` and `-ateapi-*` flags of the direct Substrate backend.
- `run-r2e-swebench.sh --collect-telemetry` (`COLLECT_TELEMETRY`): each arm scrapes the node image
  caches before and after, harvests the `atelet` restore records, takes a `bench measure -k8s`
  snapshot every `--measure-interval` seconds (`MEASURE_INTERVAL_SEC`, default 60) and ends in
  `bench report -dest`, which folds it all into one `v1` bundle; `--ate-endpoint`, `--prom-url`,
  `--preflight-coverage` and `--footing` feed the reap, the measurements and the validity rules.
  `--validate-bundle` runs `bench validate` on each bundle; `--gcs-bucket` (`GCS_BENCHMARK_BUCKET`,
  never in the repository), `--gcs-folder`, `--gcs-nickname` and `--gcs-dry-run` upload it with
  `bench upload`. `--trace` traces the loader (`-enable-tracing` on the Go arms,
  `traces/{r2e,swe}.jsonl` on `--client python`) and `--otlp-endpoint` names the collector.
  `run-in-cluster.sh` takes the same as environment variables (`COLLECT_TELEMETRY`, `ARTIFACT_DIR`,
  `MEASURE_INTERVAL_SEC`, `SAMPLE_CACHE`, `ATE_ENDPOINT`, `PROM_URL`, `PREFLIGHT_COVERAGE`,
  `FOOTING`, `ENABLE_TRACING`, `VALIDATE_BUNDLE`, `GCS_BENCHMARK_BUCKET`, `GCS_BENCHMARK_FOLDER`,
  `GCS_BENCHMARK_NICKNAME`, `GCS_DRY_RUN`), and `LOADER_NODEPOOL` / `LOADER_TOLERATION_KEY` to pin
  the loader Job to a node pool and tolerate its taint.
- `run_fleet_bench.py --enable-tracing` and `--trace-out PATH`: the Python arm points the client's
  trace recorder at `traces/<job>.jsonl` next to its events, one `v1` `TraceEvent` line per sandbox
  operation; a bundle with a trace uploads to a `_traced` folder.
- `bench report -dest` joins the raw `atelet_restores.jsonl` into `restores` and writes
  `restore_timings.jsonl` from it, so `bench validate` and the upload carry the samples. When shards
  share one bundle (`r2e` and `swe`), the run tags merge, `load_*` totals and the dataset tag
  `r2e-dataset+swe-dataset`, instead of keeping the last shard's, and a dataset tag loses its
  `/var/run/ko/` prefix. `bench reap -prefix run-` writes `run` as the run id of
  `events/reap.jsonl`, and `bench upload` copies the bundle's files into `gs://<bucket>/<folder>/`
  itself, not into a `<folder>/<dir>/` subdirectory.
- `swebench-loader run -task-order round` (eval): run replay k of every image before replay k+1
  instead of an image's replays back to back, which with `-placement` had sent them to one node at
  once. The default `image` order is unchanged and records no label; a `round` run records
  `task_order=round`, which `report -arm` compares, so the two orders do not pool. `round` is
  refused with `-strategy`, which plans its own order. With `-domain-width` the order applies in
  each domain's queue. `run_fleet_bench.py` refuses `--label task_order`, as the loader does.
- swebench-loader: `run -delete-rate` caps the environment deletes per second through ate-env-api
  (default 200; 0 removes the cap), and a delete the bucket rate-limits (429, `ResourceExhausted`)
  is retried with backoff for up to two minutes instead of failing. The run records the cap as the
  `delete_rate` label, so `report -arm` keeps runs with different caps apart.
- `swebench-loader run -placement image-placement.json`: each create carries the worker selector of
  one of its image's domains, round-robin per image (`EnvBackend` `WithPlacement`);
  `report -preflight-coverage` feeds the pre-flight's result to Validity Rule 1, which takes a
  complete pre-flight as prewarm evidence on warm footing and fails on an incomplete one.
- `swebench-loader preflight`, the PreflightWarmer: from an image placement plan, ensures each
  image's derived template, then per domain, as each golden becomes ready, probes every node of the
  domain with the image (one `WarmImage` call per image and domain, see Changed) until each node has
  run it, `-image-concurrency` images at once; `preflight-events.jsonl` and
  `preflight-coverage.json`. `EnvBackend` gains `CreateWith(CreateOptions{WorkerSelector})`, `Node`,
  `ImageStatus`, `EnsureImageTemplate` and `WarmImage` (the last three are the `ImageWarmer`
  interface); `domains.json` takes an optional `node_slots` per domain.
- ate-env-api: `GetImageStatus` and `EnsureImageTemplate`, the ActorTemplate derived for a
  `rootfs_image` and the state of its golden snapshot (`NONE`, `PENDING`, `READY` with the tag,
  `FAILED` with the reason); ensure creates the template, which starts the bake, with no
  environment. Feature `image_status`; `ate-env image-status <image> [--ensure]` (`image-status`
  joins the reserved environment ids); the Python client's `image_status()` and `ImageStatus`; the
  Go client's `ImageStatus` and `EnsureImageTemplate`.
- `examples/Qwen3.5-397B-A17B-verl`: the agentic GRPO recipe from 2 to 16 GPU nodes with profiles
  for Qwen3.5-35B-A3B and Qwen3.5-397B-A17B, steps of thousands of trajectories, and guarded verl
  patches for 64K responses.
- uni-agent provider `ate_env`: `start_wait_s` (wait for sandbox capacity instead of failing),
  `startup_concurrency` (a job-wide start-up gate through one Ray actor per job, which also reclaims
  orphaned environments) and `stop_retry_s` (retry deletes while the actor is mid-operation).
- `uni_agent_substrate.datasets --shuffle-seed` for datasets sorted by repository;
  `resolve_images.sh` `MODE=hubapi` (Docker Hub tags API, no pulls), `MODE=arapi` (Artifact Registry
  listing) and `MIRROR_NAME_SEP`.
- Python client: `ate_env_client_ttfi_seconds` (time to first instruction: the ask for a sandbox to
  the first command being issued) and `ate_env_client_{grade,read_file,write_file}_seconds`
  histograms, so the sandbox latency breakdown exists without a trace; `exec(..., phase="grade")`
  marks a grading command explicitly.
- `bench report` reads the Prometheus histograms before trace-derived stats; traces are the
  fallback, and each `Stat` records its `source` (`prom` or `events`). The histograms count only
  when sampled through the run window (two or more samples per series: the `measurements_snapshots/`
  copy loop; PR #252 adds the sampler flags); a single post-run scrape holds one sample and is
  skipped. The Python client also records `<family>_max_seconds` and `<family>_min_seconds` gauges,
  which give the report an exact max and min where buckets only bound them.
- Python client: `FleetConfig.node_selector` is sent as every environment's `worker_selector`, and
  `FleetConfig.placement` adds labels per task image;
  `SubstrateBackendDriver(worker_selector=, placement=)` and `worker_selector_for(image)`.
- Python client: `ate_env_rl.PreflightWarmer` fills the node caches an image placement plan
  (`ImagePlacement`, from `image-placement.json`) describes: ensures each image's derived template,
  then per domain, as each golden becomes ready, probes every node with the image through
  `warm_image()` (see Changed); `PreflightCoverage` writes `preflight-coverage.json` in the loader's
  schema. `Observer.record_phase()` and the phases `preflight_golden`, `preflight_probe`.
- `swebench-loader plan-placement`: an image placement plan (`image-placement.json`) that assigns
  each task image to placement domains (worker pools a per-environment worker selector addresses)
  under each node's image-cache budget, largest image first, with replication and a hot rule from
  the schedule's demand; `domains.json` describes the domains.
- ate-env-api: `worker_selector` on `CreateEnvironment`, labels the worker pool must carry, ANDed
  with the template's own selector (`Actor.worker_selector`, so it holds for wakes too); `node` and
  `worker_selector` on `Environment`. `ate-env create --worker-selector key=value`,
  `ate-env get <id>` (`get` joins the reserved environment ids); `worker_selector=` on the Python
  client's `create()` and `node`, `worker_selector` on `EnvironmentInfo`.
- Observability across the stack, all off by default except the run report; see
  [docs/observability.md](docs/observability.md).
- Python client: OpenTelemetry tracing behind the `tracing` extra (`TracerConfig`,
  `FleetConfig.tracing`, `ObservabilityConfig.enable_tracing`). `ate_env_client.*` and
  `ate_env_fleet.*` spans, W3C `traceparent` on every gRPC call, context carried across `LoopRunner`
  threads and `process_parallel`.
- Python client: `ate_env_rl.observability`. `fleet.report` is a `RunReport` (per-phase count, total
  and max, claims, task outcomes, warm replicas) with `summary()`, `to_dict()` and
  `write(report_dir)`; `ate_env_fleet_*` and `ate_env_client_*` Prometheus series behind the
  `metrics` extra, served by `serve_metrics(port)`.
- ate-env-api: `--enable-tracing` (OTLP over `OTEL_EXPORTER_OTLP_*`, trace continued to ateapi and
  the guest) and `--metrics-listen-addr` (off by default, for example `:9090`) serving the
  `ate_env_api_*` families documented in [docs/metrics.md](docs/metrics.md).
- `ate-env manifest`: `--enable-tracing`, `--otlp-endpoint`, `--otlp-insecure` and `--metrics-port`.
- ate-env-guest: `--enable-tracing` and `--enable-metrics`
  (`ate_env_guest_process_duration_seconds`).
- Go client: `ClientOptions.TracerProvider` and `TraceServiceName`, `NewTracerProvider`, the `Attr*`
  span attribute keys, and `Client.Get`.
- Go client: `ShellRequest.Poll` runs a command without holding a stream through the router:
  `Env.Run` starts the process, polls it (50 ms doubling to 2 s, ten consecutive `Unavailable` or
  `DeadlineExceeded` polls tolerated), reads the output once after the exit, and kills the process
  if it returns first. `Poll` is off by default, and `Run` streams as before.
  `ShellResponse.Duration` and `TimedOut` (exit 137 at or past `Timeout`, the Python client's
  heuristic), in both modes.
- Go client: `ClientOptions.Connections` dials that many connections (0 and 1 mean one). `Create`
  and `Env` hand them out round robin, and an `Env` sends every call on the connection it got; the
  other `Client` calls round robin. `ClientOptions.DialOptions` adds gRPC dial options to every
  connection the client dials, after its own, as the Python client's `channel_options`. Both are
  errors with `GRPCConn` (`Connections` above one). `Close` closes every connection the client
  dialed. The swebench-loader's `-connections` uses `Connections`.
- Go client: `Env.Atespace`, `Env.Info`, `Process.Env` and `Process.Info`, as the Python client's
  `Env.atespace`, `Env.info()`, `Process.env` and `Process.info()`.
- swebench-loader: `run -enable-tracing` records every event as a span under one
  `swebench-loader.run` span; the JSONL is unchanged.
- `examples/grpo` and the NeMo Gym rollout benchmark record their phases with the client's
  `Observer` and write the run report to `REPORT_DIR`. `examples/grpo/report.py` also reads that
  report; it keeps reading the old per-event JSONL for one more release.
- `benchmarking/telemetry_report`: builds a self-contained HTML report from run reports, OTLP/JSON
  spans and Prometheus or collector metrics.
- Release publishing for `ate-env-rl`: `clients/python` derives its version from the Git tag
  (`setuptools-scm`) and is published to PyPI via OIDC Trusted Publishing when a GitHub Release is
  published; `hack/release/create-release.py` drafts release notes and cuts draft releases (see
  [docs/release.md](docs/release.md)).
- `integrations/nemo-gym`: the provider implements NeMo Gym's `SupportsSandboxIndependentUploads`,
  which `SandboxSession.expire` needs to stop a running harness. `upload_file` and `download_file`
  use a gRPC connection of their own, so a file transfer no longer queues behind running commands at
  ate-env-api's `-max-concurrent-streams`. The suspend and the state reads of a park use that
  connection too, because a transfer waits for the park of its sandbox.
  `uploads_independent_of_execs()` is false for a provider built with a caller-owned `client=`.
- Python client: `ate_env_rl.adapters.r2egym`, the R2E-Gym adapter (`make_fleet_repo_env`,
  `fresh_eval_env`, `r2egym_command_files`; `AteEnvRuntime` and `AteEnvRepoEnv` are built on first
  access), moved from the OpenHands integration so a caller without OpenHands installs only
  `ate-env-rl`. Python >= 3.10, no extra dependency: R2E-Gym itself is still installed from its
  checkout and imported on first use.

### Changed

- Go and Python clients: the `ate_env_client_*` histograms in both SDKs and the Python
  `ate_env_fleet_*` latency histograms gain `0.01` and `0.025` s buckets (`SEC_BUCKETS`, 10 ms to
  600 s) for sub-50 ms operations; server and guest histograms keep 50 ms to 600 s.
- The `ttfi` event from traces and the loader now ends when the first command is issued, matching
  `ate_env_client_ttfi_seconds`; the former span (through the first command's return, which holds
  the boot or wake wait) is the new `ttfic` event, and atelet restore records pair against it.
- `swebench-loader preflight` and `ate_env_rl.PreflightWarmer` warm the nodes through
  `ate-env-api`'s `WarmImage`, one call per (image, domain), instead of creating, running and
  deleting the probes themselves. The server's retries, per-node cap across calls
  (`-warm-max-probes-per-node`, which also bounds `-probes-per-node` / `probes_per_node`) and
  `undeleted_probes` now apply to both, the coverage's `waited_ms` is filled, and a call the control
  plane cuts off is repeated with its own run id, for up to the probe timeout from the first failure
  and nine attempts, unless its stream showed every node already. A pair's coverage is the sum of
  its attempts (the nodes of all, the counters added up). The server holds a call's probes in memory
  only, so an api server that restarts under a call leaves them: every probe a broken call streamed
  is listed in `undeleted_probes` (the loader's pass then exits non-zero and the Python coverage is
  not `clean`), and each log line about a cut-off call carries the call's run id, which prefixes its
  probes' names. The golden wait, the fan-out over domains and images (`-image-concurrency`,
  `node_slots`), the events file and the coverage file are unchanged. The pass's run id plus the
  `-<domain>-<image>-<attempt>` indexes it appends per call (the plan indexes of the pairs the pass
  warms, in base 36) must fit ate-env-api's 20 characters; a longer one is refused up front: the
  default run id fits 46,656 domains with 1,679,616 images. The probe timeout bounds a probe's
  create, resume and node read; the delete has the server's own 60 s. The pre-flight needs an
  `ate-env-api` with the `warm_image` feature (every release since #235).

- The two examples outside `examples/` moved there: `internal/examples/env` is
  `examples/env-lifecycle` (`go run ./examples/env-lifecycle`) and
  `clients/python/examples/quickstart.py` is `examples/python-quickstart/quickstart.py`.
  `make verify-layers` (`hack/verify/layers.py`, in the Go CI job) fails a change that puts an
  example outside `examples/`, a third-party framework import outside `integrations/` and
  `examples/`, an undeclared import in the Python client, or a Go import across the layers of
  `docs/dev/code-layout.md`.
- Python client: `server.address` drops a `dns:///` or `passthrough:///` scheme, as the Go client
  does.
- Python client: `SubstrateEnvClientRuntime.exec_async` and `exec` raise a non-retryable
  `SandboxProtocolError` for a `PERMISSION_DENIED` or `FAILED_PRECONDITION` guest error
  (`ProcessExitedError` included), as the Go client's `Retryable` classifies them; it raised a
  retryable `InfrastructureError`.
- Go and Python clients: shared vectors in `proto/testdata/client-parity` (executable, semconv mode,
  `rpc.*` attributes, image ref, error mapping with `retryable`, metric families, RPC coverage)
  replace the tables that each suite mirrored by hand (Go parity PR 7).
- Go client: every error keeps the gRPC status in its chain, thus `status.Code(err)` now reports
  `codes.NotFound` for an `env.ErrNotFound` error, and `codes.FailedPrecondition` for an
  `env.ErrProcessExited` error, instead of `codes.Unknown`. The `Recv` of `Process.Output` returns
  the SDK's errors instead of the raw status error; `status.Code(err)` still reads it.
- Releases after v0.1.0 no longer build or publish the OpenHands agent-server layer
  (`oh-agent-server-layer`). Build it from `integrations/openhands/layer` and push it to your own
  registry (see `integrations/openhands/README.md`). The v0.1.0 image
  (`oh-agent-server-layer:1.55.0-v0.1.0`) gets no updates: it predates the #267 security re-lock. An
  org admin can delete the package.
- Built against Substrate `v1.0.0` (`b34fbee7`, 2026-11-05), from `475f49b0`. The control plane API
  is unchanged for ate-env (`MintActorCertificate`, which ate-env never called, is gone). Three
  runtime changes reach a template. Since `5d226a50` the container runs as the image's `USER` in its
  `WORKDIR` (before: root in `/`); `ate-env-guest` sets no user, so a `--rootfs-image` with a
  non-root `USER` runs the guest, the processes it starts and its sidecars as that user, and gVisor
  snapshots of such templates from before the upgrade do not restore: recreate them. Since
  `fd576d34` `/tmp` and `/dev/shm` are a `tmpfs` on both runtimes (`/dev/shm` 64 MiB on gVisor,
  `/tmp` capped at half the actor's memory) and `/run` comes from the image; files an image ships
  under `/tmp` are hidden, and gVisor snapshots from before it, goldens included, do not restore.
  Since `17fa8586` `securityContext.capabilities.add` accepts 12 capabilities only; ate-env
  templates set none. The Kind e2e installs Substrate with `ate-setup --kind deploy ate-system`,
  since Substrate removed `hack/install-ate-kind.sh`, and `make check-substrate-head` now checks
  `release-1.0` by default (`ARGS=main` checks upstream `main`). We do not promise to always track
  stable Substrate versions, so later releases may drift beyond a stable Substrate release;
  cross-check each sandboxenv-rl release's notes.
- `ate-env manifest template`: `--snapshots-bucket` is optional. Without it the template names no
  `snapshotConfig.storageLocation` and its snapshots go to the cluster's `--snapshot-location`. With
  it, ate-api-server needs the `PerTemplateSnapshotLocation` preview gate and the template must be
  created with `kubectl-ate --preview`; ate-env-api sends the same opt-in when it derives a template
  from such a base. Substrate since `d86746d8` rejects the field without the gate, so a base
  template created earlier with a bucket must be recreated without one on a cluster that has the
  gate off.
- Python client: renamed distribution package from `ate-env-client` to `ate-env-rl` and import
  module from `ate_env` to `ate_env_rl`.
- Python client: `warm_pool` pools the actors it created before it raises `SandboxStartError`. An
  overlapping `warm_pool(wait=True)` counts the actors another call is still creating and can return
  before the pool is full.
- Python client: `unwarm_pool`, and a `resize_pool` that shrinks the pool, cancel `warm_pool` calls
  in flight for that pool: those calls delete the actors they create instead of pooling them.
- Python client: `load_tasks()` and `add_tasks()` read a dict row as follows. The id changes rename
  a row that loaded before, so `acquire()` by id and stored results see the new id.
  - Only `instance_id`: loads with that id (was `ValueError`).
  - No image: `ValueError` (was `KeyError('image')`).
  - Image under `docker_image`, `image_name`, or those keys under `metadata` or `env_config.entry`:
    loads (was `KeyError('image')`).
  - Image with surrounding whitespace: stripped.
  - Blank `image`: the next key is tried (was the image `""`).
  - Non-string image, such as `123`: `ValueError` (was `Task.image == 123`).
  - One-element list id: unwrapped, `["one"]` gives `"one"` (was `"['one']"`).
  - Bool id: refused (was `"True"`).
  - Dict or multi-element list id: skipped for the next key (was its `str()`).
  - Blank or non-string `template`: no template (was the value).
  - Whitespace-only or binary id: skipped for the next key (was the value); a UTF-8 bytes id is
    decoded (was `"b'...'"`).
- Python client: the R2E-Gym adapter's logger is named `ate_env_rl.adapters.r2egym` (was
  `ate_env_openhands.r2egym`); a logging configuration keyed on the old name must follow.
  `ate_env_openhands.r2egym` stays as a re-export of the new module, with the same names.

### Fixed

- `ate-env-api`: `-authz-policy-file` refuses a member that names no principal an authenticator
  returns (`CA-81`, Ref #415). `mtls:spiffe://*` matched every mTLS principal of every trust domain,
  and `mtls:spiffe://td` (no path), `mtls:spiffe://TD/a` (upper-case trust domain),
  `mtls:spiffe://td:*` and `oidc:a b:x` (bad provider name) matched none. Such a policy now ends the
  process before it serves, and the reload of such a file keeps the last valid policy.
- `ate-env-guest`: a `StartProcess` call that fails (missing binary, missing or non-directory `cwd`,
  non-executable file) no longer leaves its two spool files in `TrackerConfig.LogDir` (`WF-29`, Ref
  #415).
- `guest/process`: a second `Tracker.Close` call, sequential or concurrent, returns without a panic.
  Before, it panicked with `close of closed channel` (`WF-35`, Ref #415). `Close` still stops only
  the pruner and leaves running processes running.
- `ate-env-guest`: a `WriteProcessInput` stream to a process that reads none of its stdin (pipe or
  PTY) now returns within 1 s when its caller cancels or disconnects, also while it waits behind
  another stream, and writes nothing after it returns. Before, the handler held the stdin lock until
  the process read or exited, and a later close-input waited behind it. On a PTY whose terminal
  input queue stays full for 500 ms, close-input now returns `DeadlineExceeded` and leaves stdin
  open, so a later close-input can deliver EOT; before, it blocked (`WF-30`, Ref #415).
- `ate-env-api`: an MCP tool call on an environment that was deleted and created again with the same
  id no longer fails with `Canceled: grpc: the client connection is closing` on the replica that
  deleted it. `internal/mcp.NewHandler` builds the MCP server of each request on the guest
  connection that `ate.Client` pools at that time, instead of caching it per `<atespace>/<id>`
  around the connection that the delete closed (`AE-48`, Ref #415).
- `ate-env-rl` (`SandboxHandle`): in benchmark modes (`ENV_BENCH_MODE=measure` or `trace`),
  fleet-acquired handles now run a `true` readiness probe (shared across concurrent `exec_async`
  callers on the same handle) before recording `ttfi` and `ready_to_first_command` on the first
  `exec` / `exec_async`, so the server-side boot/wake wait is captured in
  `ate_env_client_ttfi_seconds` (and trace-derived `ttfi`) instead of inflating the first
  command's `exec` latency. Probe time is subtracted from the command's timeout budget, and probe
  failures or timeouts are reported through the standard `exec` error telemetry path; production
  (`off`) mode is unchanged (#18).
- `ate-env-api`: `CreateEnvironment` (with `rootfs_image`), `EnsureImageTemplate`, and `WarmImage`
  (checked once at entry before its probe rounds) no longer use a derived template found with
  `delete_time` set in Substrate. They release the per-template lock and wait up to 30 s (within the
  request deadline) for the template to disappear or be replaced, then create or reuse a live
  template. If no poll observes it gone or replaced before the 30 s deadline (no new poll is
  scheduled once 200 ms or less remains, and no read starts at or after the deadline), the call
  returns `Unavailable` naming the template and creates no actor. Recreating a failed derived
  template now keeps the old template for cold boots only when `delete_time` is unset. Once
  `delete_time` is observed on a failed template, recreate bounds its write-lock wait, delete
  retries, and reads before `NotFound` by the remaining 30 s budget and retries transient delete
  errors and `Aborted` within it, and a later call resumes a stuck delete after the 10-minute
  backoff when no environment uses it. For a non-failed template or a persistently refused delete,
  run `kubectl-ate delete actor-template` to finish it. With both `--template-gc-idle=0` and
  `--environment-store` off, a `CreateEnvironment` that names a template directly without
  `rootfs_image` still reads no template (`docs/plans/ate-env-api/acceptance-criteria.md`, `TG-8`,
  `AE-5`, issue #44).
- `ate-env-guest`: the stop of a sidecar no longer waits the 5 s grace and then sends `SIGKILL` when
  the only processes left in the sidecar's process group are zombies. On Linux, signal 0 still
  reaches such a group. It exists when the guest is not PID 1 and PID 1 does not reap, as in a
  container without an init. The guest now reads the members from `/proc` (and `/proc/<pid>/task`
  when a thread-group leader is dead, so a process with a live worker thread still counts as alive),
  skips processes outside the target group whose `/proc/<pid>/stat` it cannot read because of
  permissions (for example another user's process under `hidepid=1`), and counts a group of zombies
  as exited. Unreadable members of the target group still fail alive. Each restart of a sidecar and
  the shutdown took 5 s more there, and `TestRunSidecarRestartsAndStopsWithContext` failed (#320,
  #336).
- `guest/filesystem`: confined file reads and writes reject symlinks that resolve outside the
  configured workspace root with `PermissionDenied`. `os.Root` also rejects absolute symlinks even
  when they point inside the root, and relative symlinks that leave and re-enter it. Processes
  without `CAP_DAC_OVERRIDE` or `CAP_DAC_READ_SEARCH`, including root in default Substrate actors,
  need read permission on traversed directories.
- `ate-env-rl` (`SubstrateBackendDriver`): cancelling `_delete_unpooled_after_teardown` or
  `_delete_abandoned` with `torn_down=True` while awaiting TTL removal in two-loop mode now drops
  TTL renewal immediately via `remove_nowait` so an abandoned actor cannot keep renewing if no
  background delete runs (#288).
- `benchmarking/swebench/run-in-cluster.sh` and `benchmarking/swebench/run-r2e-swebench.sh`: select
  the loader pod by `batch.kubernetes.io/controller-uid=<job-uid>` instead of `job-name=<job>`
  (retrying transient `kubectl get job` errors and validating the UID format before switching
  selectors) so reusing a `RUN_ID` does not attach to a still-terminating pod from an earlier run
  (falling back to `job-name=<job>` with a stderr warning if the Job UID cannot be read).
- `ate-env-rl` (`SubstrateBackendDriver`): `_return_popped` now returns whether the actor was torn
  down under the same lock hold so a concurrent reap of another run cannot cause cancelled recycles
  or failed/cancelled unpooled releases to drop TTL renewal for a held environment (#236).
- `ate-env-rl` (`SubstrateBackendDriver`): cancelling a post-teardown unpooled delete outside
  `close()` now retries deletion in a deduplicated background task instead of leaving the
  environment live until another run reaps (which previously leaked indefinitely when
  `time_to_live_s=None`) (#246).
- `ate-env-api`: on `SIGTERM` or an interrupt, the server lets the requests in flight end before it
  exits. It closes the listener, sends GOAWAY on each HTTP/2 connection and waits up to 20 s. After
  that it closes the connections that are still open, and a gRPC call that is cut there ends with
  `Unavailable`. A second signal during the wait ends the process at once, with exit status 143 for
  `SIGTERM` and 130 for an interrupt. Before, every gRPC call in flight failed at once, for example
  on each rollout of the Deployment. A call that had no response headers yet got `Unknown`
  (`unexpected HTTP status code received from server: 200 (OK); malformed header: missing HTTP content-type`),
  and a stream that had them got `Internal` (`server closed the stream without sending trailers`).
  The 20 s fit the 30 s that Kubernetes gives a pod by default, and the manifest of
  `ate-env manifest` keeps that default. A pod with a `terminationGracePeriodSeconds` below about 25
  s can be killed before the drain ends (docs/plans/ate-env-api/acceptance-criteria.md, AE-40 to
  AE-43, #250).
- `ate-env-api`: `ProbeEnvironment` now returns `RUNNING` and `GUEST_PROBE_UNREACHABLE` when a probe
  try returns `Canceled` at or after `ProbeRunningBudget` expiry while the caller context is live.
  Before, a try that returned `Canceled` at the exact budget deadline before Go's context timer set
  `tryCtx.Err()` returned `Canceled` instead, unlike budget-capped re-reads
  (`docs/plans/ate-env-api/acceptance-criteria.md`, `AE-26`, `AE-32`, #267, Ref #140).
- `clients/python`: with `FleetConfig.time_to_live_s` set, a `release(recycle=False)`,
  `unwarm_image` or pool shrink cancelled after the renewal thread took the environment out of
  renewal, but before the call received it, no longer leaves the environment owned and unrenewed.
  The environment goes back into renewal, unless `close()` or a reap ran since the call started
  (`docs/plans/fleet-sdk/acceptance-criteria.md`, FL-42, issue #277).
- `clients/python`: fixed two two-loop TTL renewal cancellation races and closed-loop pending-call
  cleanup in `SubstrateBackendDriver` and `_TtlRenewalController`. Cancelling `release_async`,
  `unwarm_pool_async`, or `resize_pool_async` while awaiting `restore_after_failed_delete_async` now
  restores TTL renewal on the controller loop. Cancelling `acquire_async` while awaiting
  `report_warm_claim_not_found_async` now removes the expired actor from `_owned_actors` and the
  renewal set and records the pooled loss once. `recover_if_loop_closed` now resolves stale
  `_pending_calls` and `_pending_teardown_futs` for the abandoned injected loop, removes those
  teardown targets from `_entries`, and records their teardown generations in both the non-empty and
  empty-entries paths (`docs/plans/fleet-sdk/acceptance-criteria.md`, FL-42, FL-45, FL-48, FL-49,
  Ref #132).
- `clients/python`: with `time_to_live_s` set, `SubstrateBackendDriver`
  `release_async(recycle=True)` now deletes an actor that left TTL renewal instead of pooling it. A
  reap cancelled after its TTL removal leaves its actors owned and unrenewed. Before, recycling one
  of them put it back in the warm pool, and the next run that claimed it got no renewal and could
  see it expire mid-rollout (`docs/plans/fleet-sdk/acceptance-criteria.md`, FL-41, issue #287).
- `clients/go`: a follow of the output (`Run` without `Poll`, `Wait`) no longer reopens the stream
  when a server failure such as `PermissionDenied` arrives as the output window ends. It returns the
  failure from that attempt, as the Python client does. A resumable failure there, such as
  `Unavailable`, now counts against the reopen budget and `ate_env.output_resumes` (#245).
- `ate-env-guest`: a `StreamProcessOutput` stream of an exited process that the pruner forgets
  before the stream reads all its output now fails with `NotFound` and the message
  `process "<id>" not found`, as a new stream after the prune does. Before, the stream read the
  removed spool as its end and sent the `exit` message with the rest of the output missing. The Go
  and Python clients report it as a lost process (`ProcessLostError`). A stream that has already
  read all the output still ends with the `exit` message
  (docs/plans/resumable-exec/acceptance-criteria.md, RS-48, issue #244).
- `clients/python`: a `timeout` of `float("inf")`, or a number too large for a float such as
  `10**400`, now raises `ValueError` before any RPC. This covers `Client.list_environments`,
  `delete`, `set_egress_policy`, `check_egress`, `probe` and `server_info`, `lost_sandbox_error`,
  and the `Env`, `SandboxHandle`, `SubstrateEnvClientRuntime` and Harbor calls that pass their
  `timeout` to them. Before, grpc did not send a call with an infinite `timeout`. It failed the call
  with `DEADLINE_EXCEEDED`, so `lost_sandbox_error` returned `None` with no probe. `10**400` raised
  `OverflowError`. A negative number that a float rounds to `-0.0`, such as `Fraction(-1, 10**400)`,
  now raises `ValueError` too. Before, it was accepted as a `timeout` of zero. The `ValueError`
  message now starts with `ate_env_rl: timeout must be a finite number of seconds, zero or more`. A
  caller that forwards an infinite budget to these calls, such as Harbor with
  `network_policy_timeout_sec=float("inf")`, now gets this `ValueError`. Before, it got the error of
  the failed call (docs/plans/egress-policy/acceptance-criteria.md, EG-46, #239).
- `clients/python`: a finite `timeout` above 100 years (3,153,600,000 s), as seconds or as a
  `timedelta` such as `timedelta.max`, now raises `ValueError` before any RPC in the same calls. A
  `timeout` of exactly 100 years is accepted. Before, grpc did not send a call when
  `time.time() + timeout` reached 11 April 2262, about 235 years from 2026. It failed the call with
  `DEADLINE_EXCEEDED`, so `lost_sandbox_error` returned `None` with no probe. A `timeout` between
  100 years and that limit worked before and is now refused. For no deadline, pass `None`. Code that
  forwards a budget above 100 years to these calls fails in a new way. `reap_by_label` and
  `reap_orphans` (`deadline_s`), Harbor `set_network_policy` (`network_policy_timeout_sec`) and the
  E2B `update_network` (`request_timeout`) raise the `ValueError`. `ate-env-fleet reap --deadline-s`
  exits 2 with its text. Without a `deadline_s`, a `delete_timeout_s` above 100 years reports each
  delete as failed with its text. The fleet feature check wraps it in `PreflightError`
  (docs/plans/egress-policy/acceptance-criteria.md, EG-46, #239).
- `ate-env-api`: a guest call to an environment that is larger than every eligible worker now counts
  as no-capacity. Substrate `v1.1.0` answers `the actor is larger than every eligible worker` for
  it, and `ate-env-api` matched only `no worker has room for the actor`. With
  `-wake-no-capacity-grace`, the call now fails after the grace with `ResourceExhausted` and the
  `ate-env-start-failure: no-capacity` trailer. Before, it waited the whole `-wake-budget` and had
  no trailer. Without the grace the call still waits the wake budget
  (`docs/plans/ate-env-api/acceptance-criteria.md`, `WF-25`, issue #255).
- `CreateEnvironment`, `EnsureImageTemplate` and `WarmImage` with a `rootfs_image` now rebake, at
  once, a derived template whose golden snapshot failed when the request names the same digest from
  another repository (compared without tag or digest). The derived name keeps only the digest, so a
  create that named a reachable registry used to wait out the 10-minute backoff on a template that
  failed on an unreachable one. Each failing repository triggers an immediate rebake at most once
  per 10-minute backoff (shared across replicas when `--environment-store=configmaps` is enabled, or
  per replica otherwise), and a template that environments use is still kept.
- `clients/python`: `Client`, `SubstrateBackendDriver`, and the `reap_by_label`, `reap_orphans`, and
  `verify_by_label` helpers (sync and async) now unwrap `ate_env_rl.config.SecretStr` bearer tokens
  (such as `FleetConfig.auth_token`) instead of sending `Bearer **********`, and
  `SubstrateBackendDriver` stores the unwrapped `str` on `auth_token`. `SecretStr("")` opts out of
  `SUBSTRATE_ENV_AUTH_TOKEN` and `SUBSTRATE_ENV_AUTH_TOKEN_FILE` like `""`, and other non-`None`,
  non-`str` `auth_token` values (including foreign `SecretStr` types or a `SecretStr` whose
  `get_secret_value()` does not return a `str`) now raise `TypeError` without including the value in
  the error message (docs/plans/caller-auth/acceptance-criteria.md, CA-51, Ref #226).
- `clients/python`: simultaneous `SIGINT` signals to `ate-env-fleet` now cancel in-flight RPCs,
  print `ate-env-fleet verify` guidance on stderr, and exit `130` without stalling in shutdown or
  printing teardown tracebacks; repeated `SIGTERM` signals during shutdown also keep
  `ate-env-fleet verify` guidance and exit `143`. Post-signal async cleanup is bounded to `5` s and
  can be aborted immediately by a follow-up `SIGINT` or `SIGTERM` arriving at least `1` s after the
  first signal (docs/plans/fleet-sdk/acceptance-criteria.md, FL-75, #205).
- `ate-env-guest`: `StreamProcessOutput` reads at most 1 MiB of a spool at a time and sends each
  read as one `stdout` or `stderr` message. Before, it sent all output since the last read as one
  message, and a read of more than 4 MiB (a 10 MiB spool, a PTY spool, the single output read of Go
  `ShellRequest.Poll`) failed with `ResourceExhausted` at gRPC's default receive limit. Offsets keep
  their meaning, and clients that concatenate the messages get the same bytes. A caller that decodes
  each message on its own can see a multibyte character split across two messages, as it already
  could at a pipe boundary. A read with `follow` false stops at the spool sizes of its first read,
  so a process that writes faster than the client reads cannot keep it open. Task images need the
  new guest (docs/plans/resumable-exec, RS-1, RS-2, RS-46, #44).
- swebench-loader: with the default `-trajectory`, `render-plan` and `run` check the kind of every
  selected instance (#10). Only `command` rows run `command-default`, and a mix of `command` rows
  and another kind fails before the run, naming one instance of each. Before, the first row alone
  picked the trajectory, and a mixed selection failed with a template error.
- `swebench-loader run -park fork` with `-access direct` on Substrate creates each copy from a Tag
  (#72). Before, it named the source's snapshot UUID as the copy's `source_tag`, and every fork
  failed with `FailedPrecondition` ("Tag not found"). Now the source is suspended locally, its
  snapshot tagged `fork-<16 hex>`, and the copy created from that tag under the source's template
  and worker selector, as `ForkEnvironment` does. The tag of each fork stays. A failed fork deletes
  its tag, and also the copy when a create cut off had stored it.
- ate-env-guest: `SignalProcess` and `WriteProcessInput` report that a process has exited only after
  its concurrency slot is free (#25). Before, they could return `FailedPrecondition` ("has exited")
  from the error of a system call (`ESRCH`, `EPIPE`, a closed pipe or PTY) while the slot was still
  held, or while the process still ran, and a `StartProcess` that followed at
  `MaxConcurrentProcesses` got `ResourceExhausted`. On such an error they now wait up to a second
  for the guest to record the exit, and end that wait with `Canceled` or `DeadlineExceeded` when the
  caller's context ends. If the exit is not recorded by then, `WriteProcessInput` returns "stdin ...
  is closed" and `SignalProcess` succeeds, since nothing is left to signal. `SignalProcess` also
  reaches a process that moved to another process group and left its old group empty, so a kill and
  the timeout now end it.
- ate-env-guest: `ResizeProcess` on a process that has just exited returns `FailedPrecondition`
  ("has exited") once its concurrency slot is free (#37). Before, it returned `Internal` ("use of
  closed file") while the guest was still recording the exit. It waits for that as `SignalProcess`
  does, and succeeds if the exit is not recorded within a second, since no terminal is left to
  resize.
- swebench-loader: the step loop's park (`-mode steps` without `-strategy` and without the
  working-set flags) sends a suspend again when it fails with a transient error: gRPC `Unavailable`,
  `DeadlineExceeded`, `Unknown`, `Internal` or `Aborted`. It pauses `-wake-backoff` between
  attempts, doubling up to five times that, and stops when the next pause would end after
  `-wake-budget`: at most 20 attempts with the defaults. Before, the first such error failed the
  suspend. The `suspend` event covers every attempt and the pauses and carries `attempts`; the
  report counts it as `retried`.
- `bench report -dest` finishes on runs with tens of millions of events. It reads the event files
  once, one file at a time. Of the events it keeps only the `ttfic` and `wake` fields that the
  restore join reads, and only when the bundle has `atelet_restores.jsonl` or
  `restore_timings.jsonl`. Before, it held every event file and every parsed event in memory, and it
  recounted the live environments on each event. `bench report <events.jsonl>` had the same recount
  and held the file in memory; it now streams the file. The output of both does not change.
- Python client: `close_async()` on the caller's loop ends an image pre-flight
  (`FleetConfig.preflight`, `preflight_images_async`) at once, also one that is between two
  requests: in its pool-listing backoff, in the golden poll, in a warm call's backoff, or between
  two batches. Before, the pre-flight woke after the close. From the listing backoff it dialed a new
  client, warmed the pools and left that client open until the next close. From the other sleeps it
  returned a short coverage (or `PreflightError` with `preflight_golden="fail"`), and `setup()` or
  `run()` went on to create environments on a new client. It now stops with `CancelledError`; a
  pre-flight started after the close runs as before. The sync `close()` from another thread ends it
  too, also on a caller's `client` and before the pass dialed its own (before, that `close()`
  returned without a cancel), and a pre-flight that starts while a close runs cannot escape the
  cancel.
- Go client: `Env.Run` returns `ctx.Err()` (`context.Canceled` or `context.DeadlineExceeded`) when
  the context ends while `StartProcess` is in flight or while the streaming output is followed, as
  the polled run already did. Before, those paths returned the gRPC `Canceled` or `DeadlineExceeded`
  status, which `errors.Is(err, context.Canceled)` does not match; this also made
  `TestRunPollCancelKillsGuestProcess` flaky (#333).
- Python client: `SandboxFleet.run()` keeps the error of a failed run when the teardown at its end
  also fails. Before, the teardown's `InfrastructureError` replaced it in each strategy (`none`,
  `naive`, `sliding`, `pipelined`): a `KeyboardInterrupt` from a task or a failed warm came out as
  "could not delete N environment(s)". The teardown error is now logged as a warning and the run's
  error is raised; after a run that succeeded, the teardown error is raised as before. This is the
  rule `with fleet:` already follows. `with fleet:` on a `SandboxFleet` now also logs the teardown
  error it does not raise, as `async with fleet:` on an `AsyncSandboxFleet` does; before, it dropped
  it without a trace. `SandboxFleet.close()` logs a backend close error when the teardown also
  failed; it raises the teardown error, as before.
- `internal/benchmarking/schema/v1/scenario.schema.json` describes every field `bench run` reads: it
  lacked 41 of them (`description`, `seed`, `window`, `overlays`, and fields of the SUT, job, window
  and overlay blocks), required a job's `kind` where `mode` is accepted, and refused the `hold`,
  `snapshot` and `release` park policies, so the scenarios under `benchmarking/scenarios/` did not
  validate against it. A test now fails when a scenario type gains a field the schema lacks, or when
  a field's type, a `$ref` target or an element type differs.
- `validate_schema.py` without the `jsonschema` package enforces `anyOf` (it accepted a scenario job
  with neither `kind` nor `mode`), and `--schema` takes the names `scenario`, `measurements`,
  `node_cache` and `restore_sample`.
- `swebench-loader preflight -events-dir <run>/events` writes its two files to `<run>`, next to the
  shards directory, as documented, where it wrote them among the shards; `-out` and `-coverage-out`
  on one path are refused.
- `swebench-loader preflight -events-dir <run>/events` writes its two files to `<run>`, next to the
  shards directory, as documented, where it wrote them among the shards; `-out` and `-coverage-out`
  on one path are refused.
- `ate_env_openhands.agent_sandbox_rl.SandboxFleet.run` tears down once in its own `finally`.
  Before, a `preflight()` or `plan()` failure of the `sliding` or `pipelined` strategy on the last
  pass skipped the teardown, because those strategies call both before their own `try`. The pools
  the caller warmed (`warm_image`, `set_pool_replicas`) and the environments whose earlier delete
  failed then stayed. The pools of earlier `sliding` or `pipelined` passes were not among them:
  those strategies drain each window after use. When a pass fails and the teardown fails too, `run`
  raises the error of the pass (a `PreflightError`, a `KeyboardInterrupt`) and logs the teardown
  error; a teardown error after clean passes still raises.
- Go and Python clients: the executable attribute (`ate_env.command.executable`) splits shell
  operators (`;`, `&`, `|`, `&&`, `||`, redirections) and skips comments, so an assignment after an
  operator or in a comment is never recorded. It holds the first command of a compound line
  (`cmd1 && A=s cmd2` gives `cmd1`) and records nothing when an assignment's value or a redirection
  target holds `$` or a backtick (`A="$(echo my secret)" cmd`, `<<<"$(echo my secret)" cmd`) or when
  a redirection has no target or is followed by an operator (`2>&1<<<x cmd`). A quoted or escaped
  character is never shell syntax (`"A=b" x` is not an assignment, `2''>out` has no fd number,
  `'(' x` gives `(`), a carriage return is part of a word as in bash, and a name longer than 255
  bytes records nothing. An arithmetic command (`((x+1))`), or a command word that holds `{` or `[`
  (a brace expansion such as `{mysql,-pSEKRET}`, an array subscript), records nothing. Two cases
  that recorded a name now record nothing: an argv list whose first item is an assignment
  (`["API_KEY=s3cr3t", "python3", "x.py"]` gave `python3`), and a first word that holds `=`, `$` or
  a backtick (`./a=b` gave `a=b`).
- `preflight-coverage.json` (schema v1) gains two optional fields per image, `undeleted_probes` and
  `waited_ms`, the ones `WarmImage`'s coverage already carries. `swebench-loader preflight` and
  `ate_env_rl.PreflightWarmer` list the probes whose delete failed there (and the probes of a call
  that broke before it reported its deletes) instead of only logging them, so an operator has the
  list to sweep. The loader's pass exits non-zero naming them even when the coverage is complete;
  the Python `run()` returns normally with `complete` still `True`, and `PreflightCoverage.clean`
  (`complete` and no `undeleted_probes`) is the flag to gate a run on; `shortfall()` names the
  leftovers in both.
- `swebench-loader preflight` and `ate_env_rl.PreflightWarmer` no longer delete an environment whose
  name a probe collided with: the probes are `WarmImage`'s, which reports a name that exists as a
  failed probe and leaves it alone (the warmers create and delete nothing themselves). The default
  run id is `pf-<6 random characters>`, unique per pass, as `WarmImage`'s is, instead of the fixed
  `pf`.

- ate-env-guest: the concurrency slot of a process is released before its exit is observable,
  through the exit message of the output stream or `GetProcess`. A caller that chains a wait and a
  start at `MaxConcurrentProcesses` no longer gets `ResourceExhausted` from the start (#332).
- `bench run -overlay`: every behavioral overlay field now takes effect. Before, only
  `prewarm_policy` (the footing) and `warm_pool_size` (the acquisition source) did; `park`,
  `park_policy`, `prefetch`, `lookahead_steps`, `snapshot_mode`, `sut`, `env_vars` and `flags` were
  read and dropped, and `warm_pool_size` did not reach the manifest's `pool_size_per_image`. An A/B
  pair that set those fields compared two equal runs, so it gives different results after the
  upgrade. `flags` reach each real job's `trainer_command` only, as `-name=value`; the ate-env-api
  arguments come from `sut.extra_args`. `snapshot_mode` sets the jobs' snapshot loop and does not
  change their park policy, and a cold `prewarm_policy` keeps the base pool size. The executed
  schedule's prefetch hints come from the schedule generator's function, so a job gets the same
  hints with and without an overlay; the generator now honors a job's `lookahead_steps` (it always
  looked one step ahead), which changes `schedule.json` for a job with `lookahead_steps` above 1.
  `system_description.json` `overlays[0]` records the resolved `park_policy`, `snapshot_loop`,
  `prefetch` and `lookahead_steps`, because `schedule.json` on disk stays the base schedule on both
  sides of a pair, and the overlay's inputs in three fields: `sut_overrides` holds its
  `sut.extra_args`, and the new `flags` and `env_var_names` hold its `flags` and the sorted names of
  its `env_vars`; an `env_vars` value never reaches the file, which `bench upload` publishes. A pool
  size from the overlay (`warm_pool_size` or `sut.pool_size_per_image`) turns `sut.pool_enabled` on
  unless the overlay sets it, so `pool-on` on a base with the pool off acquires from its pool;
  before, both arms of `pool-on,pool-off` acquired cold on such a base. The simulated acquisition
  source now follows the scenario's footing and pool fields with and without `-overlay`: a run
  without one on a scenario with `footing: cold` or `sut.pool_enabled: false` records `cold_start`;
  before, it always recorded `warm_pool`.
- `bench run`: the `prewarm` event, `lifecycle_policy` and the footing Validity Rule 1 checks follow
  the acquisition source, with and without `-overlay`. Before, the three followed the scenario's
  `footing` alone, so a pool on a cold or omitted footing recorded `warm_pool` tasks beside
  `mode: "ephemeral"` and no `prewarm` event, and `sut.pool_enabled: false` on a warm footing
  recorded `cold_start` tasks beside `mode: "prewarmed"`.
- `bench run`: a job with `prefetch: false` emits no `prefetch_hint` events, with and without
  `-overlay`. Before, the base schedule's hints ran unless the overlay set `prefetch` or
  `lookahead_steps`. `schedule.json` on disk stays the base schedule.
- `bench run -overlay`: an `overlays:` entry in the scenario takes its name from the map key, as
  documented; an inner `name` must match the key. Before, an entry without an inner `name` failed
  the scenario's validation. A name must not be `.`, `..` or hold `/` or `\`, and a pair needs two
  different names; before, `../x` wrote outside `-dest` and `pool-on,pool-on` overwrote arm A with
  arm B. `flags` need a real job with a `trainer_command`; before, a `trainer_manifest` job dropped
  them while `overlays[0].flags` recorded them as active. An empty `env_vars` or `flags` name is an
  error, and so are a `prewarm_policy` other than `warm`, `cold` or `none`, a `snapshot_mode` other
  than `sync`, `async`, `none`, `off` or `disabled`, a negative `warm_pool_size` or
  `lookahead_steps` and a `sut` the scenario's own rules reject; before, `prewarm_policy: "off"` or
  `warm_pool_size: -4` was dropped and the run kept the base footing. A negative
  `sut.pool_size_per_image` or `sut.max_active_pods` is an error on the scenario's `sut` and on an
  overlay's `sut`, as the schema says; before, an overlay's negative count was dropped, and one on
  the scenario's `sut` reached a `system_description.json` that fails its schema. `overlays[0]`
  `park_policy`, `prefetch` and `lookahead_steps` come from the closed-loop jobs; before, an
  open-loop job, which ignores them, could leave them unset.
- `scenario.schema.json` lists every `sut`, scenario and window field (`pool_enabled`,
  `pool_size_per_image`, `overlays`, `footing`, `seed`, `description`, `window`, `cooldown_steps`
  and the rest). Before, a scenario with one of them failed the schema with "unexpected additional
  properties" although `bench run` accepted it. The schema rejects an empty `env_vars` or `flags`
  name in an overlay, as `bench run` does, and a decoded scenario marshals an `overlays:` entry
  without its empty `name`, so the output passes the schema; before, it emitted `name: ""`.
  `validate_schema.py` enforces `propertyNames` when the `jsonschema` package is absent, and so
  `allOf` and `minProperties`; before, its fallback skipped the three keywords, so an empty
  `overlays` key, a `variants` entry of any shape and an empty `measurements` object passed it. The
  fallback now fails on a schema keyword it does not enforce instead of skipping the rule.
- swebench-loader: the working-set counters in `report.json`. In a `-park fork` run, `created`
  counts the golden base after its create and each child after its fork, and `retired` counts a base
  whose suspend failed or that lost the race to another cold acquire of its image; before, `created`
  counted one per cold image and no child, thus `retired` ran far above it. In a
  `-park suspend-async` run, a parked sandbox whose local suspend failed is deleted and counted in
  `retired`, and the next task of its image goes to a cold create; before, that task failed with the
  suspend error: one more in `failed`, and a tier 1 dropped rollout in `fault_classification` next
  to the tier 3 `snapshot_restore_failure` the suspend event already carries, thus
  `infra_fault_rate` goes down by those drops. A prewarmed sandbox the pool deletes counts in
  `retired` too, and an acquire cancelled while its parked sandbox is still suspending puts the
  sandbox back in the pool, or retires it when the pool filled up while the acquire waited, instead
  of leaving it behind or evicting a settled sandbox for it. The pool deletes a sandbox it gives up
  on in the background and the run's cleanup waits for those deletes, thus a slow delete does not
  hold the acquire that goes on to a cold create; a delete that fails is logged with the sandbox id.
  A `-prefetch` run cancelled while a prewarm is in flight waits for the prewarm at cleanup and
  deletes the sandbox it made, instead of leaving it parked in a pool already closed. An acquire
  whose context expired before it ran leaves the pool as it is and counts nothing, and a
  `-park fork` acquire whose fork fails counts no hit; before, both could count a hit for a task
  that got no sandbox. A task whose acquire fails (a cancelled run, a fork error, a failed base
  suspend) or whose trajectory does not render is recorded as failed and the run goes on to its
  cleanup; before, the task event crashed the loader on the missing trajectory before the cleanup
  ran, and the step's sandboxes and a prewarm in flight stayed behind.
- swebench-loader: a step the guest kills at its timeout (exit 137 at or past the deadline) fails
  the task and stops the trajectory, as `run_fleet_bench.py` does on its `TimeoutError`. Before, the
  Go arm marked the step ok and ran on, so the two arms disagreed on `failed`.
- `integrations/nemo-gym`: `create` seeds a `bytes` value of `SandboxSpec.files` unchanged. NeMo Gym
  `main` allows `str | bytes` there (binary files such as images), and a `bytes` value failed the
  create with `AttributeError`.
- `integrations/nemo-gym`: `exec(user=...)` no longer raises `ValueError`. NeMo Gym `main` sends
  `user` on many commands (the Harbor environment server's default user, `user="root"` from the
  transfer helpers), and each one failed. The provider now probes the image once per sandbox and
  runs the command through `sudo -n -u <user>` when the image's user has a passwordless sudo, or
  through `su` when the image runs as root; a user that is the image's own runs as is. An image with
  neither, one whose sudo wants a password, and a uid under `su` return code 125 with
  `error_type="user_switch_unavailable"`, which Gym's transfer helpers answer by running as the
  default user.
- `integrations/nemo-gym`: `serialize_handle` waits for an idle park that is under way, and an idle
  park that finds the sandbox shared once it holds the parking lock does nothing. Before, a
  descriptor could name a sandbox the owner was still parking, and the borrower's first command
  failed with `error_type="sandbox"`.
- `integrations/nemo-gym`: concurrent `exec(user=...)` calls on a new sandbox share one user probe.
  Before, each ran its own.
- ate-env-api: `WarmImage` deletes a probe whose create the control plane commits after the probe's
  delete (a create attempt cut off by its deadline, a cancel or `Unavailable` while the control
  plane queues, even when a later attempt made the probe). Before, such a probe stayed `SUSPENDED`,
  untracked and missing from `undeleted_probes`. The delete of such a probe is now repeated for a
  short settle window, and each round lists the atespace once before it gives its probe slots back
  and deletes any of its probes that appeared later. When that list fails, those probes are listed
  in `undeleted_probes`. A create that the control plane commits after the settle window and the
  round's list still leaks and is not listed. A round with such a probe holds its slots about 2 s
  longer, and a cancelled call returns about 2 s later.
- OpenHands layer: security re-lock of the agent-server dependencies for the open Dependabot alerts:
  pillow 13.0.0, pypdf 6.21.4, pyasn1 0.6.5, certifi 2026.10.23, fastmcp and fastmcp-slim 3.4.11,
  oauthlib 4.0.1, setuptools 84.2.1. filelock stays at 3.32.7, because each stable litellm from
  1.104 requires filelock<4.0. `lock.sh` now starts from the committed lock and passes its arguments
  to `uv pip compile`.
- ate-env-api port proxy: both forms forward the path exactly as sent when it holds bytes such as
  `{ } | ^` or raw UTF-8. They were re-escaped, and an escaped slash next to them was decoded:
  `/a{b%2Fc` reached the daemon as `/a%7Bb/c`. The path form now matches its routing prefix on the
  path as sent, so an escaped slash in the prefix no longer routes to an environment.
- Python client: `RunReport.to_dict()` keeps every phase's `0 <= max_s <= total_s <= count * max_s`.
  It rounded `total_s` and `max_s` to 0.01 separately, so 3 phases of 0.004 s reported `total_s`
  0.01 and `max_s` 0.0. `max_s` now rounds up to the next 0.01 and `total_s` stays between `max_s`
  and `count * max_s`, which can leave it one float step off the 0.01 grid (5 x 0.09 s gives
  0.44999999999999996). `summary()` prints the same rounded values (#273).
- swebench-loader `-park-each`: the last step deletes each environment right after its replay
  instead of suspending it (unless `-keep`). A 37,000 environment run suspended them all, one more
  snapshot upload each. The cleanup then deleted them in one burst at about 1,850 per second; 15,031
  deletes failed on GCS 429 and leaked.
- swebench-loader: `-park suspend-async` suspends locally through ate-env-api (`SuspendLocal`: the
  call returns once the snapshot is on the node and the upload goes on in the background), as it
  already did through direct Substrate access. It sent a durable suspend and waited for the upload:
  p50 0.8 s, p95 9 s, max 46.5 s over 180,000 suspends in one run. `-park-each` parks with
  `suspend-sync` and `suspend-async`, which it silently skipped, and rejects `fork`. A run that
  parks with `suspend-async` or `fork` (whose park is a local suspend too) checks that ate-env-api
  serves `suspend_mode` before it starts. `report` takes `park_mode` from the run's `park` label, so
  a `-park-each` run, which records no `park` event, reports `suspend-async` or `suspend-sync`
  instead of `suspend`.
- ate-env-api: deriving an image template from a base that already has a non-image volume named
  `guest`, or a mount at or under `/ate`, fails with `InvalidArgument` naming the clash, instead of
  creating a template that Substrate rejects for a duplicate volume or nested mounts.
- ate-env-api: deriving an image template from a base that already mounts the guest image volume
  fails with `InvalidArgument` when another volume is mounted at or under `/ate` or the guest is not
  mounted exactly once at `/ate`, instead of creating a template whose guest is not alone at `/ate`.
  It also fails when the base's command does not start the guest from the mount (no command, or a
  first argument that is not the guest binary under `/ate`, such as `/ko-app/ate-env-guest`),
  instead of creating a template whose guest is not found at boot, and when its guest volume's image
  is not pinned by digest, as a base that runs the guest as its image already must be.
- ate-env-api: a guest call that waits for its environment to wake keeps waiting through a transient
  control-plane error on the state read (`Unavailable`, `DeadlineExceeded`, or `ResourceExhausted`
  such as a quota) instead of failing at once with it. A slow state read no longer holds the wait
  past `-wake-budget`, and no longer delays the probe that ends a no-capacity run past
  `-wake-no-capacity-grace`. A state read that hangs without an error is cut at
  `-wake-state-read-cap`, and the wait probes again instead of sitting with no probe until
  `-wake-budget`. When all reads are cut, the wait probes once per `-wake-state-read-cap` plus
  backoff and ends at `-wake-budget` with `Unavailable` "while UNKNOWN".
- ate-env-api: a guest call whose caller context cancels or expires while its wake probe is parked
  at the router returns `Canceled` or `DeadlineExceeded` instead of treating the unwoken environment
  as awake and recording `create_to_ready` and `wake_wait` as ready.
- ate-env-api port proxy: the path form (`/v1alpha/envs/<id>/ports/<port>/...`) forwards the rest of
  the path exactly as sent; it re-escaped `! ' ( ) *` (`/report(1).txt` reached the daemon as
  `/report%281%29.txt`) when the path held no other escape.
- ate-env-api: a `CreateEnvironment` whose derived image template was created by a concurrent call
  for another image (two digests sharing their first 12 hex digits) fails with `FailedPrecondition`
  instead of running that image.
- ate-env-api: a base template whose guest command climbs out with `..` (`/../ko-app/ate-env-guest`)
  is re-rooted under `/ate` instead of deriving templates whose guest is not found at boot.
- Python client: environments no longer outlive `teardown()`. A recycle, `warm_pool` call or failed
  warm claim that overlaps a teardown deletes its environment instead of pooling it, and the
  warm-replica gauge stays equal to the warm pool. An environment whose delete fails or is cancelled
  stays owned, and the next `reap` of any run deletes it. An environment that an `acquire` creates
  while its own run's teardown runs is also deleted by the next `reap` of any run, unless the caller
  releases it first.
- Python client: an `acquire` cancelled while its environment's create is in flight, for example by
  its own `timeout_s`, no longer leaks the environment if the create reached Substrate. The driver
  keeps it, and the next `reap` of any run deletes it; if a teardown ran during the create, the
  driver starts its delete in a background task, which `reap` and `close()` wait for (next entry).
- Python client: a warm claim that pauses in `get()` across its own run's teardown and then creates
  an environment, or claims one that another run pooled after the teardown, no longer leaves that
  environment under the torn down run id: the next `reap` of any run deletes it, unless the caller
  releases it first. `reap` and `close()` now wait, up to
  `SubstrateBackendDriver(background_delete_timeout_s=10.0)`, for the background deletes that
  cancelled `acquire` and `warm_pool` calls start, so a teardown no longer returns, and `close()` no
  longer stops the event loop, with such a delete in flight. A delete still running at the deadline,
  or one that failed since the last such wait, is named in the `InfrastructureError` the reap raises
  (and in a warning from `close()`), and its environment stays tracked for the next `reap` of any
  run. `background_delete_timeout_s` must be a finite number `>= 0`; `0` means no wait.
  `LoopRunner.stop()` waits for the tasks a cancel handler starts before it stops the loop.
  `close()` first cancels the calls still in flight on its own event loop, so the delete of an
  `acquire` still in `create()` lands before the channels close; that wait skips a delete whose
  environment a `reap` already deleted. `AsyncSandboxFleet.close_async()` is new, and `async with`
  awaits it on exit instead of blocking the event loop in `close()`. `close()` and `close_async()`
  count as a teardown: an `acquire` or `warm_pool` call they cancel, or whose create their channel
  close cancels, deletes its environment even when no `reap` ran since the call began, and a recycle
  or `warm_pool` that finishes during them deletes instead of pooling. A `release` (recycling or
  not) that they cancel, and the delete of a `warm_pool` call that finished after the `reap` and
  that they cancel, start a background delete too, which they wait for the same way: before, the
  cancelled call kept its environment tracked for a `reap` that never followed. A `reap` still in
  flight when `close()` or `close_async()` starts (a `teardown()` on another thread, say), which
  they cancel or whose deletes their channel close cuts off, starts a background delete for each
  environment it had not deleted, which they wait for too: before, those environments stayed alive
  and tracked by a driver that was closed. `close_async()` cancels no task of the caller's, so its
  channel close let the part of a `reap` or `warm_pool` call that waited for one of the call's 16
  slots go on: it sent its delete or create on a new channel, and `close_async()` returned with
  those environments alive, their deletes not waited for and that channel open. Such a part now
  stops when it gets its slot during a close and deletes in the background like the ones the close
  cut off, and `close_async()` repeats its wait (4 rounds at most) while a channel that a delete
  opened is still there. An `unwarm_pool` or a shrinking `resize_pool` that is cancelled now leaves
  every environment it took out of the pool tracked for the next `reap` of any run: before, one
  whose delete had not started (more than 16 at once, or a cancel right after the call began) kept
  the run id it was warmed under, so only that run's `reap` deleted it. When `close()` or
  `close_async()` cuts such a call off, each environment it had not deleted gets a background delete
  that they wait for, as for a `reap`; the same holds for the deletes of a `warm_pool` call that
  finished after a teardown and that `close()` cancels before they start. A `release` (recycling or
  not) that is cancelled, or whose delete fails, after a `reap` of any run began since the release
  started now deletes its environment in a background task, which a `reap` still running waits for,
  as a cancelled `acquire` does: before, the environment stayed alive and tracked until the next
  `reap`, which a fleet that reaps its run once never ran. A background delete that fails leaves the
  environment tracked for the next `reap` of any run, as before; with no `reap` since the release
  started nothing changes. An `acquire` cancelled while it checks a warm environment (by its
  `timeout_s`, the caller, or `close()`) returns the environment to the warm pool, or deletes it if
  a teardown ran since the claim: before, it stayed alive outside the pool until a `reap` of the run
  that created it, which for an environment recycled by an earlier run never came.
