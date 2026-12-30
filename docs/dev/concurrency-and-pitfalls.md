# System invariants and concurrency pitfalls

Companion to [architecture](../architecture.md) and [code layout](./code-layout.md).

## In-guest process lifecycle and signaling

### 1. PID 1 child subreaper re-exec avoids `cmd.Wait` race

- **`cmd/ate-env-guest/init_linux.go` (`runIfPID1`, `supervise`)**: Direct `wait4(-1, ...)` in the
  daemon races `os/exec.Cmd.Wait()` in `guest/process.Tracker`; `ate-env-guest` sets
  `PR_SET_CHILD_SUBREAPER`, re-execs via `os.StartProcess`, and the outer PID 1 runs
  `syscall.Wait4(-1, &status, syscall.WNOHANG, nil)` and forwards signals.

### 2. Process groups and negative-PID signal delivery

- **`guest/process/tracker.go` (`Setpgid`, `Tracker.Signal`, `Tracker.Start`),
  `guest/process/pty_linux.go` (`Setsid`), `cmd/ate-env-guest/sidecar.go`**: Signaling only the
  parent PID leaves child trees running; non-PTYs set `Setpgid: true` and PTYs `Setsid: true`, and
  `(*Service).SignalProcess` and timeouts call `Tracker.Signal` (`syscall.Kill(-pid, sig)`). A
  process can leave its group (`setpgid`), so when the group is empty `Tracker.Signal` signals the
  process itself through `os.Process`. That signals through a pidfd, or, without one, `Process.Wait`
  marks the process done before `wait4` reaps it, so it never reaches a reused PID. A process that
  left its group while descendants stayed in it is not reached, because `kill(-pid)` succeeds on the
  descendants. Once the exit of the process is recorded, `Tracker.Signal` returns `ErrExited` and
  signals nothing: descendants that stay in the group are then out of reach of `SignalProcess` and
  of the timeout, with or without the output of the process (`WF-22`, `WF-24`). The group ID can be
  reused once the group is empty, so a signal to it after the exit is not safe.

### 3. Spool cursor subscription and concurrency-slot release before exit

- **`guest/process/{service,tracker}.go` (`StreamProcessOutput`, `reap`, `decrementActive`,
  `waitReaped`)**: Subscribing after reading misses concurrent disk writes, and marking
  `PROCESS_STATE_EXITED` before releasing the slot fails chained `StartProcess` calls at
  `MaxConcurrentProcesses` (`ErrTooManyProcesses`). `StreamProcessOutput` acquires `OutputChanged()`
  before reading (writers close it under mutex after flushing), and `Tracker.reap` calls
  `decrementActive()` before setting `PROCESS_STATE_EXITED`, closing `done`, and notifying `output`.
  The tracker owns the output pipes (`outputCopier` in `guest/process/output.go`), so `cmd.Wait`
  returns when the process is reaped, also while a descendant holds the pipes. Handing `os/exec` an
  `io.Writer` instead brings the old fault back: `cmd.Wait` then waits for every holder of the pipe
  (`#43`). After `cmd.Wait`, `reap` waits up to the output grace (`TrackerConfig.OutputExitGrace`,
  250 ms by default, `ate-env-guest --output-exit-grace`, `WF-27`) for the pipes to reach end of
  file, so that output a short-lived child still carries (the reader of `exec > >(tee log)`) is in
  the spool. When the caller sets `StartProcessRequest.wait_for_output_eof` (`WF-28`, `#301`),
  `reap` instead waits until stdout and stderr reach end of file, bounded by the command's effective
  timeout (`StartProcessRequest.timeout`, or `DefaultProcessTimeout` when zero), floored at
  `OutputExitGrace` after the leader exits (and unbounded when both timeouts are zero). While
  waiting, the process keeps its concurrency slot and a background child holding stdout or stderr
  keeps the command from returning until it closes them or the timeout expires; on timeout expiry
  during the EOF wait, `reap` detaches the open streams with reason `timeout`, leaves surviving
  children alive (`WF-24`), and records the leader's exit with `timed_out=false`. `pruneExpired`
  measures `RetentionPeriod` and `MaxRetainedProcesses` eviction order from when
  `PROCESS_STATE_EXITED` was recorded (`recordedAt`) rather than leader exit (`FinishedAt`). `reap`
  then drains what the pipes hold (`outputCopier.drain`) and detaches the copiers
  (`outputCopier.detach`), and only then records the exit: the spool does not change once the exit
  is observable, which `StreamProcessOutput` relies on when it reads an exited process to the end.
  `detach` tells `reap` whether the copy had reached end of file (`done` closes before `drained`, so
  a drain that the end of file ends leaves no reason). For a stream that had not, `reap` logs one
  line (process ID, stream, reason) and calls `TrackerConfig.OnOutputDetached`, which
  `ate-env-guest --enable-metrics` counts in `ate_env_guest_process_output_detached_total` (`WF-26`,
  reasons `grace`, `timeout`, `drain_limit`). Without that, output that a child carries past the
  grace (a slow reader of a process substitution, the child of a command that forks and exits) is
  cut from an exit code 0 result and nothing shows it. The spool sync comes after the exit. A
  detached copier keeps reading and drops the output, so a descendant never blocks on a full pipe or
  gets `SIGPIPE`. Until that descendant closes the output, the guest keeps two copier goroutines and
  two pipe read ends for it, with no slot or timeout to bound them. A syscall error (`ESRCH`,
  `EPIPE`, `os.ErrClosed`) does not prove an exit: it can arrive before the slot release, or from a
  process that still runs. `Tracker.Signal` and `Tracker.WriteInput` then wait for `reap`
  (`waitReaped`) and return `ErrExited` only once `reap` has released the slot (`#25`), while
  `Tracker.CloseInput` ignores `os.ErrClosed` when `reap` already closed the stdin pipe after
  `cmd.Wait()`. After `cmd.Wait()` reaps the leader, `Tracker.Signal` stops calling
  `syscall.Kill(-pid, sig)` once `ESRCH` shows the process group is empty, so repeated signals
  during a long EOF wait do not hit a reused PGID. If `reap` has not finished within
  `reapWaitTimeout` (a slow copy of the output into the spool, a configured `OutputExitGrace` longer
  than `reapWaitTimeout`, or a `wait_for_output_eof` wait bounded by the command timeout or
  unbounded when both timeouts are zero), `WriteInput` returns `ErrStdinClosed` and `Signal` returns
  `nil` (nothing is left to signal), as `GetProcess` still reports the process as running.
  `WriteInput` releases the stdin token (`stdinLock`) before it waits, because `reap` takes it
  before it closes `done`. `Tracker.Resize` waits the same way when `ioctl` finds the PTY master
  closed (`os.ErrClosed`), and returns `nil` on the timeout (`#37`). The token is a channel, and the
  write has a deadline that the caller's context sets when it ends, so a `WriteProcessInput` stream
  to a process that reads none of its stdin returns within `reapWaitTimeout` of a cancel, whether it
  waits for the token or for room in the pipe or the PTY (`WF-30`). `CloseInputContext` honors `ctx`
  while waiting for the token or for EOT room on a PTY, and `CloseInput` / `CloseInputContext` wait
  at most `eotWaitTimeout` (500 ms) for room for EOT on a PTY.

## Server networking and Substrate boundaries

### 4. Router `ate-target-actor` header deduplication, SPIFFE mTLS, and `guestSession`

- **`internal/apiservice/{server,router_interceptor,wakeretry}.go` (`guestSession`, `Close`,
  `routerUnaryInterceptor`, `routerStreamInterceptor`, `routerCredentials`, `ensureAwake`),
  `internal/ate/client.go` (`DialGuest`), `internal/routertls/routertls.go`**: Forwarding caller
  metadata duplicates `ate-target-actor` (`atenet-router` rejects it). `guestSession` and
  `DialGuest` append it alone; `guestSession` returns `noopClose` on error or `-router-pool-size`
  (`Close` returns `Unavailable`, `StreamProcessOutput`/`ReadFile` swap `closeFn` on retry).
  `internal/routertls` reloads `-atenet-client-cert` and `servicedns` `-atenet-ca-file` on
  handshakes (`routertls.TransportCredentials` `alertConn.Write` reads TLS 1.3 alerts on HTTP/2
  `EPIPE` for `routertls.RejectedCertificate` in `ensureAwake` and `DialGuest`).

### 5. Actor wake budgets, fail-fast start errors, `boundedAwakeCache`, and deletion

- **Wake budgets (`internal/apiservice/{wakeretry,awake_cache}.go`, `ensureAwake`)**: `atenet`
  resumes suspended actors as `ensureAwake` polls `GetProcess("ate-env-wake-probe")` under
  `DefaultWakeBudget` (5m) and `DefaultWakeRunningBudget` (20s once `RUNNING`), returning `Canceled`
  or `DeadlineExceeded` probe errors immediately (`-reactive-wake` pairs `AddIfGen`/`Generation`,
  clears `caps` and bumps generation on `Remove`, and keeps `expiresAt` on `RecordCap`). Post-probe
  state reads get remaining `WakeBudget` (and `WakeNoCapacityGrace` in a no-room run), capped at
  `WakeStateReadCap` (`-wake-state-read-cap`, `DefaultWakeStateReadCap` = 5s; control dial has no
  timeout). Read `Unavailable`, `DeadlineExceeded`, or `ResourceExhausted` (or deadline cut) fails
  fast with `codes.FailedPrecondition` and `ate-env-start-failure: crashed` when the router
  `Unavailable` text carries `"(got: ACTOR_STATE_CRASHED,"` (`WF-17`). Otherwise it leaves state
  unknown and waits on. If all non-crashed reads cut, it probes per `-wake-state-read-cap` plus
  backoff and ends at `-wake-budget` with `Unavailable` "while UNKNOWN".
- **Fail-fast (`StartFailureKey`)**: `routertls.RejectedCertificate` returns
  `codes.FailedPrecondition` (`routertls.RejectionAdvice`, no trailer), `CRASHED` returns
  `codes.FailedPrecondition` (`ActorStatus.Crash.Message` or router fallback,
  `ate-env-start-failure: crashed`), `DELETING` (or `NotFound` on the state read) returns
  `codes.NotFound`, and `"no worker has room for the actor"` or
  `"the actor is larger than every eligible worker"` (`WF-25`) over `WakeNoCapacityGrace` while not
  `RUNNING` (default `0` waits `WakeBudget`) returns `codes.ResourceExhausted`
  (`ate-env-start-failure: no-capacity`). Under `-reactive-wake`, a fast-path `Unavailable` runs a
  bounded read-only actor-state check (`fastPathUnavailableStateErr`, capped at `WakeStateReadCap`
  and `WakeBudget`) before any wake probe (`WF-15`). `CheckEnvironmentEgress` with non-empty
  `hostnames` checks `CRASHED` on its initial `GetActor` read before `guestSession` (`WF-16`).
- **Delete (`internal/ate/client.go`: `Delete`, `evictGuest`)**: `internal/ate.Client.Delete` calls
  `DeleteActor` directly in any state including `CRASHED` (stopping workloads/slots/snapshots
  without pre-suspending) and `evictGuest` to drop `guestPool`.

### 6. Idempotent derived `ActorTemplate` creation and failed golden-snapshot recovery

- **`internal/apiservice/{imagetemplate.go,templatequota.go,templaterecover.go,server.go}`
  (`DeriveImageTemplate`, `templateCountCache`, `keptUID`, `failedRepos`)**: Concurrent workers race
  on `<base>-<digest:12>` (`ate.ImageTemplateDigestLen = 12` in `internal/ate/imagetemplate.go`),
  Substrate leaves failed `golden_snapshot_status.error_message` unretried, and deleting an in-use
  template strips rootfs volumes on resume. With `Server.TemplateGCIdle` zero and `Server.Store`
  nil, `CreateEnvironment` takes `imageTemplateLock` only when `rootfs_image` is set (direct
  `Template.Name` creates skip it), and `ensureImageTemplate` holds a process-local per-template
  read lock (`imageTemplateLocks`) through `CreateActor`. With `Server.Store` set, pending or failed
  derived templates also coordinate across replicas via `ate-env-recreate.<atespace>.<name>`
  (`AE-5`, coalesced per replica, 90 s TTL / 60 s client-side deadline;
  `docs/plans/ate-env-api/acceptance-criteria.md`). `getOrCreateImageTemplate` reuses on cross-path
  `sameImageDigest`, fails with `codes.FailedPrecondition` on mismatch, and treats
  `codes.AlreadyExists` as success after the winner's digest check. If a golden failed
  `>= failedTemplateRecreateAfter` (10m) ago, or the request names its digest from another
  repository (without tag or digest) that has not failed within `failedTemplateRecreateAfter`
  (shared across replicas when `Server.Store` is set), `ensureImageTemplate` write-locks and calls
  `recreateFailedImageTemplate` (by UID at 0 `templateUsers` and 0 `templateTagUsers`, listing tags
  before and after `List` via `ListAllTags` with `ListTags(atespace)` fallback on
  `PermissionDenied`, `SN-5`). Substrate's `DeleteActorTemplate` sets `delete_time` before removing
  the golden actor and tag, and `CreateActor` does not reject a deleting template. When
  `ensureImageTemplate` finds `delete_time` set (including after a non-transient failed
  `DeleteActorTemplate` in `recreateFailedImageTemplate`), it drops `imageTemplateLock` and polls
  via `waitForTemplateDelete` (backing off from 200ms to 2s, with each read capped at
  `DefaultWakeStateReadCap`) within one per-call `templateRecreateTimeout` (30s) budget, anchored to
  any earlier wait on `imageTemplateLock` (`TG-8`). When more than `templateRecreatePoll` (200ms)
  remains, the next poll is scheduled no later than 200ms before the deadline; no new poll is
  scheduled once 200ms or less remains, and no read starts at or after the deadline, so a removal
  after the last poll (including inside the final 200ms) returns `codes.Unavailable`. On `Aborted`,
  or on a transient error once `delete_time` is set, `recreateFailedImageTemplate` keeps retrying
  `DeleteActorTemplate` under the write lock until that deadline (and fences `List`, tag lists, and
  `DeleteActorTemplate` by `writerLocalExpiry`, 60 s, when holding a cross-replica write lock, while
  keeping post-delete read-back bounded only by `deadline` or `ctx`). Before `delete_time` is
  observed, individual `DeleteActorTemplate` (unless fenced by `writerLocalExpiry`) and read-back
  calls keep the caller's context. Once `delete_time` is observed, subsequent write-lock acquisition
  (via `waitForTemplate`, polling `TryLock` every `lockPoll` between unlocked delete polls), the
  entry read, `AcquireRecreateWriter`, `List`, tag lists, `DeleteActorTemplate` retries, and
  read-back `GetActorTemplate` calls are bounded by the remaining deadline (preserving earlier or
  equal caller deadlines and cancellation), while `createImageTemplate` keeps the caller's context
  once a read-back returns `NotFound`. If the deadline expires without observing the template gone
  or replaced while the caller context is live, the call returns `codes.Unavailable` naming it and
  creates no actor. Because Substrate has no background finalizer, `recreateDue` lets a failed
  template resume `DeleteActorTemplate` once `delete_time` is at least `failedTemplateRecreateAfter`
  old; non-failed deleting templates are never deleted by a use. `recreateFailedImageTemplate` falls
  back to a cold boot only when `delete_time` is unset. With `Server.TemplateGCIdle` zero and
  `Server.Store` nil, `WarmImage` checks once at entry before releasing the lock, and a direct
  `Template.Name` create reads no template and skips this check (with `Server.Store` set,
  `WarmImage` re-checks each round via `ensureImageTemplate`, and direct-name creates matching a
  derived template check `delete_time` and coordinate via `AE-5` when pending or failed). With a
  positive `--derived-templates-per-atespace`, `templateCountCache` caches each atespace's count of
  derived templates without `delete_time` for `derivedTemplateCountTTL` (10 s, up to
  `maxTemplateCountEntries = 1024`) without holding its mutex across `ListActorTemplates`.
  Concurrent misses on one atespace share one refresh (canceled when the last waiter leaves or after
  `derivedTemplateListTimeout`, 30 s); each refresh buffers all returned `ActorTemplate` pages in
  memory, and a list taking at least `derivedTemplateCountTTL` stays uncached. Each refresh takes a
  monotonic start sequence so an earlier-started list cannot overwrite a later-started refresh.
  `beginCreate` and `finishCreate` bracket each tracked `CreateActorTemplate` so local creates merge
  into in-flight lists that omitted them (bounded by `maxInflightTemplateCreates = 4096` per
  atespace, evicting the oldest) and skip incrementing a cached list that already saw them. At or
  above the limit, `checkDerivedTemplateQuota` re-reads the derived template once before refusing so
  a concurrent winner at the last slot is reused. `recreateFailedImageTemplate` passes
  `quotaReplaceBracketed` to `createImageTemplate` to skip the quota check, brackets the replacement
  with `beginReplace`/`finishCreate` so a pre-existing warm cache keeps its count for a counted old
  template (or invalidates under the same lock when the old template is already uncounted, such as
  with `delete_time`) while any `ListActorTemplates` refresh overlapping the replacement gap still
  counts the new template, and invalidates the atespace's cached count if it deletes or marks the
  old template deleting without finishing a live recreate. When the delete loop exits into an
  unlocked delete wait (`recreateWaitReplace`), that same `ensureImageTemplate` call keeps the quota
  exemption after the wait and tracks its create with `quotaReplaceTracked`
  (`beginCreate`/`finishCreate`). The limit stays soft across concurrent creates and replicas within
  the 10 s window.
- **Template GC records, marks, and sweep (`internal/envstore/templates.go`,
  `internal/apiservice/{templaterecord,templatesweep}.go`)**: Active only when
  `Server.TemplateGCIdle` is positive (`--template-gc-idle`, at least 1h, requiring
  `--environment-store=configmaps` / `Server.TemplateStore`, with `--template-gc-failed-idle`
  defaulting to 1h and at least 20m, and optional `--template-gc-dry-run`). `TemplateStore` shares
  the environment store's `ConfigMapInterface` and rate limiter, runs a separate informer selecting
  `ate-env.dev/template-atespace` (excluding `ate-env.dev/snapshot-atespace`) and stores the
  unlabeled `ate-env-template-gc` epoch, using only `envstore.Verbs` (single-object reads list by
  `metadata.name`). `ensureImageTemplate`, tracked direct-name `CreateEnvironment`
  (`useDirectTemplate`), and each `WarmImage` round (after `slots.acquire`, releasing the read lock
  once every probe finishes `CreateActor`) check the record before and after taking
  `imageTemplateLock` and hold no lock while waiting. Live-template recreates also poll `TryLock`
  via `lockCheckingMark` to respect caller contexts and new GC marks (like `wlock`, `TryLock` does
  not queue ahead of new readers). Untracked direct-name creates make no Kubernetes or
  `GetActorTemplate` call when `TemplateGCIdle` is positive and still keep the 10-minute cap from
  their informer check to `CreateActor` (tracked direct-name creates also apply the 60 s `AE-5`
  reader fence when pending or failed and `Server.Store` is set; so a direct-name create relies on
  the informer observing a record's initial `Added` event within `T - 10m - 30s` of the record's
  `last_used`; once seen, arbitrary `Modified` and `Deleted` lag stays safe). A fresh same-UID
  `gc=deleting` mark and `delete_time` share one 30 s `templateRecreateTimeout` deadline in
  `waitForTemplate`, polling both Substrate and the Kubernetes API server (each read capped at
  `DefaultWakeStateReadCap` and the deadline, with no read started at or after the deadline). A
  same-UID `gc=failed` mark returns `FailedPrecondition` at once (including with `delete_time` set),
  or on the next poll (up to `templateDeletePollMax`, 2 s) when it appears during a wait. A
  `gc=deleting` mark strictly older than 2 minutes is cleared with its resource version only after
  confirming `delete_time` is unset, keeping `delete_failures` and `delete_failure_time`; a mark for
  another UID is replaced in place after confirming the live UID, resetting both. Malformed records
  (including `gc=deleting` with missing, zero, or unparseable `gc_time`) fail closed with
  `Unavailable` and stay untouched by `TemplateStore.SweepOrphans`. With `T = min(D, F)` and
  `G = min(T/10, 1h)`, writes refresh `last_used` before `CreateActor` (re-reading and retrying once
  on `AlreadyExists`, `Conflict`, or `NotFound`, plus one final read-only check after a second
  conflict). When a record may have changed or vanished after the initial `GetActorTemplate`,
  `recordTemplateUse` re-reads the template before trusting or writing it so a failed sweep that set
  `delete_time` and cleared its mark cannot let `CreateActor` land on a deleting template. A failed
  write refuses with `Unavailable` when the record is missing, has another UID, stays marked, fails
  its post-conflict re-read, or has effective last use `max(last_used, enabled_since)` older than
  `T/4`; otherwise it proceeds, logs, and increments
  `ate_env_api_template_last_use_write_failed_total`. Each create path caps the time from its record
  check to `CreateActor` at 10 minutes (`templateUseCap`), returning `DeadlineExceeded` (and
  preserving earlier or equal caller deadlines and cancellation). `RunTemplateGCSweep` calls
  `SweepTemplates` at once and then every 5 minutes with ±10% jitter (`envstore.RunTemplateSweep`).
  Each sweep touches the epoch, lists all `ActorTemplate`s, adopts untracked live derived templates
  (and deleting ones when the list is incomplete), reads candidates from the API server (clearing
  stale `gc=deleting` marks without `delete_time` for the next sweep), and marks batches of at most
  25 (`templateGCBatchSize`). A per-batch renewer refreshes `gc_time` every 30 s and serializes each
  entry's `ResourceVersion` under `markedTemplate.sem` against step 7's pre-delete update, mark
  clears, and step 8's `Delete`, stopping new renewals on `Aborted` before re-reading the template
  and keeping the mark for the same UID. Step 4 runs global `ListTags` before per-atespace
  `ListActors` (skipping both for `delete_time`-only batches), then runs a second global `ListTags`
  only when at least one live candidate remains unused, and fails closed on any list error without
  bumping `last_used`. The second `ListTags` catches `ForkEnvironment` paired with deleting the
  source actor between the first `ListTags` and `ListActors`: Substrate `v1.1.0` serializes
  `TagActorSnapshot` (`workflow_tag.go:60,428`, writing `actor_template_uid` on insert) and
  `DeleteActor` (`workflow_delete.go:37`) on the actor lease, and `ForkEnvironment` keeps its fork
  tag whenever a copy is in flight, succeeds, or stays undeleted. A residual window
  (`actor -> tag -> delete src -> ListActors -> actor2 -> delete tag -> second ListTags`) is
  reachable via direct Substrate `DeleteTag`, `DeleteSnapshot(force=true)`, or (when `actor2`
  durably suspends and `DefaultSnapshotDeleteGrace` of 60 s elapses before the second `ListTags`, or
  from a pre-upgrade or store-off replica) `DeleteSnapshot(force=false)` or automatic `fork-*` tag
  GC (`SN-7`, `SN-16`; `DeleteSnapshot(force=true)` remains unguarded). Step 5 takes
  `imageTemplateLock` via `wlock` for at most 30 s. Before steps 6 and 7, slow sweeps refresh the
  epoch every 2 minutes (`templateGCEpochRefreshInterval`) and drop live candidates if
  `enabled_since` moved forward; step 7 updates `gc_time` (dropping on conflict, error, or duration
  of 30 s or more) and calls `DeleteActorTemplate` with a `uid` precondition and 60 s timeout,
  counting `FailedPrecondition` and 60 s timeouts into `delete_failures` with 15 s deduplication via
  `delete_failure_time` and marking `gc=failed` at 5. Dry run clears marks and skips both template
  and orphan-record deletes.
- **Snapshot policy, deferred deletion, and `fork-*` tag GC (`internal/snapstore/snapstore.go`,
  `internal/apiservice/snapshotpolicy.go`, `internal/apiservice/snapshotsweep.go`,
  `internal/apiservice/fork.go`)**: Under `--environment-store=configmaps`,
  `DeleteSnapshot(force=false)` writes a `deleting` tombstone in `ate-snap.<atespace>.<id>` (labeled
  `ate-env.dev/snapshot-atespace`, never `ate-env.dev/atespace`, `ate-env.dev/template-atespace`, or
  `ate-env.dev/recreate-guard`) without calling `ListActors` or `DeleteTag` synchronously. Coalesced
  `ForkEnvironment` callers (`forkPrep`, `AE-45`) write the ephemeral `fork-*` record only when the
  last `copyHolders` reference drops to zero (in `release` or `waitForForkPrep`'s cancel branch) and
  at least one caller succeeded, in a bounded pool of up to 64 detached goroutines
  (`forkRecordPool`, each capped at `storeWriteTimeout`, drained for up to 2 s in `Server.Close`).
  `ForkEnvironment` waits at most 1 s (stopping at least 1 s before the caller's deadline, or at
  once on cancellation) before returning the copies while the write continues. Writing earlier would
  let the sweeper delete a shared tag under a slow sibling after an early caller deletes its copy.
  `SweepSnapshots` first shuffles expired active records (`ate-env.dev/snapshot-deadline=true`) per
  atespace, rotates atespaces across ticks, and interleaves them across atespaces. It re-reads each
  from the API server (`EM-F`, 5 s cap) and updates it to `deleting` with `deleting_since` set to
  the later of `now` and the wall clock (10 s cap, ignoring `ErrObjectChanged`), using at most half
  the remaining deadline when due-deleting records also exist so an expiry backlog cannot starve
  deletes, and stopping dispatch with one summary error plus a sweep timeout when the client rate
  limiter refuses to wait within the deadline. `SetSnapshotTimeToLive` pins the tag UID from its
  first read across retries, reads from the API server for any decision that writes nothing
  (`EM-10`), and refuses readable deleting or failed records so it never revives a readable
  tombstone (an unreadable ConfigMap is kept on clear and replaced with an active record on a
  positive TTL, matching `SetEnvironmentTimeToLive` and `EM-14`). When `-max-snapshots-per-atespace`
  is positive, `runForkPrep` runs `checkSnapshotQuota` before `SuspendLocal` so coalesced ephemeral
  forks share one `ListTags` check and one tag. `SweepSnapshots` then rotates atespaces and shuffles
  candidates across ticks, splits a deadline across remaining atespaces (2 s floor) with a
  half-share prepare sub-deadline and per-RPC timeouts (5 s for `GetTag` and `Read`, 10 s for
  `DeleteTag`), and calls `GetTag` before calling `ListActors` at most once per atespace, skipping
  tags with empty UID or non-positive version because `DeleteOptions.version` of 0 skips Substrate's
  version guard. It re-reads the ConfigMap from the API server (`EM-F`) only for unborrowed
  candidates before `DeleteTag`, and before deleting a stale record or counting a refusal, so
  borrowed tags send no Kubernetes reads. Reversing `GetTag` and `ListActors` would let a `PENDING`
  tag finalize and be cloned without failing `DeleteTag` with `Aborted`.

## Client connection pooling and event loops

### 7. Python `LoopRunner` thread bridging and HTTP/2 stream concurrency

- **`clients/python/src/ate_env_rl/{loop_runner.py,fleet.py,backend/substrate.py}`,
  `cmd/ate-env-api/main.go`**: `asyncio.run()` destroys HTTP/2 gRPC channels on exit; `LoopRunner`
  runs a daemon loop dispatching coroutines via `asyncio.run_coroutine_threadsafe`, `SandboxFleet`
  sizes connections via `FleetConfig.connections` or `ceil(max_concurrent / 200)`, and
  `SubstrateBackendDriver` pools gRPC channels against `DefaultMaxConcurrentStreams = 4096`.

### 8. Python release error tracking, once-per-handle release, and exit hooks

- **`clients/python/src/ate_env_rl/{backend/substrate,fleet,async_fleet,handle,strategies,types}.py`**:
  `SandboxHandle.release()` and `recycle()` run once per handle (`_begin_release`/`_end_release`,
  retryable on failure/cancel), `release_all()` retries `_active_handles`, `SubstrateBackendDriver`
  logs failed deletes in `RunReport.release_errors` and keeps `_owned_actors`, `fleet.teardown()`
  retries (`InfrastructureError` on failure, without replacing a body error or interrupt in
  `SandboxFleet.run()`/`with fleet:`), `teardown(verify=True)` calls `verify_teardown` for its run
  (the driver keeps reap targets of the last `REAP_TARGET_RUNS` runs) returning `TeardownReport` or
  attaching `teardown_report`/`teardown_report_error`, and `FleetConfig(exit_hooks=True)` registers
  `_ExitHooks` (`atexit` + `SIGINT`/`SIGTERM` on `SandboxFleet`, rejected on `AsyncSandboxFleet`).

### 9. Python warm-pool bookkeeping across awaits

- **`clients/python/src/ate_env_rl/{backend/substrate,loop_runner}.py`,
  `clients/python/tests/{test_warm_pool_accounting,test_loop_runner}.py`**: Pooling recycled actors
  after a concurrent `reap` leaks past teardown, and unreserved shortfalls over-provision.
- **Teardown & claim checks**: `reap` (`_reap_internal`) bumps `_teardowns` on entry/exit
  (`_reaping` counts active reaps); recycles (`_release_internal`), `warm_pool`
  (`_warm_pool_internal`), and claims (`_acquire_internal`) read `_teardowns` before awaiting and
  pool only via `_may_pool` (`_teardowns` unchanged, `_reaping == 0`), else delete; claims re-check
  after `get()` in one lock or delete stale still-owned actors and retry.
- **Ownership & generations**: Actors stay in `_owned_actors` till deleted or reaped (`_reap_one`
  also pops failed deletes, which `reap` raises and `_reap_targets` retains). Cold `acquire`
  overlapping its run's reap and cancelled creates (`_own_abandoned_create`, e.g. `timeout_s`) tag
  `WARM_POOL_RUN_ID`. `_reap_internal` clears `_warm_inflight` (per key, `_teardowns`, `_pool_gens`;
  minus shortfalls) on entry/exit. `unwarm_pool` and `resize_pool` below pooled + in-flight bump
  `_pool_gens` (`_cancel_warm_calls`), so earlier `warm_pool` (`drained`) deletes rather than pools.
  `_delete_unpooled` re-tags failed/cancelled deletes `WARM_POOL_RUN_ID` via `_keep_for_any_reap`
  (vs `release` via `_return_popped`/`_may_pool`); `reap` updates warm-replica gauges.
- **Entry snapshot & background deletes**: `_acquire_internal` snapshots `entry_teardowns` and
  checks `_run_reaped_since` when owning or in `_own_abandoned_create`, so a warm claim paused in
  `get()` across its run's reap tags its cold-fallback/retried actor under `WARM_POOL_RUN_ID` (and
  deletes on cancel). Post-reap cancelled cold creates/`warm_pool` calls delete via
  `_spawn_background_delete` (`_background_deletes`); `_reap_actors`, `close()`, and `close_async()`
  join same-loop deletes of still-owned actors via `_wait_background_deletes` (bounded by finite
  `background_delete_timeout_s >= 0`, default 10s, `0` = no wait). A delete still running at the
  deadline (`late`) is not cancelled and stays under `WARM_POOL_RUN_ID`, while joined
  failed/cancelled deletes record in `_failed_background_deletes` via `_background_delete` (done
  callbacks record pre-start cancels; `NotFound` counts as gone); `reap` adds both to
  `InfrastructureError` and `close()` logs them. `close()` and `close_async()` call
  `_count_teardown` (bumping `_teardowns`, setting `_closing`, and cancelling
  `preflight_images_async` tasks in `_preflights` via `_cancel_preflights` so a pass waking after
  close never dials an unclosed client or makes `PreflightWarmer` return short coverage;
  `_preflight_client` rejects unregistered tasks with `CancelledError`). `close()` cancels/awaits
  `LoopRunner` tasks (`_quiesce`) before channel close and `LoopRunner.stop` drains cancel-handler
  tasks in up to `_STOP_ROUNDS` rounds; `close_async()` (`AsyncSandboxFleet.__aexit__`) never
  cancels caller tasks while `_shutdown_async` repeats join-and-close for up to `_STOP_ROUNDS`
  rounds. `_return_popped` background-deletes after any teardown since pop (keeping
  `WARM_POOL_RUN_ID` on failure or restoring run id if none); under `_closing`, cancelled
  `_delete_unpooled` and `_delete_unreaped_in_close` (`_reap_one`, `_delete_one`, `gather` in
  `_reap_actors`, `_delete_drained`, `_warm_pool_internal`) background-delete unreaped actors
  without duplicates (a reap cancelled outside close leaves actors owned, and a cancelled background
  delete starts no second one). `unwarm_pool_async` and shrinking `resize_pool_async` re-tag popped
  actors `WARM_POOL_RUN_ID` in one lock (`_own_drained_for_any_reap`); `_stop_if_closing` raises
  `CancelledError` at the 16-slot semaphore in `_reap_one`, `_warm_one` (also between `create()` and
  `suspend()`), and `_delete_one`; a warm claim cancelled in `get()` re-pools or (post-teardown)
  re-tags `WARM_POOL_RUN_ID` and background-deletes; and `warm_pool` re-raises channel-close
  `CancelledError` from `gather(return_exceptions=True)` so started actors delete.
