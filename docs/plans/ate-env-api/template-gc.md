# Plan: a quota and garbage collection for derived templates

Status: proposal, 2026-12-15, checked against `main` at `ec6bde27` and Substrate `v1.1.0`
(missing-image leftovers observed on `go.ate.dev/substrate v1.0.0`). The criteria are rows `TG-1` to
`TG-45` of [acceptance-criteria.md](./acceptance-criteria.md), group `TG`. Decisions `TG-A` to
`TG-I` are proposals until the review. PR 1 is merged in #353, PR 2 (`TG-1` to `TG-7`) is
implemented by #359, PR 3 (`TG-8`) is implemented by #355, PR 4 (`TG-9` to `TG-15`, `TG-17`,
`TG-18`, `TG-20`, `TG-22`, `TG-44`, `TG-45`; `TG-16`, `TG-19`, and `TG-21` partial) is implemented
by #366, PR 5 (`TG-23` to `TG-38`, `TG-40` to `TG-43`, completing `TG-16`, `TG-19`, and `TG-21`) is
implemented by #368, PR 6 (`TG-39`, Kind e2e) is implemented by #369, and PR 7 (`FL-111` to `FL-114`
in [fleet-sdk/acceptance-criteria.md](../fleet-sdk/acceptance-criteria.md)) is implemented by #367.
All 45 rows in `TG-1` to `TG-45` are met. Issue: #44 (gap 9 of the threat model, the last open part
of the lifecycle item). This plan touches the fleet lifecycle area;
[Overlaps](#overlaps-with-the-fleet-lifecycle-plans) lists where it interacts with
[time-to-live.md](../fleet-sdk/time-to-live.md), [reap-by-label.md](../fleet-sdk/reap-by-label.md),
and [environment-metadata.md](./environment-metadata.md).

## Goal

An operator caps how many derived templates one atespace holds. An operator can also turn on a sweep
that deletes the derived templates no environment has used for a while, together with the leftovers
of creates that failed. Both are off by default, and a server without the flags behaves as today
except for `TG-8` (uses wait on and refuse a derived template with `delete_time` set).

- CUJ 1: As an operator of a shared cluster, I should be able to cap the derived templates of an
  atespace, so that one caller with many images cannot fill the control plane and the snapshots
  bucket.
- CUJ 2: As an operator of a long-lived cluster that runs dataset after dataset, I should be able to
  turn on a sweep that deletes derived templates unused for a period, so that old images stop
  holding golden snapshots and template rows.
- CUJ 3: As an operator, I should see a create with a missing image leave nothing behind after a
  bounded time once its environment is deleted or expires: no failed template and no golden actor.
  An environment with no deadline and no delete holds its template for an unlimited time.
- CUJ 4: As a trainer, I should never lose an environment (in any state), a warm pool, a fork or a
  named snapshot to the sweep. A prewarmed golden snapshot survives at least one idle period.

## Background

### How a derived template is made and named

- `CreateEnvironment` with `rootfs_image`, `EnsureImageTemplate` and `WarmImage` all go through
  `ensureImageTemplate` (`internal/apiservice/server.go:301`, `:408`,
  `internal/apiservice/placement.go:342`). It names the template
  `<base>-<first 12 hex digits of the digest>` (`ImageTemplateName`,
  `internal/apiservice/imagetemplate.go:69-83`) and creates it from the base on first use
  (`getOrCreateImageTemplate`, `server.go:497-540`; the create branch is `server.go:509-521`).
  `ensureImageTemplate` holds a per-template read lock from before the get until `release()`, after
  the caller's `CreateActor` (`server.go:463-491`).
- A caller can also name a derived template directly, as `CreateEnvironment.template` with no
  `rootfs_image` (the name `ImageStatus` returns). That path skips `ensureImageTemplate`.
- `DeriveImageTemplate` copies the base and sets only the atespace and the name in its metadata
  (`imagetemplate.go:118-123`). Substrate's `ResourceMetadata` has no labels or annotations at the
  pin (`api/ateapi/v1/ateapi.proto:412-476`), so a derived template carries no mark of who made it.
  The reporter recognizes one by shape: a `guest` image volume, and a name that ends in the first 12
  hex digits of its container image's digest (`templateOf`, `internal/reporter/convert.go:70-96`).
- A template whose golden snapshot failed is deleted and created again on the next create that comes
  10 minutes or more after the failure — or at once when the create names the digest from another
  repository that has not already failed within 10 minutes — and finds no actor that the recreate
  harms (`AE-5`; `recreateDue`, `failedRepos`, and `recreateFailedImageTemplate`,
  `internal/apiservice/templaterecover.go`; `templateUsers`). With `--environment-store=configmaps`,
  this is guarded across replicas via `ate-env-recreate.<atespace>.<name>` ConfigMaps (#26); without
  `--environment-store=configmaps`, coordination is per replica and cross-replica coordination
  remains a known gap.
- `bench`'s direct mode derives templates itself, outside `ate-env-api`
  (`DirectSubstrateBackend.ensureImageTemplate`,
  `internal/benchmarking/swebench/backend_drivers.go:325-347`).

### What uses a derived template

| User                                                                                                       | How it holds the template                                                                                                                                                                                                                                                                                                                                                           |
| ---------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| An environment (an actor), in any state                                                                    | `Actor.actor_template` names it. A resume of an actor whose template is gone fails with `FailedPrecondition` "actor template not found" (`resolveActorTemplate`, Substrate `cmd/ateapi/internal/controlapi/actor_template.go:155-170`). A `CRASHED` actor with no snapshot can still be reverted, and resumes fresh from its template (`isRevertable`, `workflow_revert.go:39-50`). |
| A fleet warm pool (#133) and a held sandbox                                                                | Actors, as above.                                                                                                                                                                                                                                                                                                                                                                   |
| A fork tag, and the named snapshots of #202                                                                | `TagStatus.actor_template_uid`. `CreateActor` from a tag refuses a template with another uid (Substrate `actor.go:198-200`). A delete and a recreate thus breaks every tag taken under the old template.                                                                                                                                                                            |
| The golden actor and the golden tag                                                                        | Named after the template's uid, in its atespace (Substrate `template_reconciler.go:209-216`). `DeleteActorTemplate` sets the template's `delete_time`, deletes both, then the row (`workflow_template_delete.go:33-58`).                                                                                                                                                            |
| `EnsureImageTemplate` from the pre-flight warmer, `bench prewarm`, the `ate-env` CLI and the Harbor warmer | No actor. They bake the golden snapshot ahead of a run (`internal/benchmarking/swebench/preflight.go:521`, `prewarm.go:97`, `cmd/ate-env/main.go:409`), so the template sits idle until the run starts.                                                                                                                                                                             |
| `WarmImage` probes                                                                                         | Actors created by name in rounds after `release()` (`placement.go:341` onward), deleted by the call.                                                                                                                                                                                                                                                                                |
| A template derived from a derived template (a derived name used as base)                                   | Nothing on the template itself. A create that names the inner template as base fails with `FailedPrecondition` once it is gone (`server.go:509-515`).                                                                                                                                                                                                                               |

### Substrate's delete is one way

`DeleteActorTemplate` first sets `delete_time` on the template, then deletes the golden actor and
tag, then the row (`workflow_template_delete.go:44`, `:62-90`). When a step fails, the row stays
with `delete_time` set, and a retry resumes from there. The reconciler never bakes a template with
`delete_time` (`template_reconciler.go:202-204`). `CreateActor` checks only that the template exists
(`actor.go:74-83`, a FIXME at the pin), and `getOrCreateImageTemplate` returns such a template as
existing (`server.go:498-505`). A create can thus land on a template that Substrate is deleting.

### Leftovers of a failed create

A create with a digest that the registry does not have still creates the derived template: Substrate
does not pull at template create. The golden actor then fails to start. At the pin, a `CRASHED`
golden actor makes the build fail for good (`error_message`, `template_reconciler.go:261-267`) and
stays, named by the template's uid, until the template is deleted. `ListActors` returns it, and a UI
shows it as a sandbox with a UUID for a name (agent-substrate/substrate#3788). A golden actor whose
resume keeps failing is retried by the workqueue with no cap (`template_reconciler.go:316-321`) and
holds a worker, the case of agent-substrate/substrate#2039; its template stays baking. Today nothing
deletes either one unless a later create asks for the same digest from another repository or asks
for the same image after 10 minutes. The fleet time-to-live plan lists this as out of scope
(`docs/plans/fleet-sdk/time-to-live.md:511`), from the Trellis run notes.

### The environment store

`--environment-store=configmaps` keeps one ConfigMap for each environment with labels or a deadline
([environment-metadata.md](./environment-metadata.md)). Its informer selects the objects with
`ate-env.dev/atespace` (`internal/envstore/envstore.go:59`, `:133`), and its orphan sweep deletes an
object whose actor is gone (`SweepOrphans`, `envstore.go:480`). An object for a template under that
label would look like an orphan environment and be deleted, so template records need a label of
their own.

## Design

### Which templates count as derived (TG-A)

A template is derived when it has an image volume named `guest` and its name equals
`ImageTemplateName(prefix, image)`, where `image` is its first container's image and `prefix` is its
name without the last `-<12 hex>`. This is the reporter's rule (`templateOf`,
`internal/reporter/convert.go:70-96`), moved into `internal/ate` (already imported by both
`internal/apiservice` and `internal/reporter`, and permitted by `hack/verify/layers.py`) alongside
`ImageTemplateName` (or its digest-suffix helper from `internal/apiservice/imagetemplate.go:67-83`)
so both packages use one function without `internal/reporter` importing `internal/apiservice`. A
base that `ate-env manifest template` writes runs the guest as its container image and never
matches. An operator's own template of the same shape matches too; the dry run shows it before any
delete (open question 4).

### The quota (TG-B)

`--derived-templates-per-atespace=N` (default `0`, no limit). On the create branch of
`getOrCreateImageTemplate`, before `CreateActorTemplate`, the server counts the derived templates of
the atespace. When the count is `N` or more, the call fails with `ResourceExhausted`: "atespace %q
has %d derived templates, the limit (--derived-templates-per-atespace) is %d; delete unused ones or
turn on --template-gc-idle". Nothing is created.

- A create on an existing template is never refused and lists nothing.
- The recreate of a failed template passes a `replace` flag that skips the check. If another create
  makes the template in the gap, the recreate reuses it as today.
- The count comes from `ListActorTemplates` (all pages), cached for 10 s per atespace and raised by
  each template this replica creates. A dataset prewarm of hundreds of new images thus lists about
  once per 10 s, and never serializes on a list.
- The limit is soft. Each replica, and each create within the cache window, can pass the check at
  once: an atespace can end above `N` by the new images created in one window across replicas.
- The refusal sets no `ate-env-start-failure` trailer. The Go client returns it as an error that is
  not a `StartError` and that `Retryable` rejects (`clients/go/errors.go:96-110`, `:161-180`). The
  Python `Client.create` raises `RpcError` with code `RESOURCE_EXHAUSTED`, never a
  `SandboxStartError` (`map_rpc_error`, `clients/python/src/ate_env_rl/errors.py:107-133`). In the
  Python fleet (`SubstrateBackendDriver` in
  `clients/python/src/ate_env_rl/backend/substrate.py:1659-1757`), the create loop currently retries
  unknown exceptions 4 times and raises `SandboxStartError` (`default_retryable=True`); PR 7 stops
  retrying `RpcError` with code `RESOURCE_EXHAUSTED` on create and raises a non-retryable error
  (`retryable=False`).
- Lowering `N` below the count deletes nothing. It refuses new images until the count drops.
- The quota reads Substrate only and needs no store. `bench`'s direct mode is outside it.

### Last use (TG-C)

The sweep needs to know when a template was last used. Substrate has no such field: `update_time`
moves on status writes only, and an actor's create time is gone with the actor. The server keeps it
in the environment store. The sweep thus requires `--environment-store=configmaps`, and the server
refuses to start with `--template-gc-idle` and no store.

| Part               | Choice                                                                                                                                                                                                               |
| ------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Record             | `ate-env-tmpl.<atespace>.<template>`, one per derived template, with label `ate-env.dev/template-atespace`. The environment informer and its orphan sweep select `ate-env.dev/atespace` and never see it.            |
| Record data        | `uid` (the template's), `last_used` (RFC 3339, UTC), `gc` (empty, `deleting` or `failed`) with `gc_time`, and `delete_failures` with `delete_failure_time` (RFC 3339, UTC, for the 15 s dedup window).               |
| Epoch              | One ConfigMap, `ate-env-template-gc`, with `enabled_since` and `heartbeat`. Each sweep writes `heartbeat`. A replica that finds `heartbeat` older than 3 sweep intervals (or no object) sets `enabled_since` to now. |
| Effective last use | `max(last_used, enabled_since)`. After the sweep was off, every template thus gets a full idle period again, records or not.                                                                                         |
| Write on use       | Writes `last_used = now` when the informer has no record, a record of another uid, or a `last_used` older than `G = min(T / 10, 1 h)`, where `T = min(D, F)`. Otherwise it writes nothing.                           |

Where the server writes on use, before any `CreateActor` on the template:

- `ensureImageTemplate`, after the template settles. This covers `CreateEnvironment` with
  `rootfs_image`, `EnsureImageTemplate`, and `WarmImage`. `WarmImage` checks again before each round
  of probes, because its rounds run after `release()`. A round whose template now has another merged
  worker selector returns `Aborted`, because the call sized its per-node probe budget for the first
  selector.
- `CreateEnvironment` that names a template directly, when the informer has a record for that name
  (thus a derived template the sweep tracks). A name without a record costs nothing. With a record,
  the path also obeys the mark and `delete_time` as the other uses do (TG-F, `TG-44`).

`GetImageStatus` is a read and writes nothing. `ForkEnvironment` writes nothing: its source actor
and its tag hold the template while it runs.

The write is an update with the record's resource version, or a create when no record exists.
`AlreadyExists` and a conflict re-read the record from the API server and try once more (with one
final read-only check after a second conflict so a superseded copy is never trusted). When the write
fails and the record is missing, belongs to another uid, still carries a GC mark, fails its
post-conflict re-read, or has an effective last use older than `T / 4`, the call fails with
`Unavailable` and creates no actor (a newly created derived template stays in place because
`CreateActorTemplate` runs first to obtain its uid). Otherwise it goes on, logs, and counts
`ate_env_api_template_last_use_write_failed_total`.

The sweep adopts a derived template without a record: it writes one with `last_used = now`, with a
create that fails on `AlreadyExists`, so it never overwrites a create's write. The first sweep waits
for the informer to sync.

### The sweep (TG-D)

`--template-gc-idle=D` (default `0`, off; at least `1h` when set). Each replica sweeps every 5
minutes with ±10% jitter (4 min 30 s to 5 min 30 s), in each atespace that `ListActorTemplates` with
an empty atespace returns. As in the deadline sweep (EM-F), there is no leader: each step is
idempotent, and the record serializes the replicas. One sweep runs these steps:

1. Candidates: the derived templates whose effective last use is older than their threshold (`D`, or
   the failed threshold below) and that have no `delete_time`, plus any derived template with
   `delete_time` set whose record is not marked `gc=failed` and has no fresh `gc=deleting` mark (so
   a later sweep runs `DeleteActorTemplate` again to finish an interrupted or earlier failed
   delete).
2. For each candidate, read the record from the Kubernetes API server. For a template without
   `delete_time`, drop it when that copy is fresh (EM-F), or is marked `gc=failed` or has a fresh
   `gc=deleting` mark for that template's `uid`; for a template with `delete_time`, drop it when
   that copy is marked `gc=failed` or has a fresh `gc=deleting` mark for that template's `uid`.
3. Process the remaining candidates in batches of at most 25 per batch so at most 25 records are
   concurrently marked `gc=deleting` (keeping mark-renewal writes under 1 write/s). For each batch,
   mark each record `gc=deleting` with `gc_time = now` and the template's `uid` via an update on the
   resource version of step 2 (or a create when a template with `delete_time` has no record). A
   conflict means a create wrote `last_used` or another sweep took the mark since: drop it. From
   step 3 until step 8 (stopping immediately if `DeleteActorTemplate` keeps a mark after `Aborted`),
   a background loop renews `gc_time` every 30 s for each remaining marked record in the batch using
   its latest resource version; a conflict drops that template from the sweep.
4. After marking the batch (skipped when every template in the batch already has `delete_time`): run
   `ListActorTemplates` with an empty atespace again, so the `<name>-<12 hex>` rule sees children
   created after step 1 (also during earlier batches of a slow sweep), then `ListTags` with an empty
   atespace before the actor lists (so an actor started from a tag cannot slip past if the tag is
   deleted before the tag list, which matters for `source_snapshot` in #202), then `ListActors` once
   per atespace with a live candidate in the batch. Decide each marked template without
   `delete_time` from these (TG-E). Step 4 does not apply the in-use rule to a template that already
   has `delete_time` set, because `AE-5`'s `templateUsers` ignores snapshot-less `CRASHED` actors
   and Substrate cannot abort a delete once `delete_time` is set (`TG-41`). When at least one marked
   template without `delete_time` remains unused after that pass, run a second `ListTags` with an
   empty atespace to catch a tag created from a source actor that was deleted between the first
   `ListTags` and `ListActors` (for example, `ForkEnvironment` paired with `DeleteEnvironment` on
   the source). In Substrate `v1.1.0`, `TagActorSnapshot`
   (`cmd/ateapi/internal/controlapi/workflow_tag.go:60`) holds the actor lease across all phases and
   `ensureTagReserved` (`:428`) records `status.actor_template_uid` on the initial tag insert before
   releasing it, and `DeleteActor` (`cmd/ateapi/internal/controlapi/workflow_delete.go:37`) acquires
   the same actor lease. Any tag whose source vanished before `ListActors` is therefore committed
   before the second `ListTags` starts. For a template without `delete_time` that is in use on
   either pass, or when any list fails: write `last_used = now` (in use only), clear the mark, and
   drop it.
5. Take the template's in-process write lock with a bounded `TryLock` (30 s). On a timeout, clear
   the mark and drop it until the next sweep.
6. With `--template-gc-dry-run`: release the lock, clear the mark, log the template, count it as
   `dry_run="true"`, and stop here.
7. Immediately before deleting, update the marked record's `gc_time` with the mark's current
   resource version; on a conflict (another replica cleared a stale mark or replaced the record),
   drop the template without calling `DeleteActorTemplate` (`TG-40`). Then call
   `DeleteActorTemplate` with the uid as the precondition and a 60 s call timeout (shorter than the
   2-minute stale limit), continuing the 30 s `gc_time` renewal until step 8. For a template that
   already has `delete_time` set, `DeleteActorTemplate` resumes and completes deleting the golden
   actor, golden tag, and template row. `NotFound` is success. On `Aborted`, read the template:
   another uid (a recreate on another replica) clears the mark and refreshes the record; the same
   uid (the reconciler holds the lease) stops the renewal loop and keeps the mark for the next
   sweep. `FailedPrecondition` or a 60 s call timeout (`DeadlineExceeded`): see refused deletes (a
   timeout also adds one sample to `ate_env_api_template_gc_sweep_failed_total{step="delete"}`); on
   any other non-terminal failure, clear `gc=deleting` (keeping `delete_failures`) and drop it until
   the next sweep.
8. Delete the record, with its uid and resource version as the precondition.

The sweep also deletes records whose template is gone or has another uid. It deletes such a record
only when its `last_used`, and its `gc_time` when set, are both more than 1 minute older than the
time the call for the template list it compared against started, on the sweep's clock, with the
record's uid and resource version as the precondition (`TG-17`). A record that a use wrote after
that list, also one a slow sweep with many batches sees late, thus stays until a later sweep. The
record needs no new field.

The lists across atespaces (`ListActorTemplates` and `ListTags` with an empty atespace) need the
global list permission (Substrate `authz/registry.go:210-211`, `:314-315`). A token without it gets
`PermissionDenied` and never a filtered list, so the sweep fails closed: it deletes nothing, logs,
and counts the failure.

### The in-use rule (TG-E)

A template is in use when any of these holds:

- an actor of the atespace names it, in any state, other than its golden actor (the actor named
  after the template's uid). This is stricter than `templateUsers`: a `CRASHED` actor with no
  snapshot counts, because a revert resumes it from the template;
- a tag in any atespace, other than the golden tag, has `actor_template_uid` equal to the template's
  uid;
- another template in the same atespace is named `<this name>-<12 hex>`: a derived name used as a
  base.

A derivation from a base that has a template record is a use of that base: `createImageTemplate`
checks the base's record as a direct-name create does (TG-F), refreshes its `last_used`, and holds
the base's read lock until `CreateActorTemplate` returns, within the 10-minute cap. Step 4 therefore
checks the base rule against a template list taken after the batch's marks: a derivation whose
record check came after step 3 waits on the mark, one whose write came between step 2 and step 3
makes step 3 fail on the resource version, and one whose write came before step 2 and still let step
2 pass ran its `CreateActorTemplate` more than the 10-minute cap before the mark, so its child is in
that list. A failure of that list, or incomplete metadata in it, fails closed as for the other
step-4 lists (`TG-28`).

### The create side of the mark (TG-F)

A use (any of the writes on use above) checks the record before it takes the per-template read lock,
and again after:

- `gc=deleting` with a fresh `gc_time` **for this template's `uid`**: wait, outside the lock, until
  the template is gone or the mark is cleared, up to 30 s and within the request deadline. Then take
  the usual path, which makes the template again when it is gone. A wait that runs out returns
  `Unavailable` ("derived template %q is being deleted; try again"); a request deadline returns
  `DeadlineExceeded` or `Canceled`. If the record's `gc=deleting` mark names another `uid` (for
  example, kept after `Aborted` while another replica recreated the template), the use ignores and
  replaces the stale-`uid` mark without waiting. In the Python fleet (`SubstrateBackendDriver` in
  `substrate.py:1659-1757`), the 4-attempt create loop retries `Unavailable` across up to four 30 s
  server waits (~2 minutes per acquire) before failing with `SandboxStartError` (recorded as a
  `transport_error` before the episode against the infrastructure fault rate); PR 7 covers this
  behavior with a fleet criterion.
- A template with `delete_time` set in Substrate is being deleted whatever the record says. The use
  waits the same way, scheduling each poll no later than 200 ms (`templateRecreatePoll`) before the
  30 s deadline when more remains and starting no read at or after the deadline. When no poll
  observes the template gone or replaced before the deadline (including a removal after the last
  poll in the final 200 ms), the call returns `Unavailable` and names the template. It never creates
  an actor on it. This changes `AE-5`'s fallback in `recreateFailedImageTemplate`
  (`internal/apiservice/templaterecover.go`): once `delete_time` is observed, subsequent write-lock
  acquisition, entry read, actor list, delete retries, and read-backs share the remaining 30 s
  deadline (preserving earlier or equal caller deadlines and cancellation), and when the deadline
  expires without observing removal or replacement, the create returns `Unavailable` instead of
  cold-booting on the deleting template.
- A `CreateEnvironment` that names a derived template directly reads no template when both
  `--template-gc-idle` and `--environment-store=configmaps` are off (`server.go:300-315`), so it
  does not see `delete_time` (the limit of `TG-8`). With `--environment-store=configmaps` on and
  `--template-gc-idle=0`, a direct name matching a derived template (`-<12 hex>` with matching image
  digest) reads the template for `delete_time` and coordinates via `AE-5` when its golden snapshot
  is pending or failed. With the sweep on and a record for the name, it obeys the mark and reads the
  template for `delete_time`, coordinates via `AE-5` when pending or failed, and waits as above (an
  untracked name still makes no `GetActorTemplate` or Kubernetes call, `TG-44`). When the template
  is gone after the wait, it cannot make the template again, because a direct name carries no image:
  it returns `FailedPrecondition` that names the template, the status Substrate gives a
  `CreateActor` on a template that does not exist. When the template is still there after the wait,
  it returns `Unavailable` as above (`TG-44`).
- A mark whose `gc_time` is older than 2 minutes is stale (its replica died, or stopped renewing
  after `Aborted`). The next sweep or use clears it, unless the template has `delete_time` set (in
  which case a later sweep takes over the stale mark in step 3 and completes the delete). With the
  pre-step-7 mark update, the 60 s `DeleteActorTemplate` call timeout, and up to 30 s of renewal or
  scheduling slack, the 2-minute stale limit permits a clock difference between replicas of up to 30
  s. The server does not detect clock skew larger than 30 s across replicas; operators must keep
  node clocks synchronized within 30 s (for example via NTP).
- `gc=failed` is cleared only by an operator's delete of the template or the record, or by a
  template with another uid. A use never clears it. A use that finds its record marked `gc=failed`
  for the template's `uid` returns `FailedPrecondition` at once, without the 30 s wait, also when
  the template has `delete_time` set: "derived template %q could not be deleted after 5 tries;
  delete the template or its record (ate-env-tmpl.<atespace>.<template>)". The state does not change
  until an operator acts, and the Go client's `Retryable` and the Python client do not retry
  `FailedPrecondition` (`TG-45`).

With the sweep on, the server also caps the time from its record check to `CreateActor` at 10
minutes in each create path; a create past the cap returns `DeadlineExceeded`.

### Why no create lands on a template the sweep deletes

- A use that writes `last_used` before step 3 makes step 3 fail on the resource version.
- A use that writes, or reads the record, after step 3 sees the mark and waits.
- A use that skipped the write saw an effective last use younger than `G`. The informer is never
  ahead of the API server, so step 2 passes only when more than `T - G` passed since that check,
  where `T = min(D, F)` is the smallest threshold a template can have. With `D` at least `1h` and
  `F` at least `20m` (`TG-43`), `T - G` is at least 18 minutes (`T = 20m`, `G = 2m`), and 54 minutes
  at the defaults (`T = 1h`, `G = 6m`). Less the 30 s clock difference that the stale limit permits,
  that is at least 17 min 30 s. The 10-minute cap ends the use first. This holds for failed and
  stuck templates too, whose threshold is `F`.
- A use whose write failed goes on only with an effective last use younger than `T / 4` (`TG-14`).
  Step 2 passes only when more than `T - T / 4` passed since that check: at least 15 minutes at
  `T = 20m`, and 45 minutes at the defaults. Less the 30 s clock difference, that is at least 14 min
  30 s, 4 min 30 s more than the cap, which ends the use first.
- An actor that already exists is caught by step 4, and a use on this replica in flight holds the
  read lock that step 5 waits for. A `ForkEnvironment` whose source actor is deleted between the
  first `ListTags` and `ListActors` is caught by the second `ListTags`, because Substrate commits
  the fork tag with `actor_template_uid` under the actor lease before `DeleteActor` can remove the
  source, and `ForkEnvironment` keeps the fork tag whenever any copy is in flight, succeeds, or
  stays undeleted.
- A live sweep renews `gc_time` every 30 s from step 3 until step 8, updates `gc_time` on the mark's
  resource version immediately before step 7, and caps `DeleteActorTemplate` at 60 s, so a live
  sweep's mark stays fresh and any conflict with a use that cleared a stale mark drops the delete
  before `DeleteActorTemplate` runs.
- Substrate's `delete_time` stops any use that comes after step 7 starts.

What this does not cover: actors made outside `ate-env-api` (`bench`'s direct mode, direct calls to
Substrate), mixed-flag replicas that run without the sweep flags or without
`--environment-store=configmaps`, rolling upgrades with older replicas that lack the `AE-5` guard,
and the server-side window after the 60 s client-side deadline (since Substrate has no fencing
token). Step 4 still finds actors made outside `ate-env-api` that exist, but one created between
step 4 and step 7 can land on a deleted template. Similarly, in a mixed-flag deployment where a
replica without `--environment-store=configmaps` starts `recreateFailedImageTemplate` for a
different repository (#281) while another replica creates a `RUNNING` actor on the same template,
and that recreate stops after `delete_time` is set, the sweep completes the delete with a `RUNNING`
actor on the template (in steady state where all replicas run `--environment-store=configmaps`,
#26's cross-replica guard prevents that race). A tag-deletion sequence
(`actor -> tag -> delete src -> ListActors -> actor2 -> delete tag -> second ListTags`) can also
hide both the source actor and the tag from step 4. A direct Substrate `DeleteTag` or
`DeleteSnapshot(force=true)` can reach that window at once. Because template GC requires
`--environment-store=configmaps`, deferred `DeleteSnapshot(force=false)` (`SN-16`) and automatic
`fork-*` tag GC (`SN-7`) wait `DefaultSnapshotDeleteGrace` (60 s) before deleting, so they reach
that window only when `actor2` durably suspends and the 60 s grace elapses before the second
`ListTags` (or when a pre-upgrade or store-off replica runs synchronous
`DeleteSnapshot(force=false)`). `DeleteSnapshot(force=true)` remains unguarded. The upgrade notes
say when to turn the sweep on (open question 3).

### Failed and stuck templates (TG-G)

`--template-gc-failed-idle` (`F`, default `1h`, at least `20m`, used only with `--template-gc-idle`)
is the threshold for two kinds of templates:

- failed: `golden_snapshot_status.error_message` is set. It is useless for a snapshot and keeps its
  crashed golden actor;
- stuck: still baking (no tag, no error) with a create time older than the threshold, the case of
  substrate#2039.

The sweep handles them as any other template, so the in-use rule, the mark and the uid precondition
hold too. The delete removes the golden actor with the template, and frees the worker of a stuck
golden. The next create of that image makes the template again and bakes once more, as the `AE-5`
recreate does. A template still baking within the threshold is never a candidate.

The minimum of `20m` (`TG-43`) keeps the safety argument for these templates: `G` and the limit of
`TG-14` come from `T = min(D, F)`, so `T - G` stays at least 18 minutes and `T - T / 4` at least 15
minutes. Both stay above the 10-minute cap plus the 30 s clock difference between replicas. It also
keeps `F` above `failedTemplateRecreateAfter` (10 minutes, `templaterecover.go:38`), so a sweep and
the next create do not bake a failed repository again before that interval ends: a sweep delete does
not record the repository in `failedRepos`.

Limit: a create on the image writes `last_used` and makes the template again 10 minutes after a
failure (`AE-5`). Thus the sweep does not delete a failed or stuck template while creates keep
asking for that image, and a stuck golden actor holds its worker for the whole run. The sweep
collects it one `F` after the last create. Using the create time alone for a stuck template would
free the worker sooner, but `last_used` would then no longer protect a use in flight, and the sweep
would have to hold the mark for the 10-minute cap before step 7. The plan does not take that option.

### Refused deletes (TG-H)

Substrate deletes the golden actor first, whatever its state (`ensureGoldenActorDeleted`). It can
refuse that delete for a `CRASHED` actor after a failed resume (`FailedPrecondition`, the case of
EM-I), or exceed the 60 s `DeleteActorTemplate` call timeout (`DeadlineExceeded`), and the template
then stays with `delete_time` set. The sweep treats both as the deadline sweep does (EM-I). A
`FailedPrecondition` or a 60 s call timeout counts in `delete_failures` (timeouts also increment
`ate_env_api_template_gc_sweep_failed_total{step="delete"}`), and counted failures less than 15 s
apart count once on the clock of the replica that records each failure (with replica clocks up to 30
s apart, two close failures can count twice and failures up to 45 s apart can count once); before 5
counted tries, the sweep clears `gc=deleting` so the next sweep picks up the template again via its
`delete_time`. Other failures clear `gc=deleting`, are tried again on the next sweep, and are not
counted. After 5 counted tries, the record is marked `gc=failed`, the sweep stops for that template,
and one log line and one sample of `ate_env_api_template_gc_delete_failed_total` report it. Creates
of that image return `FailedPrecondition` (TG-F, `TG-45`) until an operator removes the template or
the record. `SubstrateBackendDriver` (`substrate.py:1691-1703`) turns a `FailedPrecondition` into
`"ActorTemplate '...' invalid or does not exist"`; PR 7 keeps the server message for this state and
raises a non-retryable error, as for the quota. A template with `delete_time` does not count toward
the quota.

### Metrics and logs

| Metric                                             | Labels                                                      |
| -------------------------------------------------- | ----------------------------------------------------------- |
| `ate_env_api_template_quota_refused_total`         | `atespace`                                                  |
| `ate_env_api_template_gc_deleted_total`            | `atespace`, `reason` (`idle`, `failed`, `stuck`), `dry_run` |
| `ate_env_api_template_gc_delete_failed_total`      | `atespace`                                                  |
| `ate_env_api_template_gc_sweep_failed_total`       | `step` (`list`, `permission`, `store`, `delete`)            |
| `ate_env_api_template_last_use_write_failed_total` | none                                                        |

The `atespace` label follows `ate_env_api_environments`: one series per atespace. Template names
stay out of labels, as `internal/inventory` requires for identity. Each delete, would-be delete and
refusal logs the template's atespace, name, uid, image, effective last use and reason.
`docs/metrics.md` follows from `telemetry.Definitions`.

### Costs

Template store writes (write-on-use, mark, 30 s mark renewals, pre-delete mark update, and record
delete) share the same `--environment-store-qps` rate limiter (default 50, burst 100,
`cmd/ate-env-api/main.go:721-722`) as environment deadline/TTL writes. Per
[time-to-live.md](../fleet-sdk/time-to-live.md#capacity-limits-store-write-cost-and-documentation),
`N` fleet environments with lifetime `T` send `3N / T` mean renewal writes/s (e.g. `2,304 * 3 / 120`
= 57.6 writes/s at `N = 2,304`, `T = 120` s, already above 50 QPS on one replica before any template
write). Size `--environment-store-qps` and `--api-replicas` for the combined budget of environment
writes plus template writes so sweep renewals do not delay live TTL renewals (which can let the
deadline sweep delete live sandboxes) or trigger `TG-40` conflicts.

- Write on use: at most one write per template per `G` on each replica, fewer when the informers
  share writes. These writes are in the create path. `G` comes from `T = min(D, F)`, so at the
  default `F = 1h` it is 6 minutes for every `D`: 5000 templates in active use cost 14 writes a
  second on each replica (28% of 50 QPS). At `F = 20m` (`G = 2 min`) they cost 42 writes a second,
  which needs a larger `--environment-store-qps`. Raising `F` lowers the rate: `D = F = 24h`
  (`G = 1h`) costs 1.4 writes a second (2.8%).
- Sweep: per batch of at most 25 marked candidates with a live template, one `ListActorTemplates`
  across atespaces after the marks (one extra paginated template list per 25 live candidates, for
  example 40 lists for 1,000 idle templates in one sweep), one `ListTags` across atespaces before
  the actor lists, one `ListActors` per atespace in the batch, and a second `ListTags` across
  atespaces when at least one live candidate remains unused; per sweep, one more
  `ListActorTemplates` across atespaces in step 1; per candidate, one Kubernetes read (step 2), one
  mark write (step 3), one renewal write every 30 s while that batch runs (steps 3–8, at most 0.83
  writes/s across 25 concurrent marks, < 2% of 50 QPS), one pre-delete mark write (step 7), and one
  record delete (step 8).

### Flags (TG-I)

| `ate-env-api` flag                 | Default | `ate-env manifest` flag                | Meaning                                                                      |
| ---------------------------------- | ------- | -------------------------------------- | ---------------------------------------------------------------------------- |
| `--derived-templates-per-atespace` | `0`     | `--api-derived-templates-per-atespace` | Quota on new derived templates; `0` is no limit.                             |
| `--template-gc-idle`               | `0`     | `--api-template-gc-idle`               | Sweep templates unused this long; `0` is off; at least `1h`.                 |
| `--template-gc-failed-idle`        | `1h`    | `--api-template-gc-failed-idle`        | Threshold for failed and stuck templates, with the sweep on; at least `20m`. |
| `--template-gc-dry-run`            | `false` | `--api-template-gc-dry-run`            | Log and count; delete nothing.                                               |

`ate-env manifest --api-template-gc-idle` requires `--environment-metadata`, which already grants
`list`, `watch`, `create`, `update` and `delete` on ConfigMaps (`envstore.Verbs`). The Role gains no
verb. The Substrate token needs the global `ListActorTemplates` and `ListTags` permissions and
`DeleteActorTemplate` in the swept atespaces; the deployment guide says so.

## Failure modes

| Failure                                            | What happens                                                                                                                                                                                                                                                                                  |
| -------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Kubernetes API down                                | The sweep cannot mark, so it deletes nothing. Uses with a fresh record go on; uses that must write fail (TG-C).                                                                                                                                                                               |
| Substrate list fails or is denied                  | The sweep deletes nothing in that atespace or sweep.                                                                                                                                                                                                                                          |
| A use hits a template during step 4's in-use lists | The record is marked `gc=deleting` before step 4; the use waits up to 30 s (or its deadline) while step 4 runs.                                                                                                                                                                               |
| A replica dies mid-delete                          | After 2 minutes the mark is stale: if `delete_time` was not set, the next sweep or use clears it; if `delete_time` was set, `TG-8` keeps uses off and the next sweep includes the template in step 1, takes over the mark in step 3, and completes `DeleteActorTemplate` in step 7 (`TG-41`). |
| Substrate refuses the golden delete                | `gc=failed` after 5 tries; creates of that image get `FailedPrecondition`; an operator cleans up.                                                                                                                                                                                             |
| The sweep is turned off and on again               | The epoch gives each template a full idle period again.                                                                                                                                                                                                                                       |

## Compatibility and upgrade

- With no new flag, there is no list on create, no record, and no sweep; `TG-8` still applies and
  keeps `ensureImageTemplate` uses off templates with `delete_time` set.
- Turning the quota on refuses new images in an atespace already at the limit, and only those.
- Turning the sweep on sets the epoch, so the first delete comes one idle period later. Use
  `--template-gc-dry-run` for at least one period first.
- Run the same sweep flags on all replicas, and turn the sweep on after a rollout completes. A
  replica without the flags does not write `last_used`. A rollout that lowers `D` or `F` leaves
  replicas with different values for its duration: one with the old values can skip a write that the
  new threshold needs (for example `G = 1h` at `D = F = 24h` next to `F = 20m`). Turn the sweep off,
  or use `--template-gc-dry-run`, while such a rollout runs.
- Turning the sweep off stops deletes. The records stay, and the epoch protects them at the next
  turn-on.
- A golden snapshot deleted by the sweep costs a bake on the next use (warmup plus the pull, about 2
  minutes at the pin). Fleet warm pools hold sandboxes for the current and next batch only, so
  between batches no actor names an image's template. Set `D` longer than the longest interval
  between two uses of one image in a run (for example, longer than 1 hour for full-dataset
  prewarm/evaluation runs) as well as longer than the gap between a prewarm (`bench prewarm`, the
  pre-flight warmer, `ate-env` CLI, Harbor) and its run (`TG-42`).
- Keep node clocks synchronized within 30 s across replicas (for example via NTP); the server does
  not detect clock skew above 30 s.
- `bench`'s direct mode and other clients that create actors without `ate-env-api` do not write
  `last_used`. Do not turn the sweep on for an atespace they use.

## Security

The threat model's gap 9 and the "Template growth" row of "On-demand rootfs images"
(`docs/security/threat-model.md:177`, `:412`) change in the pull requests that ship each part:

- With `--derived-templates-per-atespace`, a caller with access to an atespace makes about `N`
  derived templates there (soft across replicas). Without the flag, the gap stays.
- With `--template-gc-idle`, unused derived templates and the golden snapshots they hold go after
  the idle period. A caller can keep a template alive by using it. A caller cannot make the sweep
  delete a template that an actor or a tag uses. A wrong idle period costs bakes and no environment.
- "Any registry is accepted" stays. A registry allowlist is out of scope (open question 5).
- With the sweep on, the server's Substrate token gains global list rights on templates and tags and
  `DeleteActorTemplate`. Its Kubernetes Role is unchanged.

## Testing

- Unit tests on `fakecontrol` and the fake Kubernetes client for each criterion, named after its ID.
  The multi-replica rows use two `Server`s on one control plane and one store, as
  `TestTwoReplicasSweepTheSameEnvironment` and `recreate_replicas_test.go` do.
- A property test (`rapid`) for `TG-30`: random interleavings of uses on two replicas, sweeps on
  both (including slow sweeps across many candidates or slow steps), and informer delays, within the
  10-minute cap. It covers idle, failed and stuck templates, at the default flags and at the minimum
  of `F`.
- A Kind e2e check (`check_tg39_template_gc` and `check_tg39_template_gc_ttl_no_delete` in
  `hack/ci/e2e.py`, enabled by `TG39_TEMPLATE_GC=1`) for `TG-39`, with `F` at its minimum of `20m`,
  waiting `F` plus up to one jittered sweep interval (5 min 30 s) and 60 s of delete RPC grace,
  about 26 minutes. The two cases run at once and share the wait, each case to its own deadline. The
  check fails before any create when a case's template, environment actor, or environment record
  already exists, and its cleanup after a failure skips an environment whose create returned
  `ALREADY_EXISTS` (the actor is not the check's). The wait does not fit the 40-minute limit of the
  Kind job on each pull request, so `TG-39` runs in a scheduled Kind job
  (`.github/workflows/template-gc-e2e.yaml`, weekly on Monday at 08:00 UTC, on demand, and on pull
  requests changing that workflow). On GKE with Substrate `v1.0.0`, a missing image produces the
  failed mode (`CRASHED` golden actor and template error via `MANIFEST_UNKNOWN` after approximately
  75 s), not a stuck bake; Kind tests that failed mode (both failed and stuck bakes are candidates
  after the failed threshold), including both caller-deleted and TTL-expired environments.

## Overlaps with the fleet lifecycle plans

| Plan                                                                     | Overlap                                                                                                                                                                                                                                                                |
| ------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [time-to-live.md](../fleet-sdk/time-to-live.md) (#145; FL-36 to FL-52)   | Its out-of-scope bullet on leftovers of a missing image is `TG-G` here. A fleet's renewal keeps environments and thus their templates in use only while an actor exists (warm pools hold current and next batch only); set `D` longer than the gap between uses.       |
| [reap-by-label.md](../fleet-sdk/reap-by-label.md) (#148; FL-59 to FL-79) | A reap deletes a run's environments and leaves the templates. This sweep collects those templates one idle period later. Neither deletes what the other owns.                                                                                                          |
| [environment-metadata.md](./environment-metadata.md) (EM-1 to EM-16)     | The store, its Role, EM-F (read the API server before a delete) and EM-I (stop after 5 refusals) are reused. Template records use their own label, so EM-7's orphan sweep never sees them.                                                                             |
| #26 (`AE-5` across replicas)                                             | With `--environment-store=configmaps`, `ate-env-recreate.<atespace>.<name>` ConfigMaps (labeled `ate-env.dev/recreate-guard=true`) guard failed-template recreates across replicas using `envstore.Verbs`; neither `Store`'s nor `TemplateStore`'s informer sees them. |

## Pull requests

| Pull request | Content                                                                                                                                                                                                                                                                   | After |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----- |
| this         | This plan and `TG-1` to `TG-45`                                                                                                                                                                                                                                           |       |
| 1            | The shared "is derived" function (`templateOf` and `ImageTemplateName`) in `internal/ate`, used by `internal/apiservice` and `internal/reporter` (no behavior change)                                                                                                     | this  |
| 2            | The quota: the flag, the cached count, the `replace` bypass, the error, the metric, the manifest flag, the threat model row (`TG-1` to `TG-7`)                                                                                                                            | 1     |
| 3            | A use never creates an actor on a template with `delete_time` (`TG-8`), a fix that stands alone; updates `recreateFailedImageTemplate`'s cold-boot fallback when `delete_time` is set and revises `AE-5`                                                                  | this  |
| 4            | Template records and the epoch: the second informer, the write on use on all paths, adoption, the record sweep, the create side of the mark, the cap, direct-name creates and the `gc=failed` status (`TG-9` to `TG-22`, `TG-44`, `TG-45`)                                | 1, 3  |
| 5            | The sweep: thresholds, the mark, the in-use rule, dry run, refused deletes, metrics, the manifest flags, the threat model (`TG-23` to `TG-38`, `TG-40` to `TG-43`)                                                                                                        | 4     |
| 6            | Kind e2e of the missing-image leftovers (`TG-39`)                                                                                                                                                                                                                         | 5     |
| 7            | Python fleet (`SubstrateBackendDriver`): non-retryable quota refusal, ~2 min wait/failure reporting on `delete_time` `Unavailable`, and `gc=failed` handling (keeps the server message and raises a non-retryable error) (adds `FL-*` criteria in `docs/plans/fleet-sdk`) | 2, 4  |

Pull requests 2 and 3 are independent of each other.

## Open questions

1. Is a cap on distinct images per atespace worth a flag of its own, next to the cap on templates?
   Proposal: no. Templates are what grow, and one image under two bases is two templates.
2. Should the server refuse to start the sweep when the Substrate token lacks the global list
   permissions, instead of failing each sweep? Proposal: check once at start and refuse.
3. Should the sweep pause while a replica without the flags runs (for example, a heartbeat per
   replica in the epoch object)? Proposal: not in the first version. The upgrade notes cover it.
4. Should the sweep delete only templates whose record a use wrote, and leave adopted templates to a
   dry run? This protects operator templates of the same shape, at the cost of never collecting the
   templates made before the upgrade. Proposal: delete adopted ones too, after the dry run period.
5. A registry allowlist for `rootfs_image` closes the rest of gap 9. Is it in this plan or its own?
   Proposal: its own.
6. Should the quota trigger an immediate sweep of the least recently used idle template? Proposal:
   no. The refusal names the flag, and the sweep runs every 5 minutes.
7. Is a failed threshold of `1h` right for the runs in
   [time-to-live.md](../fleet-sdk/time-to-live.md) and
   [reap-by-label.md](../fleet-sdk/reap-by-label.md)? Answered in the review: `1h` is enough for the
   Tunix runs, with the limit that TG-G states.
