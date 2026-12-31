# Plan: named snapshots and `ForkEnvironment` expansion

Status: proposal, 2026-12-12 (revised 2026-12-22), checked against `main` at `fc8a7db4` and
Substrate at the pin (`go.ate.dev/substrate v1.1.0`) and at its `main` (`75f9fadc5`). Issues: #13
(task-level tags), #69 (concurrent `ForkEnvironment` calls on one source). The server, client, and
CLI criteria are in [acceptance-criteria.md](./acceptance-criteria.md), group `SN` (`SN-1` to
`SN-18`), and the Python Fleet SDK criteria are in
[docs/plans/fleet-sdk/acceptance-criteria.md](../fleet-sdk/acceptance-criteria.md), `FL-80` to
`FL-87` and `FL-110`.

## 1. Goal

A caller saves the state of an environment under a name, lists and inspects saved snapshots, creates
or forks environments from a saved snapshot, attaches labels and a time to live to snapshots, and
deletes snapshots without breaking un-suspended clones.

Today `ForkEnvironment` in [internal/apiservice/fork.go](../../../internal/apiservice/fork.go)
suspends one source environment locally, creates an internal Substrate tag named `fork-<16 hex>`,
and spawns 1 to 64 copies from it in one call. That covers single-call group rollouts, with three
gaps:

- Callers cannot keep a named snapshot across calls or experiments, fan out more than 64 copies from
  one tag, or create copies concurrently without contending on the source actor's lease (#69). Both
  the Go client (`Client.Fork`) and the Python client (`Client.fork`) discard
  `ForkEnvironmentResponse.source_tag`, and `CreateEnvironmentRequest` has no snapshot field.
- Every successful `ForkEnvironment` leaves its `fork-<16 hex>` tag and GCS snapshot objects behind
  indefinitely ([docs/security/threat-model.md](../../security/threat-model.md)), because
  Substrate's `DeleteTag` destroys objects that un-suspended clones still borrow.
- `ate-env-api` offers no snapshot labels, no snapshot time to live, and no per-atespace snapshot
  quota.

This plan builds the Resource tier and the single-cluster Policy tier of snapshot orchestration in
`env-rl` using only the `Tag`, `Actor`, and `ActorTemplate` APIs that Substrate `v1.1.0` provides
today.

## 2. What Substrate provides today, and what is missing

At the `v1.1.0` pin and on Substrate `main` (`75f9fadc5`):

- `CreateTag` tags the external snapshot of a `SUSPENDED` actor (`source_actor`). When the actor's
  latest snapshot exists only on a node after an asynchronous suspend, `CreateTag` calls
  `atelet.PromoteSnapshot` to upload it first, then copies the snapshot to a prefix keyed on the
  tag's own UID. The tag therefore outlives subsequent suspends and deletion of the source actor.
- `GetTag`, `ListTags`, `UpdateTag` (toggling `TAG_SCOPE_ATESPACE` and `TAG_SCOPE_PUBLISHED`), and
  `DeleteTag` (with optional `DeleteOptions.uid` and `DeleteOptions.version` preconditions) exist on
  `ateapi.Control`.
- `CreateActor` accepts `Actor.source_tag` and validates that `tag.status.actor_template_uid` equals
  the target `ActorTemplate`'s `metadata.uid`. Cloned actors restore with `SNAPSHOT_SHARING_SHARED`,
  so `atelet` caches the tag's snapshot on each worker node.
- `internal/ate` in [internal/ate/client.go](../../../internal/ate/client.go) already wraps
  `CreateTag`, `DeleteTag`, `ListAllTags`, and `CreateActor` with `CreateOptions.SourceTag`.

Substrate does not provide the following today:

- Reference tracking on `DeleteTag`. An actor created from a tag borrows the tag's object-storage
  prefix (`SNAPSHOT_OWNER_TAG`) until the actor's own first durable suspend. Calling `DeleteTag`
  while such an actor exists deletes the underlying objects and leaves that actor unrecoverable.
- Labels, selectors, time to live, or count and byte quotas on `Tag`. `ListTags` filters only by
  `atespace`, and `TagStatus` reports no byte size.
- Cross-cluster import or export of snapshots (`agent-substrate/substrate#2616`), storage tiering in
  `objectstore.v1`, `source_actor` version/UID preconditions on `CreateTag`
  (`agent-substrate/substrate#4320`), cloning tags for templates with external volumes, or per-tag
  authorization beyond atespace-wide editor permissions.

This plan implements Resource CRUD, borrower-safe deletion, fork-tag cleanup, labels, time to live,
and count quotas in `ate-env-api`. When Substrate adds native metadata, expiry, or reference-safe
tag deletion (`agent-substrate/substrate#1510`), the Kubernetes metadata store in section 4 can be
retired while keeping the `ateenv.v1alpha` API unchanged, following the pattern of
[environment-metadata.md](./environment-metadata.md).

## 3. Expanding `ForkEnvironment` and the API

All additions live on `EnvironmentService` in
[proto/ateenv/v1alpha/env.proto](../../../proto/ateenv/v1alpha/env.proto). Every snapshot RPC
creates and reads Substrate tags with `TAG_SCOPE_ATESPACE` only, and every new RPC registers in
`authzRules` in [internal/apiservice/authz.go](../../../internal/apiservice/authz.go) with
`requestAtespace` so caller isolation follows `-authz-policy-file`. `requestAtespace` validates the
`atespace` DNS label before the policy lookup (`CA-31`); each handler validates the snapshot `id`
DNS label after authorization. Each RPC lands in one pull request together with its `env.proto`
declaration, its `authzRules` entry, its `rpc_coverage.json` and `spans.json` vectors
(`rpc_attrs.json` is a method-agnostic target and semconv matrix rather than a per-RPC registry),
and its Go and Python client methods, because `TestRPCCoverageParity` and `test_rpc_coverage`
require every `EnvironmentService` RPC on both clients: the four stateless RPCs in PR 1, and
`SetSnapshotTimeToLive` in PR 5.

| Change                                                                             | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| ---------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `CreateSnapshot(id, atespace, source_environment_id, time_to_live, labels)`        | Runs its checks in this order: first the request checks (an empty or non-DNS-label `id`, a name starting with `fork-`, or a name matching the UID of an `ActorTemplate` in the atespace is `InvalidArgument`; in PR 5, `labels` or `time_to_live` with the store off is `FailedPrecondition`, `SN-9`, `SN-10`), then `GetTag` (`AlreadyExists` when `id` is taken), then the quota of `SN-11`, and only then `SuspendLocal` and `CreateTag`. Thus a non-DNS-label name never reaches Substrate, and an invalid name gets `InvalidArgument` even when a tag of that name exists. Suspends `source_environment_id` locally when running (the source stays suspended until its next call, as in `ForkEnvironment`), calls Substrate `CreateTag` (`TAG_SCOPE_ATESPACE`), writes metadata when the store is on, and returns `Snapshot` in `SNAPSHOT_STATUS_READY`. On a cut-off `CreateTag` (`createOutcomeUnknown`), returns the error and leaves any stored tag in place, because nothing ties that tag to this request. |
| `GetSnapshot(id, atespace)`                                                        | Reads the Substrate `Tag`, resolves its template metadata, attaches informer-cached labels, deadline, origin, and deleting state, and returns `Snapshot`. Returns `NotFound` for a live Substrate golden tag (`SN-C`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `ListSnapshots(atespace, page_size, page_token, label_selector, include_internal)` | Lists snapshots of one atespace. Always filters out Substrate golden tags. Hides ephemeral `fork-*` tags unless `include_internal` is true. With a non-empty `label_selector`, takes matching IDs from the informer in sorted order and fetches those tags from Substrate, following `EM-G`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `DeleteSnapshot(id, atespace, force)`                                              | Refuses live golden tags (`FailedPrecondition`, `SN-C`). When `force` is false: with the store off, checks borrowers synchronously and returns `FailedPrecondition` naming borrowing environments or calls `DeleteTag` with `DeleteOptions.uid`; with the store on, always marks the snapshot `SNAPSHOT_STATUS_DELETING` for deferred deletion after the grace window once borrowers drain (section 4). When `force` is true, calls Substrate `DeleteTag` with `DeleteOptions.uid` directly and removes the `snapstore` ConfigMap when the store is on.                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `SetSnapshotTimeToLive(id, atespace, time_to_live)`                                | Sets the snapshot deadline to the call time plus `time_to_live`, or clears the deadline when zero. Requires the metadata store (`FailedPrecondition` when off). Mirrors `SetEnvironmentTimeToLive` (`EM-10`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `CreateEnvironmentRequest.source_snapshot`                                         | Snapshot ID in the same atespace to seed the new environment from. Mutually exclusive with `template` and `rootfs_image` (`InvalidArgument`). Returns `NotFound` when the snapshot does not exist and `FailedPrecondition` when it is pending, deleting, or its template UID is absent from the atespace. Resolves the `ActorTemplate` matching `tag.status.actor_template_uid` without calling `ensureImageTemplate`. Applies `egress_policy`, else `--default-egress-policy-file`, else no policy (`SN-A`, `EG-6`, `EG-20`, `EG-21`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `ForkEnvironmentRequest.source_snapshot`                                           | Forks 1 to `MaxForkCount` (64) copies directly from an existing `SNAPSHOT_STATUS_READY` snapshot without suspending or re-tagging a source actor. Mutually exclusive with `id` and `snapshot_id`. Returns `NotFound` when the snapshot does not exist and `FailedPrecondition` when it is pending or deleting. Without `ids` or `id_prefix`, copies are named `<source_snapshot>-<6 random hex digits>-<i>`, as the `id` path does with `id`. In PR 5 (`SN-10`), `snapshot_time_to_live` with `source_snapshot` is `InvalidArgument`, because the call creates no tag. Calling it repeatedly fans out beyond 64 copies and avoids source-actor lease contention (#69).                                                                                                                                                                                                                                                                                                                                                |
| `ForkEnvironmentRequest.snapshot_id`                                               | Optional name for the tag created from `id`, promoting it from an ephemeral `fork-*` tag to a `SNAPSHOT_ORIGIN_USER` snapshot returned in `ForkEnvironmentResponse.source_tag`. Checks in the order of `CreateSnapshot`: a non-DNS-label name, the `fork-` prefix and template UIDs are `InvalidArgument` (and in PR 5, `snapshot_time_to_live` with the store off is `FailedPrecondition`, `SN-10`) before `GetTag`, which returns `AlreadyExists` when `snapshot_id` already exists, and both run before `SuspendLocal` or `CreateTag`. Optional `ForkEnvironmentRequest.snapshot_time_to_live` (PR 5, `SN-10`) sets its deadline when the store is on; with an empty `snapshot_id` it is `InvalidArgument`, because an ephemeral `fork-*` tag takes no deadline.                                                                                                                                                                                                                                                   |
| `GetServerInfoResponse.features`                                                   | Adds `"snapshots"` in PR 1 when the stateless RPCs are served, and `"snapshot_policy"` in PR 5 when `--environment-store=configmaps` turns on snapshot labels, time to live, deferred safe deletion, fork-tag cleanup, and count quotas.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |

### `Snapshot` fields and enums

- `SnapshotStatus`: `SNAPSHOT_STATUS_PENDING` (tag durable copy incomplete), `SNAPSHOT_STATUS_READY`
  (tag durable snapshot `COMPLETED` and not marked deleting), `SNAPSHOT_STATUS_DELETING` (marked for
  deferred cleanup in the store or `delete_time` set in Substrate).
- `SnapshotOrigin`: `SNAPSHOT_ORIGIN_USER` (created by `CreateSnapshot` or
  `ForkEnvironmentRequest.snapshot_id`) and `SNAPSHOT_ORIGIN_FORK` (internal `fork-*` tag created by
  `ForkEnvironment`).
- `Snapshot`: `id`, `atespace`, `source_environment_id`, `template` (resolved when still present in
  Substrate), `template_uid` (`TagStatus.actor_template_uid`), `status`, `origin`, `create_time`,
  `expire_time`, `labels`.

### Template resolution and failed-template recovery

Substrate's `CreateActor` requires both `actor.actor_template` and `actor.source_tag`, and checks
`tag.status.actor_template_uid == template.metadata.uid`. When `CreateEnvironment` or
`ForkEnvironment` receives `source_snapshot`:

1. Read the tag via `ate.(*Client).GetTag` (returning `NotFound` if absent or a live golden tag) and
   confirm its durable snapshot is `COMPLETED` and not deleting (`FailedPrecondition` otherwise).
2. When the store is on and holds `template_name` for that tag UID, read that template with
   `GetActorTemplate` and confirm its `metadata.uid` matches `tag.status.actor_template_uid`.
3. Otherwise list templates in `atespace` (`ListActorTemplates`) and pick the template whose
   `metadata.uid` matches `tag.status.actor_template_uid`.
4. If no template matches, return `FailedPrecondition` naming the snapshot and missing template UID.

In [internal/apiservice/templaterecover.go](../../../internal/apiservice/templaterecover.go),
`apiservice.(*Server).recreateFailedImageTemplate` keeps a failed derived template when any actor in
the atespace uses it. Extend that in-use check to list non-golden tags across all atespaces via
`ListAllTags` (matching `TG-26` of #222; falling back to `ListTags(atespace)` when the server token
lacks global `ListTags` permission and answers `PermissionDenied`, and keeping the template on any
other list error) and keep the template when any non-golden tag carries
`tag.status.actor_template_uid == failed.metadata.uid`, so recovery never orphans live snapshots.

### Egress policy rules

`CreateEnvironment` with `source_snapshot` follows `EG-6`, `EG-20`, and `EG-21`: it writes
`req.egress_policy` when set (`EG-21`), else `--default-egress-policy-file` (`EG-20`), else no
policy so Substrate denies all egress (`EG-6`). It never reads the original source actor's egress
policy, avoiding hidden credential-effect leakage across unrelated runs. `ForkEnvironment` with `id`
keeps its existing `AE-18` behavior (copying the source's egress policy to its copies).
`ForkEnvironment` with `source_snapshot` applies `--default-egress-policy-file` (`EG-20`) or denies
all egress when no default is set (`EG-6`; optional per-fork `egress_policy` is tracked under
`SN-G`).

## 4. Safe deletion, fork tag cleanup, and the metadata store

### Borrower check and deferred cleanup

An actor `a` in `atespace` still borrows Tag `T` (whose durable snapshot URI is `tagURI`) if and
only if the highest-generation `COMPLETED` durable snapshot in `a.status.snapshots` has
`owner == SNAPSHOT_OWNER_TAG` and `durable_snapshot.object.snapshot_uri == tagURI`.

This predicate matches Substrate's restore, suspend, and revert behavior:

- Before an actor's first suspend, generation 1 (`SNAPSHOT_OWNER_TAG`) is its latest `COMPLETED`
  durable snapshot, so the actor counts as borrowing.
- After an asynchronous local suspend whose upload is still `PENDING`, generation 2 is `PENDING` and
  generation 1 remains the latest `COMPLETED` durable snapshot, so the actor still counts as
  borrowing until the upload lands.
- If `RevertActor` drops a `PENDING` local suspend back to generation 1 (`SNAPSHOT_OWNER_TAG`), the
  actor still counts as borrowing. If `RevertActor` reverts to a `COMPLETED` `SNAPSHOT_OWNER_ACTOR`
  snapshot, it does not.
- Once generation 2 finishes uploading (`applyLatestDurable` in Substrate's `snapshot_report.go`
  marks generation 2 `COMPLETED` without pruning generation 1 until the next suspend or revert) or a
  synchronous suspend completes, generation 2 (`SNAPSHOT_OWNER_ACTOR`) has a higher generation than
  generation 1, so the actor no longer borrows `tagURI`.
- Once the actor is deleted, `ListActors(atespace)` no longer returns it.

With `--environment-store=configmaps` turned off, `DeleteSnapshot(force=false)` scans
`ListActors(atespace)` synchronously. If any actor borrows `tagURI`, it returns `FailedPrecondition`
naming those environment IDs and leaves the tag intact. Otherwise it calls `DeleteTag` with
`DeleteOptions.uid` set to the tag's UID. `DeleteSnapshot(force=true)` calls `DeleteTag` with
`DeleteOptions.uid` directly without scanning borrowers.

With `--environment-store=configmaps` turned on, `DeleteSnapshot(force=false)` always marks the
snapshot's metadata record `SNAPSHOT_STATUS_DELETING` by setting `deleting_since = now` (even when
zero borrowers exist at the moment of the call, so another replica's informer receives `DELETING`
before any Substrate delete runs). TTL expiration transitions the record to `deleting_since = now`
the same way. `DeleteSnapshot(force=true)` calls Substrate `DeleteTag` with `DeleteOptions.uid`
directly and removes the `snapstore` ConfigMap after `DeleteTag` succeeds (if removing the ConfigMap
fails, the delete still succeeds and `SweepOrphans` collects the ConfigMap, mirroring `EM-6`).

The deferred sweep runs as follows:

1. Every replica's informer receives `deleting_since` and rejects subsequent `CreateEnvironment` and
   `ForkEnvironment` calls referencing that snapshot with `FailedPrecondition`.
2. After a grace window (`DefaultSnapshotDeleteGrace = 60s`, exceeding informer propagation delay
   and in-flight `CreateActor` RPCs), the periodic sweeper re-reads the ConfigMap from the
   Kubernetes API server (`EM-F`) to confirm the snapshot is still deleting or past its deadline.
3. The sweeper calls `ListActors(atespace)` once per atespace per sweep tick and checks the borrower
   predicate against every snapshot pending deletion in that atespace.
4. When zero actors borrow `tagURI`, the sweeper calls Substrate `DeleteTag` with
   `DeleteOptions.uid` equal to the record's `uid`, then removes the ConfigMap. When at least one
   actor still borrows `tagURI`, the tag stays intact and the next sweep re-checks it.
5. Ephemeral `fork-*` tags created by `ForkEnvironment` (without `snapshot_id`) write their
   `snapstore` record after all copies and copy egress policies succeed, with `origin = fork`,
   `gc_when_unreferenced = true`, and `deleting_since` set to the record write time. Writing the
   record after all copies exist guarantees the sweeper never sees zero borrowers while copies are
   still being created, and the `DefaultSnapshotDeleteGrace` (60 s) window starts at that write
   time. If the ConfigMap write fails after all copies succeed, `ForkEnvironment` logs a warning and
   returns the created copies without undoing them or deleting the tag. The sweeper deletes only
   `fork-*` tags that have a `snapstore` record; pre-upgrade or store-off `fork-*` tags without a
   record are left untouched and can be inspected and removed manually with
   `ListSnapshots(include_internal=true)` and `DeleteSnapshot`.
6. Permanent `FailedPrecondition` refusals from Substrate on `DeleteTag` follow `EM-I`: count
   refusals in the ConfigMap, stop after 5 counted tries, mark the ConfigMap label as failed, and
   record one log line and one metric (`ate_env_api_snapshot_delete_failed_total`).

### The store

A sibling package `internal/snapstore` mirrors
[internal/envstore/envstore.go](../../../internal/envstore/envstore.go) and runs behind the same
`--environment-store=configmaps` flag and `--environment-metadata` manifest switch. It uses the
exact `envstore.Verbs` (`list`, `watch`, `create`, `update`, `delete`) on ConfigMaps in
`ate-env-api`'s namespace, adding zero Kubernetes RBAC permissions.

| Part              | Choice                                                                                                                                                                                                                                                                                                                              |
| ----------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Name              | `ate-snap.<atespace>.<id>`. Both parts are DNS labels, so the name is a valid ConfigMap name and never collides with `ate-env.<atespace>.<id>`.                                                                                                                                                                                     |
| Kubernetes labels | `ate-env.dev/snapshot-atespace` (distinct from `ate-env.dev/atespace` so existing `envstore` informers and `SweepOrphans` never observe snapshot ConfigMaps during rolling upgrades), `ate-env.dev/snapshot-state` (`active`, `deleting`, `failed`), and `ate-env.dev/snapshot-deadline` (`true`, `failed`) when a deadline is set. |
| Data              | `uid` (Substrate Tag UID), `template_name`, `template_uid`, `source_env_id`, `origin` (`user` or `fork`), `gc_when_unreferenced` (`true` for ephemeral fork tags), `labels` (JSON map, `EM-4` limits), `expire_time` (RFC 3339 UTC), `deleting_since` (RFC 3339 UTC), `delete_failures`, `delete_failure_time`.                     |
| Read path         | One `SharedIndexInformer` indexed by `ate-env.dev/snapshot-atespace`. Reads never call the Kubernetes API (`EM-D`). Writes and sweeps follow `EM-E`, `EM-F`, `EM-14`, and `EM-15`.                                                                                                                                                  |

The Substrate `Tag` remains the source of truth. A `snapstore` ConfigMap whose tag is absent from
Substrate or carries a different UID is an orphan and removed by `SweepOrphans` after the orphan
grace period. A ConfigMap whose `ate-env.dev/snapshot-state` or `origin` holds a value this release
does not know was written by a newer release during a rolling upgrade, so `SweepOrphans` and
`SweepSnapshots` leave it to the replicas that can read it (`SN-22`).

### Opt-in and quota

- Metadata features (`labels`, `label_selector`, `time_to_live`, `SetSnapshotTimeToLive`, deferred
  borrower-safe deletion, and ephemeral `fork-*` GC) turn on with `--environment-store=configmaps`
  (rendered by `ate-env manifest --environment-metadata`), following `EM-H`. Without the store,
  requests carrying `labels`, `label_selector`, or `time_to_live` fail with `FailedPrecondition` and
  create no tag.
- A new flag `-max-snapshots-per-atespace` on `ate-env-api` (default `0`, unlimited; rendered by
  `ate-env manifest --max-snapshots-per-atespace`) caps the count of non-golden tags per atespace.
  When positive, `CreateSnapshot` and `ForkEnvironment` (when creating a new tag) list the
  atespace's tags via `ListTags(atespace)` before suspending or calling `CreateTag` and return
  `ResourceExhausted` when the count of non-golden tags is at or above the limit. The check and
  `CreateTag` are not atomic across concurrent calls or replicas, so concurrent creates can briefly
  exceed the limit by the number of requests in flight. With `--environment-store=configmaps` off,
  no sweep collects ephemeral `fork-*` tags, so each `ForkEnvironment` creating a new tag consumes
  one unit of quota until an operator lists them with `ListSnapshots(include_internal=true)` and
  deletes unborrowed tags with `DeleteSnapshot`.

## 5. Python SDK and Fleet API

The Python package (`ate-env-rl`, module `ate_env_rl` in
[clients/python/src/ate_env_rl](../../../clients/python/src/ate_env_rl)) exposes snapshots at both
its low-level async gRPC client layer and its high-level fleet layer.

### Low-level client (`Client`, `Env`, `types`)

New types in `ate_env_rl/types.py`, re-exported in `ate_env_rl/__init__.py`:

- `SnapshotStatus` (`IntEnum`): `UNSPECIFIED`, `PENDING`, `READY`, `DELETING`.
- `SnapshotOrigin` (`IntEnum`): `UNSPECIFIED`, `USER`, `FORK`.
- `SnapshotInfo` (dataclass): `id`, `atespace`, `source_environment_id`, `template`
  (`Template | None`), `template_uid`, `status` (`SnapshotStatus`), `origin` (`SnapshotOrigin`),
  `create_time`, `expire_time`, `labels` (`Mapping[str, str]`).
- `SnapshotPage` (dataclass): `snapshots` (`tuple[SnapshotInfo, ...]`), `next_page_token`.
- `ForkResult` (dataclass): `environments` (`list[Env]`), `source_tag`.

New and extended async methods on `Client` (`ate_env_rl/client.py`) and `Env` (`ate_env_rl/env.py`):

| Method                                                                                                                                       | Behavior                                                                                                                                                                                                   |
| -------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Client.create_snapshot(id, source_environment_id, *, atespace=DEFAULT_ATESPACE, time_to_live=None, labels=None, timeout=None)`              | Calls `CreateSnapshot`, emits an OpenTelemetry RPC span with `ate.atespace` and `ate.actor.name`, maps errors via `map_rpc_error`, and returns `SnapshotInfo`. (`time_to_live` and `labels` land in PR 5.) |
| `Client.get_snapshot(id, *, atespace=DEFAULT_ATESPACE, timeout=None)`                                                                        | Calls `GetSnapshot` and returns `SnapshotInfo`.                                                                                                                                                            |
| `Client.list_snapshots(*, atespace=DEFAULT_ATESPACE, page_size=0, page_token="", label_selector=None, include_internal=False, timeout=None)` | Calls `ListSnapshots` and returns `SnapshotPage`. (`label_selector` lands in PR 5.)                                                                                                                        |
| `Client.delete_snapshot(id, *, atespace=DEFAULT_ATESPACE, force=False, timeout=None)`                                                        | Calls `DeleteSnapshot`.                                                                                                                                                                                    |
| `Client.set_snapshot_time_to_live(id, time_to_live, *, atespace=DEFAULT_ATESPACE, timeout=None)`                                             | Calls `SetSnapshotTimeToLive` (`float`, `timedelta`, or `None`; `None` or `0` clears the deadline) and returns `SnapshotInfo`. (Lands in PR 5.)                                                            |
| `Client.create(..., source_snapshot=None)`                                                                                                   | Sets `CreateEnvironmentRequest.source_snapshot`.                                                                                                                                                           |
| `Client.fork(id=None, count=0, *, ..., source_snapshot=None, snapshot_id=None, snapshot_time_to_live=None)`                                  | Keeps its `list[Env]` return type for backward compatibility while supporting `source_snapshot`, `snapshot_id`, and `snapshot_time_to_live` (PR 5).                                                        |
| `Client.fork_with_snapshot(...)`                                                                                                             | Same parameters as `Client.fork`, returning `ForkResult(environments=..., source_tag=...)` (`SN-H`).                                                                                                       |
| `Env.snapshot(id, *, time_to_live=None, labels=None, timeout=None)`                                                                          | Delegates to `Client.create_snapshot` for `self.id` in `self.atespace`.                                                                                                                                    |
| `Env.fork(..., snapshot_id=None, snapshot_time_to_live=None)` and `Env.fork_with_snapshot(...)`                                              | Delegate to `Client.fork` and `Client.fork_with_snapshot` for `self.id` in `self.atespace`.                                                                                                                |

Every new RPC joins `proto/testdata/client-parity/rpc_coverage.json` and `spans.json` (and emits
`rpc.*` attributes following `rpc_attrs.json`, which is a method-agnostic matrix), keeping parity
with the Go client (`clients/go`).

### High-level Fleet SDK (`SandboxHandle`, `SandboxFleet`, `AsyncSandboxFleet`)

Synchronous methods on `SandboxHandle` and `SandboxFleet` submit coroutines through `LoopRunner.run`
and never call `asyncio.run`. Every blocking method ships with an async form on `SandboxHandle`
(`..._async`) and on `AsyncSandboxFleet`. Snapshot and fork operations are control-plane lifecycle
calls routed through `BackendDriver` (`SubstrateBackendDriver` and `MockBackendDriver`);
`RuntimeGuestHook` (`SubstrateEnvClientRuntime` and `MockRuntimeHook`) stays limited to guest calls.

- `SandboxHandle.snapshot(name, *, time_to_live=None, labels=None, shared=False)` and
  `SandboxHandle.snapshot_async(...)` delegate through `BackendDriver` to create a snapshot of the
  handle's environment and return `SnapshotInfo`. When `shared` is false, the fleet tracks the
  snapshot for run teardown regardless of `FleetConfig.label_environments`. When
  `FleetConfig.label_environments=True` (`FL-59`) and `shared` is false, the fleet also merges
  `FLEET_RUN_ID_LABEL` and `FLEET_OWNER_LABEL` into `labels`; when `label_environments=False`, run
  labels are omitted so run-owned snapshots work with the metadata store off. When `shared` is true,
  the snapshot carries only caller labels and is spared by run teardown.
- `SandboxFleet.acquire(..., source_snapshot=None)` and
  `AsyncSandboxFleet.acquire(..., source_snapshot=None)` acquire a `SandboxHandle` created from
  `source_snapshot`. It bypasses image-template derivation and image warm pools, applies the fleet's
  `egress_policy`, `labels`, and `time_to_live`, and registers the handle for `release`, `teardown`,
  and `RunReport`. Calling `recycle` on a snapshot-seeded handle deletes it instead of placing it
  into an image warm pool (unless it belongs to a snapshot-keyed warm pool).
- `SandboxFleet.fork(source, count, *, ids=None, id_prefix=None, snapshot_id=None, snapshot_time_to_live=None, worker_selector=None)`
  and `fork_with_snapshot(...)` (with async methods on `AsyncSandboxFleet`) accept either a live
  `SandboxHandle` or a `source_snapshot` string. Every returned `SandboxHandle` is registered in the
  fleet so `release`, `teardown`, and `RunReport` track it, and `Observer` records a `fork` phase.
- `SandboxFleet.list_snapshots(*, label_selector=None, include_internal=False, page_size=0, page_token="")`
  and `SandboxFleet.delete_snapshot(name, *, force=False)` (plus async forms on `AsyncSandboxFleet`)
  wrap paginated snapshot listing and borrower-safe deletion through `BackendDriver`.
- `SandboxFleet.teardown` deletes run-owned (`shared=False`) snapshots created during the run with
  `force=False` after releasing environments (whether `FleetConfig.label_environments` is `True` or
  `False`), spares `shared=True` snapshots, counts `NotFoundError` as gone, and continues past a
  failed delete. `TeardownReport` gains `snapshot_delete_failures: Mapping[str, str]` (snapshot ID
  to error message, empty by default), and `clean` is true only when no environment survives and no
  snapshot delete failed. With `verify=False`, `teardown` still returns `None` and raises nothing
  for a failed snapshot delete: it logs one warning per failure that names the snapshot and the
  error.
- Standalone `reap_snapshots_by_label` and `reap_snapshots_by_label_async` mirror `reap_by_label`
  (`FL-66` to `FL-69`) for cross-process cleanup of a crashed `run_id`: validate arguments before
  any RPC, require `"snapshot_policy"` on `GetServerInfo`, page `Client.list_snapshots` with
  `label_selector`, delete with bounded concurrency (`force=False`), count `NotFoundError` in
  `already_gone`, and continue past failures.
- `LookaheadWarmer` supports warming pools keyed by `source_snapshot` alongside image keys.
- Task-level setup-snapshot hook (#13): `FleetConfig` adds
  `task_setup_snapshot: Callable[[Task, SandboxHandle], None] | None = None` (accepting an async
  callable `Callable[[Task, SandboxHandle], Awaitable[None]]` on `AsyncSandboxFleet`) and
  `task_setup_snapshot_ttl_s: float | None = None` (validated as a positive finite `float` when set,
  matching `FleetConfig.time_to_live_s`).
  `SandboxFleet.ensure_task_snapshot(task, *, name=None, labels=None, time_to_live=None) -> SnapshotInfo`
  (and `AsyncSandboxFleet.ensure_task_snapshot(...)`) deduplicates concurrent callers per task key
  `(task.id, task.image, task.template)`: the first caller acquires an environment for `task`, runs
  `task_setup_snapshot(task, handle)`, saves the snapshot via `handle.snapshot(...)`, releases the
  setup handle, and caches the snapshot ID for subsequent rollouts of that task to pass to
  `acquire(..., source_snapshot=...)` or `fork(...)`. When `name` is `None`, it generates
  `task-<sha256[:12]>-<8 random hex>` from `f"{task.id}\0{task.image}\0{task.template or ''}"` (a
  valid DNS label without the `fork-` prefix). When `time_to_live` is `None`,
  `task_setup_snapshot_ttl_s` is passed to `handle.snapshot(...)`; an explicit `time_to_live`
  overrides `task_setup_snapshot_ttl_s`, and `None` for both sets no deadline. If
  `task_setup_snapshot` raises, the setup handle is released and no snapshot is cached.
- `BackendDriver` (`backend/base.py`), `SubstrateBackendDriver` (`backend/substrate.py`), and
  `MockBackendDriver` (`backend/mock.py`) gain matching snapshot and fork methods so all Python
  fleet tests run without a cluster.

## 6. Costs, limits, and Substrate boundaries

- One extra Kubernetes ConfigMap write on `CreateSnapshot` (when using metadata or store-backed
  tracking) and on `ForkEnvironment` (for ephemeral `fork-*` GC) when the store is on, sharing the
  existing `--environment-store-qps` and `--environment-store-burst` client budget.
- When `-max-snapshots-per-atespace` is positive, each `CreateSnapshot` and each `ForkEnvironment`
  that creates a tag runs a full `ListTags(atespace)` call against Substrate before creating the
  tag. Because the check and `CreateTag` are not atomic across concurrent calls or replicas,
  concurrent creates can exceed the soft cap by the number of in-flight calls.
- The borrower check reads `ListActors(atespace)` once per atespace per sweep interval when that
  atespace has tags pending deletion or unreferenced fork tags, keeping control-plane read cost
  bounded by active atespaces rather than tag count.
- Snapshot `DELETING` tombstones and count quotas enforce only traffic routed through `ate-env-api`.
  An out-of-band caller invoking Substrate `CreateActor(source_tag)` directly can still race
  `DeleteTag` until Substrate adds native tag reference tracking (`agent-substrate/substrate#1510`).
- With the store off, `DeleteSnapshot(force=false)` has a narrow check-then-delete window if a
  concurrent `CreateEnvironment(source_snapshot)` runs between `ListActors` and `DeleteTag`; turning
  on the store closes that window across `ate-env-api` replicas via the `DELETING` tombstone and 60
  s grace period.
- `CreateTag` captures whichever snapshot the suspended actor holds when the call executes because
  Substrate lacks `source_actor` version/UID preconditions (`agent-substrate/substrate#4320`).
- Capabilities outside `env-rl` that stay deferred to Substrate:
  - Cross-cluster snapshot import and export (`agent-substrate/substrate#2616`).
  - Storage tiering between hot and cold object-storage classes (`objectstore.v1`).
  - Byte-size quotas and cost accounting (Substrate `TagStatus` does not report `size_bytes`).
  - Cross-atespace tag sharing (`TAG_SCOPE_PUBLISHED`) with per-tag access control and secret
    handling (`cmd/ateapi/internal/authz/model.fga`).
  - Cloning snapshots of templates with external volumes.

## 7. Pull requests

| Pull request | Content                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | Criteria                             | After |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------ | ----- |
| this         | This plan (`snapshots.md`), `SN-1` to `SN-18` in `docs/plans/ate-env-api/acceptance-criteria.md`, and `FL-80` to `FL-87` and `FL-110` in `docs/plans/fleet-sdk/acceptance-criteria.md`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |                                      |       |
| 1            | Substrate client helpers (`GetTag`, `ListTagsPage`, `ListActorTemplates`, `DeleteTagWithPrecondition`), `env.proto` snapshot RPCs and `CreateEnvironment`/`ForkEnvironment` fields, stateless handlers in `internal/apiservice/snapshot.go`, `fork.go`, `server.go`, `templaterecover.go`, `authz.go`, `serverinfo.go`, `fakecontrol`, `docs/security/threat-model.md` update for snapshot RPCs including `DeleteSnapshot(force=true)`; in the same PR, the Go client (`clients/go`), the low-level Python client (`clients/python`: `Client`, `Env`, `types`, `fork_with_snapshot`), and the `rpc_coverage.json` and `spans.json` vectors for the four stateless RPCs (`rpc_attrs.json` stays unchanged as a method-agnostic matrix) | `SN-1` to `SN-6`, `SN-12` to `SN-15` | this  |
| 2            | `ate-env snapshot` CLI subcommands, `ate-env create --from-snapshot`, `ate-env fork --from-snapshot` / `--snapshot-id`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | `SN-18`                              | 1     |
| 3            | `swebench-loader` snapshot-after-setup mode and measurement run (setup-time savings, variance comparison, real coding snapshot sizes; gates broad rollout of PRs 4 to 6)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |                                      | 1     |
| 4            | `internal/snapstore`, `DELETING` tombstone and borrower-safe deferred sweeper, automatic GC of ephemeral `fork-*` tags, Prometheus metrics, `docs/security/threat-model.md` update for `snapstore` ConfigMaps and deferred GC                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | `SN-7`, `SN-8`, `SN-16`              | 1     |
| 5            | Snapshot labels (`EM-4` / `EM-G`), `time_to_live` and the `SetSnapshotTimeToLive` RPC with its `env.proto` declaration, `authzRules` entry, parity vectors and Go/Python client methods (`EM-F` / `EM-I`), `-max-snapshots-per-atespace` quota, `ate-env manifest` flag, `"snapshot_policy"` feature, Go/Python/CLI policy support                                                                                                                                                                                                                                                                                                                                                                                                    | `SN-9` to `SN-11`, `SN-17`           | 2, 4  |
| 6            | Python Fleet SDK (#13): `SandboxHandle.snapshot` / `snapshot_async`, `SandboxFleet` and `AsyncSandboxFleet` `acquire(source_snapshot=...)`, `fork` / `fork_with_snapshot`, paginated `list_snapshots`, `delete_snapshot`, run teardown and `reap_snapshots_by_label`, `LookaheadWarmer` from snapshots, `FleetConfig.task_setup_snapshot` / `ensure_task_snapshot`, `MockBackendDriver`                                                                                                                                                                                                                                                                                                                                               | `FL-80` to `FL-87`, `FL-110`         | 1, 5  |

## 8. Open points

| ID   | Point                                                                                                                  | Proposal                                                                                                                                                                                                                                                     |
| ---- | ---------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| SN-A | Egress policy on `CreateEnvironment(source_snapshot)`                                                                  | Decided: apply `req.egress_policy` (`EG-21`), else `--default-egress-policy-file` (`EG-20`), else no policy (`EG-6`). Keep `AE-18` on `ForkEnvironment(id)` only.                                                                                            |
| SN-B | Allowing `template` or `rootfs_image` alongside `source_snapshot` on `CreateEnvironment`                               | Decided: mutually exclusive (`InvalidArgument`); the tag's `actor_template_uid` fixes the template, avoiding UID-mismatch errors and unintended `ensureImageTemplate` calls.                                                                                 |
| SN-C | Visibility of Substrate golden tags and internal `fork-*` tags in `ListSnapshots`, `GetSnapshot`, and `DeleteSnapshot` | Decided: omit live golden tags from `ListSnapshots`, return `NotFound` from `GetSnapshot`, and return `FailedPrecondition` from `DeleteSnapshot`. Hide `fork-*` tags by default; expose them only when `include_internal` is true.                           |
| SN-D | Minimum lifetime for ephemeral `fork-*` tags when the store is on                                                      | GC after the 60 s grace window (measured from the post-copy ConfigMap write) once all forked copies have durably suspended or been deleted. Alternative: add a configurable minimum TTL (for example 10 m) for callers inspecting `source_tag` after a fork. |
| SN-E | ConfigMap label namespace for `internal/snapstore`                                                                     | Decided: use `ate-env.dev/snapshot-atespace` and `ate-snap.` prefix so existing `envstore` informers (`ate-env.dev/atespace`) never observe or delete snapshot ConfigMaps during rolling upgrades.                                                           |
| SN-F | Count quota behavior on ephemeral `fork-*` tags vs. user snapshots                                                     | Decided: count all non-golden tags in the atespace against `-max-snapshots-per-atespace`, because both consume object storage and Postgres rows until collected.                                                                                             |
| SN-G | Optional `egress_policy` field on `ForkEnvironmentRequest` for the `source_snapshot` path                              | Keep `ForkEnvironmentRequest` minimal in PR 1 (apply `--default-egress-policy-file` or deny-all on `source_snapshot` forks) and add per-fork `egress_policy` only if a caller needs batch copies with a non-default policy.                                  |
| SN-H | Go and Python SDK return shape for `Fork` (`source_tag` visibility)                                                    | Decided: keep `Client.Fork` / `Client.fork` returning `[]*Env` / `list[Env]` for backward compatibility, and add `ForkWithSnapshot` / `fork_with_snapshot` returning `ForkResult` when callers need `source_tag` alongside the copies.                       |
