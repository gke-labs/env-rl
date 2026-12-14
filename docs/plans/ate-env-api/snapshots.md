# Plan: named snapshots and `ForkEnvironment` expansion

Status: proposal, 2026-12-12, checked against `main` at `7260f11` and Substrate at the pin
(`go.ate.dev/substrate v1.0.0`) and at its `main` (`75f9fadc5`). Issues: #13 (task-level tags), #69
(concurrent `ForkEnvironment` calls on one source). The server, client, and CLI criteria are in
[acceptance-criteria.md](./acceptance-criteria.md), group `SN`, and the Python Fleet SDK criteria
are in [docs/plans/fleet-sdk/acceptance-criteria.md](../fleet-sdk/acceptance-criteria.md), `FL-80`
to `FL-87`.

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
`env-rl` using only the `Tag`, `Actor`, and `ActorTemplate` APIs that Substrate `v1.0.0` provides
today.

## 2. What Substrate provides today, and what is missing

At the `v1.0.0` pin and on Substrate `main` (`75f9fadc5`):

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
`requestAtespace` so caller isolation follows `-authz-policy-file`.

| Change                                                                             | Meaning                                                                                                                                                                                                                                                                                                                                                                             |
| ---------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `CreateSnapshot(id, atespace, source_environment_id, time_to_live, labels)`        | Suspends `source_environment_id` locally when running, calls Substrate `CreateTag` (`TAG_SCOPE_ATESPACE`), writes metadata when the store is on, and returns `Snapshot` in `SNAPSHOT_STATUS_READY`. Rejects names prefixed with `fork-` or matching a template UID (`InvalidArgument`). Cleans up a cut-off `CreateTag` using the `createOutcomeUnknown` rule of `ForkEnvironment`. |
| `GetSnapshot(id, atespace)`                                                        | Reads the Substrate `Tag`, resolves its template metadata, attaches informer-cached labels, deadline, origin, and deleting state, and returns `Snapshot`. Rejects live golden tags (`NotFound` or `FailedPrecondition`; see `SN-C`).                                                                                                                                                |
| `ListSnapshots(atespace, page_size, page_token, label_selector, include_internal)` | Lists snapshots of one atespace. Always filters out Substrate golden tags. Hides ephemeral `fork-*` tags unless `include_internal` is true. With a non-empty `label_selector`, takes matching IDs from the informer in sorted order and fetches those tags from Substrate, following `EM-G`.                                                                                        |
| `DeleteSnapshot(id, atespace, force)`                                              | Refuses live golden tags (`FailedPrecondition`). When `force` is false, checks borrowers first (section 4): with the store off, refuses with `FailedPrecondition` naming borrowing environments; with the store on, marks the snapshot `SNAPSHOT_STATUS_DELETING` for deferred deletion once borrowers drain. When `force` is true, calls Substrate `DeleteTag` directly.           |
| `SetSnapshotTimeToLive(id, atespace, time_to_live)`                                | Sets the snapshot deadline to the call time plus `time_to_live`, or clears the deadline when zero. Requires the metadata store (`FailedPrecondition` when off). Mirrors `SetEnvironmentTimeToLive` (`EM-10`).                                                                                                                                                                       |
| `CreateEnvironmentRequest.source_snapshot`                                         | Snapshot ID in the same atespace to seed the new environment from. Mutually exclusive with `template` and `rootfs_image` (`InvalidArgument`). Resolves the `ActorTemplate` matching `tag.status.actor_template_uid` without calling `ensureImageTemplate`. Applies `egress_policy` or `--default-egress-policy-file` (`SN-A`).                                                      |
| `ForkEnvironmentRequest.source_snapshot`                                           | Forks 1 to `MaxForkCount` (64) copies directly from an existing `SNAPSHOT_STATUS_READY` snapshot without suspending or re-tagging a source actor. Mutually exclusive with `id` and `snapshot_id`. Calling it repeatedly fans out beyond 64 copies and avoids source-actor lease contention (#69).                                                                                   |
| `ForkEnvironmentRequest.snapshot_id`                                               | Optional name for the tag created from `id`, promoting it from an ephemeral `fork-*` tag to a `SNAPSHOT_ORIGIN_USER` snapshot returned in `ForkEnvironmentResponse.source_tag`. Rejects `fork-` prefix. Optional `ForkEnvironmentRequest.snapshot_time_to_live` sets its deadline when the store is on.                                                                             |
| `GetServerInfoResponse.features`                                                   | Adds `"snapshots"` when the stateless RPCs are served, and `"snapshot_policy"` when `--environment-store=configmaps` turns on snapshot labels, time to live, deferred safe deletion, fork-tag cleanup, and count quotas.                                                                                                                                                            |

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

1. Read the tag via `ate.(*Client).GetTag` and confirm its durable snapshot is `COMPLETED`.
2. When the store is on and holds `template_name` for that tag UID, read that template with
   `GetActorTemplate` and confirm its `metadata.uid` matches `tag.status.actor_template_uid`.
3. Otherwise list templates in `atespace` (`ListActorTemplates`) and pick the template whose
   `metadata.uid` matches `tag.status.actor_template_uid`.
4. If no template matches, return `FailedPrecondition` naming the snapshot and missing template UID.

In [internal/apiservice/templaterecover.go](../../../internal/apiservice/templaterecover.go),
`apiservice.(*Server).recreateFailedImageTemplate` keeps a failed derived template when any actor in
the atespace uses it. Extend that in-use check to list non-golden tags in the atespace and keep the
template when any tag carries `tag.status.actor_template_uid == failed.metadata.uid`, so recovery
never orphans live snapshots.

### Egress policy rules

`CreateEnvironment` with `source_snapshot` follows `EG-21`: it writes `req.egress_policy` when set,
else `--default-egress-policy-file`, else no policy (Substrate denies all egress). It never reads
the original source actor's egress policy, avoiding hidden credential-effect leakage across
unrelated runs. `ForkEnvironment` with `id` keeps its existing `AE-18` behavior (copying the
source's egress policy to its copies). `ForkEnvironment` with `source_snapshot` applies
`--default-egress-policy-file` (or an optional `egress_policy` field; see `SN-G`).

## 4. Safe deletion, fork tag cleanup, and the metadata store

### Borrower check and deferred cleanup

An actor `a` in `atespace` still borrows Tag `T` (whose durable snapshot URI is `tagURI`) if and
only if the highest-generation `COMPLETED` durable snapshot in `a.status.snapshots` has
`owner == SNAPSHOT_OWNER_TAG` and `durable_snapshot.object.snapshot_uri == tagURI`.

This predicate matches Substrate's restore and suspend behavior:

- Before an actor's first suspend, generation 1 (`SNAPSHOT_OWNER_TAG`) is its latest `COMPLETED`
  durable snapshot, so the actor counts as borrowing.
- After an asynchronous local suspend whose upload is still `PENDING`, generation 2 is `PENDING` and
  generation 1 remains the latest `COMPLETED` durable snapshot, so the actor still counts as
  borrowing until the upload lands.
- Once generation 2 finishes uploading (`applyLatestDurable` in Substrate's `snapshot_report.go`
  marks generation 2 `COMPLETED` without pruning generation 1 until the next suspend or revert) or a
  synchronous suspend completes, generation 2 (`SNAPSHOT_OWNER_ACTOR`) has a higher generation than
  generation 1, so the actor no longer borrows `tagURI`.
- Once the actor is deleted, `ListActors(atespace)` no longer returns it.

With `--environment-store=configmaps` turned off, `DeleteSnapshot(force=false)` scans
`ListActors(atespace)` synchronously. If any actor borrows `tagURI`, it returns `FailedPrecondition`
naming those environment IDs and leaves the tag intact. Otherwise it calls `DeleteTag` with
`DeleteOptions.uid` set to the tag's UID.

With `--environment-store=configmaps` turned on, `DeleteSnapshot(force=false)` (when borrowers exist
or during the grace window) and TTL expiration transition the snapshot's metadata record to
`SNAPSHOT_STATUS_DELETING` by setting `deleting_since`:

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
5. Ephemeral `fork-*` tags created by `ForkEnvironment` (without `snapshot_id`) write a record with
   `origin = fork` and `gc_when_unreferenced = true`. Once the grace window passes and all forked
   copies have either durably suspended or been deleted, the sweeper deletes the `fork-*` tag and
   its ConfigMap, closing the existing fork tag leak.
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
grace period.

### Opt-in and quota

- Metadata features (`labels`, `label_selector`, `time_to_live`, `SetSnapshotTimeToLive`, deferred
  borrower-safe deletion, and ephemeral `fork-*` GC) turn on with `--environment-store=configmaps`
  (rendered by `ate-env manifest --environment-metadata`), following `EM-H`. Without the store,
  requests carrying `labels`, `label_selector`, or `time_to_live` fail with `FailedPrecondition` and
  create no tag.
- A new flag `-max-snapshots-per-atespace` on `ate-env-api` (default `0`, unlimited; rendered by
  `ate-env manifest --max-snapshots-per-atespace`) caps the count of non-golden tags per atespace.
  `CreateSnapshot` and `ForkEnvironment` (when creating a new tag) check the count before calling
  `CreateTag` and return `ResourceExhausted` when the limit is reached.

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

| Method                                                                                                                                       | Behavior                                                                                                                                                       |
| -------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Client.create_snapshot(id, source_environment_id, *, atespace=DEFAULT_ATESPACE, time_to_live=None, labels=None, timeout=None)`              | Calls `CreateSnapshot`, emits an OpenTelemetry RPC span with `ate.atespace` and `ate.actor.name`, maps errors via `map_rpc_error`, and returns `SnapshotInfo`. |
| `Client.get_snapshot(id, *, atespace=DEFAULT_ATESPACE, timeout=None)`                                                                        | Calls `GetSnapshot` and returns `SnapshotInfo`.                                                                                                                |
| `Client.list_snapshots(*, atespace=DEFAULT_ATESPACE, page_size=0, page_token="", label_selector=None, include_internal=False, timeout=None)` | Calls `ListSnapshots` and returns `SnapshotPage`.                                                                                                              |
| `Client.delete_snapshot(id, *, atespace=DEFAULT_ATESPACE, force=False, timeout=None)`                                                        | Calls `DeleteSnapshot`.                                                                                                                                        |
| `Client.set_snapshot_time_to_live(id, time_to_live, *, atespace=DEFAULT_ATESPACE, timeout=None)`                                             | Calls `SetSnapshotTimeToLive` (`float`, `timedelta`, or `None`; `None` or `0` clears the deadline) and returns `SnapshotInfo`.                                 |
| `Client.create(..., source_snapshot=None)`                                                                                                   | Sets `CreateEnvironmentRequest.source_snapshot`.                                                                                                               |
| `Client.fork(id=None, count=0, *, ..., source_snapshot=None, snapshot_id=None, snapshot_time_to_live=None)`                                  | Keeps its `list[Env]` return type for backward compatibility while supporting `source_snapshot`, `snapshot_id`, and `snapshot_time_to_live`.                   |
| `Client.fork_with_snapshot(...)`                                                                                                             | Same parameters as `Client.fork`, returning `ForkResult(environments=..., source_tag=...)` (`SN-H`).                                                           |
| `Env.snapshot(id, *, time_to_live=None, labels=None, timeout=None)`                                                                          | Delegates to `Client.create_snapshot` for `self.id` in `self.atespace`.                                                                                        |
| `Env.fork(..., snapshot_id=None, snapshot_time_to_live=None)` and `Env.fork_with_snapshot(...)`                                              | Delegate to `Client.fork` and `Client.fork_with_snapshot` for `self.id` in `self.atespace`.                                                                    |

Every new RPC joins `proto/testdata/client-parity/rpc_coverage.json`, `rpc_attrs.json`, and
`spans.json`, keeping parity with the Go client (`clients/go`).

### High-level Fleet SDK (`SandboxHandle`, `SandboxFleet`, `AsyncSandboxFleet`)

Synchronous methods on `SandboxHandle` and `SandboxFleet` submit coroutines through `LoopRunner.run`
and never call `asyncio.run`. Every blocking method ships with an async form on `SandboxHandle`
(`..._async`) and on `AsyncSandboxFleet`.

- `SandboxHandle.snapshot(name, *, time_to_live=None, labels=None, shared=False)` and
  `SandboxHandle.snapshot_async(...)` create a snapshot from the handle's environment and return
  `SnapshotInfo`. When fleet labeling is enabled and `shared` is false, the fleet merges
  `FLEET_RUN_ID_LABEL` and `FLEET_OWNER_LABEL` into `labels` and tracks the snapshot for run
  teardown. When `shared` is true, the snapshot carries only caller labels and is spared by run
  teardown.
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
- `SandboxFleet.list_snapshots(*, label_selector=None, include_internal=False)` and
  `SandboxFleet.delete_snapshot(name, *, force=False)` (plus async forms on `AsyncSandboxFleet`)
  wrap snapshot listing and borrower-safe deletion.
- `SandboxFleet.teardown` deletes run-owned (`shared=False`) snapshots with `force=False` after
  releasing environments, spares `shared=True` snapshots, and reports any delete failure in
  `TeardownReport`.
- Standalone `reap_snapshots_by_label` and `reap_snapshots_by_label_async` mirror `reap_by_label`
  (`FL-66` to `FL-69`) for cross-process cleanup of a crashed `run_id`: validate arguments before
  any RPC, require `"snapshot_policy"` on `GetServerInfo`, page `Client.list_snapshots` with
  `label_selector`, delete with bounded concurrency (`force=False`), count `NotFoundError` in
  `already_gone`, and continue past failures.
- `LookaheadWarmer` supports warming pools keyed by `source_snapshot` alongside image keys, and a
  per-task setup-snapshot hook (#13) lets rollout 1 snapshot post-setup state so rollouts 2 to N
  acquire or fork from that snapshot.
- `BackendDriver` (`backend/base.py`), `SubstrateBackendDriver` (`backend/substrate.py`),
  `MockBackendDriver` (`backend/mock.py`), `RuntimeHook` (`runtime/base.py`), `SubstrateEnvClient`
  (`runtime/substrate_env_client.py`), and `MockRuntimeHook` (`runtime/mock.py`) gain matching
  snapshot and fork methods so all Python fleet tests run without a cluster.

## 6. Costs, limits, and Substrate boundaries

- One extra Kubernetes ConfigMap write on `CreateSnapshot` (when using metadata or store-backed
  tracking) and on `ForkEnvironment` (for ephemeral `fork-*` GC) when the store is on, sharing the
  existing `--environment-store-qps` and `--environment-store-burst` client budget.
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

| Pull request | Content                                                                                                                                                                                                                                                                                                                        | After |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----- |
| this         | This plan (`snapshots.md`), `SN-1` to `SN-14` in `docs/plans/ate-env-api/acceptance-criteria.md`, and `FL-80` to `FL-87` in `docs/plans/fleet-sdk/acceptance-criteria.md`                                                                                                                                                      |       |
| 1            | Substrate client helpers (`GetTag`, `ListTagsPage`, `ListActorTemplates`, `DeleteTagWithUID`), `env.proto` snapshot RPCs and `CreateEnvironment`/`ForkEnvironment` fields, stateless handlers in `internal/apiservice/snapshot.go`, `fork.go`, `server.go`, `templaterecover.go`, `authz.go`, `serverinfo.go`, `fakecontrol`   | this  |
| 2            | Go client (`clients/go`), low-level Python client (`clients/python`: `Client`, `Env`, `types`, `fork_with_snapshot`), `rpc_coverage.json` parity, `ate-env snapshot` CLI subcommands, `ate-env fork --from-snapshot` / `--snapshot-id` (`SN-13`, `SN-14`)                                                                      | 1     |
| 3            | `swebench-loader` snapshot-after-setup mode and measurement run (setup-time savings, variance comparison, real coding snapshot sizes; gates broad rollout of PRs 4 to 6)                                                                                                                                                       | 2     |
| 4            | `internal/snapstore`, `DELETING` tombstone and borrower-safe deferred sweeper, automatic GC of ephemeral `fork-*` tags, Prometheus metrics, `docs/security/threat-model.md` update                                                                                                                                             | 1     |
| 5            | Snapshot labels (`EM-4` / `EM-G`), `time_to_live` and `SetSnapshotTimeToLive` (`EM-F` / `EM-I`), `-max-snapshots-per-atespace` quota, `ate-env manifest` flag, Go/Python/CLI support                                                                                                                                           | 2, 4  |
| 6            | Python Fleet SDK (`FL-80` to `FL-87`, #13): `SandboxHandle.snapshot` / `snapshot_async`, `SandboxFleet` and `AsyncSandboxFleet` `acquire(source_snapshot=...)`, `fork` / `fork_with_snapshot`, `list_snapshots`, `delete_snapshot`, run teardown and `reap_snapshots_by_label`, `LookaheadWarmer` from snapshots, mock drivers | 2, 5  |

## 8. Open points

| ID   | Point                                                                                               | Proposal                                                                                                                                                                                                                    |
| ---- | --------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| SN-A | Egress policy on `CreateEnvironment(source_snapshot)`                                               | Apply `req.egress_policy` else `--default-egress-policy-file` else deny-all (`EG-21`). Keep `AE-18` on `ForkEnvironment(id)` only.                                                                                          |
| SN-B | Allowing `template` or `rootfs_image` alongside `source_snapshot` on `CreateEnvironment`            | Mutually exclusive (`InvalidArgument`): the tag's `actor_template_uid` fixes the template, and resolving it from the tag avoids UID-mismatch errors and unintended `ensureImageTemplate` calls.                             |
| SN-C | Visibility of Substrate golden tags and internal `fork-*` tags in `ListSnapshots` and `GetSnapshot` | Never expose or delete live golden tags (`FailedPrecondition` on delete, omitted from list). Hide `fork-*` tags by default; expose them only when `include_internal` is true.                                               |
| SN-D | Minimum lifetime for ephemeral `fork-*` tags when the store is on                                   | GC immediately after the 60 s grace window once all forked copies have durably suspended or been deleted. Alternative: add a configurable minimum TTL (for example 10 m) for callers inspecting `source_tag` after a fork.  |
| SN-E | ConfigMap label namespace for `internal/snapstore`                                                  | Use `ate-env.dev/snapshot-atespace` and `ate-snap.` prefix so existing `envstore` informers (`ate-env.dev/atespace`) never observe or delete snapshot ConfigMaps during rolling upgrades.                                   |
| SN-F | Count quota behavior on ephemeral `fork-*` tags vs. user snapshots                                  | Count all non-golden tags in the atespace against `-max-snapshots-per-atespace`, because both consume object storage and Postgres rows until collected.                                                                     |
| SN-G | Optional `egress_policy` field on `ForkEnvironmentRequest` for the `source_snapshot` path           | Keep `ForkEnvironmentRequest` minimal in PR 1 (apply `--default-egress-policy-file` on `source_snapshot` forks) and add per-fork `egress_policy` only if a caller needs batch copies with a non-default policy.             |
| SN-H | Go and Python SDK return shape for `Fork` (`source_tag` visibility)                                 | Keep `Client.Fork` / `Client.fork` returning `[]*Env` / `list[Env]` for backward compatibility, and add `ForkWithSnapshot` / `fork_with_snapshot` (or a result struct) when callers need `source_tag` alongside the copies. |
