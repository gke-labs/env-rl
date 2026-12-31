# Plan: preflight pull-permission and disk-headroom checks

Status: implemented except `PW-55`; statuses checked against `main` at `393a73fd` (2026-12-18). The
background and design sections below keep the #262 proposal written against `3fef899f`. Plan and
criteria merged in #262: `AE-34` to `AE-39` and `AE-44` (`AE-40` to `AE-43` are the shutdown
criteria of #275) in [ate-env-api/acceptance-criteria.md](../ate-env-api/acceptance-criteria.md),
`PW-53` to `PW-55` in
[preflight-warmer/acceptance-criteria.md](../preflight-warmer/acceptance-criteria.md), and `FL-101`
to `FL-109` in [acceptance-criteria.md](./acceptance-criteria.md). #285 meets `AE-34` to `AE-38`,
`AE-44`, `PW-53`, and `PW-54`. #286 meets `FL-101` to `FL-109`, and #302 meets `AE-39` (the live
cluster run). `PW-55` stays open (blocked on upstream Substrate). Issue: #230. Part 1 of #230 (the
OpenHands setup script, `OH-32` to `OH-36`) is met by #259.

## Goal

Before warming a dataset, a caller should be able to verify that worker nodes can pull the task
images and that each placement domain's nodes have enough image-cache disk headroom. Both checks
belong in the Python fleet's `preflight_report()`, report `skipped` cleanly on older servers, and
leave existing `preflight()` callers unchanged.

- CUJ 1: As an operator starting a warm, I should test pull access as `atelet` once per repository,
  so a missing grant fails before golden bakes start.
- CUJ 2: As an operator on a pool with small disks, I should check whether loaded images fit each
  node's cache budget using server capacity or an explicit budget.
- CUJ 3: As a caller on an older server, I should get `skipped` checks for missing RPCs or capacity
  fields so `preflight_report(strict=True)` still passes.
- CUJ 4: As a caller using default `preflight_report()`, I should keep fast read-only checks with no
  image pulls, no golden bakes, and intact custom drivers.

## Non-goals

- Part 1 of #230 (OpenHands setup script) and Decision D-5 (publishing the OpenHands layer).
- Changing `preflight()`, which `setup()` and `run()` call (`FL-2`).
- Changing upstream Substrate (`go.ate.dev/substrate`). Upstream asks are listed at the end.
- Adding a new `ate-env` CLI subcommand for pull checks.
- Deduplicating shared OCI base layers across images, or sizing golden snapshots on the same volume.
- Adding a periodic sweep for `pull-probe-*` resources left behind if `ate-env-api` crashes.

## Background

Currently, `preflight_report()` checks connectivity, derived-template golden snapshot status,
whether each worker selector matches a placement domain with active nodes (`FL-1`), and configured
`labels` or `time_to_live` server features (`FL-39`, `FL-62`, `FL-63`). It does not test whether
worker nodes can pull a new image, and it does not check whether the loaded image set fits on the
nodes' disks.

In practice, however, both failures surface late. In #230, an ungranted repository passed preflight
and then failed almost every golden bake with:

```text
artifactregistry.repositories.downloadArtifacts denied
```

In the same issue, a large R2E-Gym run expanded to roughly three times its compressed size on disk
and overflowed the first pool's node disks during warming.

### What the code does today

- `PreflightStatus` (`types.py`) has `ok`, `failed`, and `skipped`. `PreflightReport.ok` returns
  `not self.failed`.
- `clients/python/README.md` documents `preflight_report()` as checking setup without warming.
- `go.ate.dev/substrate` `v1.1.0` exposes no pull-check or prefetch RPC on `ateapi`, and
  `ate-env-api` cannot dial `atelet` directly.
- `atelet` pulls images via `--image-credential-provider-config` exec plugins (anonymous if unset).
- `DeleteActor` in `substrate` `v1.1.0` accepts `ACTOR_STATE_CRASHED` actors. Older control planes
  may still refuse deleting one. The comments on `WarmImage` and `deleteWarmProbe` in
  `internal/apiservice/placement.go` still describe that older refusal; pull request 1 updates them.
- `WorkerResources` reports only `cpu_millicores`, `memory_bytes`, and `actors`. `WorkerStatus`
  exposes no disk or image-cache capacity.
- `atelet` caches unpacked layers in `--image-cache-dir` (may be a dedicated disk) and evicts from
  `--image-cache-high-percent` (85) down to `--image-cache-low-percent` (80).
- `atelet` also enforces `--image-cache-max-bytes` (default `0`, meaning no cap).
- `ate-env-api` holds no `nodes` RBAC. Its `--environment-store=configmaps` Role covers ConfigMaps
  only (`EM-2`), and `--api-oidc-config-file` adds only OIDC issuer discovery.
- `PlacementDomain` in `proto/ateenv/v1alpha/env.proto` stops at tag `6` (`node_slots`).
  `schema.PlacementDomain` already defines `node_cache_bytes` as `int64`.
- `ate-env placement-domains --json` uses `protojson` with `EmitUnpopulated: true`, while
  `swebench.ReadPlacementDomains` parses it with strict `encoding/json`.
- `benchmarking/swebench/make-dataset.py` writes `image_bytes_compressed` onto rows, and
  `row_to_task` preserves the full row inside `Task.metadata`.
- `swebench.PlanImagePlacement` uses `DefaultUnpackFactor = 2.5` and `math.Ceil(compressed * f)`.

## Design

### Pull-permission probe mechanism (`PC-A`)

How should `ate-env-api` test whether worker nodes can pull a digest-pinned image on `substrate`
`v1.1.0`?

3 options were considered:

- `DirectRegistry`: `ate-env-api` sends a manifest `HEAD` request directly to the OCI registry.
- `UpstreamRPC`: Wait for a manifest-only access probe RPC on `ateapi` and `atelet`.
- `EphemeralProbe`: Define `CheckImagePull` now and run one bounded ephemeral actor probe per call
  on `substrate` `v1.1.0`, keeping the wire contract ready to swap later.

Example of `DirectRegistry` option:

```text
ate-env-api (SA: ate-env-api) --HEAD /v2/<repo>/manifests/<digest>--> registry
```

Example of `UpstreamRPC` option:

```text
ate-env-api --CheckImagePull--> ateapi --CheckImageAccess--> atelet --HEAD--> registry
```

Example of `EphemeralProbe` option:

```text
ate-env-api --> CreateActorTemplate(pull-probe-<16 hex>, GOLDEN_SNAPSHOT_MODE_DISABLED)
            --> CreateActor(no egress policy) --> ResumeActor --> atelet pulls image
            --> DeleteActor --> DeleteActorTemplate(by UID)
```

| **Properties ↓ Option →**                           | **DirectRegistry**                                   | **UpstreamRPC**                                           | **EphemeralProbe**                                           |
| --------------------------------------------------- | ---------------------------------------------------- | --------------------------------------------------------- | ------------------------------------------------------------ |
| **Uses the cluster's actual pulling identity?**     | No. `ate-env-api` runs under its own ServiceAccount. | Yes. `atelet` runs its own credential provider keychain.  | Yes. `atelet` pulls the probe image on a real worker node.   |
| **Works on `substrate` `v1.1.0` today?**            | Yes.                                                 | No. Blocked on an upstream `ateapi` and `atelet` release. | Yes. Reuses existing actor and template RPCs.                |
| **Avoids pulling and unpacking full image layers?** | Yes.                                                 | Yes, when `atelet` inspects the manifest only.            | No. `atelet` pulls, unpacks, and boots one probe container.  |
| **Avoids golden bakes and `<base>-<digest12>`?**    | Yes.                                                 | Yes.                                                      | Yes. Uses a disabled-golden ephemeral template.              |
| **Avoids false `ok` on an already-cached node?**    | Yes.                                                 | Yes, when the probe bypasses `--image-cache-dir`.         | No. A node that already holds the digest skips the registry. |

Evaluation: `DirectRegistry` tests the wrong identity and gives false positives or false negatives.
`UpstreamRPC` is the cleanest long-term design, however it blocks #230 on an upstream Substrate
release. `EphemeralProbe` tests the real pulling identity today behind a stable RPC contract.

Decision (proposed, `PC-A`): `EphemeralProbe`.

The document currently reflects the `EphemeralProbe` option.

Before creating any template or actor, the handler validates the request: `rootfs_image` is
non-empty with a non-empty repository prefix before `@sha256:` (in addition to `ImageDigest`),
`probe_timeout` (when set) passes `CheckValid()` and is positive and at most 10 minutes
(`MaxPullProbeTimeout`, default 2 minutes), `worker_selector` has no empty key, and the resolved
`atespace` from `templateDefaults` passes `portproxy.IsDNSLabel` (even when `-authz-policy-file` is
unset). `GetActorTemplate` loads the base template (`NotFound` maps to `FailedPrecondition`; other
errors propagate via `toGRPCError`), and `warmSelector` merges the selector (`FailedPrecondition` on
conflict). `DeriveImageTemplate` runs next (`InvalidArgument` on failure).

`CheckImagePull` calls `listedNodes` on the merged selector. If `ListWorkers` returns
`PermissionDenied`, it falls back to `capNodes = 1` and keys `warmSlots` on the base template's
selector so clusters without the global viewer role can still probe one node while distinct caller
`worker_selector` values share that cap and cannot grow `warmSlots`. Any other `listedNodes` error
(including `FailedPrecondition` when no active worker matches) propagates via `toGRPCError`,
matching `WarmImage`.

A single child context `pctx` bounded by `probe_timeout` wraps `slots.acquire` and all probe calls
so a stuck `WarmImage` round cannot hang a probe indefinitely when the caller sets no gRPC deadline.
`CheckImagePull` acquires one slot from `warmSlots` using key `selectorKey(mergedSelector)` (or
`selectorKey(baseTmpl.GetWorkerSelector().GetMatchLabels())` when `ListWorkers` returned
`PermissionDenied`) and limit `capNodes * s.warmMaxProbesPerNode()` (default 2 per node). It
generates one shared name `pull-probe-<16 hex>` (27 characters, independent of base template length
and within 63 characters) for both the ephemeral template and the probe actor. Using 16 hex digits
avoids the `-<12 hex>` suffix shape of `<base>-<digest12>` that `internal/reporter` (`templateOf`)
and #222 (`TG-A`) use to recognize derived templates. On the derived template copy, it sets
`snapshot_config.golden_snapshot_config.mode` to `GOLDEN_SNAPSHOT_MODE_DISABLED`, sets
`preferred_fidelity` to `SNAPSHOT_FIDELITY_MEMORY` whenever it is `SNAPSHOT_FIDELITY_UNSPECIFIED`
(including when `snapshot_config` is nil, for compatibility with fakes and older servers;
`substrate` `v1.1.0` defaults it before validation), and clears `golden_egress_policy`.

After `CreateActorTemplate` succeeds (other errors propagate via `toGRPCError`), `CheckImagePull`
creates the probe actor with no egress policy (omitting `-default-egress-policy-file`, matching
`WarmImage`), calls `Resume`, and calls `waitRunning` whenever `Resume` returns a non-`RUNNING`
actor or an empty `actorNode(st)`. Both `CreateActor` and `Resume` run under `warmRetry` inside
`pctx`, matching `warmProbe` in `internal/apiservice/placement.go`. `CreateActor` uses
`warmCreateAttemptTimeout` (30 s) per attempt, retries `warmRetryable` errors (`Unavailable`,
`DeadlineExceeded`, and `FailedPrecondition` whose lowercased message contains `"template"` and
`"not found"`, which Substrate can return for a few seconds right after `CreateActorTemplate`), and
treats `AlreadyExists` after a cut-off attempt as created. `Resume` runs under `warmRetry` with no
per-attempt cap inside `pctx`.

On `substrate` `v1.1.0`, `ateapi` returns `atelet` pull failures as `Internal` with the text in the
error and `crash.message`. By contrast, gRPC `PermissionDenied` and `Unauthenticated` come from
`ateapi` authorization on `ate-env-api`'s own identity, and `CreateActor` never pulls an image.
Therefore, gRPC `PermissionDenied` and `Unauthenticated` from `ateapi` propagate via `toGRPCError`
and are never reported as `PULL_CHECK_STATUS_DENIED`. Pull classification (`AE-44`) runs only on
`Resume`, `waitRunning`, and `actor.status.crash.message` (fetched via `Get` before cleanup on a
non-timeout `Resume` failure when the returned actor lacks `crash.message`). Rules apply in
precedence order: `PULL_CHECK_STATUS_DENIED` first, then `PULL_CHECK_STATUS_NOT_FOUND`, then
`PULL_CHECK_STATUS_ERROR`, because a missing pull grant is the failure of #230 (so a joined error
carrying tokens of both `DENIED` and `NOT_FOUND` returns `PULL_CHECK_STATUS_DENIED`):

- `PULL_CHECK_STATUS_OK`: actor reaches `RUNNING` (`detail` is empty).
- `PULL_CHECK_STATUS_DENIED` (checked first): `UNAUTHORIZED`, `DENIED` (case-sensitive),
  `downloadArtifacts`, or `status code 401`/`403` / `HTTP 401`/`403`.
- `PULL_CHECK_STATUS_NOT_FOUND` (checked second): `MANIFEST_UNKNOWN`, `NAME_UNKNOWN`
  (case-sensitive), or `status code 404` / `HTTP 404`.
- `PULL_CHECK_STATUS_ERROR` (fallback): any other `CreateActor`, `Resume`, crash, or `probe_timeout`
  failure, with `detail` truncated to 4,096 bytes on a valid UTF-8 boundary.

If the caller's `ctx` ends first, `CheckImagePull` still runs cleanup and returns
`status.FromContextError(ctx.Err()).Err()`, matching `WarmImage`.

Cleanup runs under one shared detached context bounded by `warmDeleteTimeout` (60 s), then releases
the `warmSlots` slot. Because `deleteWarmProbe` in `internal/apiservice/placement.go` wraps
`context.WithoutCancel(ctx)` with a fresh `warmDeleteTimeout` (ignoring any deadline already on
`ctx`), pull request 1 must either pass a shared-deadline helper or call `deleteWarmProbe` first
with no earlier step on that cleanup context so total actor and template cleanup stays within one
`warmDeleteTimeout` budget. When the actor was created or its create was cut off, `CheckImagePull`
runs actor deletion with `deleteWarmProbe`'s retry and late-create settle logic (`sweepWarmProbes`
is not called). On definitive `CreateActor` refusal, it skips actor deletion. When no actor was
created or actor deletion succeeds or returns `NotFound`, it calls `DeleteActorTemplate` using the
template's UID precondition (treating `ate.ErrNotFound` as deleted and retrying transient `Aborted`,
`Unavailable`, and `ResourceExhausted`). On a cut-off `CreateActorTemplate` with no UID yet, it
attempts `DeleteActorTemplate` with an empty UID and rechecks across `warmLateCreateSettle` when
`DeleteActorTemplate` observes `NotFound` so a late-committing template is deleted. Any leftover
name is logged with its atespace and returned in `undeleted_actor` or `undeleted_template`.

### Pull-probe deduplication key and RPC shape (`PC-B`)

How should we deduplicate images across repositories, and should `CheckImagePull` take one image or
a batch?

3 options for the deduplication key were considered:

- `RegistryHost`: Group by normalized registry host only (e.g., `us-central1-docker.pkg.dev`).
- `RepositoryScope`: Group by `<host>/<project>/<repository>` for Artifact Registry (`*.pkg.dev`
  with three non-empty segments), and normalized host otherwise.
- `FullImage`: Group by full repository path without digest.

Example of `RegistryHost` option on two Artifact Registry repos:

```text
us-central1-docker.pkg.dev/proj/public/a@sha256:...  -> us-central1-docker.pkg.dev
us-central1-docker.pkg.dev/proj/private/b@sha256:... -> us-central1-docker.pkg.dev
```

Example of `RepositoryScope` option on the same images:

```text
us-central1-docker.pkg.dev/proj/public/a@sha256:...  -> us-central1-docker.pkg.dev/proj/public
us-central1-docker.pkg.dev/proj/private/b@sha256:... -> us-central1-docker.pkg.dev/proj/private
```

Example of `FullImage` option on two images in one repo:

```text
us-central1-docker.pkg.dev/proj/r2e/img-1@sha256:... -> us-central1-docker.pkg.dev/proj/r2e/img-1
us-central1-docker.pkg.dev/proj/r2e/img-2@sha256:... -> us-central1-docker.pkg.dev/proj/r2e/img-2
```

| **Properties ↓ Option →**                               | **RegistryHost**                                         | **RepositoryScope**                                    | **FullImage**                          |
| ------------------------------------------------------- | -------------------------------------------------------- | ------------------------------------------------------ | -------------------------------------- |
| **Catches missing per-repo Artifact Registry IAM?**     | No. One allowed repo on the same regional host hides it. | Yes. Each `<host>/<project>/<repo>` is probed once.    | Yes.                                   |
| **Keeps a single-repo dataset to one probe?**           | Yes.                                                     | Yes.                                                   | No. Probes every image in the dataset. |
| **Avoids per-registry rules beyond Artifact Registry?** | Yes.                                                     | Yes. Other hosts use standard normalized OCI hostname. | Yes.                                   |

Evaluation: `RegistryHost` misses per-repository `roles/artifactregistry.reader` grants under the
same regional host. `FullImage` defeats deduplication by probing every image in a dataset.

Decision (proposed, `PC-B`): `RepositoryScope`, paired with a single-image `CheckImagePull` RPC.

The document currently reflects the `RepositoryScope` option.

Reference normalization follows standard OCI parsing. First, strip `@sha256:...`. If the remaining
string has no `/`, set `host = "docker.io"` (so `ubuntu:22.04@sha256:...` stays on `docker.io`).
Otherwise split on the first `/` into `(first, rest)` and lowercase `first`. If `first` contains `.`
or `:`, or equals `"localhost"` exactly, set `host = first` and `path = rest`; otherwise set
`host = "docker.io"` and `path = f"{first}/{rest}"`. Strip any `:tag` from the final segment of
`path`. Map `index.docker.io` and `registry-1.docker.io` to `docker.io`. For the Artifact Registry
suffix test, strip any `:port` from `host` when `host` does not start with `[` (so
`us-docker.pkg.dev:443` tests `us-docker.pkg.dev`). If that hostname ends with `".pkg.dev"` with a
non-empty subdomain and `path` splits into at least three non-empty segments, set
`repo_scope = f"{host}/{p0.lower()}/{p1.lower()}"`; otherwise set `repo_scope = host`.

In `preflight_report()`, the client deduplicates digest-pinned derived images by
`(repo_scope, worker_selector)` so a grant on one worker pool does not mask a missing grant on
another pool. When all images share one selector, each repository scope gets one probe, picking the
first image in load order.

We make `CheckImagePull` take one `rootfs_image` to match `GetImageStatus`, `EnsureImageTemplate`,
and `WarmImage`. This keeps per-call deadlines and cancellation simple and avoids a new batch-size
cap or partial-failure envelope. The Python fleet fans out deduplicated calls with a cap of 4 in
flight. No new `GetServerInfo` feature is added because callers handle `UNIMPLEMENTED` directly,
matching `ProbeEnvironment` and `FL-3`.

Proposed additions to `proto/ateenv/v1alpha/env.proto`:

```protobuf
service EnvironmentService {
  // ...
  rpc CheckImagePull(CheckImagePullRequest) returns (CheckImagePullResponse);
}

enum PullCheckStatus {
  PULL_CHECK_STATUS_UNSPECIFIED = 0;
  PULL_CHECK_STATUS_OK = 1;
  PULL_CHECK_STATUS_DENIED = 2;
  PULL_CHECK_STATUS_NOT_FOUND = 3;
  PULL_CHECK_STATUS_ERROR = 4;
}

message CheckImagePullRequest {
  // Rootfs image, pinned by digest (repo@sha256:...). Required.
  string rootfs_image = 1;
  // Base ActorTemplate (defaults as in CreateEnvironmentRequest.template).
  Template template = 2;
  // Atespace of the probe and template (defaults as in CreateEnvironmentRequest).
  string atespace = 3;
  // Worker selector ANDed with the base template's selector.
  map<string, string> worker_selector = 4;
  // Bound on slot wait, create, and resume; positive when set. Default 2m, max 10m.
  google.protobuf.Duration probe_timeout = 5;
}

message CheckImagePullResponse {
  // Outcome of the probe; never PULL_CHECK_STATUS_UNSPECIFIED.
  PullCheckStatus status = 1;
  // Diagnostic detail on failure (at most 4,096 UTF-8 bytes), or empty on OK.
  string detail = 2;
  // Node the probe ran on when placed, empty otherwise.
  string node = 3;
  // Elapsed time of the probe.
  google.protobuf.Duration duration = 4;
  // Probe actor ID left behind when cleanup failed, empty when deleted.
  string undeleted_actor = 5;
  // Ephemeral template name left behind when cleanup failed, empty when deleted.
  string undeleted_template = 6;
}
```

### Opt-in pull check on `preflight_report` (`PC-C`)

Should `fleet.preflight_report()` run pull probes by default or only when requested?

3 options were considered:

- `AlwaysOn`: Run `CheckImagePull` on every `preflight_report()` call.
- `OptIn`: Add keyword-only `check_pull: bool = False` on `preflight_report()` only.
- `ConfigFlag`: Add `FleetConfig.preflight_check_pull: bool = False` and run it in `setup()` too.

Example of `AlwaysOn` option:

```python
report = fleet.preflight_report(strict=True)  # pulls and starts probe containers
```

Example of `OptIn` option:

```python
report = fleet.preflight_report(strict=True, check_pull=True)
```

Example of `ConfigFlag` option:

```python
fleet = SandboxFleet(FleetConfig(preflight_check_pull=True, ...))
fleet.setup()
```

| **Properties ↓ Option →**                                  | **AlwaysOn**                                  | **OptIn** | **ConfigFlag**                         |
| ---------------------------------------------------------- | --------------------------------------------- | --------- | -------------------------------------- |
| **Keeps default `preflight_report()` fast and read-only?** | No. Pulls and unpacks a full image per scope. | Yes.      | Yes.                                   |
| **Keeps `preflight()` and `setup()` unchanged (`FL-2`)?**  | Yes.                                          | Yes.      | No. Adds slow probe work to `setup()`. |
| **Avoids adding a new `FleetConfig` field?**               | Yes.                                          | Yes.      | No.                                    |

Evaluation: Under `EphemeralProbe`, a pull probe creates resources, pulls layers, and consumes a
worker slot. Making it default would break the read-only contract of `preflight_report()`. Adding it
to `setup()` violates `FL-2`.

Decision (proposed, `PC-C`): `OptIn`.

The document currently reflects the `OptIn` option.

In order to preserve compatibility with custom backend drivers that implement only
`preflight_checks(images)`, the fleet checks for an optional pull-check method on the driver via
`hasattr`. When no derived images are loaded, no `pull` or `pull:*` check is emitted. When derived
images exist and a custom driver lacks the pull-check method, `check_pull=True` emits one `pull`
check as `skipped` (even if connectivity fails). When the driver has the method, `preflight_report`
emits `pull:<scope>` (or `pull:<scope>[k=v,...]` with sorted keys, using `[]` for an empty selector
when mixed with non-empty selectors) and sends zero RPCs if connectivity failed.

When calling `Client.check_image_pull`, `preflight_report(check_pull=True)` omits `probe_timeout`
(using the server's 2-minute default) and sets a per-call gRPC `timeout` of `210.0` seconds (120 s
default `probe_timeout` + 60 s `warmDeleteTimeout` cleanup budget + 30 s margin). That gives a
responsive server room to finish cleanup and return `undeleted_*` instead of racing into
`DEADLINE_EXCEEDED`, while preventing an unresponsive server from hanging `preflight_report`
indefinitely. On `PULL_CHECK_STATUS_OK`, the `ok` check's `detail` names the probed image and node
and notes that an already-cached digest on the node skips the registry (`FL-103`). Once an upstream
manifest-only Substrate RPC replaces `EphemeralProbe`, a follow-up PR can revisit changing the
default to `True`.

### Node image-cache capacity source (`PC-D`)

How should `ListPlacementDomains` and `preflight_report()` obtain the usable image-cache capacity of
a node in each placement domain?

3 options were considered:

- `KubeNodeAPI`: `ate-env-api` reads Kubernetes `Node.status.allocatable["ephemeral-storage"]`.
- `ServerFlag`: A single flag on `ate-env-api` sets one disk size for every pool.
- `WorkerStatusPlusBudget`: Add `node_cache_bytes` to `PlacementDomain` (`0` until upstream reports
  it), and accept an explicit client budget when the server omits it.

Example of `KubeNodeAPI` option:

```text
ate-env-api (ClusterRole: get/list nodes) --> Node.status.allocatable["ephemeral-storage"]
```

Example of `ServerFlag` option:

```text
ate-env-api --node-cache-bytes=161061273600  # one value for all pools
```

Example of `WorkerStatusPlusBudget` option:

```python
report = fleet.preflight_report(node_disk_budget_bytes=192 * 1024**3)
```

| **Properties ↓ Option →**                           | **KubeNodeAPI**                                   | **ServerFlag**                                   | **WorkerStatusPlusBudget**                        |
| --------------------------------------------------- | ------------------------------------------------- | ------------------------------------------------ | ------------------------------------------------- |
| **Matches a dedicated `--image-cache-dir` volume?** | No. Reads kubelet ephemeral storage instead.      | No, unless kept updated manually for every pool. | Yes once upstream reports it; explicit today.     |
| **Handles heterogeneous pools?**                    | Yes.                                              | No. One value covers every pool.                 | Yes. Per domain on wire and in client mapping.    |
| **Avoids cluster-wide Kubernetes `nodes` RBAC?**    | No. Adds a `ClusterRole` and mounts an API token. | Yes.                                             | Yes.                                              |
| **Works on `substrate` `v1.1.0` today?**            | Yes, with wrong-volume and RBAC downsides.        | Yes, for uniform pools only.                     | Yes, via explicit budget; `skipped` when omitted. |

Evaluation: `KubeNodeAPI` widens `ate-env-api` privileges and reads the wrong disk whenever
`--image-cache-dir` sits on a dedicated volume. `ServerFlag` breaks on clusters with heterogeneous
node pools.

Decision (proposed, `PC-D`): `WorkerStatusPlusBudget`.

The document currently reflects the `WorkerStatusPlusBudget` option.

Delta to `PlacementDomain` in `proto/ateenv/v1alpha/env.proto`:

```protobuf
message PlacementDomain {
  // ...
  // Usable unpacked image-cache bytes per node (after atelet watermarks and
  // any --image-cache-max-bytes cap): the smallest positive value among the
  // pool's schedulable workers. 0 when unknown or unreported by the server.
  int64 node_cache_bytes = 7;
}
```

We reuse the name `node_cache_bytes` and the `int64` type from `schema.PlacementDomain`, where `0`
means unknown. On `substrate` `v1.1.0`, `ListPlacementDomains` returns `0` with no unused helper
(`PW-53`). Smallest-positive aggregation across schedulable workers (explicitly guarding `c > 0` so
an unknown `0` does not overwrite a positive value) is tracked in `PW-55`, blocked on upstream
Substrate exposing worker image-cache capacity.

`protojson` encodes proto3 `int64` fields as JSON strings (for example, `"0"`). However,
`swebench.ReadPlacementDomains` decodes `ate-env placement-domains --json` with strict
`encoding/json` into an `int64` field with no `,string` tag, so a quoted string breaks existing
`plan-placement -domains` callers. In order to preserve compatibility,
`ate-env placement-domains --json` will marshal a dedicated CLI JSON DTO struct using
`encoding/json` (avoiding `schema.PlacementDomain`, whose `assigned_bytes` and `image_count` default
`protojson.Unmarshal` rejects, and avoiding `map[string]any` `float64` rounding). Each existing key
keeps its exact name and JSON type with no `omitempty` (`name` and `worker_namespace` as JSON
strings, `selector` as a non-nil JSON object `{}` of string values, `nodes`, `workers`, and
`node_slots` as JSON integers), `node_cache_bytes` is a JSON integer (exact up to `2^53 - 1` bytes
in IEEE-754 parsers) with no `omitempty`, and `domains` is a non-nil JSON array (`[]`).
Human-readable output adds a `CACHE` column between `SLOTS` and `SELECTOR`, printing `-` when `0`
and a compact IEC string without spaces (e.g., `192.0GiB`) when positive.

In Python, `PlacementDomain` gains `node_cache_bytes: int = 0` (staying frozen and hashable),
`Client.list_placement_domains` reads it, and `ImagePlacement.from_dict` parses the optional field
(default `0`, rejecting non-`int`, `bool`, or negative values).

### Image sizes, headroom, and report status (`PC-E`)

How should `preflight_report()` collect image sizes, apply headroom, and report a domain that does
not fit?

3 options for `PreflightStatus` were considered:

- `KeepThreeStates`: Keep `Literal["ok", "failed", "skipped"]`. Report over-budget domains as
  `failed` and partial-size domains that still fit as `skipped`.
- `AddWarningAlways`: Add `"warning"` and report over-budget domains as `"warning"`, never failing
  `report.ok`.
- `AddWarningStrict`: Add `"warning"`, add `PreflightReport.warnings`, and add a new flag to turn
  warnings into errors under `strict=True`.

Example of `KeepThreeStates` option:

```python
report = fleet.preflight_report(node_disk_budget_bytes=192 * 1024**3)
# report.check("disk:d0").status == "failed"; raises PreflightError only when strict=True
```

Example of `AddWarningAlways` option:

```python
report = fleet.preflight_report(strict=True, node_disk_budget_bytes=192 * 1024**3)
# report.ok is True even when disk:d0 is "warning"
```

Example of `AddWarningStrict` option:

```python
report = fleet.preflight_report(strict=True, strict_warnings=True, ...)
```

| **Properties ↓ Option →**                                | **KeepThreeStates**                 | **AddWarningAlways**                | **AddWarningStrict**                        |
| -------------------------------------------------------- | ----------------------------------- | ----------------------------------- | ------------------------------------------- |
| **Preserves `PreflightStatus` for existing callers?**    | Yes.                                | No. Adds a fourth literal value.    | No. Adds a fourth literal value.            |
| **Lets `strict=False` callers inspect without raising?** | Yes. Never raises `PreflightError`. | Yes. Never raises `PreflightError`. | Yes. Never raises `PreflightError`.         |
| **Lets `strict=True` block an over-budget warm?**        | Yes.                                | No.                                 | No, unless a second strictness flag is set. |
| **Avoids an extra strictness parameter?**                | Yes.                                | Yes.                                | No.                                         |

Evaluation: `preflight_report()` already returns without raising `PreflightError` when
`strict=False`, so callers who want a warning inspect `report.failed`. Adding a fourth status breaks
callers that match on the three existing literals and adds a second strictness flag to get fail-fast
behavior.

Decision (proposed, `PC-E`): `KeepThreeStates`.

The document currently reflects the `KeepThreeStates` option.

`preflight_report()` gains four keyword-only disk-check arguments alongside `check_pull`, all
validated before entering the observer phase or sending any RPC:

- `node_disk_budget_bytes`: optional `int` or per-domain `Mapping[str, int]` (default `None`).
- `image_sizes`: optional `Mapping[str, int]` of compressed bytes per image (default `None`).
- `unpack_factor`: `int | float`, default `2.5` (`DefaultUnpackFactor`), finite and `> 0`.
- `disk_headroom_fraction`: optional `int | float` in `[0.0, 1.0)` (default `None`).

For each digest-pinned derived image, compressed bytes come from `image_sizes[image]` first, then
the maximum positive non-`bool` integer in `Task.metadata.get("image_bytes_compressed")` across
loaded tasks without `Task.template` for that image (ignoring non-`Mapping` metadata, absent,
`None`, `bool`, non-`int`, or `<= 0` values). Unpacked bytes equal
`math.ceil(compressed * unpack_factor)`. Extra keys in `image_sizes` (unpinned, routed, or unloaded)
are ignored. Images with neither source count as unknown and are never treated as zero bytes.

For each returned domain that matches at least one derived image (via `_pools_with_nodes`), we
deduplicate images assigned to that domain and compute `usable` bytes as follows. We do this because
server-reported `node_cache_bytes` already excludes `atelet` watermark headroom (matching
`schema.PlacementDomain.NodeCacheBytes`), whereas an operator-supplied `node_disk_budget_bytes` is
often a raw disk size. When `frac == 0.0`, `usable = budget` directly to avoid float rounding above
`2^53 - 1`; otherwise `usable = budget - math.ceil(budget * frac)`. `SubstrateBackendDriver` reuses
its single `ListPlacementDomains` response without issuing a second RPC.

- If `domain.node_cache_bytes > 0`: use it directly, or apply `disk_headroom_fraction` when set.
- If `domain.node_cache_bytes == 0` and a budget is given: apply `frac` (default `0.20`).
- If neither supplies a budget: emit `disk:<domain>` as `skipped`.

Each domain check is named `disk:<name>` (or `disk:<worker_namespace>/<name>` when two returned
domains share a name and `worker_namespace` is non-empty). When two returned domains share a name,
an unqualified mapping key matching that name emits `disk:<name>` as `failed` (ambiguous) instead of
applying to both. When `known_unpacked > usable`, the check is `failed` even if other images in the
domain have unknown sizes. When `known_unpacked <= usable` and any image has an unknown size, the
check is `skipped` with the count of unknown images. When all sizes are known and
`known_unpacked <= usable`, the check is `ok`.

When `node_disk_budget_bytes` is a mapping, any key matching no returned domain emits `disk:<key>`
as `failed`. When no derived images are loaded, no `disk` or `disk:*` check is emitted. When domains
are returned and no derived image matches a domain with nodes, a single `disk` check is `skipped`
(alongside any unknown-key `disk:<key>` `failed` check). When connectivity fails, a single `disk`
check is always `skipped` (even with an `int` budget). When connectivity succeeds and domains are
unavailable (including `UNIMPLEMENTED`, RPC failure, `MockBackendDriver`, or a custom driver),
`None` or a mapping emits one `disk` `skipped` check, while a single `int` checks each distinct
`worker_selector` group (`disk`, or `disk[k=v,...]` with `[]` for an empty selector).

`PreflightReport.checks` keeps its existing order first (`connectivity`, `image:*`, `placement`, and
configured `labels`/`time_to_live`), followed by `disk` / `disk:*`, then `pull` / `pull:*`.

## Security and threat model

- **Authorization:** `CheckImagePull` uses `templateAtespace` in `authzRules`, verified by
  `TestCA8EveryMethodHasAuthzEntry`.
- **Validation:** Rejects non-pinned images, bare `@sha256:`, empty selector keys, non-DNS-label
  atespaces, and invalid `probe_timeout` before calling Substrate.
- **Resource bounds:** Acquires one `warmSlots` slot per call, caps `probe_timeout` at 10 minutes
  (default 2 minutes), and bounds fleet fan-out at 4 concurrent probes.
- **Guest isolation:** Creates the probe actor with no egress policy and skips
  `-default-egress-policy-file`, matching `WarmImage`.
- **No new Kubernetes privileges:** `PlacementDomain.node_cache_bytes` adds no Kubernetes API client
  call, token, or RBAC rule.
- **Registry probing surface:** Authorized callers can already submit any digest-pinned
  `rootfs_image` via `CreateEnvironment` or `WarmImage`. `detail` caps at 4,096 UTF-8 bytes.
- **Threat model update:** The implementing PR updates `docs/security/threat-model.md` for both
  `CheckImagePull` and `PlacementDomain.node_cache_bytes` (`AE-38`).

## Known limitations

- `substrate` `imagecache.Store.EnsureImage` caches by digest alone. A node holding that digest from
  any repository skips the registry and can return `PULL_CHECK_STATUS_OK` (`FL-103` surfaces this
  caveat in the `ok` check's `detail`).
- `EphemeralProbe` pulls, unpacks, and boots one full image per deduplicated target.
- Base template guest or extra image volumes are also pulled during the probe. A pull error on those
  fails the probe with that error.
- If `ate-env-api` crashes mid-probe, the `pull-probe-*` actor and template remain until swept.
- An older Substrate control plane may refuse `DeleteActor` on a `CRASHED` probe. Cleanup returns
  leftover IDs in `undeleted_actor` and `undeleted_template`.
- `PC-B` scopes only `*.pkg.dev` by repository. Other registries with path-scoped IAM (such as
  `gcr.io` per project) are probed once per host.
- Disk checks do not deduplicate shared OCI base layers and represent a conservative upper bound.
- Golden snapshots stored on the same volume as `--image-cache-dir` are not counted in the sum.

## Upstream Substrate asks

| Component             | Ask                                                                                          | What it unlocks                                                        |
| --------------------- | -------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| `ateapi` and `atelet` | Manifest-only image pull-access probe RPC bypassing the local cache under `atelet`'s auth.   | Replaces `EphemeralProbe` inside `CheckImagePull` with no wire change. |
| `ateapi` and `atelet` | Report usable image-cache bytes on `Worker.status` (respecting low watermark and max bytes). | Unblocks `PW-55` to populate `PlacementDomain.node_cache_bytes`.       |

## Pull requests

| Pull request | Content                                                                                                                                                                                             | Criteria                                               | After                       |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------ | --------------------------- |
| #262         | This plan and the `AE`, `PW`, and `FL` criteria                                                                                                                                                     | `AE-34`..`39`, `AE-44`, `PW-53`..`55`, `FL-101`..`109` |                             |
| #285         | Proto, `CheckImagePull`, `PlacementDomain.node_cache_bytes`, Go/Python clients, CLI, parity files, threat model, stale `CRASHED`-delete comments in `placement.go` (`WarmImage`, `deleteWarmProbe`) | `AE-34` to `AE-38`, `AE-44`, `PW-53`, `PW-54`          | #262                        |
| #286         | Python fleet `preflight_report()` pull and disk checks, async parity, mock driver, `clients/python/README.md`                                                                                       | `FL-101` to `FL-109`                                   | #285                        |
| #302         | Record the live GKE Workload Identity run of `CheckImagePull`                                                                                                                                       | `AE-39`                                                | #285                        |
| follow-up    | Populate `PlacementDomain.node_cache_bytes` from `Worker.status` with smallest-positive aggregation                                                                                                 | `PW-55`                                                | #285 and upstream Substrate |
