# sandboxenv-rl architecture

Status: describes `main` at `637a24fb`. Re-check §Components when `internal/ate` or
`internal/apiservice` changes. See [README.md](../README.md) and [docs/glossary.md](./glossary.md).

## Problem

Reinforcement learning rollouts and code-agent evaluations burst hundreds of isolated environments
in parallel, then leave them idle while policies generate tokens. Traditional Kubernetes pods occupy
node memory, IP addresses, and scheduling slots while idle, and rebuilding images per benchmark
duplicates guest binaries in the registry. Agent Substrate runs each environment as a gVisor
(`runsc`) actor that suspends to object storage (`gs://`) when idle, releasing worker memory and
CPU.

## Overview

```mermaid
flowchart LR
  subgraph Clients["Clients"]
    CLI["CLI & SDKs\n(Go / Python)"]
    HTTPClient["HTTP Clients\n(MCP / Port Proxy)"]
  end

  subgraph API["ate-env-api"]
    APISvc["apiservice\n(gRPC Services)"]
    AteClient["ate.Client\n(Substrate Client)"]
    HTTPSvc["mcp & portproxy\n(HostCheck wrapped)"]
  end

  subgraph Substrate["Agent Substrate"]
    AteAPI["ateapi :443\n(Control Plane)"]
    AteNet["atenet :443 / :8444\n(Router)"]
  end

  subgraph Actor["Actor in gVisor"]
    GuestDaemon["ate-env-guest :80\n(PID 1 subreaper)"]
    Workspace["/workspace"]
  end

  CLI -->|gRPC /v1alpha/*| APISvc
  HTTPClient -->|HTTP / WebSocket| HTTPSvc
  APISvc -->|Actor lifecycle| AteClient
  AteClient -->|gRPC :443| AteAPI
  APISvc -->|guestSession + ensureAwake| AteNet
  HTTPSvc -->|DialGuest & CONNECT :8444| AteNet
  AteNet -->|h2c / HTTP :80| GuestDaemon
  GuestDaemon --> Workspace
```

Clients interact with `ate-env-api`, which runs as a Kubernetes Deployment inside the cluster.
`ate-env-api` translates environment lifecycle calls into Substrate control plane requests
(`ateapi`), forwards guest process and filesystem calls across the Substrate router (`atenet`) via
`guestSession`, serves MCP tools over pooled connections, and proxies arbitrary TCP ports via HTTP
`CONNECT` tunnels. Inside each actor, `ate-env-guest` runs as PID 1 in gVisor, spawns supervised
child processes, and serves `ProcessService`, `FileSystemService` and `NetworkService` (DNS lookups
from inside the environment).

## Components

### `ate-env-api` and `internal/apiservice`

- **Owns**: gRPC API (`EnvironmentService`, `ProcessService`, `FileSystemService`), bearer auth,
  `ActorTemplate` derivation (`imagetemplate.go`), its opt-in per-atespace quota
  (`templatequota.go`, `--derived-templates-per-atespace`), and its opt-in garbage collection sweep
  (`templaterecord.go`, `templatesweep.go`, `--template-gc-idle`, `--template-gc-failed-idle`,
  `--template-gc-dry-run`), wake retries (`wakeretry.go`), router pooling (`-router-pool-size`),
  `boundedAwakeCache` (`-reactive-wake`), `ListPlacementDomains`, `WarmImage`
  (`-warm-max-probes-per-node`, `placement.go`), egress policies (`egresspolicy.go`),
  `CheckEnvironmentEgress` (`egresscheck.go`), the wait of `SetEnvironmentEgressPolicy`
  (`egresswait.go`, `-egress-policy-cache-ttl`), named snapshots and their policy and soft quota
  (`snapshot.go`, `snapshotpolicy.go`, `snapshotsweep.go`, `-max-snapshots-per-atespace`), and
  `ProbeEnvironment` (`probe.go`).
- **Calls**: `internal/ate.Client`, `internal/envstore.Store` and `internal/snapstore.Store` (under
  `-environment-store=configmaps`, sharing one `ConfigMapInterface`),
  `internal/envstore.TemplateStore` (under `--template-gc-idle`, sharing the same
  `ConfigMapInterface`), and `atenet` via `s.guestSession` (`routerConns` when pooled). The egress
  wait and `ProbeEnvironment` call `s.routerConn`, the dial of `guestSession` without the wake, so
  that their probes do not resume a suspended environment (enforced by `EG-40`/`EG-41` tests and
  `TestAE24ProbeSendsNoRouterRequestUnlessRunning`).
- **Must not do**: Must not run local commands, buffer full files, or track processes in memory.
  `guestSession` checks `s.ensureAwake` (or `boundedAwakeCache`) and closes unpooled conns.

### Substrate client boundary (`internal/ate` and `internal/routertls`)

- **Owns**: Substrate `ateapi` control-plane calls, derived-template naming and shape checks
  (`imagetemplate.go`), and pooled guest connections for `internal/mcp`.
- **Calls**: `ateapi` control plane over gRPC (`:443`, round-robin load-balanced) and `atenet`.
- **Must not do**: Must not bypass `internal/routertls` when dialing `atenet`. `internal/routertls`
  loads the kubelet pod-identity cert bundle (`-atenet-client-cert`, 24h lifetime, renewed 30m
  early) and servicedns trust bundle (`-atenet-ca-file`), reloading changed files on TLS handshakes.

### Guest daemon (`cmd/ate-env-guest`, `guest/process`, `guest/filesystem`, `guest/network`)

- **Owns**: In-actor execution, process tracking, PTY allocation, file streaming, DNS lookups
  (`guest/network`, `NetworkService.ResolveHosts`), and sidecar supervision on TCP port `80`
  (plaintext HTTP/1.1 and h2c). Mounted into rootfs images at `/ate` (`GuestMountPath`).
- **PID 1 init**: When running as PID 1, `cmd/ate-env-guest/init_linux.go` sets
  `PR_SET_CHILD_SUBREAPER` and re-execs itself. The outer process acts as an init reaper, collecting
  orphaned zombie processes with non-blocking `wait4` calls.
- **Process tracking**: `guest/process.Tracker` launches non-PTY commands with `Setpgid: true` (PTYs
  with `Setsid: true`) and delivers signals to the process group via negative PID (`-pid`). Stdout
  and stderr for non-PTY processes spool to `/var/log/ate-jobs` up to `DefaultMaxLogBytes` (10 MiB)
  per stream; interactive PTY streams spool without a byte limit (`DefaultMaxLogBytes` does not
  apply).
- **Filesystem**: `guest/filesystem` streams file reads in chunks up to `DefaultReadBufferSize` (64
  KiB). It confines paths to the configured `-workspace` flag root (`guest/filesystem.Service`),
  resolving symlinks through `os.OpenRoot` so links cannot escape the root. `os.Root` rejects
  absolute symlinks even when they point inside the root, and relative symlinks that leave and
  re-enter it. Processes without `CAP_DAC_OVERRIDE` or `CAP_DAC_READ_SEARCH`, including root in
  default Substrate actors, need read permission on traversed directories. The default `"/"`
  disables confinement (`DefaultWorkspace = "/workspace"` and `WORKSPACE` apply only in
  `filesystem.DefaultConfig`, which `cmd/ate-env-guest` bypasses).
- **Sidecars**: `cmd/ate-env-guest/sidecar.go` supervises daemons with restart backoff and `/readyz`
  checks; `internal/sidecarenv` (`Take`) isolates `ATE_SIDECAR_ENV_*` (`-sidecar-env-required`).

### HTTP surfaces on `ate-env-api` (`internal/mcp`, `internal/portproxy`, `internal/hostcheck`)

- **`internal/hostcheck`**: Wraps `/healthz`, `/v1alpha/envs/{id}/mcp`, and the port proxy against
  DNS-rebinding (`WrapFor` restricts port-proxy hostname routes to the proxy); gRPC uses the
  `apiservice.Authenticator` interceptors.
- **`internal/mcp`**: Serves the Model Context Protocol endpoint at `POST /v1alpha/envs/{id}/mcp`.
  Translates tool calls into guest RPCs using pooled `ate.Client.DialGuest` connections.
- **`internal/portproxy`**: Forwards HTTP/1.1 and WebSocket requests to actor ports via `atenet`
  HTTP `CONNECT` (`:8444`) by header, path, or `-port-proxy-host-suffix`
  (`<port>-<id>[.<atespace>].<domain>`, `internal/portproxy/hostform.go`). Scoped to
  `-port-proxy-atespaces`, pools tunnels, holds `X-Env-Wake-Wait` (`-port-proxy-wake-wait-cap`,
  `DefaultWakeWaitCap` = 1m) on `apiservice.(*Server).Wake`, checks WebSocket capabilities
  (`internal/portproxy/capability.go`) and path/hostname `Origin`, and strips proxy headers.

### CLI, SDKs, and integrations

- **`cmd/ate-env`**: CLI for lifecycle (`create`, `get`, `suspend`, `fork`, `delete`), named
  snapshots (`snapshot`, `newSnapshotCommand`), inspection and warming (`server-info`,
  `newServerInfoCommand`; `image-status`, `newImageStatusCommand`; `placement-domains`,
  `newPlacementDomainsCommand`; `warm-image`, `newWarmImageCommand`), `shell`, `attach`,
  `read`/`write`, and `ate-env manifest` (`--environment-metadata`, `--network-policy`,
  `--port-proxy-host-suffix`, `--pod-monitoring`, `template --add-capability`,
  `template --snapshot-fidelity`, `template --golden-snapshot`, `reporter`, `collector`).
- **`cmd/ate-env-reporter`**: Daemon (`internal/reporter`) writing cluster fleet inventory snapshots
  (`internal/inventory`) on an interval to a bucket or directory, with optional tick spans
  (`-enable-tracing`) and tick durations (`-metrics-listen-addr`).
- **`cmd/ate-env-fleet-site`**: Read-only web server (`internal/fleetsite`) for Cloud Run behind
  Identity-Aware Proxy: the Fleet and Cluster pages and a JSON API over every cluster's snapshot,
  and actor events from BigQuery. It holds no cluster credential.
- **`clients/go`**: Public Go SDK (`Client` with `List`, `ClientOptions` with `Connections`,
  `DialOptions`, and `MetricsRegisterer`, `Env`, `Process`, `StartError`, `ProcessLostError`).
- **`clients/python`**: `ate-env-rl` (`ate_env_rl`): async `Client` (`credentials`,
  `list_environments`/`EnvironmentPage`), `Env`, `ProcessLostError`, `SandboxFleet` (`LoopRunner`),
  `AsyncSandboxFleet` (`recycle`), `release_all`, `teardown(verify=True)` (`TeardownReport`),
  `preflight_report` (`PreflightReport`), `FleetConfig` (`preflight=True`, `exit_hooks=True`),
  `PreflightWarmer`, and `adapters` (`swebench`, `r2egym`).
- **`integrations/e2b`**: In-repo package `ate-env-e2b` (`ate_env_e2b`). Implements E2B's `Sandbox`
  and `AsyncSandbox` over the `envd` runtime layer and port proxy.
- **`integrations/harbor`**: In-repo package `ate-env-harbor`. Implements `AteEnvEnvironment`, a
  Harbor environment provider (0.25 and 0.26), and `ate_env_harbor.warm`.
- **`integrations/nemo-gym`**: In-repo package `nemo-gym-substrate`. Implements NeMo Gym's
  `SubstrateSandboxProvider`.
- **`integrations/openhands`**: In-repo package `ate-env-openhands`. Implements OpenHands'
  `AteEnvWorkspace` and `FleetWorkspace` over the port proxy.
- **`integrations/uni-agent`**: In-repo package `uni-agent-substrate`. Implements uni-agent's
  `AteEnvSandbox` (`ate_env` provider) and `r2e_gym` task.

### Benchmarking (`cmd/benchmarking`, `internal/benchmarking`, `benchmarking/`)

- **`cmd/benchmarking/bench`**: RL benchmark CLI (`resolve`, `render`, `prewarm`, `spinup`,
  `spindown`, `measure`, `reap`, `report`, `validate`, `upload`, `compare`, `run`) backed by
  `internal/benchmarking/{job,measure,overlay,schema,sut,swebench}` and `benchmarking/scenarios/`.
- **`cmd/benchmarking/swebench-loader`**: Runs trajectories in `eval`, `steps`, and `open-loop`
  modes (`run`, with `-strategy`, `-placement`, `-domain-width`, `-task-order`, `-preflight`, and
  `-wake-backoff` across wake and park-suspend retries), resolves schedules (`resolve`), renders
  mixes (`render-plan`, `swebench.BuildRenderedPlan`), plans placement (`plan-placement`,
  `swebench.PlanImagePlacement`), warms caches (`preflight`, `swebench.PreflightWarmer`), and
  handles `trajectory-assets`, `convert-trace`, `report`, and `compare`.
- **`internal/benchmarking/swebench`**: Emits JSONL events (`EventRun`, `EventCreate`, `EventTTFI`,
  `EventTTFIC`, `EventWake`, `EventStep`, `EventTask`, `EventFork`, `EventSuspend`, `EventDelete`,
  `EventBarrier`, `EventPark`, `EventPrewarm`, `EventReap`, `EventThink`, `EventPhase`) and
  pre-flight events (`EventPreflightTemplate`, `EventPreflightGolden`, `EventPreflightProbe`).
- **Scripts**: `sample-node-cache.sh` and `harvest-restore-timings.sh` in `benchmarking/swebench/`
  sample containerd image caches and harvest `atelet` restore logs.

## Request flow

### 1. Create an environment with a custom rootfs image

```mermaid
sequenceDiagram
  autonumber
  participant Client as Client (CLI / SDK)
  participant API as apiservice.Server
  participant ATE as internal/ate.Client
  participant Control as Substrate ateapi

  Client->>API: CreateEnvironment(template, rootfs_image, worker_selector)
  API->>API: ensureImageTemplate acquires imageTemplateLock (imageTemplateLocks)
  API->>API: ate.ImageTemplateName(base, rootfs_image) -> "<base>-<digest:12>"
  API->>ATE: GetActorTemplate(atespace, derived_name)
  alt Derived template exists
    Note over API: Return FailedPrecondition if digest mismatches (sameImageDigest)
    Note over API,Control: If delete_time is set, drop lock and wait up to templateRecreateTimeout (30s), or return Unavailable if still set
    Note over API,Control: recreateFailedImageTemplate if golden snapshot failed >= failedTemplateRecreateAfter (or at once for another repository not yet failed in that window) and unused
  else Derived template missing (ErrNotFound)
    API->>ATE: GetActorTemplate(atespace, base)
    Note over API,ATE: Returns FailedPrecondition if base template missing
    API->>API: DeriveImageTemplate(baseTmpl, derived_name, rootfs_image)
    API->>ATE: CreateActorTemplate(derived)
    Note over ATE,Control: Idempotent if concurrent request created template
  end
  API->>ATE: Create(atespace, actor_id, template_name, worker_selector)
  ATE->>Control: CreateActor(atespace, actor_id, template)
  Control-->>ATE: Actor record
  ATE-->>API: Success
  API-->>Client: Environment{id, atespace, status: ENVIRONMENT_STATUS_UNSPECIFIED}
```

Key non-obvious points:

- `apiservice.(*Server).ensureImageTemplate` holds a per-template read lock (`imageTemplateLock` via
  `imageTemplateLocks` in `internal/apiservice/templaterecover.go`) across `CreateEnvironment` actor
  creation (releasing immediately for `EnsureImageTemplate` and at entry for `WarmImage`, which
  re-acquires per round when `--template-gc-idle` or `--environment-store=configmaps` is enabled).
  When `--environment-store=configmaps` is enabled, creates and recreates on pending or failed
  derived templates also coordinate across replicas via `ate-env-recreate.<atespace>.<name>`
  ConfigMaps (`AE-5`, coalesced per replica; see
  [known limitations](plans/ate-env-api/acceptance-criteria.md#known-limitations)).
  `ensureImageTemplate` also takes the write lock and calls `recreateFailedImageTemplate` when a
  golden bake failed at least `failedTemplateRecreateAfter` (10m) ago, recreating at zero
  `templateUsers` and zero `templateTagUsers` (`SN-5`, listing tags before and after `List` via
  `ListAllTags` with `ListTags(atespace)` fallback on `PermissionDenied`). A failed template is due
  at once when the request names its digest from another repository than the one it runs (compared
  without tag or digest) and that repository has not already failed within
  `failedTemplateRecreateAfter` (shared across replicas when the store is on, `recreateDue`): the
  bake may have failed on a repository the nodes can't reach, and the derived name keeps only the
  digest. When a derived template has `delete_time` set, `ensureImageTemplate` releases the lock and
  waits up to `templateRecreateTimeout` (30s) for the template to disappear or be replaced without
  `delete_time` (`waitForTemplateDelete`, `TG-8`). It then creates or reuses the live template, or
  returns `codes.Unavailable` naming the template without creating an actor.
  `recreateFailedImageTemplate` keeps a failed template for cold boots only when `delete_time` is
  unset, retries transient delete errors and `Aborted` while `delete_time` is set, and resumes a
  failed template's delete once `delete_time` is at least `failedTemplateRecreateAfter` old.
  `GetImageStatus` reads only.
- When the derived template is missing, `getOrCreateImageTemplate` reads the base template, failing
  with `codes.FailedPrecondition` if missing or `codes.InvalidArgument` if `DeriveImageTemplate`
  finds neither free `"guest"`/`GuestMountPath` (`/ate`) (`checkGuestSlotFree`) nor one
  digest-pinned `"guest"` image volume alone at `/ate` with `command[0]` starting the guest
  (`checkGuestMounted`, `checkGuestCommand`). Runtime layers carry over. When
  `DerivedTemplatesPerAtespace` (`--derived-templates-per-atespace`) is positive on an ordinary
  create (`quotaEnforce`), `checkDerivedTemplateQuota` counts derived templates without
  `delete_time` in the atespace (via coalesced `ListActorTemplates`, cached for
  `derivedTemplateCountTTL`, 10 s, per atespace in `templateCountCache`) before
  `CreateActorTemplate`. At or above the limit, it re-reads the derived template once to reuse a
  concurrent winner, and otherwise refuses with `codes.ResourceExhausted` and no
  `ate-env-start-failure` trailer. `recreateFailedImageTemplate` skips the quota check
  (`quotaReplaceBracketed`) and brackets the replacement with `beginReplace`/`finishCreate` so a
  warm cache from before the replacement is not double-counted while any refresh overlapping the
  replacement gap still counts the new template (invalidating on a delete without a live
  replacement). When that delete loop hands off to an unlocked delete wait (`recreateWaitReplace`),
  the same `ensureImageTemplate` call keeps the quota exemption and tracks the new template via
  `quotaReplaceTracked` (`beginCreate`/`finishCreate`).
- Derived templates running the same digest at another path match (`sameImageDigest`); on mismatch,
  `CreateEnvironment`, `GetImageStatus`, `EnsureImageTemplate`, and `WarmImage` return
  `codes.FailedPrecondition`.
- Optional `worker_selector` labels on `CreateEnvironment` set `Actor.worker_selector` (narrowing
  template worker pools across create and wake), and `GetEnvironment` and `ListEnvironments`
  (`s.client.ListPage`) report `node` (`actorNode`) and `create_time`.
- `ate-env-api` returns `ENVIRONMENT_STATUS_UNSPECIFIED` immediately; actors boot asynchronously.

### 2. Run a command and stream output (including wake-on-request)

```mermaid
sequenceDiagram
  autonumber
  participant Client as Client (CLI / SDK)
  participant API as apiservice.Server
  participant Router as Substrate atenet
  participant Guest as ate-env-guest (:80)
  participant Tracker as guest/process.Tracker

  Client->>API: StartProcess(env_id, command, args, tty)
  API->>Router: guestSession dials (or picks pooled conn) with ate-target-actor
  API->>API: ensureAwake(ctx, conn, atespace, env_id)
  Note over API,Router: Polls GetProcess while router returns Unavailable (skipped when cached awake under -reactive-wake)
  API->>Router: Forward StartProcess
  Router->>Guest: StartProcess
  Guest->>Tracker: Start(opts)
  Tracker-->>Guest: ProcessState{id, pid}
  Guest-->>API: Process{id}
  API-->>Client: Process{id}

  Client->>API: StreamProcessOutput(process_id)
  API->>Router: guestSession -> StreamProcessOutput
  Router->>Guest: Forward StreamProcessOutput
  loop Until process exits and spool reaches EOF
    Guest->>Tracker: OutputChanged() notification
    Guest->>Guest: ReadSpool(unread delta, at most 1 MiB per read)
    Guest-->>API: ProcessOutput{stdout, stderr}
    API-->>Client: ProcessOutput chunks
  end
```

Key non-obvious points:

- `s.guestSession` dials (`defer conn.Close()`) or pools `routerConns` (`-router-pool-size`),
  running `ensureAwake` unless in `boundedAwakeCache` (`defaultAwakeCapacity`, `defaultAwakeTTL`,
  `-reactive-wake`). `atenet` wakes actors as `ensureAwake` polls `GetProcess("ate-env-wake-probe")`
  (`DefaultWakeBudget` 5m, `DefaultWakeRunningBudget` 20s `RUNNING`, `DefaultWakeStateReadCap` 5s).
  On `-reactive-wake` `codes.Unavailable`, `boundedAwakeCache` evicts and runs a bounded read-only
  actor-state check (`fastPathUnavailableStateErr`, capped at `WakeStateReadCap` and `WakeBudget`)
  before any wake probe (`WF-15`). `CRASHED` returns `codes.FailedPrecondition`
  (`ate-env-start-failure: crashed`), and `DELETING` or `NotFound` returns `codes.NotFound`.
  Otherwise idempotent RPCs plus `StartProcess` (`x-ate-env-guest-caps: start-request-id`,
  `StartProcessRequest.request_id`) wake and retry once, while `SignalProcess` and old-guest
  `StartProcess` return `Unavailable` (`WriteProcessInput`, `WriteFile`, and `Server.Wake` probe).
- `ensureAwake` fails fast on unrecoverable states: `routertls.RejectedCertificate`, `CRASHED`, or a
  transient state-read failure when the router error carries `"(got: ACTOR_STATE_CRASHED,"`
  (`WF-17`) returns `codes.FailedPrecondition`. `DELETING` returns `codes.NotFound`, and sustained
  no-capacity responses over a positive `WakeNoCapacityGrace` (`-wake-no-capacity-grace`) return
  `codes.ResourceExhausted`. Crash and no-capacity failures attach trailing metadata
  `StartFailureKey` (`ate-env-start-failure`: `"crashed"` or `"no-capacity"`).
- Go `Env.Run` (streamed and the `Poll` output read), `Process.Wait` and `Process.Attach`, and
  Python `Env.shell()`, `Process.wait()` and the argv path of
  `SubstrateEnvClientRuntime.exec_async`, resume a broken output stream on the client
  (`clients/go/follow.go`, `clients/python/src/ate_env_rl/follow.py`, plan
  `docs/plans/resumable-exec`): they reopen `StreamProcessOutput` with the bytes received per stream
  as offsets after `Unavailable`, `DeadlineExceeded`, `Internal`, `Aborted`, `Canceled`, `Unknown`
  or a follow stream without an exit message, at most 11 attempts in a row without a message, and
  end a follow stream themselves 4 minutes after the open, once its headers arrived, below the
  router's five-minute route timeout. `ate-env-api` sends the headers of `StreamProcessOutput` once
  `guestSession` and the guest stream open succeed, so a stream of a silent command gets them and
  its window. Under `-reactive-wake`, the `WF-11` replay of a first read that fails with
  `Unavailable` wakes the environment after the headers. When opt-in `-stream-output-resume`
  (`ATE_ENV_STREAM_OUTPUT_RESUME`, off by default) is enabled on `ate-env-api`, broken guest legs
  also reopen mid-stream server-side after the first forwarded message (`RS-33` to `RS-36`, `RS-43`,
  `RS-44`). Otherwise each reopen is a new call, so it goes through `guestSession` and `ensureAwake`
  and wakes a suspended environment. A guest `NotFound` for the process returns `ProcessLostError`
  in both SDKs. The raw `Process.Output` and `Process.output()` streams do not resume on the client.

### 3. Suspend and delete an environment

- **Suspend**: `internal/ate.Client.Suspend` calls Substrate's control plane with
  `SuspendOptions{Mode: DURABILITY_MODE_SYNCHRONOUS}`. This blocks until the memory and filesystem
  checkpoint upload to object storage completes. `internal/ate.Client.SuspendLocal`
  (`SuspendEnvironment` with `SUSPEND_MODE_LOCAL`) uses `DURABILITY_MODE_ASYNCHRONOUS`: it returns
  once the checkpoint is on the worker's node, the upload goes on in the background, and the
  environment reports `ENVIRONMENT_STATUS_PAUSED` until it lands. Either call leaves an environment
  that is already suspended or paused as it is.
- **Delete**: `internal/ate.Client.Delete` calls `DeleteActor` (stopping any state, releasing
  workers/snapshots) and `evictGuest`, and `s.Store.Delete` removes any `envstore.Record`.

### 4. Narrow egress and wait for enforcement

- **Write**: `SetEnvironmentEgressPolicy` reads the stored policy and replaces it with its `uid` and
  `version` as preconditions, or creates one. It does not wake the environment. Without
  `wait_for_enforcement` it returns here.
- **Wait**: with the field, `waitEgressEnforced` compares the old and the new policy. Each second it
  reads the actor and, on `RUNNING` only, sends the removed hostnames without a wildcard to the
  guest's `ResolveHosts` over `s.routerConn`, until each answers NXDOMAIN. A read of `SUSPENDING`,
  `SUSPENDED` or `CRASHED` stops the probes for the rest of the wait. At the same time it waits
  `max(-egress-policy-cache-ttl + 5s, 7s)` after a write that removes access, and after the old
  policy's last update when it was updated after its create, the time Substrate's egress gateway and
  DNS relay can serve the old policy from their caches. It returns `EgressEnforcement` (the probed
  hostnames and the time waited), or after 60 seconds (1 second before the caller's deadline when
  that comes first) `DeadlineExceeded`. A guest that predates `NetworkService` gives
  `FailedPrecondition` at once. The policy stays written.
- **Check**: `CheckEnvironmentEgress` with empty `hostnames` returns `{}` after its existence check
  without checking actor status or waking (`EG-34`). With non-empty `hostnames`, it inspects the
  initial `GetActor` status and fails fast without calling `s.guestSession` when `CRASHED`
  (`codes.FailedPrecondition` and `ate-env-start-failure: crashed`, `WF-16`) or `DELETING`
  (`codes.NotFound`). Otherwise it forwards hostnames to `ResolveHosts` through `s.guestSession`,
  which wakes the environment. It checks DNS only, and connections opened before a change stay open
  ([enforcement.md](./plans/egress-policy/enforcement.md)).

## State and persistence

- **`ate-env-api` keeps no local durable state**: In-memory state is `ate.Client.guestPool`
  (`evictGuest` on `Delete`), `routerConns` (`-router-pool-size`), `boundedAwakeCache`
  (`-reactive-wake`), `mcp.Server`, `imageTemplateLocks`, `internal/envstore`, and
  `internal/snapstore`. Under `-environment-store=configmaps` (`-environment-store-qps`,
  `-environment-store-burst`), `internal/envstore` keeps one `ConfigMap` per actor UID
  (`SweepOrphans`, `ActorUIDs`) plus `ate-env-recreate.<atespace>.<template>` guard `ConfigMap`s
  labeled `ate-env.dev/recreate-guard=true` for cross-replica `AE-5` coordination
  (`SweepRecreateGuards`), and `internal/snapstore` runs a separate informer on the same client over
  `ate-snap.<atespace>.<id>` `ConfigMap`s labeled `ate-env.dev/snapshot-atespace` for snapshot
  labels, deadlines, deferred snapshot deletion, and ephemeral `fork-*` tag cleanup
  (`SweepSnapshots`, `SweepOrphans`, `TagUIDs`, `SN-7` to `SN-10`, `SN-16`, `SN-17`). Under
  `--template-gc-idle` (with `--environment-store=configmaps`), `envstore.TemplateStore` runs
  another informer on the same client over `ate-env-tmpl.<atespace>.<template>` `ConfigMap`s labeled
  `ate-env.dev/template-atespace` and keeps the unlabeled `ate-env-template-gc` epoch `ConfigMap`
  (`RunTemplateGCSweep`, `SweepTemplates`, `SweepTemplateRecords`, `TG-9` to `TG-38`, `TG-40` to
  `TG-45`).
- **Substrate control plane (`ateapi`) is the source of truth**: Stores actor records, templates,
  worker pool allocations, and state transitions in PostgreSQL.
- **Snapshots**: Suspended actors persist memory pages and filesystem layers in object storage
  (`gs://`). Template golden snapshots seed new actors. Per-actor snapshots store checkpoints during
  multi-step runs.
- **Inside the actor**: File modifications persist in `/workspace` across process executions. Spool
  files live in `DefaultLogDir` (`/var/log/ate-jobs`) and are capped at `DefaultMaxLogBytes` (10 MB
  per stream for non-PTY commands). `guest/process.Tracker` prunes finished process records after
  `DefaultRetentionPeriod` (1 hour), and drops the oldest one as each exit takes history past
  `DefaultMaxRetainedProcesses` (100).

## Relationship to Substrate

`sandboxenv-rl` builds on `go.ate.dev/substrate` (`v1.1.0`, `ate.dev/v1` CRDs and
`substrate.ateapi.v1.Control`):

- **Delegated to Substrate**: Sandbox isolation (gVisor `runsc`), worker pod scheduling, durable
  snapshot storage, actor routing (`atenet`), egress enforcement (the DNS relay and the egress
  gateway), and workload identity certificates.
- **Added by `sandboxenv-rl`**: In-actor process lifecycle, PTY allocation, file streaming,
  on-demand rootfs image template derivation, wake budget retries, MCP server, HTTP/WebSocket port
  proxy, the egress policy API (validation, the enforcement wait, in-environment DNS checks), and
  Python RL rollout scheduling.
- **Operational coupling**: The worker image (`ateworker-gvisor`) running on the cluster must be
  built from the exact Substrate release commit matching the control plane. `ate-env-api` requires
  `spiffe://cluster.local/ns/ate-env/sa/ate-env-api` in `atenet`'s ingress allow-list.

## Security

`sandboxenv-rl` defines four trust boundaries:

1. **Client to `ate-env-api`**: `internal/hostcheck` protects local browser port-forwarding against
   DNS rebinding across HTTP endpoints (`/healthz`, MCP, port proxy). `apiservice.Authenticator`
   gives each gRPC, MCP and port-proxy request a principal: `token:static` for the constant-time
   checked token of `-auth-token-file` (and `v1` port capabilities), `token:<name>` for a token of
   `-auth-tokens-file` (`apiservice.NamedTokens`), `mtls:<SPIFFE ID>` for a client certificate of
   `-tls-client-ca-file`, `oidc:<provider>:<sub>` for an ID token of a provider of
   `-oidc-config-file` (`apiservice.OIDCAuth`), and `anonymous` without an authenticator
   (`GET /healthz` is exempt from auth). A `v2` port capability, signed with a key of
   `-port-capability-key-file` (`apiservice.PortCapabilityKeys`) and minted by `MintPortCapability`
   for the caller's principal, gives the principal it carries. With `-authz-policy-file`,
   `apiservice.Authorizer` checks principal-to-atespace bindings across gRPC, MCP and the port proxy
   before any control-plane call, wake or router dial.
2. **`ate-env-api` to Substrate control plane**: Authenticated using optional Kubernetes
   ServiceAccount projected bearer tokens (`-ateapi-token-file`).
3. **`ate-env-api` to actors**: Routed through `atenet` over mTLS using SPIFFE client certificates.
   Inside the actor, `guest/filesystem` confines file operations to the `-workspace` flag root;
   `cmd/ate-env-guest` defaults `-workspace` to `"/"` (no confinement) unless explicitly set.
4. **Snapshot storage**: Governed by bucket IAM, encryption keys, and retention rules.

See [docs/security/threat-model.md](./security/threat-model.md) for the threat analysis and accepted
risks.

## Design decisions

- **Thin proxy handlers in `internal/apiservice`**: `apiservice` forwards `ProcessService` and
  `FileSystemService` streams directly to `ate-env-guest` over `atenet`. Keeping execution logic
  inside the guest ensures identical behavior whether invoked via gRPC, CLI, MCP, or Python SDK.
- **Router dial paths and wake gaps (Position A)**: Three paths dial `atenet`: (1)
  `apiservice.(*Server).guestSession` (`-router-pool-size`, `ensureAwake`/`boundedAwakeCache`, gRPC
  RPCs; its `routerConn` without the wake serves the probes of the egress wait and
  `ProbeEnvironment`, enforced by `EG-40`/`EG-41` tests and
  `TestAE24ProbeSendsNoRouterRequestUnlessRunning`), (2) `internal/ate.Client.DialGuest`
  (actor-pooled for `internal/mcp` without `ensureAwake`, duplicating `guestSession` interceptors, a
  known gap), and (3) `internal/portproxy` (`CONNECT` wake loop and `X-Env-Wake-Wait` holds).
- **Interceptors append `ate-target-actor` without forwarding caller metadata**: Forwarding incoming
  headers caused duplicate `ate-target-actor: <atespace>/<id>` headers, which `atenet-router`
  rejects with "invalid actor reference".
- **PID 1 child subreaper re-exec in `cmd/ate-env-guest`**: Re-execs so the outer PID 1 runs
  non-blocking `wait4` reaping for orphans without racing `os/exec.Cmd.Wait` in the process tracker.
- **OCI image volume for guest injection (`/ate`)**: Derived templates mount `ate-env-guest`
  read-only at `/ate`, running unmodified task images without rebuilding images per benchmark.
- **Persistent `LoopRunner` thread for Python sync APIs**: `SubstrateBackendDriver` keeps a shared
  background `asyncio` loop for `SandboxFleet` and `SandboxHandle` via `LoopRunner.run()`, avoiding
  short-lived `asyncio.run()` loops that corrupt HTTP/2 channels.
- **HTTP/2 concurrent stream limit of 4096**: `ate-env-api` sets
  `DefaultMaxConcurrentStreams = 4096` (vs Go's 250 default) and `clients/python` opens
  `ceil(max_concurrent / 200)` connections to prevent stream exhaustion during massive RL rollouts.

See [code layout](./dev/code-layout.md) and [pitfalls](./dev/concurrency-and-pitfalls.md).
