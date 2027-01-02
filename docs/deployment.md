# Deployment guide

How to deploy Env-RL on a cluster that runs
[Agent Substrate](https://github.com/agent-substrate/substrate), step by step. The
[quickstart](../README.md#get-started) is the short form of steps 1 and 2.

Steps:

1. [Deploy the Kubernetes resources](#1-deploy-the-kubernetes-resources), with
   [server setup for fleet labeling and reaping](#server-setup-for-fleet-labeling-and-reaping)
2. [Register the ActorTemplate in Substrate](#2-register-the-actortemplate-in-substrate)
3. [Optional: the fleet inventory reporter](#3-optional-the-fleet-inventory-reporter)
4. [Optional: the fleet telemetry collector](#4-optional-the-fleet-telemetry-collector)
5. [Optional: the fleet site](#5-optional-the-fleet-site)
6. [Optional: placement-domain WorkerPools](#6-optional-placement-domain-workerpools)
7. [Optional: a NetworkPolicy for ate-env-api](#7-optional-a-networkpolicy-for-ate-env-api)
8. [Optional: a default egress policy](#8-optional-a-default-egress-policy)
9. [Optional: a per-caller authorization policy](#9-optional-a-per-caller-authorization-policy)
10. [Optional: mTLS, OIDC and named-token callers](#10-optional-mtls-oidc-and-named-token-callers)

Then: [Upgrading a live deployment](#upgrading-a-live-deployment) and [Cleanup](#cleanup).

## Prerequisites

A cluster with [Agent Substrate](https://github.com/agent-substrate/substrate)
installed, with its cluster snapshot location (`ate-setup --snapshot-location`). ate-env is built
against and tested in CI on Substrate
[`v1.1.0`](https://github.com/agent-substrate/substrate/releases/tag/v1.1.0)
([`16a64bfc`](https://github.com/agent-substrate/substrate/commit/16a64bfcacc70d0c151d3a4be810fe87632f34a5),
released 2026-12-15, Go module `go.ate.dev/substrate`, currently tracking `release-1.1`; we do not promise
to always track stable Substrate versions, so cross-check each Env-RL release's notes).
Deployed clusters running Substrate at or after
[`48f5744c`](https://github.com/agent-substrate/substrate/commit/48f5744c) (2026-10-22) are
supported: that commit moved the Kubernetes CRDs (`WorkerPool`, `SandboxConfig`) from
`ate.dev/v1alpha1` to `ate.dev/v1` and the control-plane gRPC service from `/ateapi.Control` to
`/substrate.ateapi.v1.Control`. When upgrading a cluster from pre-`274605f1` Substrate to `v1.0.0`,
recreate pre-upgrade gVisor snapshots and register templates without `--snapshots-bucket` unless
`PerTemplateSnapshotLocation` is enabled. When upgrading from Substrate `v1.0.x` to `v1.1.0`,
follow the [Substrate `v1.1.0` upgrade notes](https://github.com/agent-substrate/substrate/releases/tag/v1.1.0). With an older Substrate (`v0.6.0`), use ate-env from
before `#163`. The WorkerPool alone chooses the sandbox
(`spec.sandboxClasses`) and the ActorTemplate names none. Because the template no
longer names a class, an actor booting without a snapshot can land on any pool whose labels its
template's `workerSelector` matches, and on any pool at all without a selector. `ate-env` labels its
WorkerPool `ate-env/workerpool: <pool>` and each template selects that label, thus actors stay on
their pool and its sandbox class; `--workerpool` on `ate-env manifest template` names the pool to select:
it defaults to `default-template-workerpool`, the pool `ate-env manifest` creates by default, whatever
the template is named. Pass it when you deploy with another `--template` or `--workerpool`. An
environment can narrow its template's pools further: `worker_selector` on `CreateEnvironment`
(`ate-env create --worker-selector key=value`) is ANDed with the template's selector and applies to the
environment's wakes too, thus a job can keep an image's environments on the pools that already hold
the image; `ate-env get <id>` shows the node an environment is on. The templates also use
`snapshotConfig` and `wakeupProbe` and declare CPU and memory limits, and `--worker-image` must be the
`ateworker-gvisor` image built from the Substrate version on the cluster.

`ate-env-api` suspends durably by default: a suspend returns once the snapshot is in object storage, thus a
suspended environment survives the loss of its node. Substrate's own default became asynchronous in
[`b40d34f1`](https://github.com/agent-substrate/substrate/commit/b40d34f1). `SuspendEnvironment` takes a
`mode`: `SUSPEND_MODE_LOCAL` (`ate-env suspend --mode local`, `Client.suspend(mode=SuspendMode.LOCAL)`,
`Client.SuspendLocal` in Go) returns once the snapshot is on the node and leaves the upload in the
background; the environment resumes on that node until the upload lands and reports `PAUSED` meanwhile.
One park-and-resume cycle is cheaper this way, which is what a loop that parks a sandbox between every
command wants; a node lost before the upload lands takes the snapshot with it.

Substrate enforces authorization by default. `ate-env-api` runs as its own ServiceAccount
(`ate-env/ate-env-api`) and needs the editor role on each atespace it creates environments in; the
atespace must exist first, because creating one takes a global owner. Step 1 sets both up.

### Upgrading an existing cluster across these changes

When you upgrade an existing cluster across these changes:

- Create the atespace and the access policy (step 1) before you apply the new manifest. Without them
  `ate-env-api` fails at startup with `PermissionDenied` while it checks the default atespace.
- Create the caller token Secret (`ate-env manifest auth-secret | kubectl create -f -`) if it does
  not exist yet: `ate-env manifest` mounts `ate-env-api-token` by default unless `--insecure-no-auth`
  is passed.
- Base templates registered before keep working, because Substrate keeps their old `sandboxConfig`
  as an unknown field and drops it when it reads them, but they have no `workerSelector`. On a
  cluster with more than one WorkerPool, register them again (delete the base and its
  `<base>-<12 hex digits>` derived templates, then `ate-env manifest template`), or their actors
  can boot on another pool. Apply the new manifest first, so the pool carries the label the
  templates select.
- A base registered before the CPU and memory limits (Substrate before
  [`c58f374a`](https://github.com/agent-substrate/substrate/commit/c58f374a)) still needs registering
  again: Substrate cannot update an ActorTemplate in place, thus each template `ate-env-api` derives
  from it fails with `resources: Required`. Delete the base and its derived templates (named
  `<base>-<12 hex digits>`) with `kubectl-ate delete actor-template`, then register the base again.
- A base registered before `--wakeup-timeout` keeps Substrate's 30 s wakeup-probe timeout, and so
  does each template `ate-env-api` derived from it: `ate-env-api` reuses a derived template as it
  is, thus registering the base again does not change it. To give a `--sidecar-readyz` template
  the 120 s default, delete the base and its derived templates (`<base>-<12 hex digits>`), then
  register the base again; `ate-env-api` derives each image template again from the new base.
- `ate-env manifest` and `ate-env manifest reporter` set a restricted `securityContext` on their
  pods. A fresh manifest drops the changes that you applied with an earlier `kubectl apply`. See
  [Upgrading a live deployment](#upgrading-a-live-deployment).

## 1. Deploy the Kubernetes Resources

Give `ate-env-api` access to its atespace, once, as a global owner (on a stock install the default
`kubectl-ate` identity is a bootstrap owner, which is a global owner):

```bash
kubectl ate create atespace ate-env
ate-env manifest access-policy | kubectl ate create access-policy -a ate-env -f -
```

An atespace has one access policy. If `ate-env` already has one, add the binding that
`ate-env manifest access-policy` prints to it with `kubectl ate get access-policy` and
`kubectl ate update access-policy`. Repeat both commands for each other atespace you create
environments in.

`ListPlacementDomains` reads Substrate's workers, which takes the global viewer role, and so does
`WarmImage` when a request leaves `nodes` 0. `ate-env manifest access-policy --global` prints that
binding. The global policy is one object for the whole control plane and holds the owners: merge
the binding into it with `kubectl ate get access-policy` and `kubectl ate update access-policy`,
do not create it over the existing one. Without it `WarmImage` still works when the caller passes
the node count; `ListPlacementDomains` has no such field and needs the role, whether it lists every
pool or, given a template, only the pools that template's own worker selector matches.

`WarmImage` retries a probe's create and resume within the probe's timeout on the failures a
control plane under load hands out for a while (`Unavailable` from an api server restarting,
`DeadlineExceeded` on the call, `FailedPrecondition` for a derived template not visible yet), and a
probe's delete on `Aborted`, `Unavailable` and `ResourceExhausted` within a minute. A probe still
there after that is listed in the coverage's `undeleted_probes` (`ate-env warm-image` prints them
and exits non-zero): sweep them with `ate-env delete`. A probe whose create was cut off can still
be committed after its delete, even when a retry made it first; the call repeats that delete for a
short window and lists the atespace once before the round gives its probe slots back, to delete any
such probe. When that list fails, such probes are listed in `undeleted_probes`. A create that the
control plane commits after the settle window and the round's list still leaks and is not listed.
A probe whose resume failed ends `CRASHED`, which Substrate cannot delete today, so it is listed too,
until the control plane takes the delete.
Across calls, `ate-env-api` caps the probes in flight per node of one worker selector with
`-warm-max-probes-per-node` (default 2, the default `probes_per_node`): a round takes `nodes x
probes_per_node` slots on its selector before it creates its probes and gives them back once they
are deleted, so a pre-flight that fans out one `warm-image` per image puts at most that many first
boots on a node at once; a request's `probes_per_node` above the cap is refused, a round that waits
for slots is logged, and the coverage's `waited` sums the wait. The node count the cap multiplies
is the one the workers report, whatever a request asks to cover, so two calls on one selector share
one limit; a request whose `nodes` is above it is refused. Only the missing global viewer binding
leaves a request's `nodes` trusted; a selector no active worker carries, or a listing the control
plane keeps failing after the transient failures are retried, fails the call.

Keep the default `-warm-max-probes-per-node` of `2` on small or busy pools. For faster pre-flight
warming on larger pools, size `-warm-max-probes-per-node` times the `ate-env-api` replica count
(`--api-replicas`, default `1`) against the real sandbox slots per node, leaving room for concurrent
golden bakes (plus any other active environments and image-unpack headroom on the same nodes). Each
`ate-env-api` replica tracks warm slots in memory and enforces the cap independently across
concurrent `WarmImage` calls. For example, with one replica on 8 nodes with 15 sandbox slots each,
the default of `2` caps warming at 16 probes and leaves 104 slots idle, serializing concurrent
`WarmImage` calls; raising `-warm-max-probes-per-node` to `8` allows 64 probes in flight while
leaving 7 slots per node for concurrent golden bakes (with two replicas, set `4` per replica for the
same total). `ate-env manifest` does not expose `-warm-max-probes-per-node`, so add it to the
`ate-env-api` Deployment's container arguments to change it (values of `0` or less fall back to `2`).
The flag has no separate upper bound of its own, so you can set it above `8` to let more concurrent
`WarmImage` calls overlap on a selector, while each single request remains capped at `8` probes per
node (`MaxWarmProbesPerNode`) and `256` probes per round (`MaxWarmProbes`).

Since Substrate v0.6.0 the atenet router serves only TLS listeners and admits
only clients whose SPIFFE ID is on its allow-list. The manifest mounts the pod
identity certificate and the servicedns trust bundle into `ate-env-api` for
that (`--api-router-tls`, on by default), as the `podCertificate` and
`clusterTrustBundle` projected volumes. GKE 1.37 and later serve both by
default. A 1.36 cluster must be created with
`--enable-kubernetes-unstable-apis=certificates.k8s.io/v1beta1/podcertificaterequests,certificates.k8s.io/v1beta1/clustertrustbundles`
and its node pools created after that, or the mount fails with
`MountVolume.SetUp failed: unimplemented`; Substrate's `setup-gcp create
cluster` does both, and its
[README](https://github.com/agent-substrate/substrate/blob/v0.6.0/tools/setup-gcp/README.md)
has the details. Versions below 1.36 are not supported.

You must put the API's SPIFFE ID on the router's ingress allow-list. The ID is
`spiffe://cluster.local/ns/<namespace>/sa/ate-env-api`, thus
`spiffe://cluster.local/ns/ate-env/sa/ate-env-api` in the default namespace, and
`ate-env manifest` prints the exact ID. The value is one comma-separated list that
becomes the router's whole `--ingress-allowed-spiffe-ids`, thus keep the IDs already
on it. Rerun the deploy for a running install:

```bash
# In the Substrate checkout.
ATE_INGRESS_ALLOWED_SPIFFE_IDS=spiffe://cluster.local/ns/ate-env/sa/ate-env-api,<existing IDs> \
  go run ./cmd/ate-setup deploy ate-system
```

Optional: `kubectl ate proxy actor` presents
`spiffe://cluster.local/ns/ate-system/sa/atenet-client`, thus it works only when that
ID is on the list too. Add it only if you need that command, because it lets each
user who can create PodCertificateRequests in `ate-system` reach each actor:

```bash
ATE_INGRESS_ALLOWED_SPIFFE_IDS=spiffe://cluster.local/ns/ate-env/sa/ate-env-api,spiffe://cluster.local/ns/ate-system/sa/atenet-client,<existing IDs> \
  go run ./cmd/ate-setup deploy ate-system
```

Editing the `atenet-router` Deployment's `--ingress-allowed-spiffe-ids`
argument does the same by hand. ate-setup does not check the list: since
Substrate [`c093a40c`](https://github.com/agent-substrate/substrate/commit/c093a40c)
an install without it succeeds. With the default Envoy dataplane, the router
then starts but serves no TLS listener at all, thus no client reaches any
actor, and it logs `No --ingress-allowed-spiffe-ids, so the router serves no
traffic` at startup. (The Agentgateway dataplane takes its listeners from
static configuration; this section describes the Envoy dataplane.) The two
mistakes fail differently:

- **Empty list.** The connection to the router is refused. Creates succeed.
  Each guest call then retries as if the environment were still waking: for
  the running budget (`--wake-running-budget`, 20 s by default) when the
  environment is RUNNING, or for the wake budget (`--wake-budget`, 5 min by
  default) while it wakes. It then fails with `Unavailable: environment ...
  did not answer within the ... budget ...` and a `connection refused` cause.
  The port proxy does not retry: it answers 502 (`is unreachable`) at once.
- **List without the API's ID**, or a router that does not trust the
  podidentity signer. The router rejects the API's certificate. Guest calls
  fail at once with `FailedPrecondition` naming the ID and what to check, and
  the port proxy answers 502 with the same cause.

The API logs the ID it presents at startup. `--api-router-tls=false` leaves the
API on the router's plaintext addresses, which no Substrate release serves
since v0.6.0, the first this build pairs with; it exists for the test fakes,
and the API warns at startup when it runs that way.

Deploy the namespace, worker pool, ServiceAccount and API service:

```bash
# --api-image is the ate-env-api image that `make images` printed. The worker
# image is ateworker-gvisor from the Substrate repo at your cluster's version; in
# that checkout, `go run ./cmd/ate-setup publish worker-images` pushes the worker
# images and prints their digest-pinned refs. Use the digest: a :latest tag is
# whatever was built last, and a stale worker image registers workers with no
# capacity.
ate-env manifest \
  --api-image      <registry>/ate-env-api@sha256:<digest> \
  --worker-image   <registry>/ateworker-gvisor@sha256:<digest> | kubectl apply -f -

# The bearer token ate-env-api requires from callers. Each run prints a new
# token, thus create the Secret once; ate-env-api starts when it exists.
ate-env manifest auth-secret | kubectl create -f -

# Ensure that the pods are running:
kubectl get pods -n ate-env
```

`ate-env-api` waits for a suspended environment to wake before forwarding a guest call, up to
`--wake-budget` (default 5m; cold image pulls and cross-region snapshot reads exceed the router's own
parking budget) and, once the control plane reports the environment RUNNING, up to
`--wake-running-budget` (default 20s). `ProbeEnvironment` bounds the guest probe (including the
first attempt, connection setup, and any retries on `Unavailable`) on a `RUNNING` actor to
`-probe-running-budget` (default 3s; `0` or less ends the process at start). All three are
server-wide flags of the `ate-env-api` binary; `ate-env manifest` does not set them, thus add them
to the Deployment's arguments to change them. A healthy guest that does not answer within
`-probe-running-budget` receives `GUEST_PROBE_UNREACHABLE`, and clients (`lost_sandbox_error`, the
OpenHands state check, and `alive`) then report the sandbox as lost; keep the budget above the
slowest connection setup plus guest answer. Setting `-probe-running-budget` to `200ms` or
less runs one guest attempt with no retry and no `AE-31` `GetActor` re-read (sleeping the remaining
budget on `Unavailable`); raising it to `5s` or more reaches or exceeds OpenHands
`STATE_READ_TIMEOUT`/`ALIVE_PROBE_TIMEOUT` (5s), and `10s` or more reaches or exceeds
`lost_sandbox_error`'s default `10.0`s timeout, causing callers with shorter deadlines to receive
`DeadlineExceeded` instead of `GUEST_PROBE_UNREACHABLE`. During a wake (not `ProbeEnvironment`),
each control-plane state read inside that wait is cut at `--wake-state-read-cap` (default 5s; a flag of the same binary).
When the control plane answers slower than that, the state stays unknown, the running fail-fast and
control-plane crash reads do not fire (a router error carrying `"(got: ACTOR_STATE_CRASHED,"` still
fails fast with `FailedPrecondition` and `ate-env-start-failure: crashed`), and the call fails with
`Unavailable` at `--wake-budget`. Raise the cap then. `--wake-budget` must
be longer than the image pull plus the template's wakeup-probe timeout (`ate-env manifest template
--wakeup-timeout`), because the control plane reports RUNNING only after the probe passes. The 5m
default covers the 120 s timeout of a `--sidecar-readyz` template plus three minutes for the pull;
raise it if you set a longer `--wakeup-timeout`. Otherwise the first guest call after a slow wake
fails with `Unavailable`, and a retry succeeds once the environment is up. A deleted environment
fails a guest call at once with `NotFound`.

By default, `ate-env-api` pools 4 persistent `round_robin` gRPC connections to the `atenet` router
(`-router-pool-size=4`, `WF-9`). Set another size with `ate-env manifest --router-pool-size=N`, or
with `ATE_ENV_ROUTER_POOL_SIZE=N` when the server flag is absent. `0` opens one connection per guest
call. The `atenet-router` Service is `ClusterIP`, thus kube-proxy pins each pooled connection to one
router pod until the connection breaks or is idle for 30 m:

- **Router replicas**: one `ate-env-api` replica sends guest calls to at most `N` router pods. With
  more than 4 router replicas, set `N` to at least the replica count. kube-proxy selects the pods at
  random, thus two connections can share a pod, and a larger `N` spreads the load better.
- **Router scale-out**: a new router pod gets no calls from an `ate-env-api` replica until that
  replica reconnects. Restart `ate-env-api` to spread its connections again.
- **Router rollout**: a pooled connection can stay on a draining pod for the 13 s `--drain-delay`
  and the drain after it, and the exit of the pod cuts the streams on it. The SDKs resume a cut
  output stream, except in Go `Process.Output` and Python `Process.output()`, which return the
  failure.
- **Failed connection**: a connection that cannot reconnect gets no calls while another connection
  is usable. It reconnects by itself, with a backoff of up to about 120 s.
- **Calls in flight**: all guest calls and open streams of a replica share the `N` connections. Each
  one holds an HTTP/2 stream, and Envoy allows 1,024 streams per connection by default, which
  Substrate `v1.1.0` does not change. Calls above the limit wait for a free stream. The pool rotates
  by call and does not count the open streams, thus long streams can fill one connection before the
  others. Set `N` well above the expected calls in flight divided by 1,024. The measurement below
  covers 64 execs at once only.
- **Certificates**: the 24 h `podidentity` client certificate and the `servicedns` CA reload at a
  handshake only (see [docs/security/threat-model.md](security/threat-model.md)).

`-reactive-wake` is off by default. On an `ate-env-api` with one replica, turn it on with
`ate-env manifest --reactive-wake` (or `ATE_ENV_REACTIVE_WAKE=true`) to skip the wake probe before
most calls to an environment cached as awake (`WriteFile` and `WriteProcessInput` still send it).
Keep it off when `--api-replicas` is above 1: each replica keeps its own 10 m `boundedAwakeCache` (see [docs/security/threat-model.md](security/threat-model.md) for the
`SignalProcess` and older-guest replay limits). With `-reactive-wake`, if an environment fails on a
cached fast-path call (`Unavailable`), `ate-env-api` evicts the cache entry and runs a bounded
read-only actor-state check before any wake probe. `CRASHED` fails at once with `FailedPrecondition`
(`ate-env-start-failure: crashed`), and `DELETING` or a deleted actor fails at once with `NotFound`.
Otherwise, idempotent calls and `StartProcess` (to a guest with `start-request-id`) wake and retry,
while `SignalProcess` and `StartProcess` to an older guest return `Unavailable` without replaying.
The retry of a `StreamProcessOutput` that broke before its first message (`WF-11`) stays inside the
same call: it does not run caller authentication or atespace authorization again, and
`ate_env.output_resumes` does not count that cut. If the control plane is slow or hangs, that state
check can add up to `--wake-state-read-cap` (default 5s, or `--wake-budget` when smaller) before a
fast-path `Unavailable` proceeds to wake or returns `Unavailable`.

Measured in-cluster on GKE (`env-rl` `9357884d`, Substrate `e25999d93`, 2x `n2-standard-4` worker
nodes, 1 `ate-env-api` replica, Go client with 4 connections, 8 warm actors, 64 `Env.Shell("true")`
execs per batch over 6 rounds plus 30 sequential execs, 0 failures; 16 concurrent actors exceeded
the 2-node cluster's worker capacity):

| `ate-env-api` setting | seq p50 | batch(64) exec p50 / p95 | batch(64) wall p50 / p95 | throughput |
| --- | ---: | ---: | ---: | ---: |
| `-router-pool-size=0 -reactive-wake=false` | 59.3 ms | 264.9 ms / 425.4 ms | 2249.4 ms / 2336.7 ms | 28.5 exec/s |
| `-router-pool-size=4 -reactive-wake=false` | 37.6 ms | 169.4 ms / 277.2 ms | 1540.0 ms / 1558.7 ms | 41.6 exec/s |
| `-router-pool-size=4 -reactive-wake=true` | 21.3 ms | 103.0 ms / 194.2 ms | 911.0 ms / 945.3 ms | 70.2 exec/s |

For raw `StreamProcessOutput` callers or
older SDKs that do not implement client-side resume, opt-in `-stream-output-resume` (or
`ATE_ENV_STREAM_OUTPUT_RESUME`, off by default; `ate-env manifest` does not render this flag)
reopens broken guest output streams mid-stream after the first forwarded message from
`request_offset + forwarded_bytes` with jittered backoff (up to 3 consecutive reopens that forward
no non-empty output or `exit`). Leave it off when using resuming SDKs or `Process.Attach`: each
reopen can wait up to `--wake-budget`, skips caller authentication and atespace authorization,
multiplies retry budgets with resuming SDKs, absorbs cuts so `ate_env.output_resumes` (`RS-31`,
`RS-32`) does not count them, and hides mid-stream cuts from `Process.Attach` (so `Attach` skips
dropping its cut `WriteProcessInput` stream per `AT-38`, skips resending `ResizeProcess` per
`AT-9`, and affects `AT-34`).

Two start failures also end the wait at once, because waiting cannot fix them, and mark the call's
trailing metadata with `ate-env-start-failure`, so a client can retry the work on a fresh
environment instead of scoring it:

| Failure | Status | `ate-env-start-failure` | When |
|---|---|---|---|
| The environment is `CRASHED` (during wake, fast-path check, or `CheckEnvironmentEgress` with hostnames) | `FailedPrecondition`, with the crash reason or router error | `crashed` | always |
| No worker has room to run the environment, or the environment is larger than every eligible worker | `ResourceExhausted` | `no-capacity` | only with `--wake-no-capacity-grace`, after the router has said so for that long |

`--wake-no-capacity-grace` defaults to 0: a full fleet keeps waiting for the whole `--wake-budget`,
since capacity can come back as nodes scale up or other environments stop. An environment that is
larger than every eligible worker waits the same way, until a larger worker comes or the budget
ends. The Python SDK turns
both into a retryable `SandboxStartError` whose `reason` is the trailer's value. Port-proxy requests
wait on the router unless `X-Env-Wake-Wait` asks the proxy to wait instead (see
[Reaching a service inside an environment](./port-proxy.md)).

`ate-env manifest --wake-no-capacity-grace` renders the server flag. Set it on a pool where a full
pool is a normal state, for example one actor per worker. `create` on a full pool still succeeds,
and without the grace the first guest call waits the whole budget. On a GKE run with 5 CPU workers
that each hold one actor, the first call to a 6th environment failed after 302 s by default and
after 5.5 s with `--wake-no-capacity-grace=5s` (#217). A longer grace rides out a short full period,
and a shorter one fails sooner. It must be shorter than `ate-env-api`'s `--wake-budget` (a server
flag, not an `ate-env manifest` flag) to have an effect.

On `SIGTERM`, `ate-env-api` lets its open requests end for up to 20 s before it exits. The
Deployment keeps the Kubernetes default `terminationGracePeriodSeconds` of 30 s. With a patch that
sets it below about 25 s, Kubernetes can kill the pod before the drain is over.

`ate-env-api` can export traces and serve Prometheus metrics; both are off by default:

- `--enable-tracing` exports OpenTelemetry traces over OTLP/gRPC, configured by
  `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_EXPORTER_OTLP_INSECURE`. The server continues the W3C
  `traceparent` / `tracestate` that a caller sends and passes it on to ateapi and the guests as is.
  `ate-env manifest --enable-tracing --otlp-endpoint <url> [--otlp-insecure]` sets these.
- `--metrics-listen-addr` (for example `:9090`) serves the families in
  [docs/metrics.md](./metrics.md) at `/metrics` on a listener of its own.
  `--metrics-environments-ttl` (default 1m) bounds how often a scrape lists the environments.
  `ate-env manifest --metrics-port <port>` sets the flag and exposes the port on the container and
  the Service, with `prometheus.io` scrape annotations; 0 (the default) leaves metrics off. The
  metrics listener has no authentication and no `Host` check: anyone who reaches it reads request
  counts, atespace names with environment counts, and the build version.

`ate-env-api` requires a bearer token from each caller: `ate-env manifest` mounts the Secret that
`--auth-token-secret` names (default `ate-env-api-token`, key `token`) and sets `-auth-token-file`.
The pod does not start until the Secret exists. Read the token back for clients with
`kubectl -n ate-env get secret ate-env-api-token -o jsonpath='{.data.token}' | base64 -d`. Callers
send a static token or a rotating token file (such as a projected ServiceAccount token for
`-oidc-config-file`) with `--auth-token-file` (default `SUBSTRATE_ENV_AUTH_TOKEN_FILE`),
`SUBSTRATE_ENV_AUTH_TOKEN` or `--auth-token` on the CLI (`--auth-token` shows the token in `ps`
output and the shell history), `ClientOptions.AuthToken` or `ClientOptions.AuthTokenFile` in the Go
SDK, `Client(..., auth_token=...)`, `Client(..., auth_token_file=...)`,
`FleetConfig(auth_token=...)`, `FleetConfig(auth_token_file=...)`, `SUBSTRATE_ENV_AUTH_TOKEN` or
`SUBSTRATE_ENV_AUTH_TOKEN_FILE` in the Python SDK, or `Authorization: Bearer <token>` on MCP HTTP
requests and port-proxy requests ([Reaching a service inside an environment](./port-proxy.md)).
Token files reload automatically when their stat changes; writers must replace the file atomically
rather than truncating in place. Explicit flags and arguments override both environment variables.
Passing a token alongside a token file, or setting both environment variables with no argument,
fails at construction. To rotate the static token, replace the Secret's value; `ate-env-api` reads
it again once the kubelet updates the mounted file, within about a minute. One token is valid at a
time: from that moment, callers that still send the old one get 401, thus update the clients
together with the Secret. `--insecure-no-auth` deploys `ate-env-api` without the token and passes it
`-insecure-no-auth`, in which case anyone who can reach its Service can create environments and run
commands in them.

`ate-env manifest --api-tls` picks where the serving certificate of `ate-env-api` comes from:

- `podcert` (the default) projects a `servicedns.podcert.ate.dev/identity` PodCertificate for
  `ate-env-api.<namespace>.svc` and passes it to `-tls-cert-file` and `-tls-key-file`. The kubelet
  rotates it in place. It needs `--api-router-tls`, the default: with `--api-router-tls=false`,
  pass `--api-tls=off` or `secret`. The certificate names only `ate-env-api.<namespace>.svc`: in the
  cluster, dial `https://ate-env-api.<namespace>.svc:7777`, or set the TLS server name to that name.
  `ate-env-api.<namespace>:7777` fails the name check. The hostname form
  (`--port-proxy-host-suffix`) needs `--api-tls=secret` with a certificate for `*.<domain>`, or a
  proxy in front.
- `secret` mounts the `kubernetes.io/tls` Secret that `--api-tls-secret` names, for example one that
  cert-manager writes, and passes `tls.crt` and `tls.key`. `ate-env-api` reloads them once the
  kubelet updates the files, within about a minute.
- `off` serves plaintext and passes `-insecure-plaintext`. The token travels in clear text.
  Plaintext clients (a bare `host:port` or `http://`) need it. Before v0.3.0, it was the default.

On a `-listen` address that is not loopback, `ate-env-api` exits before it listens unless it has
`-tls-cert-file` and `-tls-key-file`, or `-insecure-plaintext`, and an authenticator
(`-auth-token-file`, `-auth-tokens-file`, `-tls-client-ca-file` or `-oidc-config-file`), or
`-insecure-no-auth`. The error names the flags. v0.3.0 only logged a warning. A Deployment from the
`ate-env manifest` of v0.3.0 already passes the flags it needs. A Deployment from the
`ate-env manifest` of v0.2.1 has no TLS flag, and the v0.2.1 binary does not know the two flags.
Thus, in the same edit that changes only its image, add `-insecure-plaintext` to its `args`, and
also `-insecure-no-auth` if it was deployed with `--insecure-no-auth`. Or apply a fresh
`ate-env manifest` instead.

With `podcert` or `secret`, the readiness probe uses HTTPS. The clients dial TLS for an `https://`
endpoint, with the system roots, and plaintext for `http://` or a bare `host:port`. To trust
another CA, expect another server name or present a client certificate, use `--tls-ca-file`,
`--tls-server-name` and `--tls-client-cert` on the CLI (defaults `SUBSTRATE_ENV_TLS_CA_FILE`,
`SUBSTRATE_ENV_TLS_SERVER_NAME` and `SUBSTRATE_ENV_TLS_CLIENT_CERT`), `ClientOptions.TLSConfig` in
the Go SDK, the same three variables in the Python SDK, and `-tls-ca-file` and `-tls-server-name`
on `swebench-loader` and `bench prewarm`. A TLS option with a plaintext endpoint is an error. Explicit transport
credentials (Go `DialOptions`, Python `credentials`) still win.

For the port-forward dev loop with `podcert`, write the servicedns trust bundle to `ca.pem` and name
the Service in the TLS handshake, as the [quickstart](../README.md#get-started) does:

```bash
kubectl get clustertrustbundles -l podcert.ate.dev/canarying=live \
  --field-selector spec.signerName=servicedns.podcert.ate.dev/identity \
  -o jsonpath='{range .items[*]}{.spec.trustBundle}{end}' > ca.pem
kubectl port-forward -n ate-env svc/ate-env-api 7777:7777 &
ate-env server-info --api https://127.0.0.1:7777 \
  --tls-server-name ate-env-api.ate-env.svc --tls-ca-file ca.pem
```

```python
import os

from ate_env_rl import Client

os.environ["SUBSTRATE_ENV_TLS_CA_FILE"] = "ca.pem"
os.environ["SUBSTRATE_ENV_TLS_SERVER_NAME"] = "ate-env-api.ate-env.svc"
client = Client("https://127.0.0.1:7777")
```

Past the cluster boundary, for example through an internal LoadBalancer, serve a certificate for
that name with `--api-tls=secret` and add the name to `--api-allowed-hosts`, or put TLS termination
or a mesh with mTLS in front of `ate-env-api`.

### Server setup for fleet labeling and reaping

To enable `FleetConfig(label_environments=True)`, cross-process `reap_by_label` / `reap_orphans` /
`verify_by_label`, and `ate-env-fleet`, deploy `ate-env-api` with the ConfigMap metadata store and
allow-list the atespace(s) that launchers list:

```bash
ate-env manifest \
  --api-image                 <registry>/ate-env-api@sha256:<digest> \
  --worker-image              <registry>/ateworker-gvisor@sha256:<digest> \
  --environment-metadata \
  --list-environments-atespaces=ate-env \
  --network-policy \
  --network-policy-kube-api   <kube-api-ip>:<port> | kubectl apply -f -
```

With `--network-policy`, `--network-policy-kube-api` is required so `ate-env-api` can reach the
Kubernetes API for the ConfigMap store. Omit it otherwise. `ate-env manifest` defaults to
`--api-tls=podcert`, so verify the deployment over TLS using the `ca.pem` trust bundle from the
port-forward section above (or pass `--api-tls=off` to `ate-env manifest` for plaintext
`host:port`):

```bash
# Over port-forward; inside the cluster use https://ate-env-api.ate-env.svc:7777
# and omit SUBSTRATE_ENV_TLS_SERVER_NAME.
export ATE_ENV_API_TARGET=https://127.0.0.1:7777
export SUBSTRATE_ENV_TLS_CA_FILE=ca.pem
export SUBSTRATE_ENV_TLS_SERVER_NAME=ate-env-api.ate-env.svc
export SUBSTRATE_ENV_AUTH_TOKEN=<bearer-token>
ate-env-fleet check --atespace ate-env
```

## 2. Register the ActorTemplate in Substrate

Substrate manages ActorTemplates directly in its control plane rather than Kubernetes CRDs, and the
templates live in the `ate-env` atespace that step 1 creates. Use `ate-env manifest template` to
generate the Substrate ActorTemplate manifest:

```bash
# --guest-image is the ate-env-guest image that `make images` printed.
ate-env manifest template \
  --guest-image    <registry>/ate-env-guest@sha256:<digest> | kubectl-ate create actor-template -f -
```

The template's snapshots go to the cluster's snapshot location. `--snapshots-bucket <url>` gives
the template a location of its own instead; that is Substrate's `PerTemplateSnapshotLocation`
preview feature, so ate-api-server needs the gate on and the template must be created with
`kubectl-ate --preview` (ate-env-api opts in the same way for the templates it derives from such a
base). A Substrate since
[`d86746d8`](https://github.com/agent-substrate/substrate/commit/d86746d8) rejects the field
otherwise.

Each actor gets 1 CPU and 2 GiB unless you pass `--cpu` and `--memory` (Kubernetes quantities such
as `500m` or `8Gi`, with CPU at most `999.999` as Substrate requires). Substrate requires both
limits and books them against worker capacity, and templates derived per rootfs image inherit them.
For high-density RL rollouts that spend most of each step waiting on policy inference, pass smaller
limits such as `--cpu 500m --memory 1Gi` or `--cpu 250m --memory 512Mi`. Pass `--cpu 2 --memory 4Gi`
(or higher) for multi-core test suites or heavier runtime sidecars.

That template's container is the guest image itself. To run another image unmodified, name
it with `--rootfs-image`: the guest is then mounted into it as a read-only OCI image volume (`guest`)
at `/ate` and started from there, so the rootfs image is never rebuilt (a hand-written base must
either leave the `guest` volume name and `/ate` free, or mount a single digest-pinned `guest` image
volume once alone at `/ate` with the command starting the guest there; otherwise derivation fails
with `InvalidArgument`).

```bash
ate-env manifest template --template py312 \
  --rootfs-image   docker.io/library/python@sha256:<digest> \
  --guest-image    <registry>/ate-env-guest@sha256:<digest> | kubectl-ate create actor-template -f -
```

A second runtime rides along the same way: `--layer` mounts its image read-only next to the
guest, `--sidecar` has the guest start and supervise a process from it, and `--sidecar-readyz`
holds the actor's readiness until that process answers. With `--sidecar-readyz`, Substrate's
wakeup probe waits up to 120 s instead of its default 30 s, because a runtime that boots in 20 s
alone takes longer when many environments start on one node; `--wakeup-timeout` sets another
value. Keep `ate-env-api --wake-budget` longer than the image pull plus this timeout (see step 1).
Templates registered before this flag keep 30 s (see the upgrade notes above). Here a static
busybox stands in for a runtime daemon and serves HTTP on port 44772 inside the environment:

```bash
ate-env manifest template --template layered \
  --rootfs-image   docker.io/library/python@sha256:<digest> \
  --guest-image    <registry>/ate-env-guest@sha256:<digest> \
  --layer          web=docker.io/library/busybox@sha256:<digest of the 1.37-musl tag>=/opt/web \
  --sidecar        '/opt/web/bin/busybox httpd -f -p 44772 -h /' \
  --sidecar-readyz http://127.0.0.1:44772/etc/hostname | kubectl-ate create actor-template -f -
```

A runtime's settings are `--env NAME=VALUE` flags, which the sidecars and each command in the
environment see. A secret that only the runtime needs, such as its API key, goes in
`--sidecar-env NAME=VALUE`: the container carries it as `ATE_SIDECAR_ENV_NAME`, and the guest
removes it from its own environment before it starts anything and gives `NAME` to the sidecars
only, not to the commands that ate-env-api starts or their children. A command in the environment
can still read it from the sidecar's `/proc/<pid>/environ`: the guest, the sidecars and the
commands run as one user, the image's `USER` at the Substrate pin (root on a Substrate from before
`5d226a50`). Each viewer of the atespace reads it in the template; see
[docs/security/threat-model.md](./security/threat-model.md). `--sidecar-env` needs a guest image
with its support: the template also carries the guest flag `-sidecar-env-required`, thus an older
guest exits at start instead of running the sidecars without the values.

A runtime that needs a Linux capability, such as a daemon that starts processes as another user
(`SETUID`, `SETGID`), gets it with `--add-capability NAME`. The capabilities are effective only for a
container that runs as root. `ate-env manifest template --help` lists the default set and the
accepted names; [docs/security/threat-model.md](./security/threat-model.md) has the limits.

A template keeps the memory of an environment across a suspend: its processes continue on the next
call. For a workload that cannot take a memory checkpoint, `--snapshot-fidelity rootfs` keeps the
root filesystem only, and the environment boots again on the first call after a suspend (#216
reports a process that holds a GPU device as such a workload; no GPU pool was tested).
`--golden-snapshot disabled` turns off the golden snapshot of the template, and each new environment
then boots from the image. What an environment has after `ate-env suspend` and the next call, on GKE
with gVisor (#216):

| | `memory` (the default) | `rootfs` |
|---|---|---|
| A file on the root filesystem (`/`, `/root`) | kept | kept |
| A file in a tmpfs (`/tmp`) | kept | lost |
| A background process | kept | gone |
| `/proc/uptime` | continues | starts again |
| `ate-env get` | same environment, `running` | same environment, `running` |

The result is the same with the golden snapshot enabled and disabled. With `rootfs`:

- `ate-env get` does not show that the environment booted again: the status and the actor uid are
  the same.
- `ate-env fork <id>` (and `ate-env snapshot create`) suspends its source, so the source boots again
  too, and each copy starts with the files of the root filesystem and no process.
  `ate-env fork --from-snapshot` reads the saved snapshot without suspending a source environment.
- The liveness check of the clients reads the boot as a lost sandbox. `ate-env-guest` picks a new
  guest boot ID each time it starts, and `Env.is_alive()` (Python) and `Env.IsAlive` (Go) answer
  false when the guest boot ID differs from the first one that the `Env` object recorded (`AE-29` in
  [docs/plans/ate-env-api/acceptance-criteria.md](./plans/ate-env-api/acceptance-criteria.md)). An
  `Env` that probed the environment while it ran answers true while the environment is suspended,
  and false on each probe while it runs after the wake. The `Env` does not keep the mismatch: after
  the next suspend the probe returns no guest boot ID, and the answer is true again. While the
  environment runs, `lost_sandbox_error` returns a `SandboxLostError` with the reason `restarted`,
  and the Python fleet, which uses the same check, deletes the sandbox on recycle instead of pooling
  it. Do not use these calls to decide if a `rootfs` environment is usable after a suspend. A new
  `Env` object for the same ID records the new guest boot ID. A guest image from before the guest
  boot ID sends none, and the check does not see the boot. This comes from the client code and its
  unit tests, not from a cluster run.
- `--mode local` suspends were not tested.

A template that `ate-env-api` derives for a `--rootfs-image` gets both settings from its base when
it is created. One that exists keeps its own: to change it, delete the base and its derived
templates (`<base>-<12 hex digits>`), then register the base again. Substrate's third fidelity,
`volumes`, is refused: the template has no durable volume, and a suspend of such an environment
fails and leaves it `crashed`.

To cap derived templates in each atespace, pass `--derived-templates-per-atespace=N` to
`ate-env-api` (or `ate-env manifest --api-derived-templates-per-atespace=N`). The default `0` sets
no limit and renders no flag; negative values fail at startup or manifest rendering. With a
positive `N`, `CreateEnvironment`, `EnsureImageTemplate`, and `WarmImage` refuse to create a new
derived template when the atespace already holds `N` or more derived templates without
`delete_time`. The refusal returns `ResourceExhausted` with no `ate-env-start-failure` trailer,
logs the refusal, and increments `ate_env_api_template_quota_refused_total{atespace}`. Existing
templates and failed-template recreates still succeed, and lowering `N` deletes nothing. Each
replica caches the `ListActorTemplates` count for 10 s per atespace and raises it for each new
derived template it creates, so the cap is soft across concurrent creates and replicas. The
existing atespace `editor` role already permits `ListActorTemplates` on that atespace. To reclaim
unused templates, enable `--template-gc-idle` (below) or delete them with
`kubectl-ate delete actor-template`. In the Python fleet, `SubstrateBackendDriver` stops on the
first unmarked `RESOURCE_EXHAUSTED` create failure, keeps the server message, and raises
`SandboxStartError` with `retryable=False` (and stops starting queued creates in that `warm_pool`
call).

To delete unused derived templates automatically, pass `--template-gc-idle=D` (default `0`, off; at
least `1h`) with `--environment-store=configmaps`, or render the manifest with
`ate-env manifest --environment-metadata --api-template-gc-idle=D`. Each replica sweeps at startup
and then every 5 minutes with ±10% jitter (4 min 30 s to 5 min 30 s), deleting derived templates
(with their golden actors and golden tags) whose effective last use is older than `D` when no
non-golden actor in the template's atespace (in any state), no non-golden tag in any atespace, and
no same-atespace template named `<name>-<12 lowercase hex>` references them.
`--template-gc-failed-idle=F` (`--api-template-gc-failed-idle`, default `1h`, at least `20m`) sets
the threshold for templates whose golden snapshot failed or is still baking (also requiring
`create_time` older than `F`; templates with `GOLDEN_SNAPSHOT_MODE_DISABLED` use `D`).
`--template-gc-dry-run` (`--api-template-gc-dry-run`, default `false`) logs and counts each
would-be delete with `dry_run="true"`, clears its marks, and deletes no template and no record.
When `--template-gc-idle=0`, `ate-env-api` ignores `--template-gc-failed-idle` and
`--template-gc-dry-run` so you can flip the sweep off during a rollout; `ate-env manifest` refuses
`--api-template-gc-failed-idle` or `--api-template-gc-dry-run` when `--api-template-gc-idle` is
unset or `0`. A sweep delete does not flush the 10 s `--derived-templates-per-atespace` cache, so
the quota count drops once that cache expires.

- **Permissions:** The Kubernetes Role from `--environment-metadata` stays unchanged (`list`,
  `watch`, `create`, `update`, and `delete` on ConfigMaps). The `ate-env-api` Substrate token needs
  global `ListActorTemplates` and `ListTags` permissions (global `viewer`, via
  `ate-env manifest access-policy --global`, which also grants `viewer` across every atespace) and
  `DeleteActorTemplate` in each swept atespace (atespace `editor`, via
  `ate-env manifest access-policy`). `ListActors` per atespace is covered by either role. The sweep
  visits every atespace returned by global `ListActorTemplates`, so an atespace without `editor`
  still gets `ate-env-tmpl.*` records and logs repeated `PermissionDenied` errors on delete.
  Without a required permission, the sweep fails closed and increments
  `ate_env_api_template_gc_sweep_failed_total{step="permission"}`.
- **Rollout and dry run:** Turning the sweep on (or back on after more than 15 minutes without a
  heartbeat) sets `enabled_since` in the `ate-env-template-gc` ConfigMap, giving every template a
  full idle period before deletion. Turning the sweep off stops deletes and leaves the records in
  place. Run with `--template-gc-dry-run` for at least one idle period first. Run the same sweep
  flags on all replicas, and enable the sweep after the rollout completes, because a replica without
  the flags does not write `last_used`. When lowering `D` or `F`, turn the sweep off or enable
  `--template-gc-dry-run` for the duration of the rollout (and keep dry-run on for at least the old
  write interval `G` to avoid rebaking templates whose write an old replica skipped).
- **Choosing `D`:** Deleting a golden snapshot forces a fresh bake on the next use. Set `D` longer
  than the longest gap between two uses of one image in a run and longer than the gap between a
  prewarm (`bench prewarm`, the pre-flight warmer, `ate-env`, Harbor) and its run.
- **Clock sync:** Keep node clocks synchronized within 30 s across replicas (for example via NTP).
  This requirement applies whenever `--environment-store=configmaps` is enabled (even with
  `--template-gc-idle=0`), because cross-replica `AE-5` recreate guards use a 90 s lease with a 60 s
  local deadline and a 30 s skew margin. The server does not detect clock skew above 30 s.
- **Rolling upgrades (`AE-5`):** During a rolling upgrade from an `ate-env-api` version predating
  `AE-5` cross-replica guards, older replicas do not read or write `ate-env-recreate.*`; full
  cross-replica protection takes effect once all replicas run the guard.
- **Kubernetes API rate limit:** Template store reads/writes and `AE-5` cross-replica recreate
  guards (even with `--template-gc-idle=0` whenever `--environment-store=configmaps` is enabled,
  coalesced per replica per pending/failed derived template) share `--environment-store-qps`
  (default `50`) and `--environment-store-burst` (default `100`) with environment TTL renewals and
  snapshot metadata records (`ate-snap.<atespace>.<id>`).
  With `T = min(D, F)` and `G = min(T / 10, 1h)`, 5,000 active templates add up to 14 writes/s per
  replica at the default `F = 1h` (`G = 6m`), 42 writes/s at `F = 20m` (`G = 2m`), or 1.4 writes/s
  at `D = F = 24h` (`G = 1h`). Mark renewals cap at 25 concurrent marks per batch (at most 0.83
  writes/s mean per replica, sent as a burst of up to 25 concurrent writes every 30 s). Each 30 s
  snapshot sweep also sends one single-name `List` read and one `Update` per expired active
  snapshot, plus one single-name `List` read per unborrowed, stale, or refused due
  snapshot (plus one `Delete` or `Update`; borrowed due snapshots send no Kubernetes read), and
  `DeleteSnapshot(force=true)` sends one `List` read (plus one `Delete` when a matching record
  exists). Size `--environment-store-qps` and `--api-replicas` for the combined TTL, template-GC,
  `AE-5` guard, and snapshot read and write load.
- **Direct Substrate callers:** `bench`'s direct mode and other clients that create actors outside
  `ate-env-api` do not write `last_used`. The sweep also checks `ListActors` only in each
  template's own atespace, so a direct Substrate actor in another atespace referencing the template
  is not seen. Do not enable the sweep on a cluster where direct callers use swept atespaces.
- **Refused deletes (`gc=failed`):** After 5 counted `FailedPrecondition` or 60 s
  `DeleteActorTemplate` timeout failures (counting failures less than 15 s apart once on the clock of
  the replica that records each failure, so with replica clocks up to 30 s apart two close failures
  can count twice and failures up to 45 s apart can count once), the sweep
  marks the record `gc=failed`, stops retrying, logs once, and increments
  `ate_env_api_template_gc_delete_failed_total{atespace}`. Uses of that template return
  `FailedPrecondition` until you remove the template (`kubectl-ate delete actor-template`) or its
  record (`kubectl -n <namespace> delete configmap ate-env-tmpl.<atespace>.<template>`).

With `--environment-store=configmaps` (`ate-env manifest --environment-metadata`), `ate-env-api`
also advertises `snapshot_policy` and enables snapshot labels, snapshot deadlines (TTL), deferred
snapshot deletion, and automatic cleanup of ephemeral `fork-*` tags using
`ate-snap.<atespace>.<id>` ConfigMaps labeled `ate-env.dev/snapshot-atespace`,
`ate-env.dev/snapshot-state` (`active`, `deleting`, or `failed`), and (when a deadline is set)
`ate-env.dev/snapshot-deadline` (`true` or `failed`), with no change to the Kubernetes
Role. `DeleteSnapshot(force=false)`, expired snapshot deadlines, and completed `ForkEnvironment`
calls from `id` without `snapshot_id` mark the tag `deleting`, and each replica's 30 s sweep deletes
the tag after a 60 s grace window (`DefaultSnapshotDeleteGrace`) once zero actors in the atespace
borrow it. Pre-upgrade or store-off `fork-*` tags without a ConfigMap stay untouched; list them with
`ListSnapshots(include_internal=true)` and remove them with `DeleteSnapshot`. After 5 counted
refusals (at least 15 s apart), the sweep labels the record `ate-env.dev/snapshot-state=failed` (and
`ate-env.dev/snapshot-deadline=failed` when `expire_time` is set), logs once, and increments
`ate_env_api_snapshot_delete_failed_total{atespace}`. Find stuck records with
`kubectl -n <namespace> get configmaps -l ate-env.dev/snapshot-state=failed`, then retry with
`DeleteSnapshot` (once the tag is deletable) or delete the ConfigMap.

To cap non-golden snapshots in each atespace, pass `-max-snapshots-per-atespace=N` to `ate-env-api`
(or `ate-env manifest --max-snapshots-per-atespace=N`). The default `0` sets no limit, and the flag
works with or without `--environment-metadata`. It counts all non-golden tags (user, `fork-*`,
pending, deleting, and non-`TAG_SCOPE_ATESPACE`) via `ListTags` before suspending or tagging and
returns `ResourceExhausted` at or above `N`. `ForkEnvironment` with `source_snapshot` is not
blocked. The cap is soft across concurrent requests and replicas, and with the store off uncollected
`fork-*` tags count until deleted manually.

Layers must be self-contained: the `1.37-musl` busybox is static, while the glibc build fails
on images with an older libc. The runnable version is
[`examples/runtime-layers/demo.sh`](../examples/runtime-layers/demo.sh).

See [docs/rootfs-images/README.md](./rootfs-images/README.md) for the full guide, including
creating environments from an image on demand, [docs/rootfs-images/RUNTIMES.md](./rootfs-images/RUNTIMES.md)
for injecting a second runtime as a layer, and [docs/rootfs-images/DESIGN.md](./rootfs-images/DESIGN.md)
for the design.

Then create and use an environment:

```bash
# Port-forward the ate-env-api service and load the caller token.
kubectl port-forward -n ate-env svc/ate-env-api 7777:7777 &
export SUBSTRATE_ENV_AUTH_TOKEN="$(kubectl -n ate-env get secret ate-env-api-token -o jsonpath='{.data.token}' | base64 -d)"

# Create an environment.
ate-env create dev1

# Or run any digest-pinned image unmodified. ate-env-api derives a template
# from default-template on first use (guest mounted in as an image volume)
# and reuses it for later environments on an image with the same digest.
ate-env create py1 --rootfs-image docker.io/library/python@sha256:<digest>

# Or from the layered template above: the second runtime answers inside the
# environment, and any other image on that base inherits it.
ate-env create web1 --template layered
ate-env web1 shell '/opt/web/bin/busybox wget -qO- http://127.0.0.1:44772/etc/os-release'
ate-env create node1 --template layered --rootfs-image docker.io/library/node@sha256:<digest>

# Or keep the environment on the worker pools that carry a label (for example
# the pools that already hold the image); ANDed with the template's selector.
ate-env create t1 --rootfs-image docker.io/library/python@sha256:<digest> --worker-selector ate-env/domain=d0
ate-env get t1    # template, status, crash reason when crashed, node, selector

# Execute a shell command inside the environment.
ate-env dev1 shell 'echo hello > /note.txt'

# Feed stdin to a command and bound its run time.
echo 'shout' | ate-env dev1 shell --stdin --timeout 30s 'tr a-z A-Z'

# Read and write files.
ate-env dev1 read /note.txt
echo "world" | ate-env dev1 write /note.txt

# Suspend (snapshot) and delete.
ate-env suspend dev1
ate-env delete dev1
```

Alternatively, interact with the environment over MCP. The `curl` examples in this README reach the
port-forward over TLS with the quickstart's `ca.pem`, and `--resolve` sends the Service's name. With
`--api-tls=off`, use `localhost:7777` instead:

```bash
curl --cacert ca.pem --resolve ate-env-api.ate-env.svc:7777:127.0.0.1 \
     -X POST https://ate-env-api.ate-env.svc:7777/v1alpha/envs/dev1/mcp \
     -H "Authorization: Bearer $SUBSTRATE_ENV_AUTH_TOKEN" \
     -H "Content-Type: application/json" \
     -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"shell","arguments":{"command":"echo hi"}}}'
```

## 3. Optional: the fleet inventory reporter

`ate-env-reporter` writes the cluster's inventory snapshot (atespaces, templates, tags, workers,
actors, WorkerPools and `ate-env-api` Deployments) every 5 s to
`gs://<bucket>/v1/inventory/<project>/<cluster>/latest.json`, and keeps one copy per hour under
`v1/snapshots/`. One reporter runs per cluster. It reads the control plane and the Kubernetes API
and writes to neither. No image is published yet: build one with
`KO_DOCKER_REPO=<repo> ko build --bare ./cmd/ate-env-reporter`.

```bash
ate-env manifest reporter --image <image> --bucket <bucket> \
  --gcp-service-account ate-env-reporter@<project>.iam.gserviceaccount.com | kubectl apply -f -
```

The Google service account needs `roles/storage.objectUser` on the bucket, because each write
replaces `latest.json`, and the Workload Identity binding for the Kubernetes ServiceAccount
`ate-env-reporter/ate-env-reporter`. On GKE the project, the cluster and the location come from the
metadata server; elsewhere pass `--project` and `--cluster`. `--out-dir <path>` writes under an
emptyDir instead of a bucket. `--metrics-port <port>` serves the tick durations
(`ate_env_reporter_poll_duration_seconds`) and `--pod-monitoring` scrapes them with Managed
Prometheus; `--enable-tracing` with `--otlp-endpoint` exports a span per tick. The Deployment
mounts the servicedns trust bundle and passes `-ateapi-ca-file`, so the reporter verifies the
control plane's certificate for `api.ate-system.svc`.

The reporter lists the actors and workers of all atespaces, which takes the global `viewer` role.
`ate-env manifest reporter --access-policy` prints that binding. The global policy is one object for
the whole control plane, so first read it with `kubectl ate get access-policy --global -o yaml`:

- It prints a policy: add the member to the `viewer` binding in that output (keep `metadata.uid` and
  `metadata.version`) and apply it with `kubectl ate update access-policy --global -f <file>`.
- It prints nothing (a fresh Substrate install has no global policy, and `update` fails without
  the `uid` and `version` of one): create the policy once with
  `ate-env manifest reporter --access-policy | kubectl ate create access-policy --global -f -`.

The Deployment turns ready when the first snapshot is written.

## 4. Optional: the fleet telemetry collector

`ate-env manifest collector` prints one OpenTelemetry collector per cluster, which sends the traces
of `ate-env-api`, the trainers and the reporter to Cloud Trace and as files under `v1/traces/` in a
bucket. `--pod-monitoring` adds a Managed Prometheus `PodMonitoring` that scrapes `ate-env-api`
every 5 s; `ate-env manifest reporter --pod-monitoring` does the same for the reporter.
See [docs/observability.md](./observability.md#the-fleet-collector) for the roles the Google
service account needs and the APIs to enable.

```bash
ate-env manifest collector --bucket <bucket> --project <project> \
  --gcp-service-account ate-env-collector@<central-project>.iam.gserviceaccount.com | kubectl apply -f -
ate-env manifest --enable-tracing --otlp-endpoint http://ate-env-collector.ate-env-collector:4317 \
  --otlp-insecure --metrics-port 9090 --pod-monitoring ... | kubectl apply -f -
```

## 5. Optional: the fleet site

`ate-env-fleet-site` is one read-only website for every cluster, on Cloud Run behind
Identity-Aware Proxy. It reads the reporters' snapshots from the bucket and the actor events from
BigQuery; [the plan's quickstart](./plans/sandbox-fleet-site/quickstart.md) has the deployment.
To look at the snapshots of a reporter run with `--out-dir` on your machine:

```bash
go run ./cmd/ate-env-fleet-site -dir /tmp/snap -insecure-no-iap -listen 127.0.0.1:8080
```

## 6. Optional: placement-domain WorkerPools

Substrate's `WorkerPoolSyncer` copies only `WorkerPool` `metadata.labels` onto `Worker.labels` and
ignores node identity, so addressing individual nodes or small node groups through
`CreateEnvironmentRequest.worker_selector` (`ate-env create --worker-selector`,
`swebench-loader run -placement`, `FleetConfig.placement`) requires one `WorkerPool` per placement
domain as a client-side workaround:

1. Label each worker node with its domain (one node per domain avoids multi-node probe amplification
   during `WarmImage`). Set N at or below the number of labeled nodes, because a domain pool whose
   `ate-env/domain=d<i>` label is on no node leaves its worker pods `Pending`. Re-apply the label if
   GKE replaces a node, because the replacement VM starts without it:

   ```bash
   kubectl label node <node> ate-env/domain=d0 --overwrite
   ```

2. Render N domain `WorkerPool` objects with `ate-env manifest --domains N` (or add pools across
   heterogeneous node pools with `ate-env manifest workerpool` and `--domain-offset`). Each pool
   keeps `ate-env/workerpool=<workerpool>` in `metadata.labels` so one base `ActorTemplate` selects
   every domain and bakes one shared golden snapshot per image, while setting `ate-env/domain=d<i>`
   in `metadata.labels` and `spec.template.nodeSelector`:

   ```bash
   ate-env manifest \
     --api-image    <registry>/ate-env-api@sha256:<digest> \
     --worker-image <registry>/ateworker-gvisor@sha256:<digest> \
     --domains 32 \
     --replicas 16 | kubectl apply -f -
   ```

   For heterogeneous node pools sharing one base template:

   ```bash
   ate-env manifest workerpool --workerpool default-template-workerpool \
     --worker-image <registry>/ateworker-gvisor@sha256:<digest> \
     --domains 51 --replicas 32 --node-selector cloud.google.com/gke-nodepool=big-workers | kubectl apply -f -
   ate-env manifest workerpool --workerpool default-template-workerpool \
     --worker-image <registry>/ateworker-gvisor@sha256:<digest> \
     --domains 300 --domain-offset 51 --replicas 8 --node-selector cloud.google.com/gke-nodepool=fast-workers | kubectl apply -f -
   ```

   Give each `ate-env manifest workerpool` tier a disjoint `d<offset>..d<offset+N-1>` range
   (`offset + N <= 10000`). Overlapping ranges emit the same `<workerpool>-d<i>` names, so a second
   `kubectl apply` replaces the overlapping pools.

3. If an earlier install created the single shared `WorkerPool` `<workerpool>`, delete it with
   `kubectl delete workerpool <workerpool> -n <namespace>` (or pass a new `--workerpool` name and
   register the base template on it). `kubectl apply` of `--domains N` leaves the old `<workerpool>`
   object in place, and `ListPlacementDomains` then sees `<workerpool>` as an extra multi-node
   domain whose selector also matches the domain pools' workers.

4. Grant `ate-env-api` the global `viewer` role (`ate-env manifest access-policy --global`, merged
   into the global policy as shown in section 3 above) so `ListPlacementDomains` and `WarmImage` can
   read worker node counts, then list the domains with `ate-env placement-domains`. Note that
   `bench spinup` and `bench spindown` patch one `WorkerPool` by name (`default-template-workerpool`
   by default), which does not exist when `--domains` names the pools `<workerpool>-d0` through
   `<workerpool>-d<N-1>`.

## 7. Optional: a NetworkPolicy for ate-env-api

`ate-env manifest --network-policy` adds one NetworkPolicy, `ate-env-api`, that selects the API pods
and admits only the flows that the other flags turn on:

- Ingress: TCP on `--api-port` from any source, and on `--metrics-port` from any source when it is
  set. `--network-policy-ingress-namespaces a,b` narrows the API port to pods in namespaces `a` and
  `b` that do not carry `ate.dev/worker-pool`, so the worker pods of the API's own namespace stay
  out. A Gateway, Ingress or LoadBalancer in front of the API (for example for
  `--port-proxy-host-suffix`) reaches the pod from outside the cluster and needs the default.
  Kubelet probes and `kubectl port-forward` come from the node, which policies do not filter.
- Egress: TCP 443 to `ate-api-server` and the router's named ports `https` and `connect-tls` in
  `ate-system`, and UDP and TCP 53 to any destination for DNS. With `--environment-metadata` or a
  cluster-issuer provider in `--api-oidc-config-file`, each `--network-policy-kube-api` address
  (required) adds the Kubernetes API endpoints. With an external provider in
  `--api-oidc-config-file`, each `--network-policy-oidc-issuer` address (required) adds the OIDC
  issuer and `jwks_uri` endpoints. With `--enable-tracing`, the port of `--otlp-endpoint` opens to
  any destination, so the endpoint must name a port, and an endpoint on 443 opens 443 everywhere. A
  policy matches the pod port after Service DNAT, so the collector's Service port must equal its pod
  port.

```bash
# The Kubernetes API endpoints: 443 on GKE, 6443 on Kind.
kubectl get endpointslice kubernetes -n default
ate-env manifest --network-policy --network-policy-ingress-namespaces trainers \
  --environment-metadata --network-policy-kube-api 10.0.0.2:443 ... | kubectl apply -f -
# Then create and delete one environment: a pod that already serves stays
# Ready under a wrong egress rule, because /healthz does not call ateapi.
ate-env create np-check && ate-env delete np-check
```

`ate-env-api` serves TLS unless `--api-tls=off`: pass `--api https://...` with `--tls-ca-file` and
`--tls-server-name` (or set `SUBSTRATE_ENV_TLS_CA_FILE` and `SUBSTRATE_ENV_TLS_SERVER_NAME`, as the
[quickstart](../README.md#get-started) does), or run that create-and-delete check with the Go or Python client.

The command fails with `--api-router-tls=false`, whose plaintext router ports only the test fakes
serve. The policy takes effect only where the network plugin enforces NetworkPolicy (for example GKE
Dataplane V2, Calico, or kindnet in Kind v0.24 and later); elsewhere the API server accepts it and
it blocks nothing. The command prints a note to stderr that says so. A mesh sidecar or a server flag
that points `-ateapi` or `-atenet` elsewhere needs egress that this policy does not name: add a
second policy, since policies are additive. A change of the Kubernetes API endpoints (a control
plane IP change) breaks the environment store and cluster-issuer OIDC discovery and key refresh
until you render the policy again. Deleting the policy restores all traffic, and `kubectl apply` of
a manifest without `--network-policy` leaves it in place:

```bash
kubectl -n ate-env delete networkpolicy ate-env-api
```

## 8. Optional: a default egress policy

Substrate denies all egress from an environment that has no egress policy. A caller can pass
`egress_policy` on create. However, some callers send none: a fleet task with neither
`Task.egress_policy` nor `FleetConfig.egress_policy`, the warm pools for those tasks, and an
integration that sets none. A default egress policy on `ate-env-api` gives every environment created
without `egress_policy` the same rules, with no client change.

1. Write the policy as the protobuf JSON of one `EgressPolicy`. This example lets `pip` reach PyPI:

   ```json
   {
     "rules": [
       {
         "tls_passthrough": {
           "hostnames": ["pypi.org", "files.pythonhosted.org"],
           "ports": { "numbers": [443] }
         }
       }
     ]
   }
   ```

2. Deploy `ate-env-api` with the file. Pass the flag next to the other flags of your deployment:

   ```bash
   ate-env manifest --default-egress-policy-file policy.json ... | kubectl apply -f -
   ```

   The manifest carries the file in the ConfigMap `ate-env-api-default-egress-policy` and mounts it
   into `ate-env-api`. The command fails, and prints no manifest, for a file that `ate-env-api`
   would refuse and for one larger than a ConfigMap holds (1 MiB). A file larger than about 256 KiB
   needs `kubectl apply --server-side`, because client-side apply copies the ConfigMap into an
   annotation limited to 256 KiB.

   Each later run of `ate-env manifest` must include the flag. Without it, the manifest sets no
   default, and environments created after it is applied get none.

3. Check that the server has the default. `ate-env server-info` then lists the feature
   `default_egress_policy`. Unless `--api-tls=off`, pass `--api https://...`
   with `--tls-ca-file` and `--tls-server-name` (or set `SUBSTRATE_ENV_TLS_CA_FILE` and
   `SUBSTRATE_ENV_TLS_SERVER_NAME`), or check it with the Go (`ServerInfo`) or Python
   (`server_info`) client.

To change the default, edit the file and run the command of step 2 of this section again. The pod
template carries a hash of the file, so the Deployment restarts and reads the new default.

A changed default applies to new environments only:

- An environment keeps the policy written at its create. In order to move one to the new rules, send
  them with `SetEnvironmentEgressPolicy`.
- Warm-pool environments for tasks with neither `Task.egress_policy` nor `FleetConfig.egress_policy`
  keep the old default. Drain or recreate those warm pools after a change.
- During the rollout, replicas with the old and the new default serve together, and a create gets
  the default of the replica that serves it.

Limits:

- One default applies to every atespace. A request's `egress_policy` replaces it for one
  environment. The default is not a maximum: a caller can set a policy that allows more hosts, or
  one with no rules, which denies all egress.
- `WarmImage` probes do not get the default. A `ForkEnvironment` copy from `id` gets the rules of
  its source. A `ForkEnvironment` copy from `source_snapshot` gets the default when it has rules, or
  no policy otherwise.
- The code in an environment can send data to each host the default allows. Name the hosts tasks
  install from, and avoid `*`. See [docs/security/threat-model.md](./security/threat-model.md).

A deployment made without `ate-env manifest` mounts the file itself and sets
`ate-env-api --default-egress-policy-file`.

## 9. Optional: a per-caller authorization policy

Without an authorization policy, every caller may act in every atespace (within
`--list-environments-atespaces` and `--port-proxy-atespaces`). With
`ate-env manifest --api-authz-policy-file`, `ate-env-api` denies by default and checks each caller's
principal against a YAML or JSON policy file across gRPC, MCP, and the port proxy.

1. Write the policy file. Each binding lists `members` and `atespaces`. A member is `token:static`,
   `anonymous`, `mtls:<SPIFFE ID>`, or `oidc:<provider>:<sub>`. To match a prefix, an `mtls:` member
   may end in `/*` after its trust domain or a path segment, and an `oidc:` member in `*` after
   `<provider>:` or a `:` or `/` of the subject. A member that matches no principal, such as
   `mtls:spiffe://*`, is an error. An atespace is a DNS label, or `*` for every atespace. Field
   names are case-sensitive, and the file holds one YAML document:

   ```yaml
   bindings:
     - members:
         - oidc:cluster:system:serviceaccount:team-a:*
         - mtls:spiffe://cluster.local/ns/team-a/sa/trainer
       atespaces: [team-a]
     - members: [token:static]
       atespaces: [ate-env, team-a]
   ```

2. Deploy `ate-env-api` with the file. Pass the flag next to the other flags of your deployment:

   ```bash
   ate-env manifest --api-authz-policy-file policy.yaml \
     --list-environments-atespaces ate-env,team-a \
     --port-proxy-atespaces ate-env,team-a ... | kubectl apply -f -
   ```

   `ate-env manifest` validates the file with the same rules `ate-env-api` runs at start, and fails
   with no output for an invalid file, a non-UTF-8 file, or one larger than a ConfigMap holds
   (1 MiB). A file larger than about 256 KiB needs `kubectl apply --server-side`, because
   client-side apply copies the ConfigMap into an annotation limited to 256 KiB.

   The manifest carries the file under key `policy.yaml` in the ConfigMap
   `ate-env-api-authz-policy`, mounts it read-only as a directory at `/etc/ate-env/authz-policy`
   without `subPath`, and passes `-authz-policy-file=/etc/ate-env/authz-policy/policy.yaml`. It adds
   no pod annotation. Each later run of `ate-env manifest` must include the flag; without it, the
   Deployment drops `-authz-policy-file` and serves without a policy, while the ConfigMap stays in
   the cluster (`kubectl -n ate-env delete configmap ate-env-api-authz-policy`).

To change the policy, edit the file and apply the manifest again, or update key `policy.yaml` of the
ConfigMap `ate-env-api-authz-policy`. Each replica reloads the file on the next request after its
kubelet updates the mounted directory, with no pod restart. A file that fails to read or validate
keeps the last valid policy and logs the error once. While replicas wait for their kubelet sync, a
removed binding can stay in effect on some of them, and streams that are already open stay open
until they end. Run `kubectl -n ate-env rollout restart deploy/ate-env-api` to apply a removal on
all replicas at once and end open streams. A pod that shuts down waits up to 20 s for its open gRPC
and HTTP streams and then closes them. A port-proxy WebSocket ends when the process exits, at most
about 25 s after `SIGTERM`.

Upgrading an existing deployment to a policy:

1. Start with a binding that lists `token:static` for the atespaces current callers use (for example
   `ate-env`), so existing token holders keep working once default-deny turns on.
2. For each additional atespace you bind, create it and grant `ate-env-api` the Substrate `editor`
   role on it (`kubectl ate create atespace <name>` and
   `ate-env manifest access-policy | kubectl ate create access-policy -a <name> -f -`).
3. Widen `--list-environments-atespaces` and `--port-proxy-atespaces` to include those atespaces.
   Both flags default to `ate-env` and remain server-wide ceilings that intersect with the policy;
   without widening them, `ListEnvironments` and the port proxy refuse other atespaces.
4. Move callers to mTLS, OIDC or named-token principals (section 10), then narrow or remove the `token:static`
   binding.

Limits:

- Inside an allowed atespace, a bound principal reaches every environment, including environments of
  other principals bound to that atespace and actors `ate-env` did not create. The atespace is the
  unit of isolation.
- `GetServerInfo`, and `ListPlacementDomains` without a template or atespace, require a principal
  that at least one binding names (in any atespace). `GET /healthz` needs no credential and no
  policy check.
- A binding with `*` grants every atespace to its members.
- Whoever can edit ConfigMaps in `ate-env-api`'s namespace can change `ate-env-api-authz-policy`,
  and the change takes effect on reload with no rollout. With `--environment-metadata`, the Role of
  the environment store (`ate-env-api-environment-store`) covers all ConfigMaps in that namespace.
  See [docs/security/threat-model.md](./security/threat-model.md).

A deployment made without `ate-env manifest` mounts the file itself (as a directory without
`subPath` for live reload) and sets `ate-env-api -authz-policy-file`.

## 10. Optional: mTLS, OIDC and named-token callers

By default each caller presents the one static token, and the policy sees it as `token:static`.
Named tokens (below) give each caller a token of its own without certificates or an issuer. The mTLS
and OIDC manifest flags below give callers principals of their own, and each needs
`--api-authz-policy-file` (section 9): without a policy, each such caller could use every atespace,
and the command fails with no output. Neither works with `--insecure-no-auth`.

**Pod identity certificates (mTLS).** `--api-client-ca=podidentity` projects the live
`podidentity.podcert.ate.dev/identity` ClusterTrustBundle at
`/run/podidentity-ca/trust-bundle.pem` and passes it to `-tls-client-ca-file`. It needs
`--api-tls=podcert` or `--api-tls=secret`, because `ate-env-api` refuses `-tls-client-ca-file`
without `-tls-cert-file` at start. A caller pod that presents its pod identity certificate authenticates as
`mtls:<its SPIFFE ID>`, and the policy binds that ID:

```bash
ate-env manifest --api-tls podcert --api-client-ca podidentity \
  --api-authz-policy-file policy.yaml ... | kubectl apply -f -
```

The kubelet rewrites the bundle on rotation, and `ate-env-api` reads it again at the next
handshake.

**OIDC ID tokens.** `--api-oidc-config-file oidc.yaml` deploys OIDC providers in the format of
`ate-env-api --oidc-config-file` (the `--oidc-config-file` row of the server flags below):

```yaml
jwtProviders:
  - name: google
    issuer: https://accounts.google.com
    audiences: [https://ate-env-api.example.com]
```

`ate-env manifest` checks the file with the start checks of `ate-env-api` and fetches no discovery
document. It fails with no output for a file that `ate-env-api` would refuse, a non-UTF-8 file, or
one larger than a ConfigMap holds (1 MiB). It carries the file under key `oidc.yaml` in the
ConfigMap `ate-env-api-oidc-config`, mounts it read-only at `/etc/ate-env/oidc`, and passes
`-oidc-config-file=/etc/ate-env/oidc/oidc.yaml`. `ate-env-api` reads the file once at start, so the
pod template carries the SHA-256 of the file in the annotation `ate-env.dev/oidc-config-sha256`: a
changed file restarts the pods when the manifest is applied. An edit of the ConfigMap alone does
not reach a running pod.

To trust the ServiceAccount tokens of the cluster itself, name the cluster's issuer
(`kubectl get --raw /.well-known/openid-configuration` prints it) with the discovery paths of the
manifest:

```yaml
jwtProviders:
  - name: cluster
    issuer: https://kubernetes.default.svc.cluster.local # Kind's issuer
    audiences: [ate-env-api]
    certificateAuthorityFile: /var/run/secrets/ate-env-oidc/ca.crt
    discoveryTokenFile: /var/run/secrets/ate-env-oidc/token
```

For a provider whose `discoveryTokenFile` is `/var/run/secrets/ate-env-oidc/token`, the manifest
also mounts a projected ServiceAccount token of `ate-env-api` there and the namespace's
`kube-root-ca.crt` at `/var/run/secrets/ate-env-oidc/ca.crt`, and renders the ClusterRoleBinding
`<namespace>:ate-env-api-issuer-discovery` of the built-in ClusterRole
`system:service-account-issuer-discovery` to the `ate-env-api` ServiceAccount. The API server
serves its discovery document and keys only to callers with that role; stock Kubernetes already
binds it to `system:serviceaccounts`, and this binding covers clusters that removed that default
binding. A file whose providers do not name that path gets neither the mounts nor the binding. A
provider that names one of the two files without the other, or another file in that directory, is
an error. On GKE the issuer is
`https://container.googleapis.com/v1/projects/<project>/locations/<location>/clusters/<cluster>`,
which serves its keys publicly: name it without `certificateAuthorityFile` or
`discoveryTokenFile`.

A caller pod sends a projected token with one of the provider's audiences, and the policy binds
`oidc:<name>:<sub>`, for example `oidc:cluster:system:serviceaccount:team-a:trainer`. Use an
audience that only `ate-env-api` accepts: each workload that can mint a token with it can call.

Limits:

- With `--network-policy`, `--api-oidc-config-file` requires `--network-policy-kube-api` for
  cluster-issuer providers (those using `/var/run/secrets/ate-env-oidc/token`) and
  `--network-policy-oidc-issuer` for external providers (including GKE's public
  `container.googleapis.com` issuer, which omits `discoveryTokenFile`; mixed configs require both),
  and fails with no output otherwise. Standard Kubernetes `NetworkPolicy` cannot select by DNS name,
  so external issuer and `jwks_uri` IP changes break initial OIDC discovery and key refresh until
  the policy is rendered again.
- `ate-env manifest` mounts only the cleaned discovery paths under `/var/run/secrets/ate-env-oidc`
  above (not the `/run/secrets/ate-env-oidc` symlink alias). A provider that names another
  `certificateAuthorityFile` or `discoveryTokenFile` needs that file mounted by hand, and its
  tokens fail until it exists.
- Turning `--api-oidc-config-file` off later leaves the objects:
  `kubectl -n <namespace> delete configmap ate-env-api-oidc-config` and
  `kubectl delete clusterrolebinding <namespace>:ate-env-api-issuer-discovery`.

A deployment made without `ate-env manifest` mounts the files itself and sets `ate-env-api`
`-tls-client-ca-file` or `-oidc-config-file`.

**Named tokens.** `ate-env-api --auth-tokens-file` reads one token per caller:

```text
# <name>: <token>
alice: 3q2-7wzXH0rJb9kVY1uPm4
bob: 9fT.k2LmQx8sZ0aWe7_Rg6
```

A caller sends its token as it sends the static one (`SUBSTRATE_ENV_AUTH_TOKEN`, `--auth-token-file`
or the clients' token options) and authenticates as `token:<name>`. The policy binds that principal:

```yaml
bindings:
  - members: [token:alice]
    atespaces: [team-a]
  - members: [token:bob]
    atespaces: [team-b]
```

Generate each token with `openssl rand -base64 24`. Mount the file from a Secret as a directory
without `subPath`, so an update reaches the pod: removing a line revokes that token at the next
request. A writer must replace the file atomically (as a Secret swap does) and must not write it in
place: a partial write can load a prefix of a token, and an in-place write with the same size and
modification time is missed. A `v1` port capability stays keyed with the static token, so a named
caller sends its token in `X-Env-Authorization` instead.

`ate-env manifest --auth-tokens-secret <name>` mounts key `tokens` of that Secret this way and
passes `-auth-tokens-file`. It works next to `--auth-token-secret` and fails with
`--insecure-no-auth`. The pod does not start until the Secret and its key `tokens` exist. Create
the Secret from the file, update it the same way, and name it in the manifest:

```bash
kubectl -n ate-env create secret generic ate-env-api-tokens --from-file=tokens=tokens.txt \
  --dry-run=client -o yaml | kubectl apply -f -
ate-env manifest --auth-tokens-secret ate-env-api-tokens ... | kubectl apply -f -
```

**Port capability keys.** `ate-env-api -port-capability-key-file` holds the keys of `v2` port
capabilities, which carry the caller's principal ([port-proxy.md](./port-proxy.md)): the first key
signs and each key verifies. `ate-env manifest port-capability-secret` prints a Secret whose
`keys.yaml` holds one new key of 32 random bytes. `ate-env manifest --api-port-capability-secret`
mounts key `keys.yaml` of that Secret read-only as a directory without `subPath`, so an edit
reaches the pod, and passes `-port-capability-key-file`. It fails with `--insecure-no-auth`. The
pod does not start until the Secret and its key `keys.yaml` exist. `--api-image` must have the
server flag (#327 or later): an older image exits on the unknown flag. Create the Secret once, in
the deployment's `--namespace`, since each run prints a new key:

```bash
ate-env manifest port-capability-secret | kubectl create -f -
ate-env manifest --api-port-capability-secret ate-env-api-port-capability ... | kubectl apply -f -
```

Every replica mounts the same Secret, and the kubelet updates each pod's copy within its sync
period. Rotate a key with three edits of `keys.yaml`, each after the kubelet synced the last:

1. Append the `- id: ... secret: ...` entry of a new `ate-env manifest port-capability-secret` run.
   Every replica verifies with it.
2. Move it first. Replicas sign with it.
3. After the longest capability TTL in use, remove the old key. Its capabilities then get `401`.

Each edit reads the file out of the Secret and writes it back:

```bash
kubectl -n ate-env get secret ate-env-api-port-capability -o jsonpath='{.data.keys\.yaml}' \
  | base64 -d > keys.yaml
# edit keys.yaml
kubectl -n ate-env create secret generic ate-env-api-port-capability --from-file=keys.yaml \
  --dry-run=client -o yaml | kubectl apply -f -
rm -f keys.yaml
```

Delete the local `keys.yaml` file after `kubectl apply` finishes. Restrict Kubernetes RBAC `get` on
Secrets in `ate-env-api`'s namespace: a reader of this Secret can sign a `v2` capability for any
principal on port-proxy WebSocket upgrades, and in an mTLS-only or OIDC-only deployment it is the
only shared secret. Once a replica reads the file without a key, each capability that key signed
gets `401` there. Remove a leaked key at once without waiting for step 3's TTL window. To revoke
every capability at once, replace the only key with a new one, or leave `keys: []`, which refuses
every `v2` capability until a key is added.

## Upgrading a live deployment

`ate-env manifest` sets this `securityContext` on the `ate-env-api` pod, and
`ate-env manifest reporter` sets it on the `ate-env-reporter` pod:

```yaml
securityContext: # pod
  runAsNonRoot: true
  seccompProfile:
    type: RuntimeDefault
containers:
  - securityContext:
      readOnlyRootFilesystem: true
      allowPrivilegeEscalation: false
      capabilities:
        drop: [ALL]
```

Both pods then meet the Pod Security Standard `restricted`. The manifest does not label the namespace
for Pod Security admission, because Substrate's worker pods run in the same namespace. The context
has no flag to turn it off. If you need another one, keep it as a kustomize patch (below), because
the next `kubectl apply` of a fresh manifest resets a field that the manifest sets.

The context sets no `runAsUser`, so the image's own user runs. The released `ate-env-api` image runs
as uid 65532. An image that runs as root, or names its user by name, fails at container create with
the kubelet's `runAsNonRoot` error. This includes an `ate-env-reporter` image that you built on a base
that runs as root. With one replica, the API's rolling update keeps the old pod serving while the new
one fails. The reporter uses `Recreate`, so a reporter pod that fails leaves no reporter running. The
root filesystem is read-only, and the reporter's `--out-dir` emptyDir stays writable.

`kubectl apply` with the client-side three-way merge removes each field that the last applied
configuration has and the new manifest lacks. If your own changes are in the last applied
configuration (`kubectl -n ate-env apply view-last-applied deploy/ate-env-api`), for example
container `resources`, a `nodeSelector`, `tolerations` or extra server flags, applying a fresh
`ate-env manifest` drops them. Changes made with `kubectl edit` or `kubectl patch` to fields that the
manifest does not set survive. Two ways keep your changes:

1. Render with your current flags and keep the local changes as a kustomize patch on the output.
   This also serves later manifest changes. A patch of `args` replaces the whole list, so copy the
   rendered arguments into it.

   ```bash
   ate-env manifest --api-image <api-image> --worker-image <worker-image> > manifest.yaml
   cat > local.yaml <<'EOF'
   apiVersion: apps/v1
   kind: Deployment
   metadata:
     name: ate-env-api
     namespace: ate-env
   spec:
     template:
       spec:
         nodeSelector:
           pool: control
         containers:
           - name: ate-env-api
             resources:
               requests:
                 cpu: "1"
                 memory: 1Gi
   EOF
   cat > kustomization.yaml <<'EOF'
   resources:
     - manifest.yaml
   patches:
     - path: local.yaml
   EOF
   kubectl apply -k .
   ```

2. Add only the securityContext with a strategic merge patch. This touches nothing else:

   ```bash
   kubectl -n ate-env patch deployment ate-env-api --type=strategic -p '
   spec:
     template:
       spec:
         securityContext:
           runAsNonRoot: true
           seccompProfile:
             type: RuntimeDefault
         containers:
           - name: ate-env-api
             securityContext:
               readOnlyRootFilesystem: true
               allowPrivilegeEscalation: false
               capabilities:
                 drop: [ALL]
   '
   kubectl -n ate-env rollout status deploy/ate-env-api
   ```

   For the reporter, patch `deployment ate-env-reporter` in its namespace (`ate-env-reporter` by
   default) with the container name `ate-env-reporter`.


## Cleanup

```bash
# Delete each environment while ate-env-api still runs (list them with
# `kubectl ate get actor -a ate-env`):
ate-env delete <id>

# Remove the namespace: the WorkerPool, the ServiceAccount and ate-env-api.
kubectl delete ns ate-env

# Delete each template, including the <base>-<12 hex digits> templates that
# ate-env-api derived per rootfs image (list them with
# `kubectl ate get actor-template -a ate-env`). Each delete also removes the
# template's golden snapshot.
kubectl ate delete actor-template -a ate-env default-template

# Remove the access policy, then the atespace (this fails while any actor remains).
kubectl ate delete access-policy -a ate-env
kubectl ate delete atespace ate-env
```
