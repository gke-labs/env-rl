# ate-env-rl — Python Client & Sandbox Fleet SDK

> [!WARNING]
> This is an alpha API and is likely to change until v1.0 is released.

Python client library for the [Agent Substrate Environment](../../README.md)
API (`ate-env-api`):
1. **Single Environment Lifecycle & Guest Operations**: `Client` and `Env` for fine-grained gRPC control, process execution, and file streaming.
2. **Fleet & Sandbox Orchestration**: `SandboxFleet` for managing batches of sandboxes with pool sizing, pre-warming, and execution strategies.

Requires Python >= 3.10, but only 3.12 and later are locked and tested: the
repository's `uv.lock` resolves for 3.12+ (the OpenHands integration needs
it), and CI runs the client's tests on 3.13. Everything is `asyncio`-native:
methods are coroutines, log/file streams are async iterators, and cancellation
works through standard task cancellation and `asyncio.timeout()`.

## How it works

The client talks to a single endpoint — the `ate-env-api` service — over
plain gRPC (h2c). Behind that endpoint there are two distinct paths:

```
       ate_env_rl (this package)                                    cluster
 ╭────────────────────────────╮
 │ Client                     │ EnvironmentService ╭───────────────╮ lifecycle  ╭────────╮
 │  create() get() suspend()  │───────────────────▶│               │───────────▶│ ateapi │
 │  delete() env()            │      (unary)       │               │            ╰────────╯
 ╰────────────────────────────╯                    │  ate-env-api  │ Substrate control plane
 ╭────────────────────────────╮                    │ (guest proxy) │
 │ Env / Process              │ ProcessService     │               │ x-env-id   ╭────────╮   ╭──────────────────╮
 │  shell() start_process()   │ FileSystemService  │               │───────────▶│ atenet │──▶│ actor            │
 │  output() write_input()    │───────────────────▶│               │  routing   │ router │   │ └ ate-env-guest  │
 │  signal() wait()           │ + routing metadata ╰───────────────╯            ╰────────╯   ╰──────────────────╯
 │  read_file() write_file()  │
 ╰────────────────────────────╯
```

**Lifecycle path.** `Client.create/get/suspend/delete` call
`EnvironmentService` (defined in [`proto/ateenv/v1alpha/env.proto`](../../proto/ateenv/v1alpha/env.proto)).
These RPCs terminate at `ate-env-api`, which translates them into Substrate
control-plane operations: creating an actor from an ActorTemplate,
reading its status, checkpointing it to a snapshot, deleting it.

**Guest path.** Everything on an `Env` handle that executes *inside* the
environment — processes and files — calls `ProcessService` and
`FileSystemService` (defined in [`proto/ateenv/v1alpha/guest.proto`](../../proto/ateenv/v1alpha/guest.proto)).
The client attaches `x-env-id` / `x-env-atespace` gRPC metadata to each of
these calls; `ate-env-api` uses that metadata to dial the atenet router
with the authority `<id>.<atespace>.<host-suffix>`, and the router carries
the request into the right actor, where the `ate-env-guest` daemon serves
it. The proxy is transparent: streaming responses (logs, file chunks)
flow end-to-end without buffering.

If the environment is suspended, routing traffic to it wakes it up —
Substrate resumes the actor from its latest snapshot on demand. There is
no explicit resume API; the first guest call after a suspend (or after
create) does the waking, and may take noticeably longer or fail while the
actor boots. Retry until it serves (see the how-to below).

> [!IMPORTANT]
> The guest path requires a Substrate deployment that carries gRPC
> (HTTP/2 + trailers) through the atenet router to actors — i.e.
> [substrate PR #1183](https://github.com/agent-substrate/substrate/pull/1183)
> ("atenet: h2 on the HTTPS ingress and mirror the protocol to actors").
> Without it, every process/file operation fails with
> `server closed the stream without sending trailers`, because the
> router's actor upstream is pinned to HTTP/1.1, which drops gRPC
> trailers. Environment lifecycle operations are unaffected.

### What calls where

| Client call | RPC | Handled by |
| --- | --- | --- |
| `Client.create()` | `EnvironmentService.CreateEnvironment` | ate-env-api → control plane |
| `Client.get()` / `Env.info()` | `EnvironmentService.GetEnvironment` | ate-env-api → control plane |
| `Client.suspend()` / `Env.suspend()` | `EnvironmentService.SuspendEnvironment` | ate-env-api → control plane |
| `Client.delete()` / `Env.delete()` | `EnvironmentService.DeleteEnvironment` | ate-env-api → control plane |
| `Client.fork()` / `Client.fork_with_snapshot()` / `Env.fork()` / `Env.fork_with_snapshot()` | `EnvironmentService.ForkEnvironment` | ate-env-api → control plane |
| `Client.create_snapshot()` / `Env.snapshot()` | `EnvironmentService.CreateSnapshot` | ate-env-api → control plane |
| `Client.get_snapshot()` | `EnvironmentService.GetSnapshot` | ate-env-api → control plane |
| `Client.list_snapshots()` | `EnvironmentService.ListSnapshots` | ate-env-api → control plane |
| `Client.delete_snapshot()` | `EnvironmentService.DeleteSnapshot` | ate-env-api → control plane |
| `Client.set_snapshot_time_to_live()` | `EnvironmentService.SetSnapshotTimeToLive` | ate-env-api → control plane and its snapshot store |
| `Client.list_environments()` | `EnvironmentService.ListEnvironments` | ate-env-api → control plane |
| `Client.set_time_to_live()` / `Env.set_time_to_live()` | `EnvironmentService.SetEnvironmentTimeToLive` | ate-env-api → control plane and its environment store |
| `Client.set_egress_policy()` / `Env.set_egress_policy()` | `EnvironmentService.SetEnvironmentEgressPolicy` | ate-env-api → control plane |
| `Client.get_egress_policy()` / `Env.egress_policy()` | `EnvironmentService.GetEnvironmentEgressPolicy` | ate-env-api → control plane |
| `Client.check_egress()` / `Env.check_egress()` | `EnvironmentService.CheckEnvironmentEgress` | ate-env-api → guest `NetworkService.ResolveHosts` |
| `Client.probe()` / `Env.probe()` / `Env.is_alive()` | `EnvironmentService.ProbeEnvironment` | ate-env-api → control plane (and guest `ProcessService.GetProcess` when `RUNNING`) |
| `Client.server_info()` | `EnvironmentService.GetServerInfo` | answered by ate-env-api |
| `Client.mint_port_capability()` / `Env.mint_port_capability()` | `EnvironmentService.MintPortCapability` | answered by ate-env-api |
| `Client.env()` | *(no RPC — returns a handle)* | — |
| `Env.start_process()` | `ProcessService.StartProcess` | proxied to guest |
| `Env.process()` | *(no RPC — returns a handle)* | — |
| `Process.info()` | `ProcessService.GetProcess` | proxied to guest |
| `Process.output()` / `Process.wait()` | `ProcessService.StreamProcessOutput` *(server-streaming)* | proxied to guest |
| `Process.write_input()` / `close_input()` | `ProcessService.WriteProcessInput` *(client-streaming)* | proxied to guest |
| `Process.signal()` / `Process.kill()` | `ProcessService.SignalProcess` | proxied to guest |
| `Env.shell()` | `StartProcess` (+ `WriteProcessInput`) + `StreamProcessOutput` | proxied to guest |
| `Env.read_file()` / `read_file_bytes()` | `FileSystemService.ReadFile` *(server-streaming)* | proxied to guest |
| `Env.write_file()` | `FileSystemService.WriteFile` *(client-streaming)* | proxied to guest |

`Env.shell()` is a convenience composed from the process primitives: it
starts `sh -c <command>`, feeds it stdin if given, and follows the output
stream, which ends with the process's exit state.

## How-to

### Install

From a repo checkout:

```bash
pip install ./clients/python
```

The distribution is named `ate-env-rl`; the import package is
`ate_env_rl` (mirroring the Go client, which lives at `clients/go`).

### Connect

You need a reachable `ate-env-api`. On a cluster deployed with
`ate-env manifest` (which serves TLS with a `servicedns` certificate and
requires a bearer token by default), export the trust bundle, server name,
and token and port-forward the Service:

```bash
kubectl get clustertrustbundles -l podcert.ate.dev/canarying=live \
  --field-selector spec.signerName=servicedns.podcert.ate.dev/identity \
  -o jsonpath='{range .items[*]}{.spec.trustBundle}{end}' > ca.pem
kubectl -n ate-env port-forward svc/ate-env-api 7777:7777 &
export SUBSTRATE_ENV_TLS_CA_FILE="${PWD}/ca.pem"
export SUBSTRATE_ENV_TLS_SERVER_NAME=ate-env-api.ate-env.svc
export SUBSTRATE_ENV_AUTH_TOKEN="$(kubectl -n ate-env get secret ate-env-api-token -o jsonpath='{.data.token}' | base64 -d)"
```

Then create a client. A single `Client` multiplexes any number of
concurrent operations over one HTTP/2 channel and is safe to share
across tasks — for long-lived programs (servers, multi-agent
orchestration), create one client, share it, and close it on shutdown:

```python
from ate_env_rl import Client

client = Client("https://127.0.0.1:7777")
try:
    env = await client.create("dev1")
    ...
finally:
    await client.close()
```

Against a plaintext deployment (`ate-env manifest --api-tls=off`), pass
`Client("localhost:7777")` without the `SUBSTRATE_ENV_TLS_*` variables.

`Client(...)` accepts `host:port`, an `http://` URL, an `https://` URL, or a
gRPC target scheme such as `dns:///`. To manage the channel yourself (e.g.
custom gRPC options), pass `Client(channel=your_grpc_aio_channel)` — the client
then never closes it.

When the normalized target starts with the exact lowercase prefix `dns:///`
(including `http://dns:///...` and `https://dns:///...`), `Client`
automatically appends `("grpc.lb_policy_name", "round_robin")` so RPCs spread
across all pods behind a Kubernetes headless Service instead of pinning to a
single pod. `host:port`, `http://host:port`, `dns:host:port`, and uppercase
`DNS:///` keep gRPC's default `pick_first`. To opt out, pass
`channel_options=[("grpc.lb_policy_name", "pick_first")]` or pass a
`grpc.service_config` (which suppresses the automatic `grpc.lb_policy_name` and
whose `loadBalancingConfig` governs the policy). `ate-env manifest` renders a
ClusterIP Service and no headless Service, so operators must create a headless
`Service` (`clusterIP: None`) targeting `ate-env-api` to use `dns:///`. Each
channel opens one connection per resolved pod (`O(clients × pods)` across
client processes). When `ate-env-api` runs with `-reactive-wake`, each replica
keeps its own `boundedAwakeCache`, so after a suspend a `round_robin` call can
hit a different replica with a stale entry and return `Unavailable` on the
first `SignalProcess` or on a `StartProcess` to an older guest (see the root
`README.md`).

`Client(..., auth_token=...)` sends a static bearer token on every call. It
accepts a `str` or `ate_env_rl.config.SecretStr` (such as
`FleetConfig.auth_token`), unwrapping `SecretStr` with `get_secret_value()`, and
raises `TypeError` for other non-`None` types. `SubstrateBackendDriver` and the
reap, orphan-reap, and verify helpers accept the same forms.
`Client(..., auth_token_file=...)` reads the trimmed bearer token from a file at
construction and reloads it when the file's stat changes, so rotated tokens such
as kubelet-projected ServiceAccount tokens take effect without recreating the
client. Writers must replace the file atomically (as kubelet does) rather than
truncating and rewriting in place: truncating in place can make concurrent RPCs
fail with an empty-file error, and an in-place rewrite that keeps both the size
and the modification time is missed. If a reload fails, the cached token is
cleared and the call raises `ValueError` locally before any RPC. Passing both
raises `ValueError`. Without either argument, the client
reads `SUBSTRATE_ENV_AUTH_TOKEN` or `SUBSTRATE_ENV_AUTH_TOKEN_FILE`, as the
`ate-env` CLI does, and strips surrounding whitespace. Setting both variables
with neither argument raises `ValueError`. An explicit argument wins over both
variables. Pass `auth_token=""` (or `SecretStr("")`) to send no token even when
either variable is set.

`FleetConfig(auth_token_file=...)`, `SubstrateBackendDriver(..., auth_token_file=...)`,
and all eight reap, orphan-reap, and verify helpers (`reap_by_label`,
`reap_by_label_async`, `reap_snapshots_by_label`,
`reap_snapshots_by_label_async`, `reap_orphans`, `reap_orphans_async`,
`verify_by_label`, `verify_by_label_async`) expose the same `auth_token_file` option with the same
`CA-15` precedence and atomic-replace reload rules. `FleetConfig` normalizes
`os.PathLike[str]` values via `os.fspath` without doing filesystem I/O at
construction so configs serialize cleanly across processes. `SubstrateBackendDriver`
validates and reads an explicit `auth_token_file` eagerly at construction when
`client` is omitted, and forwards it to both main and TTL-renewal clients. The
async reap and verify helpers reject `auth_token` or `auth_token_file` when
combined with an existing `Client`.

Integrations and custom callers can share the same resolver directly through
`resolve_auth_token_source(*, auth_token=None, auth_token_file=None)` and
`AuthTokenSource` (exported from `ate_env_rl` and `ate_env_rl.client`):

```python
from ate_env_rl import AuthTokenSource, resolve_auth_token_source

source: AuthTokenSource | None = resolve_auth_token_source(auth_token_file="/var/run/secrets/token")
if source is not None:
    token = source()  # reloads on atomic replace; source.path is the str path (or None if static)
```

`AuthTokenSource` is thread-safe for file-backed reloads, redacts static and
cached tokens in `repr` and `str`, and returns `self` from `copy.deepcopy`.

An `https://` URL uses TLS with the system roots, and `host:port` or an
`http://` URL is plaintext, as in the Go client and the CLI. For an
`https://` URL, three variables, also read by the `ate-env` CLI, change the
TLS. The client reads the files when it is created, not on later calls:

- `SUBSTRATE_ENV_TLS_CA_FILE`: a PEM trust bundle that replaces the system
  roots.
- `SUBSTRATE_ENV_TLS_SERVER_NAME`: the name the server certificate must
  hold instead of the URL's host (sent as `grpc.ssl_target_name_override`),
  for example `ate-env-api.ate-env.svc` over a port-forward.
- `SUBSTRATE_ENV_TLS_CLIENT_CERT`: a PEM credential bundle, the certificate
  chain and the key in one file, that the client presents.

One of them with `host:port` or an `http://` URL raises `ValueError`, so a
forgotten scheme does not send the token in plaintext. Explicit channel
credentials win over the variables:
`Client("ate-env.example.com:443", credentials=grpc.ssl_channel_credentials(root_certificates=ca_pem))`.
`FleetConfig` and `SubstrateBackendDriver` create their `Client` with the
same variables, or take a configured one with `SubstrateBackendDriver(client=...)`.

HTTP and WebSocket clients of the port proxy get the same TLS from
`tls_context_from_env(endpoint)`: an `ssl.SSLContext` built from those
variables, with the same checks, or `None` for a plaintext endpoint. With
`SUBSTRATE_ENV_TLS_SERVER_NAME`, the context sends and verifies that name on
each connection, so pass only the context and use it only for connections to
`ate-env-api`. Build one context for each client: httpx sets the ALPN
protocols of the context it gets. Like `ssl.SSLContext`, the returned object
is neither copyable nor picklable, so each worker process must call
`tls_context_from_env` itself.

```python
from ate_env_rl import tls_context_from_env

# None for http:// or host:port, which keeps each library's default.
httpx.Client(verify=tls_context_from_env(endpoint) or True)
websockets.connect(ws_url, ssl=tls_context_from_env(endpoint))
aiohttp.TCPConnector(ssl=tls_context_from_env(endpoint) or True)
```

### Create an environment

```python
env = await client.create("dev1")
```

The server instantiates the environment from the `default-template`
ActorTemplate in the `ate-env` atespace unless you override it:

```python
env = await client.create("dev1", template_name="my-template",
                          template_atespace="my-atespace")
```

To run an arbitrary OCI image, pass it pinned by digest. The server derives
an ActorTemplate from the template above, which acts as the base: the image
becomes the container and the `ate-env-guest` is mounted into it as a
read-only image volume, so the image runs unmodified. The derived template
is created on first use and shared by every environment on that image:

```python
env = await client.create("py1", rootfs_image="docker.io/library/python@sha256:…")
# Keep it on the worker pools that carry a label (ANDed with the template's selector);
# info.node is the node it is on once placed, info.worker_selector what it asked for.
env = await client.create("t1", rootfs_image="…@sha256:…", worker_selector={"ate-env/domain": "d0"})
info = await client.get("t1")
print((await env.info()).template.name)   # default-template-<12 hex of the digest>
```

To list the environments of an atespace, read pages until the token is empty.
`statuses` filters each page on the server after it reads it, thus a page can
be short, or empty, while `next_page_token` is set. The server lists only the
atespaces that its `--list-environments-atespaces` flag names (default
`ate-env`) and raises `PermissionDeniedError` for another:

```python
token = ""
while True:
    page = await client.list_environments(page_token=token, statuses=[EnvironmentStatus.RUNNING])
    for info in page.environments:
        print(info.id, info.status.name, info.node, info.create_time)
    token = page.next_page_token
    if not token:
        break
```

To give an environment a deadline, pass `time_to_live` (seconds or a
`timedelta`) to `create`: the server deletes the environment after its create
time plus that value, in any status, also while it is suspended.
`set_time_to_live` moves the deadline, counted from the call, and removes it
with `None` or zero. The server must run with the environment store
(`--environment-store=configmaps`); without it, a time to live raises
`FailedPreconditionError` and nothing is created or changed:

```python
if "time_to_live" in (await client.server_info()).features:
    env = await client.create("dev2", time_to_live=300)
    print((await env.info()).expire_time)          # create time + 5 minutes, UTC
    info = await env.set_time_to_live(3600)        # one hour from now
    info = await env.set_time_to_live(None)        # no deadline
```

To attach immutable labels at creation and filter by exact key/value match, pass `labels` to
`create` and `label_selector` to `list_environments` (when `server_info().features` lists
`"labels"`, i.e. `--environment-store=configmaps`; without it, both raise
`FailedPreconditionError`). `EnvironmentInfo.labels` returns the labels on `get`, `info`,
`list_environments`, and `set_time_to_live`:

```python
if "labels" in (await client.server_info()).features:
    env = await client.create("dev-labeled", labels={"run": "r1", "stage": "train"})
    print((await env.info()).labels)
    page = await client.list_environments(label_selector={"run": "r1"})
    print([e.id for e in page.environments])
```

When an environment is `EnvironmentStatus.CRASHED`, `EnvironmentInfo.crash_reason` on `get`,
`info`, and `list_environments` holds the control-plane crash message (empty in all other states
or against an older server). `Client` sets `grpc.max_receive_message_length` to 32 MiB by default
per message for every RPC on the connection (including streams) so a full 1,000-item page of
crashed environments succeeds; a caller-supplied `channel` keeps its own receive limit (4 MiB by
default in gRPC).

To limit what an environment can reach, pass `egress_policy` (an
`EgressPolicy`) to `create`. Each `EgressRule` allows `http`, `https`
(intercepted, the image must trust the egress gateway CA) or `tls_passthrough`
to hostnames and ports, and a policy with no rules denies all egress. Without
it, the server writes its default policy when it has one (feature
`default_egress_policy`), and else Substrate denies all egress. `set_egress_policy` replaces the policy
without waking the environment, and `get_egress_policy` (`Env.egress_policy` on
an `Env`) reads it, with the port defaults applied:

```python
from ate_env_rl import EgressPolicy, EgressRule, Ports, TlsPassthroughRule

if "egress_policy" in (await client.server_info()).features:
    allow = EgressPolicy(rules=(EgressRule(
        tls_passthrough=TlsPassthroughRule(
            hostnames=("pypi.org", "files.pythonhosted.org"),
            ports=Ports(numbers=(443,)),
        )),))
    env = await client.create("dev3", egress_policy=allow)
    await env.set_egress_policy(EgressPolicy())   # deny all egress
```

In a fleet, `Task.egress_policy` gives a task its policy, which the fleet sends
on the task's create. Warm pools are kept per image and policy: `plan()` has
one entry per image and policy among the tasks, and `setup()` warms each with
its policy. A task claims a warm sandbox only from the pool of its policy, and
a recycle returns the sandbox to that pool. `warm_images`, `warm_image`,
`set_pool_replicas`, `unwarm_image`, `pool_size` and `acquired_count` take
`egress_policy=` to pick the pool. Without it they act on the pool of tasks
without a policy, so a fleet that sets no policy works as before. A server
that refuses a policy fails the acquire or the warm call with
`SandboxStartError`. Each different policy is a pool of its own, and each pool
gets at least one replica, which `max_concurrent` does not limit: 50 tasks of
one image with 50 different policies plan 50 replicas, where one policy plans
`max_concurrent` of them. The fleet reads each task's `image` and
`egress_policy` in `load_tasks()` and `add_tasks()`, and sizes the pools from
that. After a change to a loaded task, such as `task.egress_policy = other` or
a change of a `hostnames` list in its policy, call `load_tasks()` again: the
sizing keeps the old pools, while an acquire uses the changed task. A
strategy window with several policies warms their pools in parallel, up to
`warm_parallelism` pools at once.

`FleetConfig(egress_policy=P)` gives every task without its own policy the
policy `P`. Such a task is created with `P` and uses the pools of `P`, and the
pool calls above without `egress_policy=` act on the pools of `P`. A task's own
policy, `EgressPolicy()` included, overrides `P`, and `P` overrides the
server's default policy. With `P` set, a task cannot ask for the server's
default. The config keeps the canonical form of `P` (the default ports filled
in, and rules, hostnames and ports sorted). `P` can also be a dict in the
protobuf JSON of an `EgressPolicy`, the format of `ate-env-api
--default-egress-policy-file`, and `FleetConfig.to_dict()` writes it in that
format, so a config loaded from JSON or YAML can set it. An empty dict
(`egress_policy={}`) is deny-all, and `None` is no policy.

`set_egress_policy` returns an `EgressPolicyUpdate` with the stored `policy`. It
returns once the server stored the policy, and a running environment applies it
within seconds. With `wait=True` it returns once the access the change removes
is enforced for DNS and has had time to expire from the egress gateway's cache,
and `enforcement` lists the hostnames the server probed and the time it waited.
The server checks DNS: each removed hostname without a wildcard answers NXDOMAIN
inside the environment. It does not check connections. For them it waits
`max(TTL + 5s, 7s)` after a write that removes access, or after the old policy's
last update when it was updated after its create, with the operator's
`--egress-policy-cache-ttl` as TTL (15 seconds with the default). That covers
new connections when the flag matches the gateway. The probes do not wake a
suspended environment: on an environment that is not running, the wait rests on
the time condition alone and confirms no DNS answer.
`enforcement.probed_hostnames` lists the hostnames the server sent to the guest:
none when the environment was not running, and each answered NXDOMAIN unless the
environment stopped running during the wait. Connections opened before the
change stay open: run a phase that must have none in a new environment created
with the narrower policy. The server ends the wait after 60 seconds, or 1 second
before the call's deadline, with `RpcError` code `DEADLINE_EXCEEDED`. When the
server probes, a guest that predates `NetworkService` is
`FailedPreconditionError`. In both cases its message says that the policy is
written. A second call with the same policy probes nothing and still waits out
the time condition of the first, so confirm DNS with `check_egress`. The policy
is written only when the server's message says so. A `DEADLINE_EXCEEDED` from
the client's own deadline, with or without `wait`, gives no information about
the write: read the stored policy with `get_egress_policy`
(`Env.egress_policy`). Check the feature `egress_policy_wait` first: the SDK
does not call `server_info()` itself, and an older server refuses `wait=True`
with `InvalidArgumentError`. `set_egress_policy` and `check_egress` take an
optional `timeout=` (seconds or a `timedelta`), sent as the gRPC deadline, and
set none without it:

```python
features = (await client.server_info()).features
if "egress_policy_wait" in features:
    update = await env.set_egress_policy(EgressPolicy(), wait=True, timeout=30)
    print(update.enforcement.probed_hostnames, update.enforcement.waited)
```

A fleet's `SandboxHandle` has `set_egress_policy`, `get_egress_policy` and
`check_egress`, with `_async` forms, which call these on the handle's
environment. They raise `NotImplementedError` on the mock backend.
After a set on the handle, also one that raised, a recycle deletes the sandbox
instead of pooling it. A change made outside these methods is not seen by the
handle, and a recycle pools that sandbox in the pool of its first policy:
`Client.set_egress_policy` on the environment, and
`handle.runtime.set_egress_policy`, which skips the handle.

Recycling a handle (`SandboxFleet.recycle`, `AsyncSandboxFleet.recycle`,
`SandboxHandle.recycle`, or `SandboxHandle.recycle_async`) also deletes the
sandbox and records a `release` phase instead of pooling it after `is_alive` or
`is_alive_async` returns `False` (`FL-95`) or after any guest call on the handle
(`exec`, `write_file`, `read_file_bytes`, `initialize`, `check_egress`, and
their `_async` forms) raises a sandbox-loss error: `SandboxUnavailableError`
(including `SandboxLostError`, and guest filesystem `INTERNAL` errors such as
reading a directory or a failed open), `SandboxStartError` (including
`no-capacity`), or on `check_egress` a `NotFoundError` or loss transport
`RpcError` (`NOT_FOUND`, `UNAVAILABLE`, `INTERNAL`, `ABORTED`, `UNKNOWN`, or
no status code; `DEADLINE_EXCEEDED` is excluded). The lost state is sticky for
the lifetime of the handle: a later successful call or a later `is_alive`
returning `True` does not clear it. During an episode, `CommandStartError`,
`SandboxProtocolError`, missing guest files (`FileNotFoundError`), command
timeouts, and cancellations still allow pooling. Call `release()` to discard a
sandbox after those outcomes. Deleting a sandbox on recycle does not
automatically refill the warm pool (call `set_pool_replicas` to restore target
replicas), and a failed delete keeps the actor owned for teardown reap.

#### Reset a sandbox before reuse

By default, `recycle()` preserves files and running processes. A later
episode can pick up a previous episode's work. If the image provides its own
cleanup and check scripts, configure either or both on the fleet.

```python
config = FleetConfig(
    recycle_reset=["/opt/episode/reset"],
    recycle_verify=["/opt/episode/check-clean"],
    recycle_timeout_s=30,
    max_reuses=10,
)
```

Both fleets and their handles run the reset first, then the check, inside the
guest. This includes sandboxes claimed from a snapshot warm pool. A successful
recycle returns them to that same pool. Cold snapshot-seeded sandboxes and
forks skip both commands and are deleted.

A string runs through the guest shell and an argv list runs directly.
Each command gets its own guest timeout (120 seconds by default). A nonzero
exit, timeout or failure to run stops the sequence and deletes the sandbox.
If cancellation interrupts a command, retrying the recycle deletes it.
On Substrate, cancelling during suspend after a successful reset closes the
runtime. Retrying the recycle then deletes the sandbox as well.

Wait for cleanup to finish before reusing an explicit fork ID. After an
uncertain delete, the Substrate client checks the server creation time
before retrying. A different creation time means the old actor is gone.
If the creation time cannot be verified, cleanup reports a failure.
The check and the delete are separate requests, so reusing the ID during
cleanup can still race a retry.

On a stalled guest, the Substrate client allows five extra seconds for a
response. For an argv command it can then wait up to 30 seconds for the kill
request. Budget for both waits when setting a wall-clock deadline.

Only use these checks with trusted workloads. A guest that can modify the
scripts or their binaries can fake a successful exit. Discard untrusted
sandboxes with `handle.release()` or `await handle.release_async()`.

Before recycling, wait for guest calls to finish and stop background writers.
A late write can undo the reset after verification passes. If writers may still
be running, discard the sandbox with `handle.release()` or
`await handle.release_async()`.

With `max_reuses=10`, the tenth recycle of the same sandbox deletes it without
running the commands. Warming a sandbox does not count. The default has no
limit. Custom drivers that pool sandboxes must carry the number of completed
recycles in `RawSandboxInstance.recycle_count` across claims.

#### Check sandbox liveness

`SandboxHandle.is_alive(timeout=None)` and `is_alive_async(timeout=None)` check
whether a sandbox is still usable and still the same instance without running a
command or waking a suspended sandbox. `timeout` (seconds or a `timedelta`) sets
the gRPC deadline of the probe. Both return `False` without making a call once
release or recycle has begun or succeeded, or on a closed runtime. On Substrate,
probe errors other than `NotFound` raise the mapped `InfrastructureError` so an
unavailable API server does not look like a dead sandbox. `RuntimeGuestHook`
defaults `is_alive` to `True` and runs it in a thread for `is_alive_async`.

On the Substrate backend, `SandboxFleet.acquire` and `AsyncSandboxFleet.acquire`
probe the sandbox once (10 s deadline) before returning the handle to record its
initial `uid` (and `guest_boot_id` when `RUNNING`) without waking suspended
sandboxes; a probe failure does not fail `acquire`. Until any probe on the
runtime (including `is_alive`) answers `GUEST_PROBE_REACHABLE`, successful guest
calls (`exec` with exit code `0` and without timing out, `write_file`,
`read_file_bytes`, their `_async` forms, and `initialize` with a script) follow
up with one coalesced fill probe (10 s deadline) to record `guest_boot_id`,
ignoring fill probe failures. After any automatic probe gets `UNIMPLEMENTED`,
the runtime stops sending automatic probes while explicit `is_alive` and
`is_alive_async` calls still probe. Other fill-probe failures (such as
`PERMISSION_DENIED`) do not disable fill probes, so later successful guest calls
retry and each waits up to 10 s for its probe.

When a Substrate handle guest call (`exec`, `write_file`, `read_file_bytes`,
their `_async` forms, or `initialize` with a script) hits
`SandboxUnavailableError` or `ProcessLostError`, the runtime probes once (10 s
deadline) via `lost_sandbox_error` and raises `SandboxLostError` from the
original error when the probe confirms the sandbox is lost (`reason` in
`"crashed"`, `"deleted"`, `"unreachable"`, `"replaced"`, `"restarted"`). When those calls hit a crashed
`SandboxStartError`, the runtime raises `SandboxLostError` (`reason="crashed"`)
from it and probes once to populate `crash_reason`. Direct `Env` and `Client`
calls and `acquire` still raise `SandboxStartError`.

In tests, `MockBackendDriver.lose(sandbox_id)` makes `is_alive` return `False`
and guest calls raise `SandboxLostError(reason="unreachable")`;
`MockBackendDriver.replace(sandbox_id)` keeps guest calls succeeding while
`is_alive` returns `False`. Both raise `KeyError` for unknown or released IDs.

`check_egress` resolves hostnames from inside the environment and returns one
`EgressHostCheck` per hostname. `result == "nxdomain"` means that the policy
blocks the name, or that the name does not exist. It checks DNS only, and it
wakes a suspended environment:

```python
for check in await env.check_egress(["pypi.org", "github.com"]):
    print(check.hostname, check.result, check.ips)
```

To get a handle to an environment that already exists (no RPC is made):

```python
env = client.env("dev1")            # atespace defaults to "ate-env"
```

A freshly created (or suspended) environment starts serving on first
contact. Gate on readiness by retrying a trivial command:

```python
from ate_env_rl import EnvError, SandboxStartError

async def wait_until_serving(env, timeout=180):
    async with asyncio.timeout(timeout):
        while True:
            try:
                if (await env.shell("true")).exit_code == 0:
                    return
            except SandboxStartError:
                raise  # crashed, or no room: waiting will not help
            except EnvError:
                pass
            await asyncio.sleep(2)
```

### Ask about an image before creating from it

`image_status` reports the ActorTemplate derived for a digest-pinned image and the
state of its golden snapshot, the snapshot every environment on that image restores
from instead of booting: `NONE` (no template, or the template disables golden
snapshots), `PENDING` (baking; environments created now boot from the image),
`READY` (with the tag) or `FAILED` (with the reason). `ensure=True` creates the
template when it is missing, which starts the bake, and creates no environment.

```python
from ate_env_rl import GoldenSnapshotState

status = await client.image_status(image, ensure=True)   # starts the bake if needed
while status.golden is GoldenSnapshotState.PENDING:
    await asyncio.sleep(10)
    status = await client.image_status(image)
assert status.golden is GoldenSnapshotState.READY, status.golden_error
```

The template and atespace default as in `create`; `server_info().features` lists
`image_status` when the server serves it.

### Run shell commands

```python
result = await env.shell("echo hello && uname -a")
print(result.exit_code)   # int; 128 + signal number if killed by a signal
print(result.stdout)      # str (utf-8, invalid bytes replaced)
print(result.stderr)

result = await env.shell("tr a-z A-Z", stdin="shout\n", timeout=30)
```

`shell()` buffers all output in memory and returns after the command
exits. `stdin` (bytes or str) is fed to the command and then closed;
`timeout` (seconds or `timedelta`) kills the command with SIGKILL when
it elapses. For long-running, chatty, or interactive commands, use the
process API instead.

When the output stream breaks while the command runs (the router's
five-minute route timeout, a suspend and resume, an `ate-env-api`
restart), `shell()` reopens it from the bytes it has received, so the
output has no gap and no repeated byte. It retries `UNAVAILABLE`,
`DEADLINE_EXCEEDED`, `INTERNAL`, `ABORTED`, `CANCELLED` and `UNKNOWN` up
to 11 attempts in a row that deliver no message, waiting 50 ms doubling
to 2 s with ±20% jitter. It ends each stream itself 4 minutes after the
open, once its response headers have arrived, and reopens it.
`ate-env-api` sends them once the guest stream opens. An `ate-env-api`
from v0.3.0 or earlier sends them with the first message, so there a
silent stream has no 4-minute window, and a silent command (or
`Process.wait()`) fails after 11 route timeouts (55 minutes by default).
It never resumes a `SandboxStartError` or a closed client,
your cancel always propagates, and it never resends `StartProcess`. A
reopen wakes a suspended environment, so cancel the call before you
suspend on purpose, and bound it with `asyncio.timeout()`. If the guest
no longer has the process (a cold boot on resume, or the retention of
exited processes ran out), `shell()` raises `ProcessLostError`, a
retryable `InfrastructureError` and a `NotFoundError`. The `shell` span,
or the handle's `exec` span inside `SandboxHandle.exec`, records the
reopens after a failure as `ate_env.output_resumes`.

### Run background processes and stream output

```python
proc = await env.start_process(
    ["python", "train.py"],
    cwd="/workspace",
    env={"EPOCHS": "10"},
    timeout=3600,
)

# Follow output live; the last message carries the exit state:
async for out in proc.output(follow=True):
    if out.stdout is not None:
        print(out.stdout.decode(), end="")
    elif out.stderr is not None:
        print(out.stderr.decode(), end="", file=sys.stderr)
    else:
        print("exited:", out.exit.exit_code)

info = await proc.wait()             # or: block until exit without reading output
info = await proc.info()             # snapshot: state, pid, exit_code, timestamps
```

Notes:

- `output(follow=True)` blocks until the process exits — consume it
  under `asyncio.timeout()` or in a task you can cancel. Breaking out of
  the `async for` cancels the underlying RPC cleanly. It raises every
  stream failure to you: pass the bytes you received as the offsets of a
  new call to resume it.
- `wait()`, and `kill()` through it, resume a broken stream as `shell()`
  does and raise `ProcessLostError` when the guest no longer has the
  process. `kill()` raises it only from its wait: when `SignalProcess`
  itself answers `NOT_FOUND`, `kill()` raises a plain `NotFoundError`.
- Replay from a byte offset with `stdout_offset=` / `stderr_offset=`;
  without `follow` you get the output written so far and the stream ends
  (with an `exit` message only if the process has already exited).
- `env.process(process_id)` returns a handle to a process started earlier.

### Feed stdin and send signals

```python
proc = await env.start_process(["python", "-i"], stdin=True)
await proc.write_input(b"print(6 * 7)\n")      # stdin stays open across calls
await proc.write_input(b"exit()\n", close=True) # close=True sends EOF

server = await env.start_process(["./serve"])
await server.signal(Signal.HUP)                # any POSIX signal, to the process group
await server.signal(Signal.TERM)
info = await server.wait()
assert info.exit_code == 143                   # 128 + SIGTERM

info = await server.kill()                     # SIGKILL + wait; idempotent
```

Signals and stdin need a running process; once it has exited they raise
`ProcessExitedError`. `write_input()` on a process started without
`stdin=True`, or after `close=True`, raises `FailedPreconditionError`.
A process counts as exited when the command itself has ended, also while a
child it left in the background (`server &`) still runs. Once the exit is
reported, a signal, `kill()` and the timeout of the command no longer reach
that child: to stop it, run a command that kills it. The guest drops what
the child writes to the stdout or stderr of the command after that. The guest
waits at most 250 ms by default for a child that still holds them, so output
that a child carries for longer is missing from a result with exit code 0: the
reader of `exec > >(slow-filter)`, or the child of a command that forks and
exits (`setsid` as the command). The guest logs each such stream with the
process ID, and counts it in `ate_env_guest_process_output_detached_total`
(`--enable-metrics` on the guest, with reason `grace`, `timeout`, or
`drain_limit`). Pass `wait_for_output_eof=True` to `Env.start_process()`,
`Env.shell()`, `SandboxHandle.exec()`, or `SandboxHandle.exec_async()` to ask
the guest to wait for stdout and stderr EOF instead on a non-PTY process. For
`Env.start_process()` and `Env.shell()`, that wait is bounded by the command's
timeout (or the guest's default timeout when unset or zero), floored at the
output exit grace after the leader exits, and unbounded when both timeouts are
zero. On `SandboxHandle.exec()` and `SandboxHandle.exec_async()`,
`timeout_s=None` uses `default_timeout_s` (120 s by default) and `exec_async()`
stops at `timeout_s + 5.0` s (`RS-26`); use `Env.start_process()` or
`Env.shell()` when you need the guest default timeout or an unbounded wait.
While waiting, the process keeps its
concurrency slot and a background child holding stdout or stderr open delays
return until it closes them or the timeout expires; if the timeout expires
during the EOF wait, the guest detaches the open streams (`reason="timeout"`),
keeps `timed_out=False` and the leader's exit code, and leaves surviving
children alive. Older `ate-env-api` servers and older guest snapshots reject
`wait_for_output_eof=True` with non-retryable `InvalidArgumentError`
(`SandboxProtocolError` through `SandboxHandle`). Alternatively, make the
command wait for the child, send its output to a file, or raise
`--output-exit-grace` in the guest arguments of the ActorTemplate.

### Read and write files

Paths are absolute or relative to the environment's workspace. Reads and
writes stream in 64 KiB chunks, so file size is not bounded by memory:

```python
# Small files, in one call:
await env.write_file("/workspace/config.json", b'{"debug": true}\n')
data = await env.read_file_bytes("/workspace/config.json")

# Large files, streamed:
async for chunk in env.read_file("/workspace/results.bin"):
    process(chunk)

async def produce():
    for shard in shards:
        yield shard.to_bytes()

await env.write_file("/workspace/dataset.bin", produce(), mode=0o600)
```

`write_file` accepts `bytes`/`bytearray`/`memoryview` (chunked for you)
or any sync/async iterable of bytes chunks (sent as-is). Writing `b""`
creates an empty file. By default the file is replaced; pass a positive
`seek_offset=` to keep existing content and write starting at that byte
(the file is zero-extended if it is shorter):

```python
await env.write_file("/workspace/data.bin", patch, seek_offset=4096)
```

### Suspend and delete

```python
await env.suspend()                        # checkpoint to object storage and free the worker
await env.suspend(mode=SuspendMode.LOCAL)  # checkpoint to the node and free the worker; the upload follows
await env.delete()                         # remove permanently, in any state
```

A suspended environment keeps its filesystem and can be woken again just
by sending it guest traffic. On a template registered with
`ate-env manifest template --snapshot-fidelity rootfs`, it keeps the root
filesystem only: the wake boots it again, without its processes or the files
in `/tmp`, and `Env.is_alive()` then answers false on an `Env` that probed it
before the suspend, because the guest boot ID is new. `SuspendMode.LOCAL` returns once the snapshot is
on the worker's node and leaves the upload to object storage in the
background: the environment resumes on that node until the upload lands, its
status is `PAUSED` meanwhile, and a node lost before then takes the snapshot
with it. One park-and-resume cycle is cheaper this way, which is what a loop
that parks a sandbox between every command wants. The default,
`SuspendMode.DURABLE`, returns once the snapshot is in object storage and puts
no mode on the wire, so it works against an ate-env-api that predates the
field; such a server refuses `LOCAL` with `InvalidArgumentError`, and
`server_info().features` lists `suspend_mode` once a server serves it.
Deletion is permanent.

### Warm the nodes of a worker pool before a run

An image's first boot on a node pulls and unpacks the image and fetches the
golden snapshot; the boots after it restore in seconds. `warm_image()` pays
that first boot ahead of the run, on every node of one worker pool, through
ate-env-api: the server creates probe environments with the worker selector,
holds them until they run, reads the node each landed on, deletes them, and
repeats until every node has run the image. `list_placement_domains()` names
the pools, with the selector each one answers to; `template_name=` keeps the
pools that template's own worker selector matches, the ones a run on it can
address:

```python
domains = await client.list_placement_domains()          # needs the global viewer role
pool = next(d for d in domains if d.name == "pool-d0")
coverage = await client.warm_image(
    image, worker_selector=pool.selector, run_id="pf-0",
    on_probe=lambda p: print(p.id, p.node or p.error),
)
if not coverage.complete:
    print(f"{len(coverage.nodes)}/{coverage.wanted} nodes: {coverage.error}")
```

Pass `nodes=` when ate-env-api may not list workers (`ate-env manifest
access-policy --global` grants it). The server's defaults apply to the knobs
left 0: 2 probes per node, 3 rounds, a 10 minute probe timeout. Wait for the
golden with `image_status()` first when the run relies on it. The call lasts
for the rounds, minutes for a cold image, so give it a timeout above
`probe_timeout x max_rounds`; `coverage.waited` is the time its rounds spent
waiting for probe slots under `ate-env-api`'s `-warm-max-probes-per-node` cap
(default `2`, also the server's ceiling on `probes_per_node` alongside the
per-call limits of `8` probes per node and `256` probes per round). Keep the
default on small or busy pools; on larger pools, raise
`-warm-max-probes-per-node` on the `ate-env-api` Deployment so the cap times the
replica count fits within the real sandbox slots per node while leaving room for
concurrent golden bakes (see
[docs/deployment.md](../../docs/deployment.md#1-deploy-the-kubernetes-resources)).
Sweep `coverage.undeleted_probes`, the probe environments the server could not
delete (a probe whose resume failed ends `CRASHED`, which Substrate cannot
delete today), with `delete()` once the control plane takes the delete.

### Handle errors

All failures raise subclasses of `ate_env_rl.EnvError`:

| Exception | gRPC code | Typical cause |
| --- | --- | --- |
| `NotFoundError` | `NOT_FOUND` | unknown environment, process id, or file path |
| `InvalidArgumentError` | `INVALID_ARGUMENT` | empty id, missing routing metadata, empty command |
| `PermissionDeniedError` | `PERMISSION_DENIED` | file path escapes the workspace sandbox |
| `FailedPreconditionError` | `FAILED_PRECONDITION` | stdin not opened or already closed |
| `ProcessExitedError` | `FAILED_PRECONDITION` | signal or stdin write to a process that has exited (subclass of `FailedPreconditionError`) |
| `ProcessLostError` | `NOT_FOUND` | `shell()`, `wait()` or `SandboxHandle.exec` followed a process the guest no longer has (`.process_id`, `.received` output bytes); subclass of `NotFoundError` and `InfrastructureError`, retryable on a fresh environment |
| `SandboxStartError` | any, with the `ate-env-start-failure` trailer (or fleet create / pool-cap failure) | the environment cannot start: it crashed while waking (`.reason == "crashed"`, `FAILED_PRECONDITION`) or no worker had room for it (`"no-capacity"`, `RESOURCE_EXHAUSTED` from `ate-env-api`, or a local `FleetConfig.max_running_per_pool` wait timeout); retryable, on a fresh environment. On a Substrate `SandboxHandle`, crashed guest calls raise `SandboxLostError` instead. `SubstrateBackendDriver` also raises it on failed creates (`retryable=False` for unmarked `RESOURCE_EXHAUSTED` and `gc=failed` refusals; see below) |
| `SandboxLostError` | subclass of `SandboxUnavailableError` | a handle's sandbox is confirmed crashed, deleted, unreachable, replaced, or restarted (`.reason`, `.crash_reason`, `.status`); retryable on a fresh sandbox |
| `RpcError` | anything else | transport failures, `ALREADY_EXISTS`, actor still waking, … (`.code` holds the status) |

```python
from ate_env_rl import NotFoundError

try:
    data = await env.read_file_bytes("/no/such/file")
except NotFoundError:
    data = None
```

#### Derived-template quota and GC errors in the fleet

On `SubstrateBackendDriver` (used by `SandboxFleet` and `AsyncSandboxFleet`), `CreateEnvironment`
errors from derived-template quotas and template deletion behave as follows:

- **Quota refusal (`RESOURCE_EXHAUSTED` without `ate-env-start-failure`, `FL-111`):**
  `Client.create` raises `RpcError` with code `RESOURCE_EXHAUSTED`. On any unmarked
  `RpcError(RESOURCE_EXHAUSTED)` (including `--derived-templates-per-atespace` refusals), `acquire`
  stops on that attempt with no retry or sleep, records one `wire_claim` error sample, keeps the
  server message, and raises `SandboxStartError` with `retryable=False`, `reason=None`, and
  `__cause__` set to the `RpcError`. `warm_pool` (`setup`, `warm_images`, `warm_image`,
  `set_pool_replicas`) stops starting queued creates in that call, releases reservations for
  uncreated replicas, and raises `SandboxStartError` with `retryable=False` (preferred over any
  concurrent retryable `SandboxStartError` in the same call). Sibling actors already created are
  owned and pooled once `suspend()` succeeds (in the background for `wait=False`), or deleted on a
  failed `suspend()`, teardown, or drain. `classify_fault`
  records `(tier1_before_episode, other)`. Errors carrying the `ate-env-start-failure` trailer
  (`no-capacity` or `crashed`) arrive as `SandboxStartError` and stay retryable.
- **Template being deleted (`UNAVAILABLE`, `FL-112`):** When a derived template has `delete_time`
  set (`TG-8`) or a fresh `gc=deleting` mark (with template GC records enabled, `TG-18`, `TG-44`),
  `ate-env-api` waits up to 30 s per call and returns
  `UNAVAILABLE` (`derived template "<name>" is being deleted; try again`). `Client.create` sends no
  per-call gRPC deadline. `acquire` retries `UNAVAILABLE` across up to 4 attempts with 0.05 s,
  0.10 s, and 0.15 s backoff between attempts, whatever the message says (an `UNAVAILABLE`
  containing `already exists` is not a created actor), so one `acquire` can wait across four 30 s server
  waits (about 2 minutes, 120.3 s plus RPC overhead). The default `acquire_timeout_s` (180 s) covers
  all 4 waits. A later succeeding attempt returns the sandbox. After 4 failures, `acquire` raises
  `SandboxStartError` (`retryable=True`, server message preserved, `__cause__` set to the last
  `RpcError`), which `classify_fault`, `ate_env_client_faults_total` (`operation="acquire"`),
  `acquire` span attributes, and `RunReport.fault_classification` record as
  `(tier1_before_episode, transport_error)` against `infra_fault_rate`. A shorter positive
  `timeout_s` (or `FleetConfig.acquire_timeout_s`; `timeout_s=0` falls back to `acquire_timeout_s`)
  that expires during the driver's create loop cancels the call and raises `SandboxStartError`
  caused by `asyncio.TimeoutError`, classified as `(tier1_before_episode, create_timeout)`. In
  `warm_pool`,
  each replica makes one `create` attempt (up to one 30 s server wait), logs a `WARNING` with the
  server message, skips that replica without raising, and leaves the pool short.
- **Failed template delete (`gc=failed` `FAILED_PRECONDITION`, `FL-113`):** When `CreateEnvironment`
  returns `FailedPrecondition` matching
  `derived template "<name>" could not be deleted after <N> tries; delete the template or its record
  (ate-env-tmpl.<atespace>.<name>)` (DNS-1123 `<name>` and `<atespace>`, positive ASCII `<N>`,
  `TG-45`), `acquire` and `warm_pool` stop without retrying, keep the server message (naming the
  template and the ConfigMap record to delete) without the
  `"ActorTemplate '...' invalid or does not exist"` prefix, and raise `SandboxStartError` with
  `retryable=False` and `reason=None`. `warm_pool` also stops starting queued creates in that call,
  prefers a non-retryable refusal over a concurrent retryable `SandboxStartError`, and owns and
  pools any created sibling actors once `suspend()` succeeds (in the background for `wait=False`),
  or deletes them on a failed `suspend()`, teardown, or drain. `classify_fault` records
  `(tier1_before_episode, other)`. Store/feature refusals (`FL-37`, `FL-60`), missing templates,
  and direct-name creates whose derived template is gone (`TG-44`) stay unchanged.

`LookaheadWarmer` records a raised `SandboxStartError` in `WarmReport.errors` (or raises it when
`fail_fast=True`) and keeps the image's previous target, so each later call tries again while the
image remains in demand (and succeeds once quota or the template record clears). On a failed
`acquire` inside `run()`, `SandboxFleet.run()` stores the `SandboxStartError` in the returned list,
while `AsyncSandboxFleet.run()` re-raises it. Both record the fault in
`fleet.report.fault_classification` and `infra_fault_rate` (`FL-114`). Under the warming strategies
(`naive`, `sliding` (default), and `pipelined`), a `warm_pool` refusal tears down and raises
`SandboxStartError` out of `SandboxFleet.run()` before `acquire` (discarding earlier windows'
results) without recording the refusal in `fault_classification` or `infra_fault_rate`.

### Share one run id across a job's processes

Each `SandboxFleet` gets a random `run_id`. A training or eval job usually has
several processes (an orchestrator that plans and warms, workers that claim and
step). Set `FleetConfig.run_id` explicitly to the job's id (any DNS-1123 label
other than `"warm-pool"`, which is reserved for warm environments created by a
direct driver `warm_pool()` call without a `run_id`). Every process then
reports the same run id on handles, warm-pool environments, `ate_env.run_id`
spans, and `RunReport`, and recovery tooling knows the run id without listing:

```python
cfg = FleetConfig(
    run_id=os.environ["JOB_PREFIX"],   # explicit DNS-1123 run id
    label_environments=True,           # attach ate-env.dev/run-id + ate-env.dev/owner on server
)
fleet = SandboxFleet(cfg)              # generates unique fleet.owner (owner-<12 hex>)
```

`teardown(verify=True)` returns a `TeardownReport`: of the environments that the
reap targeted, the ones that still exist (`surviving`), counted per status
(`by_status`), plus `snapshot_delete_failures` (a mapping of run-owned snapshot
ID to error message for any snapshot whose teardown delete failed, stored as an
unaliased `dict`, empty by default). `report.clean` is true when `surviving` and
`snapshot_delete_failures` are both empty. It checks only what
this process's reap targeted, never another caller's environments in the same
atespace. An environment that `release()` or `release_all()` deleted before the
teardown is not a target of the reap, so the report does not include it. The
verify reads the targets with `ListEnvironments`, or with `GetEnvironment` per
id against an ate-env-api without that RPC. When the reap raises, the error is
raised as before and carries the report as `teardown_report`, or the verify's
error as `teardown_report_error` when the verify raises too. An environment
whose delete failed stays in each later report of the run until a verify reads
it as gone. The backend keeps these targets for the 64 most recently reaped
runs. `report.clean` is also true when `checked` is 0 and
`snapshot_delete_failures` is empty: no reap of the run was
recorded. A backend that cannot verify raises `NotImplementedError` after the
reap, which is then complete.

#### Server-side labeling and cross-process reap / verify

By default (`label_environments=False`), `run_id` stays in the client, no
`GetServerInfo` check runs for `"labels"`, and `teardown()` cleans up only what
this process created. To enable cross-process cleanup across hard kills
(`SIGKILL` or node preemption), enable the metadata store on `ate-env-api` (see
[Server setup for fleet labeling and reaping](../../docs/deployment.md#server-setup-for-fleet-labeling-and-reaping))
and set `label_environments=True`:

- **Per-start `owner` uniqueness:** Leaving `owner=None` generates a fresh
  random `owner-<12 lowercase hex>` per fleet instance (`fleet.owner` on both
  `SandboxFleet` and `AsyncSandboxFleet`). When setting `FleetConfig.owner`
  explicitly (for example `<pod-name>-<start-id>`), give every process start its
  own unique value. Reusing a bare pod name across container restarts gives both
  the dead and restarted processes the same labels, so `reap_by_label(owner=...)`
  deletes the live worker's sandboxes and `reap_orphans(alive_owners=...)`
  misses the dead worker's sandboxes. A child process created with `os.fork()`
  inherits the parent fleet's `owner` and must construct its own fleet instance.
- **In-process vs cross-process teardown:** `fleet.teardown()` remains scoped to
  the environments created by that fleet instance (`owner`), leaving sibling
  owners sharing the same `run_id` untouched. To reap a dead worker or an aborted
  run from another process, call `reap_by_label` or `reap_by_label_async`:

  ```python
  from ate_env_rl import reap_by_label, verify_by_label

  # Reap one dead worker (or omit owner= to reap the whole run), then verify across
  # informer propagation (recommended settle_s=5.0) and re-reap on survivors.
  for _ in range(3):
      reap_report = reap_by_label(endpoint, run_id="job-1", owner="worker-a-1")
      if not reap_report.ok:
          raise RuntimeError(f"Reap failed for {reap_report.failed}")
      report = verify_by_label(endpoint, run_id="job-1", owner="worker-a-1", settle_s=5.0)
      if report.clean:
          break
  else:
      raise RuntimeError(f"Environments still surviving after retries: {report.surviving}")
  ```

- **Sweeping orphans (`reap_orphans` / `reap_orphans_async`):** Sweeps only
  environments carrying both `ate-env.dev/run-id` and `ate-env.dev/owner`
  (unlabeled and non-fleet-labeled environments, as well as any environment with
  `create_time is None`, are never touched). Pass either `alive_runs=[...]` (run
  mode) or both `run_id=...` and `alive_owners=[...]` (owner mode). `min_age_s`
  defaults to `60.0` s so newly started workers are spared. Age is checked
  against the caller's UTC clock, so protection is lost if clock skew exceeds
  `min_age_s`. Callers must also build their alive list less than `min_age_s`
  before calling `reap_orphans`. Pass `dry_run=True` to preview matches without
  deleting.
- **CLI (`ate-env-fleet` / `python -m ate_env_rl.cli`):** Exposes five
  subcommands using `--endpoint` (default `$ATE_ENV_API_TARGET` or
  `127.0.0.1:7777`), `--atespace` (default `ate-env`), `--auth-token-file`
  (default `$SUBSTRATE_ENV_AUTH_TOKEN_FILE` or `$SUBSTRATE_ENV_AUTH_TOKEN`),
  and optional `--deadline-s` (without `--deadline-s`, cleanup jobs should set
  their own timeout). Flag abbreviations are disabled; `--run-id` and
  `--alive-run` require a DNS-1123 label, and `--owner` and `--alive-owner`
  reject commas and whitespace (even though `FleetConfig.owner` accepts
  arbitrary label values):
  - `ate-env-fleet reap --run-id <id> [--owner <owner>] [--dry-run] [--json]`
  - `ate-env-fleet reap-orphans (--alive-run <id> [--alive-run <id> ...] | --run-id <id> --alive-owner <owner> [--alive-owner <owner> ...]) [--min-age-s <sec>] [--dry-run] [--json]`
    (`--alive-run` and `--alive-owner` each take one id; repeat the flag once
    per id rather than comma-separating, and watch stderr for warnings when an
    alive value matches no listed environment)
  - `ate-env-fleet verify --run-id <id> [--owner <owner>] [--settle-s <sec>] [--json]`
  - `ate-env-fleet check --atespace <a>` (checks both `"labels"` on
    `GetServerInfo` and `ListEnvironments` permission independently)
  - `ate-env-fleet runs --atespace <a> [--json]` (groups fleet-labeled
    environments by `(run_id, owner)` with count and oldest `create_time`;
    text output escapes `\`, `\t`, `\r`, and `\n`, and `--json` is recommended
    for machine parsing)
  - Exit codes: `0` on success (including `--dry-run`), `1` on delete failures
    or surviving environments, `2` on invalid arguments, unsupported server, or
    RPC errors, `130` on `SIGINT`, and `143` on `SIGTERM` (on `SIGINT` or
    `SIGTERM`, some deletes may have completed without a report; run
    `ate-env-fleet verify` to check remaining environments). Simultaneous
    signals within `1` s coalesce cleanly; post-signal async cleanup is bounded
    to `5` s, and a follow-up `SIGINT` or `SIGTERM` at least `1` s later aborts
    hung cleanup right away (`SIGTERM` takes precedence over `SIGINT`).
  - Exit `0` from `reap` only means every listed environment was deleted and
    does not guarantee the run is clean under informer eventual consistency.
    Run `verify --settle-s 5` and re-reap on exit `1`:

    ```bash
    for _ in 1 2 3; do
      ate-env-fleet reap --run-id job-1 --owner worker-a-1 || exit $?
      ate-env-fleet verify --run-id job-1 --owner worker-a-1 --settle-s 5 && exit 0
      rc=$?; [ "$rc" -eq 1 ] || exit "$rc"
    done
    exit 1
    ```

- **Security and operational limits:**
  - **Attribution rather than authorization:** The atespace and bearer token are
    the authorization boundary. Any caller with a valid token for an atespace
    can supply any label or reap any run in that atespace. `reap_by_label` does
    not check owner liveness. Stop the owner first, or the live owner sees
    `NotFoundError` on deleted sandboxes and keeps creating new ones.
  - **No UID precondition on delete:** The pre-delete label check inspects the
    labels returned by `ListEnvironments`, and `DeleteEnvironment` has no UID
    precondition. An environment ID recreated by another run between list and
    delete is deleted.
  - **Informer eventual consistency (`EM-D`, `EM-G`):** `ListEnvironments` with
    `label_selector` reads from each `ate-env-api` replica's ConfigMap informer,
    so newly created environments can take a moment to appear across replicas.
    Use `verify_by_label(..., settle_s=5.0)` and re-reap on survivors.
  - **Crash-between-writes (`EM-E`) and `ForkEnvironment`:** If `ate-env-api`
    crashes between creating the Substrate actor and writing its ConfigMap, or
    when `ForkEnvironment` creates copies (`proto/ateenv/v1alpha/env.proto`),
    those environments carry no labels and are invisible to label reap/verify.
  - **Read-only `kubectl` fallback:** `envstore` stores caller labels as JSON
    in ConfigMap `data["labels"]`, rather than Kubernetes labels, so
    `kubectl get -l` on custom/fleet keys returns nothing. Operators without an
    API token can inspect ConfigMaps directly (note `.metadata.name` is
    `ate-env.<atespace>.<id>`, rather than the raw environment id):

    ```bash
    kubectl -n <ate-env-api-namespace> get configmaps -l ate-env.dev/atespace=<atespace> -o json \
      | jq -r '.items[] | (.data.labels // "{}" | fromjson) as $l | select($l["ate-env.dev/run-id"] == "<run-id>") | [.metadata.name, ($l["ate-env.dev/owner"] // "")] | @tsv'
    ```

### Expire leaked environments with a fleet time to live

Set `FleetConfig.time_to_live_s` (defaults to `None`, minimum
`ate_env_rl.config.MIN_TIME_TO_LIVE_S` = `90.0` s, maximum
`ate_env_rl.config.MAX_TIME_TO_LIVE_S` = `9_223_372_036.0` s, validated
synchronously) to attach a server-side deadline to every environment a fleet
creates:

```python
cfg = FleetConfig(
    backend="substrate",
    time_to_live_s=90.0,
)
```

When `time_to_live_s` is set, cold and warm creates pass `time_to_live`.
`SubstrateBackendDriver` tracks every owned environment (active, warm-pooled,
and while `suspend()` runs) and renews it on a staggered `T / 3` schedule after
an initial random delay in `[T / 6, T / 3)`. Each `set_time_to_live` call uses
a `10.0` s timeout. Failed renewals retry with jittered exponential backoff (`1`
s, `2` s, `4` s, capped at `5.0` s) without blocking rollouts, with fleet-wide
shared outage backoff limiting retry probes when multiple environments fail
together. Up to 16 renewals run concurrently, ordered by earliest expiration
deadline.

`ate-env-api` must run with `--environment-store=configmaps`. `preflight()`,
`setup()`, `preflight_report()`, and the first create or warm check
`GetServerInfo` for the `time_to_live` feature (`UNIMPLEMENTED` fails the
check). When `label_environments=True` is also enabled, both checks share a
single `GetServerInfo` RPC.

Steady-state renewal sends `3N / T` writes/s across `N` environments, so one
`ate-env-api` replica supports at most `N <= QPS * T / 3` before counting
creates and deletes (the default `defaultEnvironmentStoreQPS` is 50 with a burst
of 100). `setup()` and `run()` log a warning when the planned rate `3N / T`
exceeds 25 writes/s (half of a single default replica's 50 QPS limit).

The fleet-wide longest safe server outage or network partition is
`2T / 3 - timeout - max_backoff - max(0, N - burst) / QPS` (with `timeout` = 10
s and `max_backoff` = 5 s). On one default replica at `T = 90` s, this bound is
`45` s up to `N <= 100` environments and drops continuously above `burst`.

When `SubstrateBackendDriver` owns its clients (the default for both
`SandboxFleet` and `AsyncSandboxFleet`), renewals run on a dedicated
`LoopRunner` thread (`ate-substrate-driver-ttl`) with its own `Client`. Blocking
the caller's asyncio event loop does not delay renewals on that path. Native
C/C++ extensions that hold the Python GIL longer than the safe outage window can
still pause the dedicated renewal thread.

When `AsyncSandboxFleet` wraps a driver built with an injected `client`,
renewals run on the caller's event loop instead of a separate thread. Blocking
that event loop longer than
`2T / 3 - timeout - max_backoff - max(0, N - burst) / QPS` risks losing live
environments.

### Concurrency

One `Client` multiplexes any number of concurrent operations over a
single HTTP/2 connection — handles and methods are safe to use from
multiple tasks:

```python
results = await asyncio.gather(
    env.shell("make test"),
    env.shell("make lint"),
    other_env.shell("make build"),
)
```

### Grow the task list while the job runs

`load_tasks()` replaces the fleet's tasks. A worker that is handed an episode
nobody planned, or a trainer that streams batches from a prompt source, calls
`add_tasks()` instead: it appends, returns the new `Task` objects and, once
`plan()` has run, extends the plan with their images. It warms nothing, and
a `run()` already in progress does not run the added tasks (`fleet.tasks` is
a snapshot). Task ids must be new: `add_tasks` raises `ValueError` and adds
nothing if an id is already in the fleet or repeats within the call.
`load_tasks()` follows the same rule within its list: it raises `ValueError`
and keeps the tasks loaded before if an id repeats. It also recomputes an
existing plan.

Both take `Task` objects, dataset rows (dicts), or a task source.

A row gives its image and id from `image_field` and `id_field`. Each takes one
dotted path (`"metadata.docker_image"`), several paths tried in order, or a
callable `row -> value`. By default:

- the image comes from `image`, then the R2E-Gym and SWE-bench keys
  (`docker_image`, `image_name`, the same under `metadata`, and under the
  `env_config.entry` a trainer wraps a row in). A one-element list, as a
  columnar dataset returns, is unwrapped.
- the id comes from `task_id`, `id` or `instance_id`. A blank or binary
  value is skipped.

A dotted path reads a literal key of that name first, such as a flattened
`metadata.docker_image` column, and descends into `metadata` when that key
is missing or blank. A field you name replaces the defaults: it does not fall
back to them.

The whole row becomes `Task.metadata`, and its `template` key, when set, the
task's ActorTemplate. A row with no image or no id, or whose callable field
raises, raises `ValueError` with the row's position and what was tried. The
fleet never makes up an id from a row's position, because `acquire()`,
results and reports need ids that name the row in your data.

A source is any object with a `load()` method that returns `Task` objects
(`TaskSource`): `ListSource(items, image_field=, id_field=)` over a list, and
`JsonlSource(path, image_field=, id_field=, limit=)` over a UTF-8 JSON-lines
file, which names the file and line of a bad row. `load()` is synchronous:
`AsyncSandboxFleet.load_tasks` runs it on the event loop thread, so for a
remote source (`gs://`, Hugging Face) load it on a thread and pass the list:
`tasks = await asyncio.to_thread(source.load)`, then `fleet.load_tasks(tasks)`.

Two more sources read from outside the process:

- `SweBenchSource(dataset=, split=, limit=, offset=, keep_row=, revision=, name=)`
  reads a SWE-bench-style Hugging Face dataset (default
  `R2E-Gym/SWE-Bench-Verified`), reading only the `offset`/`limit` slice into
  memory; `datasets` still downloads and prepares the whole config. `split` is
  a plain name such as `test`, and an `offset` past the end reads no tasks. It
  needs the `datasets` package (`pip install datasets`), imported when `load()`
  runs. `keep_row=True` also stores a copy of the row under
  `Task.metadata["ds"]`, which the R2E-Gym adapter (`ate_env_rl.adapters.r2egym`) needs.
- `ImageListSource(path)` reads an image manifest, one image per line with `#`
  comments; each task's id is its image.

`JsonlSource` and `ImageListSource` take a local path or a `gs://` object.
`gs://` is read with `google-cloud-storage` when it is installed, else with
`gcloud storage cat` or `gsutil cat`; `read_bytes(path)` does the same for your
own files. A `gs://` object is downloaded whole: `limit` does not bound the
transfer. An object name with `*`, `?` or `[` is read with
`google-cloud-storage` only, since the command line would expand it.

```python
from ate_env_rl import ImageListSource, JsonlSource, SweBenchSource

def r2e_id(row):
    return f"{row['repo_name']}@{row['commit_hash'][:12]}"

fleet.load_tasks(rows)                                               # SWE-bench rows: instance_id, image_name
fleet.load_tasks(rows, id_field=r2e_id)                              # R2E-Gym
fleet.load_tasks(JsonlSource("tasks.jsonl", image_field="metadata.docker_image", limit=100))
fleet.load_tasks(JsonlSource("gs://my-bucket/r2e/train.jsonl", id_field=r2e_id))
fleet.load_tasks(SweBenchSource(limit=50, keep_row=True))          # pip install datasets
fleet.load_tasks(ImageListSource("images.txt"))                    # warm a fixed image set

new = fleet.add_tasks(next_batch)                    # Task objects, rows or a source
fleet.warm_images(sorted({t.image for t in new}), wait=False)
```

### Size warm pools

A warm pool's depth is its image's share of `max_concurrent`, not its task
count. At most `max_concurrent` claims are in flight, so an image with a tenth
of the tasks needs about a tenth of `max_concurrent` warm replicas:

```text
replicas = clamp(round(max_concurrent × tasks_image / tasks_total),
                 1, min(tasks_image, max_warmpool_replicas))
```

`plan()` and `setup()` share the budget among all images. `warm_images()`
shares it among the images it is given, so a window of the `sliding` and
`pipelined` strategies is sized for the claims it serves. `warm_images(imgs,
replicas=n)` still sets the depth directly. For RL, where the G rollouts of one
problem claim at the same time, `warm_per_task=True` gives every task its own
replica up to `max_warmpool_replicas`:

```python
FleetConfig(max_concurrent=64, max_warmpool_replicas=16, warm_per_task=True)
```

`setup()` and `warm_images()` warm up to `warm_parallelism` (16) images at
once. A failed image does not stop the others: the first error is raised once
every image was tried.

`warm_parallelism` counts images, not creates: 16 images of 20 replicas each can
send 320 creates at once. `warm_create_budget` caps the warm creates in flight
across all images, on `SandboxFleet` and `AsyncSandboxFleet`. The Substrate
driver applies it; with a driver that cannot, such as the mock driver, the fleet
logs a warning and the budget has no effect. A create that waits for a slot does
not start once a teardown, `unwarm_image()` or a shrinking `set_pool_replicas()`
began for its pool. A changed budget applies to the warm calls that start after
the change; earlier warm calls keep the slots they already hold. It is unset by
default, which leaves each pool's own limit of 16 creates.

```python
FleetConfig(warm_parallelism=16, warm_create_budget=64)
```

`fleet.wait_pools_ready(timeout_s)` waits until each warmed image's pool holds
the replicas the last `setup()`, `warm_images()`, `warm_image()` or
`set_pool_replicas()` asked for, and returns the `ready` and `target` counts per
image as `PoolReadiness`. It returns at the timeout without raising and starts
no warm-up, so a training loop can start with the pools it got. A pool whose
backend cannot count it (`ready` is None) does not hold the wait. A pool that
cannot fill, for example after a failed warm, holds the wait until the timeout.
`timeout_s` and `poll_s` must be numbers, and `poll_s` must be above zero, or
the call raises `ValidationError`. An acquire takes its sandbox out of the pool,
so wait before acquiring.

```python
fleet.warm_images(images, wait=False)
for image, pool in fleet.wait_pools_ready(timeout_s=300).items():
    if not pool.met:
        print(f"{image}: {pool.ready}/{pool.target} warm")
```

### Keep environments on the worker pools that hold their image

`FleetConfig.node_selector` is sent as the per-environment `worker_selector` on
every create: labels the worker pool must carry, which Substrate ANDs with the
template's own selector, so it narrows the template's pools and never widens
them, and holds for the environment's wakes. `FleetConfig.placement` adds labels
per task image, merged over `node_selector`: the placement plan that keeps an
image's environments on the pools whose nodes already hold it.

```python
FleetConfig(
    node_selector={"ate-env/workerpool": "c4"},
    placement={"ghcr.io/org/django@sha256:…": {"ate-env/domain": "d0"}},
)
```

Both are empty by default, which leaves the template's selection alone.
`placement` applies to creates that carry a digest-pinned `rootfs_image`; a task
routed through `image_templates` or `Task.template` sends no image, thus only
`node_selector` applies to it. `client.get(id).node` reports the node an
environment landed on.

On pools where each worker holds one actor (for example one actor per GPU
worker), set the opt-in `FleetConfig.max_running_per_pool` (`int` for a uniform
cap per placement pool, or `dict[str, int]` keyed by canonical sorted `k=v,...`
selector (unsorted comma-separated `k=v` keys are canonicalized at config time
and padded, duplicate, or malformed keys are rejected), non-`"default"`
`ate-env/domain` value, sole non-`"default"` selector value, or `"default"` for
an empty selector; lookup checks canonical key first, then non-`"default"`
`ate-env/domain`, then sole non-`"default"` value, leaving unmatched pools and
`{}` uncapped). Each distinct canonical worker selector is tracked in its own
bucket (so `{"ate-env/domain": "d0"}` and `{"ate-env/domain": "d0", "tier": "hot"}`
have separate counters even when both match a `"d0"` cap). Slots are reserved
conservatively for each in-flight acquire and checked-out handle (including a
warm-claimed handle before its first guest wake); unclaimed warm-pool replicas
do not hold a slot. `release()`, `recycle()`, `teardown()` (for pre-reap
handed-out handles), acquire/setup errors, and cancellations free slots once
cleanup completes. On `SubstrateBackendDriver`, a failed `delete` or `recycle`
is caught and logged without raising (keeping the actor owned for `reap`), so
the fleet's local reservation is freed while `teardown()` reaps remaining owned
actors (a second `teardown()` after a failed `reap()` clears the reservation as
well); a `CancelledError` or raising backend keeps the slot held until a retry
or `teardown()`. Waits are bounded by `timeout_s` (`None` or `0` falls back to
`acquire_timeout_s`) and fail fast with a retryable `no-capacity`
`SandboxStartError` (`FL-117`) without calling `backend.acquire`. Note that in
`run()`, workers take a global `concurrency` slot before the pool slot, so a
full pool can hold `concurrency` slots (head-of-line blocking idle pools) and
queued pool-cap timeouts count toward `infra_fault_rate`.
`fleet.running_per_pool()` returns a snapshot of currently reserved/checked-out
counts for capped, non-zero pools keyed by canonical selector (or `{}` when
disabled). Because other processes and direct data-plane wakes can still occupy
workers outside the fleet, consider enabling `--wake-no-capacity-grace` on
`ate-env-api` (default `0`, off) alongside `max_running_per_pool`.

`fleet.preflight_report()` checks the setup without warming anything and
returns a `PreflightReport`: a `connectivity` check (ate-env-api answers,
accepts the token, and answers in the atespace), one `image:<image>` check per
loaded image whose creates derive a template (its golden snapshot's state;
failed when the bake failed, or when neither the base template nor the derived
template exists), and a `placement` check (failed when, for the worker selector
of some loaded image's creates, no pool of the base template with nodes
matches: the base template's pools, narrowed by `node_selector` and the image's
`placement` labels, as for the image pre-flight below; ate-env-api needs the
global viewer binding to list them). The placement check reads only the base
template's pools: an image routed through `image_templates` adds no selector,
and no check reads the pools of the templates it routes to. When
`label_environments=True` or `time_to_live_s` is set, `labels` and
`time_to_live` checks verify `GetServerInfo` support as well (sharing one RPC
when both are enabled; `UNIMPLEMENTED` marks them `failed`). Other checks whose
RPC the server does not serve are `skipped`. A failed check is reported, not
raised: `report.ok`, `report.failed`, and `report.check(name)` read it, and
`preflight_report(strict=True)` raises `PreflightError` naming the failed
checks. `preflight()`, which `setup()` and `run()` call, runs the connectivity
check and any configured server feature checks, raising on failure. The observer
records the call as the phase `preflight_report`.

For loaded digest-pinned derived images, `preflight_report()` appends disk
headroom checks (`disk:<domain>` or `disk`) after `placement` and server feature
checks, and optional pull-permission probes (`pull:<scope>`) last:

- **Disk headroom (`node_disk_budget_bytes`, `image_sizes`, `unpack_factor`,
  `disk_headroom_fraction`):** Reuses the single `ListPlacementDomains` call to
  sum estimated unpacked image bytes per matched placement domain. Compressed
  bytes per derived image come from `image_sizes[image]` first, then from the
  maximum positive integer in `Task.metadata["image_bytes_compressed"]` across
  loaded tasks without `Task.template`. Unpacked bytes are
  `math.ceil(compressed * unpack_factor)`. `unpack_factor` defaults to `2.5`
  (use `3.0` for heavier datasets such as R2E-Gym). Images without a known size
  are never treated as zero: a domain whose known bytes fit reports `skipped`
  with the unknown count, while a domain whose known bytes already exceed its
  usable budget reports `failed`. When the server populates
  `PlacementDomain.node_cache_bytes` (positive usable unpacked image-cache bytes
  per node, already excluding `atelet` watermarks), it takes precedence over
  `node_disk_budget_bytes` with `disk_headroom_fraction` defaulting to `0.0`.
  Otherwise `node_disk_budget_bytes` (a single `int` or per-domain mapping
  keyed by `<worker_namespace>/<name>` or `<name>`) supplies the raw budget with
  `disk_headroom_fraction` defaulting to `0.20` (matching `atelet`'s 80%
  image-cache low watermark, or pass any value in `[0.0, 1.0)`). When neither the
  server nor `node_disk_budget_bytes` provides a budget, the domain check is
  `skipped`.
- **Pull permission (`check_pull=True`):** Opt-in (`False` by default so default
  `preflight_report()` stays read-only). When enabled, sends at most one
  `CheckImagePull` RPC per unique repository scope (`<host>/<project>/<repo>`
  for `*.pkg.dev` Artifact Registry repositories with at least three non-empty
  path segments, normalized registry host otherwise) and worker selector, capped
  at 4 in flight with a 210 s per-call timeout (so a report with `N` probes can
  take up to `ceil(N / 4) * 210 s` when the server does not answer). Each probe
  tests one representative image under
  `atelet`'s credential provider using an ephemeral disabled-golden template
  without starting a golden snapshot bake. Because `atelet` caches unpacked
  layers by digest, a node that already holds that digest skips the registry and
  reports `ok` (noted in the check's `detail`). After the probe, the server
  deletes the ephemeral actor and template. Any resource cleanup could not
  delete is appended to `detail` (`undeleted_actor` / `undeleted_template`).
  Older servers without `CheckImagePull` report `skipped`.

```python
report = fleet.preflight_report(
    strict=True,
    check_pull=True,
    node_disk_budget_bytes=192 * 1024**3,
    unpack_factor=3.0,  # e.g. for R2E-Gym
)
```

`FleetConfig(preflight=True)` warms those pools before the run: `run()` puts
every loaded task's digest-pinned image on every node of the pools its creates
can land on (the base template's pools, narrowed by `node_selector` and the
image's `placement` labels), through ate-env-api's `WarmImage`, before the
strategy starts, so the run's first boot of an image on a node is a restore,
not a pull. It is the `PreflightWarmer` below with the plan built from the
fleet's own configuration; a task with `Task.template`, an image routed
through `image_templates` and an image not pinned by digest send no rootfs
image and are skipped. A pool whose nodes run fewer environments than the
two probes per node bounds the probes. ate-env-api needs the global viewer
binding (`ate-env manifest access-policy --global`) to list the pools;
without it, or when the listing fails after two repeats of a transient
failure, `run()` raises `PreflightError` before any task runs.
A pass that `setup()` made is not made again by the `run()` that follows it
for the same images, whatever it returned. `teardown()` ends that, and so
does a `run()` whose coverage is not complete: the next `run()` warms again.
A `run()` makes one pass at most: the `setup()` that the `naive` strategy
calls inside `run()` uses the pass of that `run()`, also a short one.
An incomplete pre-flight is logged and the run goes on with cold first boots
where it is short: the coverage is `fleet.preflight_coverage`, and the run
report carries its summary under `environment.substrate.preflight` and the
phases `preflight_images`, `ensure_template`, `preflight_golden` and
`preflight_probe`. The summary also has `waited_ms`, the time the pass's
calls waited for probe slots that other passes held, and
`goldens_not_ready`.

The pre-flight waits for each image's golden snapshot (up to 30 minutes
without progress), so a run over many new images starts late. Five knobs on
`FleetConfig` change the pass; they do nothing without `preflight=True`:

| Field | Default | Meaning |
| --- | --- | --- |
| `preflight_probes_per_node` | `2` | Probes one round starts per node of a pool, 1 to 8. A pool's `node_slots` bounds it. ate-env-api refuses a value above its `-warm-max-probes-per-node` (2 unless raised): each warm call then fails, and the pairs are reported short with that reason. |
| `preflight_rounds` | `3` | Rounds per (image, pool) before the pair is reported short, 1 to 10. |
| `preflight_probe_timeout_s` | `600` | Budget of one probe on the server: create, resume, node read (the delete has the server's own 60 s). At least a microsecond, at most 315,576,000,000 (the range of a protobuf `Duration`). |
| `preflight_golden_timeout_s` | `1800` | How long the pass waits for the goldens while none becomes ready or fails. The wait ends at this time, also when it is shorter than the 10 s between polls. |
| `preflight_golden` | `"wait"` | `"wait"`: wait for each golden, then probe the image whether or not the golden is ready. `"skip"`: do not wait; probe at once, so the layers are on the nodes and the goldens keep baking (the coverage is not `complete`). `"fail"`: wait; do not probe an image whose golden is not ready, and raise `PreflightError` before any task runs when one is not. |

With `"fail"` the error comes at the end of the pass, so the images whose
goldens are ready are on their nodes by then; the error's `coverage`
attribute is the pass's `PreflightCoverage` (None on a `PreflightError`
that no pass made, such as a missing viewer binding). The fleet records that
coverage as it does for a pass that returns: in `fleet.preflight_coverage`,
in the run report, and as a warning that names the probes left undeleted.
An image list too large for one pass (10,000 images with the default run
id) is warmed in batches, and each batch has its own golden wait. With
`"fail"` the pass stops at the first batch that has an unready golden, and
the error says how many images it left out.

```python
FleetConfig(strategy="sliding", preflight=True, node_selector={"ate-env/workerpool": "c4"})
FleetConfig(strategy="sliding", preflight=True, preflight_golden="skip", preflight_rounds=5)
```

### Warm the nodes before a run with `PreflightWarmer`

`FleetConfig(preflight=True)` (above) runs this from `SandboxFleet.run()`; use
the class directly for a plan from `swebench-loader plan-placement`, a pass
ahead of the job, or a caller that drives `acquire` and `release` itself.

An image's first boot on a node pulls and unpacks the image and fetches the
golden snapshot; the boots after it restore in seconds. `PreflightWarmer` pays
that first boot before the run, for every image on every node of the worker
pools that will run it. It takes an image placement plan (`image-placement.json`
from `swebench-loader plan-placement`: each image assigned to placement
domains, worker pools a per-environment worker selector addresses) and drives
the low-level `Client`:

```python
import asyncio
from ate_env_rl import Client, ImagePlacement, PreflightWarmer

async def main():
    client = Client("127.0.0.1:7777")
    plan = ImagePlacement.from_file("image-placement.json")
    warmer = PreflightWarmer(client, plan, run_id="pf-7", probes_per_node=2)
    coverage = await warmer.run()
    coverage.write("preflight-coverage.json")
    if not coverage.clean:           # complete, and no probe left behind
        print(coverage.shortfall())  # what is missing, or the probes to sweep
    await client.close()

asyncio.run(main())
```

It ensures each image's derived template (`client.image_status(ensure=True)`),
which starts the golden bake, then warms every domain in parallel: as soon as
an image's golden is ready it runs one `client.warm_image()` call for the
image in the domain, in which ate-env-api creates probe environments with the
domain's worker selector, round after round, until every node of the domain
has run the image once, holding each probe until it runs (the layers and the
golden snapshot are on its node by then), reading its node and deleting it.

A plan entry (`PlacementEntry`) may also carry an optional `template` field to
warm `(base_template, image)` pairs against different base templates in one pass
(omitting it uses `PreflightWarmer(..., template_name=...)` or the server
default). When an entry sets `template`, the corresponding `GoldenRecord` and
`ImageCoverage` records carry that name in `base_template` so reports distinguish
multiple templates that share one `rootfs_image`. A domain warms
`image_concurrency` (4) images at once; a domain's `node_slots`,
when the plan has it, caps that at `node_slots // probes_per_node`; across
calls ate-env-api caps the probes in flight per node of one worker selector
(`-warm-max-probes-per-node`, 2 unless raised, also the most it takes for
`probes_per_node`), so calls beyond the cap wait for slots on the server and
the coverage's `waited_ms` sums the wait. A call the control plane cuts off
is repeated with its own run id, for up to `probe_timeout` and nine attempts,
unless its stream showed every node already; a pair's coverage is the sum of
its attempts. The server deletes the probes of a call that broke when it can,
but it holds a call's probes in memory only: an `ate-env-api` that restarted
under the call leaves them. The pass cannot tell, so it lists every probe a
broken call streamed under `undeleted_probes`, and each warning about a
cut-off call carries the call's run id (its probes are
`<run id>-<round>-<slot>`; the ones not yet streamed are in no list). `run_id`
with the `-<domain>-<image>-<attempt>` indexes the pass appends (the plan
indexes of the pairs the pass warms, in base 36) is at most 20
characters. `golden_timeout` (30 min) gives up on the goldens still
baking once none became ready or failed for that long (or per pair from poll
slot acquisition when `golden_timeout_resets_on_progress=False`, bounded to
`golden_poll_width` concurrent polls); a template with goldens disabled
is recorded as `none` and warmed by cold boots.

`PreflightCoverage` is the result: per image the golden's state, per domain
the nodes seen and per image the nodes covered, probes, rounds and failures;
`complete` says whether the run can expect warm first boots everywhere. A
probe whose delete failed, or that a call streamed before it broke off, is
listed under its image's `undeleted_probes` (and
in `coverage.undeleted_probes`, which `shortfall()` names): it holds a node
slot until swept with `ate-env delete`. `run()` returns normally then and
`complete` stays `True`; gate on `coverage.clean`, which is `complete` with
no probe left behind.
`write()` produces the same `preflight-coverage.json` (`schema_version: v1`) as
the Go loader's pre-flight writes, so the two reports read alike. An
`Observer` passed in records the phases `ensure_template`, `preflight_golden`
and `preflight_probe`. The probes are deleted: `plan-placement` keeps each
node's assigned images under atelet's image-cache GC low watermark, so the
layers stay until the run.

### Follow a trainer's batch stream with `LookaheadWarmer`

An RL trainer owns its step loop. It knows the next batch or two ahead, and
with off-policy staleness it may still be claiming for a batch it dispatched
`max_staleness` steps ago. `LookaheadWarmer` keeps each image's pool sized for
exactly the batches in flight:

```python
from ate_env_rl import LookaheadWarmer

warmer = LookaheadWarmer(fleet, keep_finished=max_staleness)  # cap = max_warmpool_replicas
warmer.add(0, {img: n * G for img, n in batch0}, wait=True)   # start-up barrier
warmer.add(1, counts_of(batch1))      # warms while step 0 runs
...                                   # dispatch, fleet.acquire(task) per episode
warmer.add(2, counts_of(batch2))
warmer.finish(0)                      # kept for keep_finished more finishes, then drained
warmer.close()                        # drains every pool it asked for
```

Each step's counts are its demand. An image's target is the sum of the
*unclaimed* demand of live steps and the last `keep_finished` finished steps,
capped at `cap`, and it is applied as the pool's idle size. Before each call
the warmer reads how many sandboxes the fleet acquired per image since the last
one (`fleet.acquired_count(img)`, warm or cold) and takes them off the steps'
demand, oldest step first. Rollouts already served are not warmed for again,
even when `cap` is below the demand and most of them were cold creates, and
finishing a step drops only what its rollouts did not acquire, never the
replicas of steps still live. Images change in parallel (`warm_parallelism`). A failed image lands in
the returned `WarmReport.errors` and is retried on the next call, or is raised
with `fail_fast=True`. On a `SandboxFleet`, `add_async` / `finish_async` /
`close_async` run off the event loop. On an `AsyncSandboxFleet`, they await the
fleet's async pool methods on the caller's event loop so gRPC channels stay on
their owning loop. Pass `SnapshotPoolKey(source_snapshot)` alongside image
strings in `counts` to warm snapshot-keyed pools without colliding with an image
of the same name (see [Snapshots and forks in a fleet](#snapshots-and-forks-in-a-fleet)).

The warmer sizes pools with `fleet.set_pool_replicas(img, n)` (shrinking deletes
idle paused actors only), reads them with `fleet.pool_size(img)` (None when the
driver cannot tell) to trim recycled surplus, and counts claims with
`fleet.acquired_count(img)`.

`LookaheadWarmer(fleet, egress_policy=P)` sizes only the pools of `P` and
counts only the acquires of `P`'s pools. With `egress_policy=None` or omitted
it sizes and counts the pools of `FleetConfig.egress_policy` when the fleet
has one, or of tasks without a policy otherwise. A trainer with several
policies runs at most one warmer for each policy key. A trainer that grades
with `fresh_eval_env` runs a second warmer with `egress_policy=EgressPolicy()`,
and the first warmer's demand excludes the grades. When
`FleetConfig.egress_policy` is `EgressPolicy()` (deny-all),
`LookaheadWarmer(fleet)` and `LookaheadWarmer(fleet, egress_policy=EgressPolicy())`
share one pool key, so that fleet uses a single warmer whose demand includes
the grades.

### Snapshots and forks in a fleet

`SandboxFleet`, `AsyncSandboxFleet`, and `SandboxHandle` expose snapshot and
fork lifecycle calls through `BackendDriver` (`SubstrateBackendDriver` and
`MockBackendDriver`). Sync methods submit through `LoopRunner.run`, and
`RuntimeGuestHook` stays limited to guest calls. Custom `BackendDriver`
subclasses inherit default snapshot and fork methods that raise
`NotImplementedError`, and the fleet passes `source_snapshot` to `acquire` and
pool methods only when set.

```python
from ate_env_rl import FleetConfig, SandboxFleet, Task

def setup_task(task, handle):
    handle.exec("git checkout -- . && pip install --no-index -e .", check=True)

cfg = FleetConfig(
    backend="substrate",
    run_id="job-1",
    label_environments=True,
    task_setup_snapshot=setup_task,
    task_setup_snapshot_ttl_s=3600.0,
)
with SandboxFleet(cfg) as fleet:
    task = Task(id="t1", image="docker.io/library/python@sha256:...")
    snap = fleet.ensure_task_snapshot(task)
    seeded = fleet.acquire(task, source_snapshot=snap.id)
    result = fleet.fork_with_snapshot(snap.id, 4)  # FleetForkResult(handles, source_tag)
    fleet.release([seeded, *result.handles])
```

- **Saving snapshots (`SandboxHandle.snapshot` / `snapshot_async`):** Call
  `handle.snapshot(name, *, time_to_live=None, labels=None, shared=False)` to
  save a `SnapshotInfo`. When `shared=False`, the fleet tracks the snapshot for
  `teardown()` regardless of `FleetConfig.label_environments`. When
  `label_environments=True` and `shared=False`, the fleet merges
  `FLEET_RUN_ID_LABEL` and `FLEET_OWNER_LABEL` into a copy of `labels`
  (rejecting reserved keys and more than 30 caller labels with
  `ValidationError`, and omitting `FleetConfig.labels`). When
  `label_environments=False` or `shared=True`, run labels are omitted. Any
  successful call evicts a matching `ensure_task_snapshot` cache entry for that
  ID. When `shared=True`, a successful call also clears any stale run-owned
  tracking for that ID, and `teardown()` spares the snapshot. Failed or
  cancelled calls leave the snapshot untracked.
- **Acquiring from a snapshot and recycling:** `acquire(..., source_snapshot=...)`
  (and `AsyncSandboxFleet.acquire_batch(..., source_snapshot=...)`) bypasses
  derived image-template creation and image warm pools, omits `template` and
  `rootfs_image` on `Client.create`, and sends only `node_selector` as
  `worker_selector`. It applies `egress_policy` (with `Task.egress_policy`
  precedence), `labels`, `time_to_live` (with renewal tracking), and
  `max_running_per_pool`. Calling `recycle` on a cold snapshot-seeded handle
  deletes it and records a `release` phase. A handle claimed from a
  snapshot-keyed warm pool returns to that snapshot pool unless
  a recycle check failed or was interrupted, the reuse limit was reached,
  `set_egress_policy` ran, or the handle was marked lost.
- **Forking (`fork` / `fork_with_snapshot`):** Both accept a live
  `SandboxHandle` or a `source_snapshot` string, plus `count=0` (inferred from
  `ids` when given), `ids`, `id_prefix`, `snapshot_id`,
  `snapshot_time_to_live`, and `worker_selector`. `fork` returns
  `list[SandboxHandle]`, and `fork_with_snapshot` returns
  `FleetForkResult(handles, source_tag)`. Every copy is registered for
  `release`, `release_all`, `teardown`, and `RunReport`, and `Observer` records
  a `fork` phase. Calling `recycle` on a forked handle deletes it.
  `ForkEnvironment` creates copies with no labels and no environment deadline,
  so forked copies do not enter TTL renewal and are invisible to
  `reap_by_label` and `verify_by_label`. A named snapshot created with
  `snapshot_id` is caller-managed and spared by `teardown()`. Set
  `snapshot_time_to_live` or call `delete_snapshot` to remove it. When
  `max_running_per_pool` is set, `fork` reserves slots atomically in the target
  pool (explicit `worker_selector`, else the source handle's selector, else
  `"default"` for a snapshot source) and fails fast with a `no-capacity`
  `SandboxStartError` when a valid copy count exceeds the cap.
- **Listing, deleting, and teardown:** `list_snapshots(*, label_selector=None,
  include_internal=False, page_size=0, page_token="")` returns `SnapshotPage`,
  and `delete_snapshot(name, *, force=False)` returns `None` while propagating
  `FailedPreconditionError` and `NotFoundError`. A successful delete or
  `NotFoundError` drops the snapshot from teardown tracking and evicts any
  matching `ensure_task_snapshot` cache entry. `teardown()` deletes tracked
  run-owned snapshots with `force=False` after reaping environments and warm
  pools, treats `NotFoundError` as gone, and continues past individual errors.
  Failed deletes stay tracked for a later `teardown()` and appear in
  `TeardownReport.snapshot_delete_failures` when `verify=True`. With
  `verify=False`, `teardown()` returns `None` and logs one warning per failed
  snapshot delete. If `reap` raises, `teardown()` skips snapshot deletion and
  keeps every snapshot tracked.
- **Cross-process snapshot reap (`reap_snapshots_by_label` /
  `reap_snapshots_by_label_async`):** Mirrors `reap_by_label` for crashed runs.
  It validates arguments before any RPC, requires `"snapshot_policy"` on
  `GetServerInfo` (raising `PreflightError` naming
  `--environment-store=configmaps` when absent or `UNIMPLEMENTED`), pages
  `Client.list_snapshots` with `page_size=100` and `include_internal=False`,
  confirms every returned snapshot carries all selector labels, supports
  `dry_run=True`, and deletes with `force=False` and bounded `concurrency`
  (default 16) without retrying failures. `NotFoundError` counts in
  `ReapReport.already_gone`, and `deadline_s` bounds `GetServerInfo`, listing,
  and deletes. Reap environments first (or rely on deferred deletion under
  `--environment-store=configmaps`) and stop the target owner before calling.
- **Snapshot warm pools (`SnapshotPoolKey`):** Pass
  `SnapshotPoolKey("snap-1")` to `LookaheadWarmer.add`, `set_pool_replicas`,
  `unwarm_image`, `pool_size`, and `acquired_count` (`warm_image` and
  `warm_images` reject `SnapshotPoolKey` with `ValidationError`). Snapshot pools
  stay separate from image pools of the same string, stay isolated per egress
  policy, appear in `wait_pools_ready()`, and drain during `teardown()` before
  run-owned snapshots are deleted. Without `--environment-store=configmaps`, an
  in-flight `wait=False` warm `suspend()` (the default for
  `LookaheadWarmer.add` and `add_async`) still borrows the snapshot during
  `teardown()`, so `DeleteSnapshot(force=false)` fails with
  `FailedPreconditionError` and the snapshot stays tracked for retry. Pass
  `wait=True`, call `wait_pools_ready()`, or retry `teardown()` once the
  suspend finishes. With `--environment-store=configmaps`, deletion is
  deferred.
- **Task setup hook and secret boundary (`ensure_task_snapshot`):**
  `ensure_task_snapshot(task, *, name=None, labels=None, time_to_live=None)`
  deduplicates concurrent callers per `(task.id, task.image, task.template)`,
  runs `FleetConfig.task_setup_snapshot(task, handle)` once, saves the snapshot
  with `shared=False`, releases the setup handle, and caches `SnapshotInfo`.
  When `name` is `None`, it generates `task-<sha256[:12]>-<8 random hex>` from
  `f"{task.id}\0{task.image}\0{task.template or ''}"`. Before acquiring, it
  validates `task`, `name` (DNS-1123 label without `fork-` prefix), a copy of
  `labels` (`EM-4` limits: up to 30 non-reserved entries when
  `label_environments=True`, or 32 when false), and `time_to_live` (`0` or
  `[1e-6, MAX_TIME_TO_LIVE_S]` seconds) with `ValidationError`.
  `task_setup_snapshot_ttl_s` requires `[1e-6, MAX_TIME_TO_LIVE_S]` seconds. An
  explicit `time_to_live` (including `0`) overrides
  `task_setup_snapshot_ttl_s`. When a snapshot's `expire_time` is at or before
  the current UTC time (naive datetimes treated as UTC), `ensure_task_snapshot`
  skips caching it or evicts the cached entry and reruns setup. The old snapshot
  ID stays tracked for `teardown()` in case the server has not swept it yet
  (reusing the same explicit `name` before the tag is removed fails with
  `ALREADY_EXISTS`). On `SandboxFleet`, the hook runs on the caller
  thread and an awaitable return value is closed and raises `TypeError`. On
  `AsyncSandboxFleet`, async hooks are awaited and sync hooks run in a worker
  thread with the setup handle's sync calls bridged onto the caller's event
  loop. Put only shared,
  task-level setup (repository checkout, dependency installs, build caches, and
  public fixtures) inside `task_setup_snapshot`. Every rollout cloned from the
  snapshot inherits its filesystem and memory, so inject per-rollout secrets,
  API tokens, credentials, rollout IDs, and unique random seeds only after
  `acquire(..., source_snapshot=...)` or `fork(...)` returns.

### RL rollouts and benchmark adapters

[USER_GUIDE.md](USER_GUIDE.md) covers what is specific to RL: overlapping
sandbox claims with policy decoding (`AsyncSandboxFleet.acquire_batch`), and
grading candidates with `ate_env_rl.adapters` (`SweBenchAdapter`). The VeRL
example in [`examples/verl_swebench`](../../examples/verl_swebench) uses both.

The R2E-Gym adapter (`ate_env_rl.adapters.r2egym`) propagates SDK infrastructure faults instead
of turning them into agent observations:

- **Propagated faults:** `InfrastructureError` (`SandboxStartError`, `SandboxUnavailableError`,
  `SandboxLostError`, `SandboxProtocolError`, `CommandStartError`) propagates from `env.step()`,
  commands, file copies, setup, and `compute_reward()`, keeping its `retryable` flag
  (`compute_reward()` returns no reward). Non-`InfrastructureError` handle exceptions also propagate
  without latching.
- **Per-episode latch (`TX-13`, `FL-94`):** `SandboxLostError` (of any reason), `SandboxStartError`
  with `reason == "crashed"`, or any `retryable == False` `InfrastructureError` blocks further calls
  on that environment. Trainers retry retryable lost-sandbox faults on a fresh sandbox and classify
  per-call `CommandStartError` and `SandboxProtocolError` separately rather than masking them as
  sandbox loss.
- **Clearing the latch:** Acquire a new handle, or rebind a new `sandbox_id` through `reset()`.
- **Live sandbox outcomes (`TX-3`):** In-guest non-zero exits and command timeouts stay R2E-Gym
  `(output, exit code)` results.

### Observability

Three layers, all off the hot path when disabled. The base install has
no telemetry dependency; the optional layers need extras. The
repository-wide guide, with ate-env-api, the guest, collectors, Cloud
Trace and the HTML report tool, is
[docs/observability.md](../../docs/observability.md):

```bash
pip install './clients/python[tracing,metrics]'
```

**Run report** (always on, no dependency). After `fleet.run(...)`,
`fleet.report` is a `RunReport` with per-phase count, total and max
(`preflight`, `plan`, `preflight_images`, `ensure_template`, `preflight_golden`, `preflight_probe`, `warm_pool`, `acquire`,
`fork`, `process`, `recycle`, `release`, `teardown`), claims, task outcomes and
warm replicas:

```python
fleet = SandboxFleet(FleetConfig(backend="mock", strategy="naive"))
fleet.load_tasks(tasks)
fleet.run(process_fn)
print(fleet.report.summary())          # table, same shape as agent-sandbox-rl (run() logs it only at DEBUG)
fleet.report.to_dict()                 # JSON-ready
fleet.report.write(os.environ["REPORT_DIR"])   # <strategy>_<n>tasks_<stamp>.txt/.json
```

`release_errors` counts releases whose delete failed. `release()` logs the
failure and does not raise, so cleanup never stops a trainer, but it is
recorded: the `ate_env_client.release` span and the
`ate_env_client_release_seconds` sample get status `error`, the fleet counts
it in `ate_env_fleet_release_failures_total`, and the environment stays owned
by the driver, so `teardown()` (the run's reap) tries the delete again and
raises `InfrastructureError` if it still fails. An environment that is
already gone (NotFound) counts as released. `RunReport.to_dict()["ttl"]` reports
`late_renewals`, `lost_held`, and `lost_pooled`, matching
`report.ttl_late_renewals`, `report.ttl_lost_held`, and
`report.ttl_lost_pooled` (`report.summary()` appends a `ttl:` line when any of
these counts is nonzero).

`fault_classification` groups failed tasks into the three fault tiers
(`tier1_before_episode`, `tier2_policy`, `tier3_during_episode`) and computes
`infra_fault_rate` against `ObservabilityConfig.target_rate` (default `0.02`,
`null` on empty runs). Teardown failures stay in `release_errors` and never
enter `fault_classification`.

`write` never overwrites a report: when the name is taken (another report in
the same second, for example from a Ray worker that shares the directory), it
appends `-1`, `-2`, ... Runs on one fleet do not overlap: a second `run()`
while one is in progress raises `RuntimeError`.

`AsyncSandboxFleet.run` also fills `fleet.report`, but only with the phases
inside `run()`: `acquire`, `process`, `release` (and `ensure_template` on the
first use of an image; with `FleetConfig(preflight=True)`, `preflight_images`,
`preflight_golden` and `preflight_probe` when `setup()` did not run the
pre-flight first). With `async with fleet:`, `setup()` and `teardown()`
run outside `run()`, so their `preflight`, `plan`, `warm_pool` and `teardown`
phases go to the Prometheus series and spans but not to the report; the exit
awaits `teardown()` and then `close_async()`, which closes the backend on the
event loop (`close()` blocks the calling thread). `release_all()` (awaitable
on `AsyncSandboxFleet`) releases each handle not yet released or recycled and
returns how many it released. A handle stays in the fleet until its release
succeeds, so after an error, an interrupt or a cancellation a second call
retries the rest. The sync `SandboxFleet.run`
does setup and teardown inside the run, so its report has every phase.

With `FleetConfig(exit_hooks=True)` a `SandboxFleet` that is not torn down
tears down once at interpreter exit or on `SIGINT`/`SIGTERM`, then calls the
handler that was installed before (for the defaults: `KeyboardInterrupt` on
`SIGINT`, the default action of `SIGTERM`), also when the teardown fails. If a
teardown fails or is interrupted, the `atexit` hook remains to retry at
interpreter exit. The retry runs the reap again; the Substrate driver's reap
does not retry a delete that failed. Signals whose disposition is `SIG_IGN`
are not intercepted.
All such fleets share one `atexit` hook and one handler per signal. The
handlers are installed only from the main thread, and the last teardown on the
main thread restores earlier handlers (leaving any handler installed after
ours). The hooks do nothing in a forked child (a data-loader worker, for
example): only the process that made the fleet tears it down. Because signal
handlers run synchronous teardown on the main thread, a signal arriving while
non-reentrant backend or observer locks are held can hang; processes should
allow fallback termination via `SIGKILL` if necessary. `AsyncSandboxFleet`
refuses `exit_hooks=True` with a `ValueError`
([#31](https://github.com/gke-labs/env-rl/issues/31)), because the
hooks run the sync teardown, which cannot reach clients that belong to the
caller's event loop. Tear an async fleet down yourself:

```python
async def main() -> None:
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    loop.add_signal_handler(signal.SIGTERM, stop.set)
    fleet = AsyncSandboxFleet(config)
    try:
        ...  # the run; check stop.is_set() between steps
    finally:
        await fleet.teardown()
        await fleet.close_async()
```

**Prometheus** (`metrics` extra; `ObservabilityConfig.enable_metrics`).
The default, `None`, records the series whenever `prometheus_client` is
importable, whether from the `metrics` extra or another package (Ray
installs it, so inside a Ray trainer the series are on unless you set
`enable_metrics=False`), and otherwise logs one INFO message; `True` asks
for them, so a missing `prometheus_client` logs a WARNING; `False` turns
them off. The `ate_env_client_*` switch is process-global and one-way: once
any fleet in the process enables metrics, the client histograms keep
recording, even for a later fleet with `enable_metrics=False`. The fleet records
`ate_env_fleet_phase_latency_seconds`, `ate_env_fleet_task_latency_seconds`,
`ate_env_fleet_run_latency_seconds`, `ate_env_fleet_claims_total`,
`ate_env_fleet_tasks_total`, `ate_env_fleet_warm_replicas`,
`ate_env_fleet_release_failures_total`, `ate_env_fleet_faults_total`
(`strategy, backend, tier, category`),
`ate_env_fleet_ttl_late_renewals_total` (`backend`), and
`ate_env_fleet_ttl_lost_environments_total` (`backend, state`), and the client
records `ate_env_client_faults_total` (`operation, tier, category`, lazily
registered on first fault observation across the 14 classified client and handle
operations) alongside `ate_env_client_{acquire,exec,suspend,warm_claim,release}_seconds`
(`warm_claim` is the time to validate a warm claim; the resume itself happens on the
first guest request, so it lands in the first `exec` when `ENV_BENCH_MODE=off`, or in
`ttfi` and `ready_to_first_command` when `ENV_BENCH_MODE` is `measure` or `trace`).
Each `SandboxHandle` also records, with `status` and `source` labels,
`ate_env_client_ttfi_seconds` (time to first instruction: from the ask for a
sandbox, before any slot wait, to the first command being issued; when
`ENV_BENCH_MODE` is `measure` or `trace`, `SandboxHandle` runs a `true`
readiness probe (shared across concurrent `exec_async` callers on the same
handle) before recording `ttfi` and `ready_to_first_command` so both
include the server-side boot/wake wait instead of the first `exec`, plus one
`true` round trip even on an already-awake sandbox; in `off` mode no extra
probe runs and `ate_env_api_create_to_ready_seconds` sizes that wait; the Go
client in `clients/go/env.go` runs no probe, so Python and Go `ttfi` differ in
bench modes), and
`ate_env_client_{grade,read_file,write_file}_seconds` for those operations.
A command counts as grading only when `exec(..., phase="grade")` says so. The
R2E-Gym adapter tags the commands of `compute_reward`, `SweBenchAdapter` tags
its test command step, and the SWE-bench benchmark driver tags its reward step.
To count commands by name again, set
`SandboxHandle.DEFAULT_GRADE_COMMAND_MARKERS` (empty by default) to substrings
such as `("run_tests.sh", "/eval.sh")`; `phase=""` opts a command out.
Every `ate_env_client_*_seconds` histogram has buckets from 10 ms to 600 s
and a pair of gauges, `ate_env_client_<op>_max_seconds` and
`ate_env_client_<op>_min_seconds` with the same labels, that hold the exact
largest and smallest observation of the process, since a histogram can only
place them inside a bucket. The reporter keeps their process-lifetime value
when the series starts inside the run window or rises/falls across it, and
leaves them 0 otherwise.
Collectors register on the first metrics-enabled `Observer`, never at
import. Labels are limited to `phase`, `backend` (`substrate` or `mock`),
`family` (the task's repo family, see `ate_env_rl.observability.repo_family`),
`strategy`, `status` (`ok`, `error`, or `cancelled` for a cancelled or
interrupted block), `tier`, `category` (the 13 closed fault-tier pairs),
`operation` (the 14 classified client and handle span suffixes), and `state`
(`held` or `pooled` on `ate_env_fleet_ttl_lost_environments_total`);
environment ids, run ids, commands, paths, error text and image tags never
become labels. `family` has at most
`ate_env_rl.observability.MAX_FAMILIES` (64) values per process: the first 64
repo families keep their name and later ones are reported as `other`, so a
dataset with thousands of repos does not grow the series without limit.
A repo whose family is `other` or `unknown` is labelled `other_repo` or
`unknown_repo`, so it is never confused with the overflow or no-family value.
A repo already named like an escaped value gets one more suffix
(`other_repo` -> `other_repo_repo`), so two repos never share a label.
`repo_family` takes `metadata["repo"]` or parses a SWE-bench image name: set
`metadata["repo"]` for non-SWE-bench datasets (e.g. R2E-Gym); otherwise
their family is `unknown`.

The warm-replica gauge adds up across fleets in one process: each fleet
moves it by its own changes. A backend driver belongs to one fleet; a second
fleet on the same driver takes over its claim and warm events and logs a
warning.

Expose the series with:

```python
from ate_env_rl.observability import serve_metrics
serve_metrics(9095, addr="127.0.0.1")  # /metrics on the default registry, local only
```

`serve_metrics` listens on all interfaces (`0.0.0.0`) unless you pass
`addr`; a scraper in the cluster needs that, but on a laptop or a
host-network pod it exposes `/metrics` to the network. A busy port raises
`OSError` (`EADDRINUSE`), for example when two Ray workers on one node both
call `serve_metrics(9095)`: give each process its own port. Pass
`registry=` (a `prometheus_client.CollectorRegistry`) to `serve_metrics` and
to `Observer` to keep the `ate_env_fleet_*` series off the global registry.

**Tracing** (`tracing` extra; off by default). The client emits
OpenTelemetry spans and sends the W3C trace context to `ate-env-api`, so
you can see whether time goes to the client, the API server or Substrate.
Either fleet switch turns on tracing for the whole fleet, under one
service name:

```python
from ate_env_rl import Client, FleetConfig, ObservabilityConfig, TracerConfig

FleetConfig(observability=ObservabilityConfig(enable_tracing=True))   # service "ate-env-fleet"
FleetConfig(tracing=TracerConfig(enable_tracing=True))                # service "ate-env-client"
# Both on: ObservabilityConfig.trace_service_name wins ("ate-env-fleet" here).
FleetConfig(tracing=TracerConfig(enable_tracing=True, trace_service_name="trainer"),
            observability=ObservabilityConfig(enable_tracing=True))
FleetConfig(tracing={"enable_tracing": True})                         # a plain dict also works
Client("localhost:7777", tracer_config=TracerConfig(enable_tracing=True))  # client only
```

`TracerConfig` fields:

| Field | Default | Meaning |
| --- | --- | --- |
| `enable_tracing` | `False` | Emit spans and propagate the trace context. |
| `trace_service_name` | `"ate-env-client"` | OTel resource `service.name` of the client's own OTLP provider (case 2 below). Spans are always named `ate_env_client.<op>`. In a fleet with `ObservabilityConfig.enable_tracing` also on, `ObservabilityConfig.trace_service_name` takes precedence (logged at DEBUG). |

One `fleet.run(...)` is one trace:

```
ate_env_fleet.run
  ate_env_fleet.acquire
    ate_env_client.acquire
      ate_env_client.create_environment
  ate_env_fleet.process
    ate_env_client.exec
  ate_env_fleet.release
    ate_env_client.release
      ate_env_client.delete_environment
  ate_env_fleet.teardown
    ate_env_client.reap
```

- **Spans.** `Client`, `SandboxHandle` and the Substrate backend emit
  `ate_env_client.<op>` spans, for example `create_environment`, `acquire`,
  `exec`, `write_file`, `read_file` and `release`. Their attributes (below)
  hold ids, the executable name and sizes. The executable name is the first
  command word of the command line's first simple command, after leading
  `NAME=value` assignments and redirections (`cmd1 && cmd2` records `cmd1`);
  nothing is recorded when an assignment's value or a redirection target holds
  `$` or a backtick, when a redirection has no target or is followed by an
  operator, for an arithmetic command, when the command word holds `{` or `[`
  (a brace expansion can expand into arguments), when the name is longer than
  255 bytes, or for an argv list whose first item is an assignment. Quoted
  characters are never shell syntax. They
  never hold command arguments, file content or image tags. A command that
  fails with `check=True` marks its `exec` span as an error. Failing
  `ate_env_fleet.acquire`, `ate_env_fleet.process`, and classified
  `ate_env_client.<op>` spans also attach `ate_env.fault.tier` and
  `ate_env.fault.category`, plus structured-only `ate_env.fault.detail` on
  tier 1 and tier 3 spans (omitted on tier 2 spans).
- **Propagation.** Every gRPC call on a channel the client creates carries
  the W3C `traceparent` / `tracestate` (never baggage), so `ate-env-api`
  can continue the trace. A caller-owned `Client(channel=...)` gets spans
  but not the header: add `ate_env_rl.telemetry.TraceContextInterceptor`
  subclasses to your channel yourself.
- **Nesting.** Client spans nest under the caller's current span, including
  across the fleet's worker threads and background event loop.

**Span attributes.** Substrate identities use Substrate's own keys (its
`ateattr` keys), so a backend can join a client span to Substrate's logs,
traces and lifecycle records without a mapping. Client-only fields use the
`ate_env.` prefix.

| Key | Value | On |
| --- | --- | --- |
| `ate.actor.name` | environment id (the Substrate actor name) | every span of one environment: `Client` spans, `acquire`, `release`, `exec`, `write_file`, `read_file` |
| `ate.atespace` | atespace | `Client` spans; `exec`, `write_file`, `read_file` when the runtime has one (Substrate) |
| `ate.template.name` | template name | `create_environment`, `ensure_template`, `acquire`, `warm_pool` |
| `ate.template.atespace` | template atespace, when given | `create_environment` |
| `ate_env.run_id` | fleet run id | `exec`, `write_file`, `read_file`, `acquire`, `warm_pool`, `reap` |
| `ate_env.command.executable` | executable name only | `exec` |
| `ate_env.exit_code`, `ate_env.timed_out` | exit state | `exec`, `shell` (`Env.shell`) |
| `ate_env.first_command` | `true` on the first `exec` of each acquired sandbox | `exec` |
| `ate_env.file.path`, `ate_env.file.size` | path and size in bytes | `write_file`, `read_file` |
| `ate_env.replicas` | warm pool size | `warm_pool` |
| `ate_env.rootfs_image` | image reference without its tag | `create_environment` |

`Client` spans also carry `rpc.system.name` (`grpc`), `rpc.method` (the full
gRPC method, for example `ateenv.v1alpha.EnvironmentService/CreateEnvironment`),
`server.address` and `server.port`, and have kind `CLIENT`. These are the keys
that otelgrpc puts on the `ate-env-api` server spans and the Go client's spans.
Like otelgrpc, the client reads `OTEL_SEMCONV_STABILITY_OPT_IN` once at import:
`rpc/old` gives the older `rpc.system`, `rpc.service` and the short
`rpc.method` (`CreateEnvironment`), and `rpc/dup` gives both sets, with the full
`rpc.method`. Set it to the same value for the client and for `ate-env-api`.

**Time to first instruction.** For a fleet `SandboxHandle`, `ttfi` runs from
the start of `ate_env_client.acquire` to the start of the `ate_env_client.exec`
span with `ate_env.first_command=true` and the same `ate.actor.name`. `ttfic`
runs from the same start to that span's end. In `ENV_BENCH_MODE=off`, the first
`exec` span includes the wake wait. In `measure` and `trace`, the `true` readiness
probe moves that wait into `ttfi`. In all modes, `ttfic` includes the wait.

In `measure` and `trace`, each `exec_async` caller's `timeout_s` covers the
readiness probe. If `StartProcess` reports `UNAVAILABLE`, that budget also
covers the check for sandbox loss. If time runs out during this check, the
caller may get `CommandTimeoutError` (a timed-out result with `check=False`)
instead of `SandboxUnavailableError`, leaving the handle unmarked as lost.
This is most likely when the remaining time is shorter than the server's
`ProbeRunningBudget` (3 s by default).

**Where spans go.** The client never installs the process-global
OpenTelemetry `TracerProvider`. Its tracers choose a provider each time a span
starts, so there are two cases:

1. **Your application configures OpenTelemetry** (the usual case). Install
   your SDK `TracerProvider` and exporters as you normally do, before or after
   you create the client: the order does not matter, also when
   `OTEL_EXPORTER_OTLP_ENDPOINT` is set. From the moment your provider is
   installed, client spans go to it and nest under your spans.
2. **Your application does not configure OpenTelemetry.** Set
   `OTEL_EXPORTER_OTLP_ENDPOINT` (or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`). On
   the first client span, the client builds its own `TracerProvider` with
   service name `trace_service_name`, which batches spans to an OTLP/gRPC
   exporter and is shut down (flushed) at exit. It is never made the global
   provider, so you can still install yours later (case 1). Configure the
   exporter with the standard OpenTelemetry environment variables, for
   example:

   ```bash
   export OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317
   export OTEL_EXPORTER_OTLP_HEADERS="authorization=Bearer <token>"
   # Also: OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, OTEL_EXPORTER_OTLP_INSECURE,
   # OTEL_EXPORTER_OTLP_CERTIFICATE, OTEL_EXPORTER_OTLP_TIMEOUT, ...
   ```

   **Size the batch processor for wide runs.** With the SDK defaults, the
   processor queues at most 2048 spans and exports 512 every 5 s. When the
   queue is full it drops spans. A 500-wide RL step emits a few thousand spans
   in seconds, so raise the limits, for example:

   ```bash
   export OTEL_BSP_MAX_QUEUE_SIZE=16384        # default 2048
   export OTEL_BSP_SCHEDULE_DELAY=1000         # ms between exports, default 5000
   export OTEL_BSP_MAX_EXPORT_BATCH_SIZE=2048  # default 512; at most the queue size
   ```

   Each dropped span logs the SDK warning `Queue full, dropping Span.` (logger
   `opentelemetry.sdk._shared_internal`). If you see it, the trace is
   incomplete: raise the limits before you read latencies from it. In case 1,
   the same variables apply to an SDK `BatchSpanProcessor` that you create
   without arguments.

If neither applies (no provider and no OTLP endpoint), spans are created but
not exported, and nothing is sent over the network.

Without the extra, `import ate_env_rl` never loads OpenTelemetry. Enabling
tracing then logs one error naming the missing extra, and the client keeps
working without spans.

### Develop against a local guest daemon (no cluster)

The guest daemon example serves the process and filesystem services
standalone, so the whole guest path minus the proxy can run locally:

```bash
go run ./examples/guest-daemon --listen 127.0.0.1:8090 --workspace "$(mktemp -d)"
```

```python
client = Client("127.0.0.1:8090")
env = client.env("anything")            # daemon ignores the routing metadata
print(await env.shell("uname -a"))
await client.close()
```

Lifecycle calls (`create`, `get`, …) are unavailable in this mode — only
`ate-env-api` implements them.

See [examples/python-quickstart](../../examples/python-quickstart/README.md) for a complete
program against a real ate-env-api.

## Development

```bash
cd clients/python
python3 -m venv .venv
.venv/bin/pip install -e '.[dev]'
.venv/bin/pytest                    # unit tests (in-process fake server)
```

### Regenerating gRPC stubs

Generated code under `src/ate_env_rl/_gen/` is committed. After changing
`proto/ateenv/v1alpha/*.proto`, regenerate from the repo root:

```bash
./clients/python/scripts/gen-protos.sh      # or: make python-protos
```

Keep the `grpcio-tools` pin, the regenerated stubs, and the `protobuf`
dependency floor in `pyproject.toml` in sync: stubs generated by a newer
protobuf require a matching or newer runtime.

### Integration tests without a cluster

```bash
go run ./examples/guest-daemon --listen 127.0.0.1:8090 --workspace "$(mktemp -d)"
ATE_ENV_GUEST_TARGET=127.0.0.1:8090 .venv/bin/pytest tests/e2e
```

### Full-stack tests against a cluster

With a cluster running Agent Substrate (including
[substrate PR #1183](https://github.com/agent-substrate/substrate/pull/1183),
required for the gRPC guest data plane — see the note under
"How it works") and a deployed ate-env-api built from current main:

```bash
kubectl -n ate-env port-forward svc/ate-env-api 17777:7777 &
ATE_ENV_API_TARGET=127.0.0.1:17777 .venv/bin/pytest tests/e2e/test_full_stack.py
```

`ATE_ENV_TEMPLATE` optionally overrides the ActorTemplate used for the
test environment; `ATE_ENV_READY_TIMEOUT` (default 180s) bounds the wait
for the environment to start serving. `ATE_ENV_ROOTFS_IMAGE`, a digest-pinned
image that has `sh`, enables the create-from-image test, which runs that
image unmodified with the guest injected and checks the derived template is
reused by a second environment.
