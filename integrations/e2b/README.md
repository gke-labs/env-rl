# E2B on ate-env

A program written for the [E2B](https://github.com/e2b-dev/E2B) Python SDK runs its sandboxes as
ate-env environments. The import of the sandbox class is the only change:

```python
# before
from e2b import Sandbox       # or AsyncSandbox

# after
from ate_env_e2b import Sandbox
```

## How it works: envd is an added layer

An E2B sandbox is an image plus
[envd](https://github.com/e2b-dev/runtime/tree/main/packages/envd), the daemon the E2B SDK talks
to inside a sandbox. Here envd is not built into the image. It is a
[runtime layer](../../docs/rootfs-images/RUNTIMES.md): an image of its own, mounted read-only next
to the root filesystem image. The task image is not rebuilt and not changed, thus any image that
meets [two conditions](#what-the-image-needs) is an E2B-compatible sandbox.

| Part                  | What it is                                                         | Set by                                            |
| --------------------- | ------------------------------------------------------------------ | ------------------------------------------------- |
| Root filesystem image | Your image, unmodified                                             | The base template, or `Sandbox.create("<image>")` |
| ate-env guest         | Mounted at `/ate`. PID 1: it starts envd and watches it            | The base template                                 |
| envd layer            | [`layer/`](./layer): upstream's envd binary, mounted at `/opt/e2b` | The base template                                 |
| envd process          | `/opt/e2b/envd` on port 49983, a sidecar that the guest starts     | The base template                                 |

The two halves of this directory:

1. **The layer and its base template**, once for each cluster: build the layer image and
   [register the base template](#register-the-base-template) `e2b-base`. An environment created
   from another image on that base keeps the layer.
2. **The classes**, in each program: the package [`ate-env-e2b`](./src/ate_env_e2b) keeps the SDK's
   own `commands`, `files` and `pty` code, which talks to that envd through the port proxy, and
   sends the lifecycle calls to `ate-env-api` instead of E2B's API.

[`examples/e2b-envd-layer`](../../examples/e2b-envd-layer/README.md) does both ends in one script:
it builds the layer, registers the template and runs an E2B program on two images.

## Use the classes

The cluster needs the base template first ([Register the base template](#register-the-base-template)).

```bash
pip install ./clients/python -e integrations/e2b   # Python 3.11 or newer, e2b 2.65 to below 3

export SUBSTRATE_ENV_API=https://ate-env-api.ate-env.svc:7777  # in the cluster; TLS below
export SUBSTRATE_ENV_AUTH_TOKEN=<caller token> # when ate-env-api has one
```

| Variable                            | Meaning                                                                                   | Default   |
| ----------------------------------- | ----------------------------------------------------------------------------------------- | --------- |
| `SUBSTRATE_ENV_API`                 | The `ate-env-api` endpoint. Required.                                                     |           |
| `SUBSTRATE_ENV_AUTH_TOKEN`          | The caller token.                                                                         | none      |
| `SUBSTRATE_ENV_ATESPACE`            | The atespace of the environments.                                                         | `ate-env` |
| `SUBSTRATE_ENV_E2B_HOST_SUFFIX`     | DNS suffix matching `ate-env-api --port-proxy-host-suffix`, used by `get_host(port)`.     | none      |
| `SUBSTRATE_ENV_E2B_TEMPLATES`       | E2B template names for registered templates, as `name=template,...`.                      | none      |
| `SUBSTRATE_ENV_E2B_WAKE_WAIT`       | Seconds that the port proxy holds a request to a waking environment.                      | `60`      |
| `SUBSTRATE_ENV_E2B_INTERNET_ACCESS` | `allow-all`: the [internet access](#network) of a server without a default egress policy. | none      |
| `SUBSTRATE_ENV_TLS_CA_FILE`         | For `https://`: the PEM roots that verify `ate-env-api`; see [TLS](#tls).                 | gRPC / system |
| `SUBSTRATE_ENV_TLS_SERVER_NAME`     | For `https://`: the name the server certificate must hold, instead of the host.           | the host  |
| `SUBSTRATE_ENV_TLS_CLIENT_CERT`     | For `https://`: a PEM credential bundle (the chain and the key) for a client certificate. | none      |

`ate_env_e2b.Sandbox` is a subclass of `e2b.Sandbox`, and `ate_env_e2b.AsyncSandbox` of
`e2b.AsyncSandbox`. `sandbox_id` is the environment id. The classes do not read `E2B_API_KEY` or
`E2B_DOMAIN`, and send no E2B key: an `api_key` argument is accepted and not used. The endpoint is
one address: a path, a query or a user in it is an error, and only `https` has a default port.

`template` in `Sandbox.create(template)` resolves in this order:

1. No template is E2B's default name, `base`.
2. A name in `SUBSTRATE_ENV_E2B_TEMPLATES` is that registered template.
3. `base` is the base template `e2b-base`. `base=<template>` in the variable names another one.
4. A digest-pinned image (`repo@sha256:...`) runs as `rootfs_image` on the base template.
5. Anything else raises `TemplateException` and creates nothing.

| E2B                                     | On ate-env                                                                                                                                                                                                                                                                                                                                                                                                    |
| --------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `create`, `with Sandbox.create() as s:` | Creates the environment (sending `time_to_live` when `timeout` is given on a server with `time_to_live`, with no default deadline), waits for envd's `/health`, sends `envs` with `/init`, stores `metadata` as environment labels (see [Metadata and listing](#metadata-and-listing)), and starts one process through envd as the root check. A failure, a deadline or an interrupt deletes the environment. |
| `kill`                                  | Deletes the environment. `False` when it is gone.                                                                                                                                                                                                                                                                                                                                                             |
| `pause`, `beta_pause`                   | On a server with `time_to_live`, removes the deadline (also when already paused) and then suspends durably, with memory; restores remaining time best effort if suspend fails. `False` when already suspended.                                                                                                                                                                                                |
| `connect`                               | Wakes a suspended environment and returns when envd answers. On a server with `time_to_live`, extends or restores the deadline (never shortens on equal clocks and current reads). `Sandbox.connect(sandbox_id)` works from another process.                                                                                                                                                                  |
| `set_timeout`                           | On a server with `time_to_live`, sets or moves the deadline to now plus `timeout` seconds (earlier or later, also while paused). Warns on a server without `time_to_live`.                                                                                                                                                                                                                                    |
| `is_running`                            | Reads the environment's status first: it never wakes a suspended environment. `False` for one that is gone.                                                                                                                                                                                                                                                                                                   |
| `get_info`                              | The state, the template, `metadata` (from `EnvironmentInfo.labels`, without internal `ate-env.dev/e2b-*` keys), `started_at` (from `create_time`, or the Unix epoch when absent) and `end_at` (from `expire_time`, or `datetime.max` in UTC when there is no deadline). `cpu_count` and `memory_mb` are 0: ate-env has none of them.                                                                          |
| `Sandbox.list`, `AsyncSandbox.list`     | Returns a paginator over the environments of the configured atespace, with optional `SandboxQuery(metadata=..., state=...)`, `limit` and `next_token`; see [Metadata and listing](#metadata-and-listing).                                                                                                                                                                                                     |
| `allow_internet_access`, `network`      | The environment's egress policy at create; see [Network](#network).                                                                                                                                                                                                                                                                                                                                           |
| `update_network`                        | Replaces the egress policy and returns once the change is enforced; see [Network](#network).                                                                                                                                                                                                                                                                                                                  |
| `get_host`                              | Returns `<port>-<sandbox_id>.<suffix>` (or `<port>-<sandbox_id>.<atespace>.<suffix>` for a non-default atespace) from `SUBSTRATE_ENV_E2B_HOST_SUFFIX`, matching the port proxy's hostname form (`PP-4` to `PP-13`). Synchronous on both `Sandbox` and `AsyncSandbox`.                                                                                                                                         |
| `commands`, `files`, `pty`, `git`       | The SDK's own code, on envd. Commands run as `root` in `/root`, which is envd's default; `user=` and `cwd=` on a call change them.                                                                                                                                                                                                                                                                            |

### Limits

- **The image must run as root.** envd sets the user of each process it starts, and an image whose
  `USER` is not root gives it no capability to do that. `create` refuses such an image with a
  `SandboxException` that names the user, and deletes the environment. A template without the
  capabilities of the base template is refused in the same step.
- **Time to live.** A sandbox created without `timeout` has no deadline, unlike E2B's 300 s
  default ([Sandbox persistence](https://docs.e2b.dev/sandbox/persistence),
  [Connect sandbox](https://docs.e2b.dev/api-reference/sandboxes/connect-sandbox-v2)): an RL
  sandbox is idle while the model generates, and a 300 s default would end it mid-episode. On a
  server with `time_to_live` (`-environment-store=configmaps`), a deadline deletes the environment
  within one sweep interval (30 s) after it, or later when the sweep has a backlog, also while
  paused (`EM-9`); an environment whose delete Substrate refuses stays (`EM-15`), and E2B's plan
  limits of 1 h and 24 h ([Sandbox persistence](https://docs.e2b.dev/sandbox/persistence)) do not
  apply. `timeout=T` on `create` counts from the create of the environment, so a `T` shorter than
  the start can end the sandbox before `create` returns, or within one sweep interval after it.
  `set_timeout(0)` raises `InvalidArgumentException` (zero removes a deadline in ate-env, where
  E2B's `set_timeout(0)` makes the sandbox expire at once,
  [Set sandbox timeout](https://docs.e2b.dev/api-reference/sandboxes/set-sandbox-timeout)).
  `connect()` on a paused sandbox follows E2B's
  [Auto-resume](https://docs.e2b.dev/sandbox/auto-resume) rule (`max(T, 300 s)` on the creator
  object). On a server without `time_to_live`, `timeout` and `set_timeout` only emit
  `TimeoutNotEnforcedWarning`; server features are read once per process and endpoint, so a program
  must restart after the server gains or loses `time_to_live`.
  - **Ways a running sandbox can have no deadline:** a data-plane call wakes a paused sandbox
    without `connect()`, and the sandbox then runs with no deadline, also one created with a
    `timeout`. Four more ways leave a running sandbox with no deadline: (1) the program ends inside
    `pause()` after the deadline is removed, or `pause()` raises after the removal (lost answer,
    timeout, cancellation or a failed restore); (2) the program ends, or the caller cancels, inside
    `connect` after the resume and before the deadline is written; (3) a `connect` fails and the
    sandbox still wakes; and (4) a sandbox created without `timeout` gets `set_timeout`, `pause()`
    and `connect()`, where E2B gives 300 s. A `connect` gives a running sandbox without a deadline
    none, with or without `timeout`: only `set_timeout` does. Issue #158 tracks a planned default
    time to live of `ate-env-api` as the protection once built; no server default exists until then
    (use `kill`, a `with` block or `set_timeout`), and `pause()` removes each deadline, also one
    that the class did not set.
  - **Pause, restore and recovery:** a `pause()` of a sandbox that is already paused removes its
    deadline, also one that a `set_timeout` set after the pause. Because `pause()` removes each
    deadline, a paused sandbox keeps its snapshot until `kill()` unless a caller sets a new
    deadline. A suspend can end after `pause()`
    raised: one that completes after the restore leaves a paused sandbox with the old deadline, and
    one that fails later leaves a running sandbox with none. When a failed `pause()` restores after
    the old deadline has passed or has less than 1 s left, it writes 1 s and the next sweep deletes
    the sandbox. After a `pause()` or a `connect` that raised, `get_info` shows the state and the
    deadline, a second `pause()` leaves a paused sandbox with no deadline, and a `set_timeout`
    gives a running one a deadline. A `pause()` whose suspend fails, and a `connect` that resumes a
    sandbox, can take 30 s longer than `request_timeout`.
  - **Extra calls, rate limits and races:** on a server with `time_to_live`, each `pause()` makes
    one more call to `ate-env-api` under the rate limit of the environment store, the restore of a
    failed `pause()` waits under the same limit within its 30 s, each `connect` that moves a
    deadline writes under the same limit (and concurrent deadline writes can fail with
    `SandboxException` for `Aborted`), a `connect` that can move a deadline reads once more after
    its resume, and each fails when its call fails. `Sandbox.connect(sandbox_id)` restores no
    timeout of create until E2B-65 (step 2 of #75). The class compares with the deadline that a
    read returns, on the clock of the program: two calls at once, a read behind a write, or a clock
    that differs from the server's can keep a shorter deadline, set none, extend one that is
    already removed, leave a paused sandbox with a running deadline when `connect` and `pause()`
    race (`get_info` shows it and a second `pause()` removes it), make a failed `pause()` restore
    none or another deadline, or omit the failure note on `pause()` when an initial stale read
    showed no deadline.
  - **`get_info().end_at`:** `end_at` is `datetime.max` in UTC for a sandbox without a deadline;
    converting it to a time zone east of UTC raises `OverflowError`, and `get_info` can show the
    earlier `end_at` right after a write because reads use the informer (`EM-D`).
- **`get_host(port)` and file URLs.** `get_host(port)` formats the port-proxy hostname locally (no
  server RPC and no client-side `PP-13` overlap check against `SUBSTRATE_ENV_API`). It requires
  `SUBSTRATE_ENV_E2B_HOST_SUFFIX` matching `ate-env-api --port-proxy-host-suffix` (at least two
  valid ASCII DNS labels, no IP literals; validated eagerly in `Settings.from_env` on any call),
  and the operator must provide wildcard DNS and TLS for that suffix. When unset, `get_host` raises
  `SandboxException`. Port `80` (reserved for the guest daemon, `PP-6`), non-integers, booleans,
  ports outside `1..65535`, uppercase or invalid `sandbox_id`/`atespace`, first labels over 63
  bytes, and hostnames over 253 bytes raise `InvalidArgumentException`. Reaching the returned host
  through the port proxy still requires the proxy's caller credential (unless the server runs with
  `--insecure-no-auth`): `X-Env-Authorization` or `Authorization` for token/OIDC auth, or an mTLS
  client certificate (`PP-9`, `CA-14`; with a client certificate, the proxy refuses
  `X-Env-Authorization` and forwards `Authorization` to the daemon except the static token
  (`CA-13`), named tokens (`CA-49`), and matching OIDC provider JWTs (`CA-35`)). Existing `v1`/`v2`
  port capabilities are restricted to WebSocket upgrades per `PP-9`.
  `download_url` and `upload_url` stay refused until file-scoped capabilities land (draft design in
  [docs/plans/e2b-runtime-support/README.md](../../docs/plans/e2b-runtime-support/README.md#61-follow-ups)).
- **No envd access token.** envd accepts each caller that the port proxy lets through: the caller
  token of `ate-env-api` is the guard.
- **Deadlines.** Each call to `ate-env-api` has a deadline. `request_timeout` sets it for one call,
  and as an argument of `create` or `connect` for the later calls of that sandbox, as in E2B.
  Without it, `create`, `connect` and `pause` have 300 s and the other calls 60 s. E2B's
  `request_timeout=0` (no timeout) is 300 s here. The deadline of `create` covers the wait for envd;
  the cleanup of a failed `create`, the restore of a failed `pause`, and the post-resume deadline
  read and write of `connect` each have 30 s more, and the error says when the environment may
  remain or run without the deadline.
- **A gone environment.** A data-plane call gets the port proxy's answer through the SDK's own
  mapping, which expects E2B's proxy. For an environment that is deleted, a command or a PTY call
  raises `NotFoundException` and a file call `FileNotFoundException`; on E2B both raise
  `SandboxNotRunningException`. For a crashed environment each raises `SandboxException`. Use
  `is_running` or `get_info` to read the state.
- **A suspended environment.** Each request to envd carries `X-Env-Wake-Wait: <seconds>`
  (`SUBSTRATE_ENV_E2B_WAKE_WAIT`, whole seconds, 60 by default). An `ate-env-api` with the wake hold
  then wakes the environment and forwards the request when the guest answers; the server caps the
  time (`-port-proxy-wake-wait-cap`, 1 minute by default). Each request with the header costs one
  probe of the guest, also when the environment runs; `0` sends no header. Without the hold, or
  when it ends, the port proxy answers `503` while the environment wakes: a command, a PTY call or
  `files.list` then raises `SandboxUnreachableException`, and `files.read` or `files.write` raises
  `SandboxException`. `connect` waits in each case; call it after a `pause`.
- **TLS.** The SDK's data plane reads none of the `SUBSTRATE_ENV_TLS_*` variables; see [TLS](#tls).
- **`os.fork()`.** gRPC's asyncio channels do not survive a fork. In a child of a process that had
  used the classes, each call raises `SandboxException` at once. Make the first call after the fork,
  or start workers with the `spawn` or `forkserver` method.

### TLS

For an `https://` endpoint, the gRPC channel to `ate-env-api` and the class's own requests to envd
(`/health`, `/init` and the root check of `create`, `connect` and `is_running`) take their TLS from
the variables of the Python client (`ate_env_rl`): `SUBSTRATE_ENV_TLS_CA_FILE` replaces the default
roots, `SUBSTRATE_ENV_TLS_SERVER_NAME` is the name the certificate must hold, and
`SUBSTRATE_ENV_TLS_CLIENT_CERT` is the client certificate. A `sandbox_url` gets its TLS from the
same variables via `tls_context_from_env(sandbox_url)`, so an `https://` `sandbox_url` uses TLS
even when `SUBSTRATE_ENV_API` is `http://`. One of the variables with a plaintext `SUBSTRATE_ENV_API`
or `sandbox_url`, a file that does not load, or `SUBSTRATE_ENV_TLS_CLIENT_CERT` together with
`SUBSTRATE_ENV_AUTH_TOKEN` raises `InvalidArgumentException` and creates nothing (`ate-env-api`
refuses requests that carry both a client certificate and an API credential). Without the
variables, the gRPC channel verifies against gRPC's default roots, and the class's envd requests
verify against Python's default certificate store (system roots) instead of `certifi`. On a
python.org macOS build where `Install Certificates.command` was not run, Python's default store is
empty, so `https://` envd requests fail with `CERTIFICATE_VERIFY_FAILED` until
`SUBSTRATE_ENV_TLS_CA_FILE` or `SSL_CERT_FILE` is set (or the certificate installer is run). A
server certificate that does not verify raises `SandboxException` at once. A missing or refused
client certificate raises `SandboxException` either at once or as a `TimeoutException` at the
deadline when the connection fails with a transport error such as a broken pipe; for an `https://`
URL whose last error is a transport error, that deadline message names the TLS variables. A
`sandbox_url` on another host gets the same roots, name and client certificate.

The gRPC channel is cached per event loop and TLS variable values with no eviction, and `grpcio`
reads the certificate files once when the channel opens. Rotating `SUBSTRATE_ENV_TLS_CLIENT_CERT` or
`SUBSTRATE_ENV_TLS_CA_FILE` in place under one path reaches new envd requests (each `httpx` client
builds a new context), while gRPC calls keep the credentials from channel creation until the
process restarts.

The SDK's own data plane (`commands`, `files`, `pty`, `git`) keeps the SDK's transport, and the
classes replace no part of the SDK. That transport reads none of the variables:

- It verifies against the system certificate store. On Linux, `SSL_CERT_FILE` replaces that store
  (checked by hand with `e2b` 2.65); because it applies to the whole process, point it at the
  system roots plus the cluster CA so public HTTPS calls (such as model APIs) keep working.
  Elsewhere, add the CA to the system store.
- It checks the host of the URL. With a certificate for `ate-env-api.<namespace>.svc` only, as
  `ate-env manifest` gives by default (`--api-tls=podcert`), use that name in `SUBSTRATE_ENV_API` (in the cluster,
  or through a port-forward and an `/etc/hosts` line), not `SUBSTRATE_ENV_TLS_SERVER_NAME`.
- It sends no client certificate. The caller token carries the credential of each data-plane call.
  Because `SUBSTRATE_ENV_TLS_CLIENT_CERT` cannot be set alongside `SUBSTRATE_ENV_AUTH_TOKEN`, a
  client certificate gives no data-plane access (use `SUBSTRATE_ENV_AUTH_TOKEN` when calling
  `commands`, `files`, `pty` or `git`).

```bash
# The port-forward dev loop of the top-level README, with ca.pem from the servicedns trust bundle.
kubectl port-forward -n ate-env svc/ate-env-api 7777:7777 &
echo "127.0.0.1 ate-env-api.ate-env.svc" | sudo tee -a /etc/hosts
export SUBSTRATE_ENV_API=https://ate-env-api.ate-env.svc:7777
export SUBSTRATE_ENV_TLS_CA_FILE=$PWD/ca.pem
cat /etc/ssl/certs/ca-certificates.crt ca.pem > roots-and-cluster.pem
export SSL_CERT_FILE=$PWD/roots-and-cluster.pem  # the SDK's data plane on Linux (whole process)
```

### Network

`allow_internet_access` and `network` of `create` set the environment's egress policy. ate-env's
policy is allow-only and by hostname, with no IP address or CIDR block, thus only some of E2B's
shapes map. Every other shape raises `SandboxException` that names the entry or the key, and
creates nothing.

| `create` arguments                                                      | Egress of the sandbox                                                                                   |
| ----------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| Neither                                                                 | The server default. On a server without one: the allow-all policy if configured, else no egress at all. |
| `allow_internet_access=True`                                            | The server default. On a server without one: the allow-all policy if configured, else refused.          |
| `allow_internet_access=False`, or `network={"deny_out": [ALL_TRAFFIC]}` | No egress: a policy with no rules.                                                                      |
| `network={"deny_out": [ALL_TRAFFIC], "allow_out": [<hostnames>]}`       | HTTP on port 80 and TLS on port 443 to the hostnames, as E2B filters a hostname.                        |
| `allow_internet_access=False, network={"allow_out": [<hostnames>]}`     | The same.                                                                                               |

- **No internet by default.** On E2B a sandbox that names neither argument reaches the internet.
  Here it gets the deployment's default: the default egress policy of `ate-env-api`
  (`--default-egress-policy-file`, feature `default_egress_policy`), or no egress on a server
  without one.
- **`allow_internet_access=True`** gets the server default, whatever it allows, also a default with
  few hosts or no rules. On a server without one, `create` fails with an error that names
  `default_egress_policy` and `SUBSTRATE_ENV_E2B_INTERNET_ACCESS`.
- **The allow-all policy.** `SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all` sends `http` on `*` port
  80 and `tls_passthrough` on `*` port 443, for both rows above, on a server without a default. A
  server default wins over it. The policy reaches no port other than 80 and 443 and no IP address.
  Another value of the variable raises `InvalidArgumentException`.
- **Hostnames.** Each `allow_out` entry is lowercased, and repeats are dropped. `*.<name>` matches
  one leftmost label here; E2B does not document the depth of its match. `*` allows every hostname.
  An IP address, a CIDR block, a URL, a port, a trailing dot and more than 256 distinct hostnames
  are refused. `allow_out` and `deny_out` can be lists or E2B's callable form.
- **Refused shapes.** A `deny_out` entry other than `ALL_TRAFFIC` (`"0.0.0.0/0"`); `allow_out`
  without the deny of all traffic, which allows everything on E2B; `allow_internet_access=True` with
  a `network`; a `network` that neither denies all traffic nor allows a hostname (`{}`,
  `{"deny_out": []}`, also with `allow_internet_access=False`); and the keys `rules`,
  `egress_proxy`, `dns_servers`, `allow_public_traffic`, `mask_request_host` and `https_ports`.
- **The server.** A create that sends a policy needs a server that lists the feature
  `egress_policy`, else it fails and creates nothing. The classes read the features of the server
  once per process and endpoint when a call depends on egress policy, `labels`, or `time_to_live`:
  restart the program after the server's default policy changes, and after an upgrade or flag
  change of `ate-env-api` that adds or removes a feature such as `egress_policy_wait`, `labels`, or
  `time_to_live`.
- **`update_network`** replaces the policy, in the instance form and the class form. Its dict maps
  as the arguments of `create` do, with `allow_internet_access` as a key, and the same shapes are
  refused. It calls `SetEnvironmentEgressPolicy` with `wait_for_enforcement` and returns `None` once
  each removed hostname gets NXDOMAIN inside the sandbox and the egress gateway's cache has expired
  (about 15 s with the default TTL). It needs a server that lists the feature `egress_policy_wait`.
- **Open connections stay open** after `update_network`: the new policy applies to new connections
  and lookups. Code that must never reach a host should run in a sandbox created with the tight
  policy from the start.
- **An allow-all update.** `{}`, empty `allow_out` and `deny_out` selectors (lists, or the
  callable form that returns none), and `{"allow_internet_access": True}` or
  `{"allow_internet_access": None}` alone or with them block nothing on E2B. They send the allow-all
  policy only with `SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all` on a server without a default.
  Else they raise: no call restores a server default. The setting covers only these shapes without
  an entry. An explicit `*` in `allow_out` (with the deny of all traffic) is the program's choice:
  it sends `*` with no setting, also over a server default, as it does on `create`. A sandbox object from `create` or `Sandbox.connect(sandbox_id)` keeps the setting
  it read then, and the class form `Sandbox.update_network(sandbox_id, ...)` reads it at the call.
- **Its deadline.** `request_timeout` (60 s by default) is the gRPC deadline of the call, and the
  server ends its wait 1 s before it, at most after 60 s. Then `update_network` raises
  `TimeoutException` with the server's message, which names the hostnames that still resolve and
  says that the policy is written. The policy is written only when that message says so. When the
  deadline ends on the client's side first, the exception says that the policy may or may not be
  written: read it with `get_egress_policy` of `ate-env-rl`. An unknown sandbox raises `SandboxNotFoundException`, and another
  error `SandboxException` with the server's message. A paused sandbox is not woken: it wakes later
  with the new policy.

### Metadata and listing

`ate_env_e2b` re-exports `SandboxQuery`, `SandboxPaginator` and `AsyncSandboxPaginator` alongside
`Sandbox` and `AsyncSandbox`. `create(metadata=...)` stores metadata as environment labels,
`get_info()` returns them in `SandboxInfo.metadata`, and `Sandbox.list` and `AsyncSandbox.list`
return paginators over the configured atespace.

- **Limits.** Caller `metadata` (on `create` and on `SandboxQuery.metadata`) accepts at most 31
  entries (out of the server's 32 max, leaving 1 reserved for `ate_env_e2b`). Each key must be 1 to
  63 bytes of printable ASCII (`0x20..0x7e`). Each value must be at most 256 bytes of valid UTF-8
  with no lone surrogates. Values outside these limits raise `InvalidArgumentException` before any
  RPC and are never truncated.
- **Reserved prefix.** Keys starting with `ate-env.dev/e2b-` (including `ate-env.dev/e2b-timeout`
  for timeout restore) are reserved for internal `ate_env_e2b` labels. Caller keys with that prefix
  are refused with `InvalidArgumentException`. Internal keys are stripped from
  `SandboxInfo.metadata`.
- **Immutability and informer delay.** Metadata is set once at `create` and cannot be updated later.
  `get_info()` and `list()` read the replica's Kubernetes informer copy, so a read right after
  `create` can briefly miss labels until the watch event reaches the replica.
- **Filtering.** `SandboxQuery(metadata=...)` matches only environments carrying every entry by
  exact key and value. A value `""` matches only a stored `""`, not a missing key.
  `SandboxQuery(state=...)` accepts `SandboxState.RUNNING`, `SandboxState.PAUSED`, or the matching
  strings `"running"` and `"paused"`.
- **Paging and tokens.** Metadata-filtered lists page in ascending environment ID order with an ID
  token. Unfiltered lists use Substrate's opaque cursor. Passing an unfiltered cursor to a
  metadata-filtered list raises `InvalidArgumentException`, and passing an environment ID token
  to an unfiltered list raises `InvalidArgumentException` when Substrate refuses it.
- **Short pages and `limit`.** Status filtering runs after the server slices a page. A page can
  therefore hold fewer items than `limit`, or zero items, while `has_next` is still `True`. Walk
  pages with `while paginator.has_next:`. `limit=None` or `limit=0` uses the server default of 100,
  and the server caps `limit` at 1000.
- **Scope and excluded states.** `list` returns every matching environment in the configured
  atespace, including environments not created by `ate_env_e2b`. A `list` and `kill` loop deletes
  those non-E2B environments too. `CRASHED` and `DELETING` environments are excluded. To inspect
  crashed environments, call `list_environments(statuses=[EnvironmentStatus.CRASHED])` in
  `ate_env_rl`, and delete them with `ate-env delete` or `Client.delete`.
- **Server features and flags.** Non-empty `metadata` on `create` and `SandboxQuery.metadata` on
  `list` require an `ate-env-api` advertising `labels` (`-environment-store=configmaps`, enabled
  by `ate-env manifest --environment-metadata`). Without `labels`, `metadata=None` and
  `metadata={}` skip the feature check, and unfiltered listing works when `ListEnvironments` is
  allowed for the atespace by `-list-environments-atespaces`
  (`ate-env manifest --list-environments-atespaces`). Server features are cached once per process
  and endpoint, so a running program must restart after the server gains or loses `labels`.
- **Refused arguments.** `order`, `SandboxQuery.started_after` and `SandboxQuery.template` raise
  `SandboxException`.

### What is refused

The classes override public names of the SDK only, and refuse by default. Each refusal is a
`SandboxException` that names this document, and `create` then creates nothing.

- Methods: each public method of the SDK class that is not in the table above, also one that a
  newer SDK adds. At e2b 2.65: `download_url`, `upload_url`,
  `fork`, `create_snapshot`, `list_snapshots`, `delete_snapshot`, `get_metrics`, `get_mcp_url`,
  `get_mcp_token`. At e2b 2.67 also `set_paused_retention`.
- Arguments: each argument with a value that is not `None` and not the SDK's default, except the
  ones below. An empty container is a value: `network={}` and `mcp={}` raise
  (`update_network({})` is the allow-all update of [Network](#network)). At e2b 2.65 that
  refuses `secure`, `mcp`, `iam`, `lifecycle`, `volume_mounts` and `idempotency_key`
  of `create`, and the shapes of `allow_internet_access`, `network` and `update_network` that
  [Network](#network) does not map; `order`, `SandboxQuery.started_after` and
  `SandboxQuery.template` of `list`; `on_resume="reboot"` of `connect`;
  `mode="filesystem"`, `keep_memory=False` and `strict=True` of `pause`; and the options `domain`,
  `api_url`, `headers`, `api_headers`, `proxy`, `retries` and `debug=True`.
- Accepted: `template`, `timeout`, `metadata`, `envs`, `logger`, and the mapped shapes of
  `allow_internet_access` and `network` of `create`; `query` (`metadata` and `state`), `limit` and
  `next_token` of `list`; the mapped shapes of `update_network`; `timeout` and `logger` of
  `connect`; `timeout` of `set_timeout`; `port` of `get_host`; `keep_memory=True` and `mode="full"`
  of `pause`; and the options `request_timeout`, `sandbox_url`, `http_version`, `debug=False`,
  `api_key` and `validate_api_key`.

`e2b` is held to `>=2.65,<3`. A newer 2.x cannot widen what the classes do: a new method or a new
argument is refused, and the SDK object holds no API key and an API address that does not resolve
(`ate-env-e2b.invalid`), thus an SDK code path that the classes do not map cannot reach E2B.
A weekly job (`.github/workflows/e2b-drift.yaml`, `hack/ci/e2b-drift.sh`) runs these tests and the
Kind test of the classes against the newest `e2b` below 3, which `uv.lock` does not hold. It is not
a required check.

### How it is tested

- `make ci-e2b` runs the unit tests against a fake `ate-env-api` with a fake envd for `/health`,
  `/init` and one process start: the lifecycle, the cleanup, the deadlines, `timeout` and
  `set_timeout` (`E2B-51` to `E2B-63`), `get_host` (`E2B-33`), the refusals, the egress policy of `create` and
  `update_network`, `metadata`, `Sandbox.list`, and the structure of the classes and paginators. No
  command, file or PTY call runs there.
- The Kind E2E job runs [`tests/test_sandbox_e2e.py`](./tests/test_sandbox_e2e.py) on a cluster,
  under gVisor, through the port proxy on plaintext HTTP/1.1, with the public SDK calls only:
  - `create` with `envs`, and the `with` block;
  - `create` with `timeout`, `pause`, and `connect` restoring the deadline (`E2B-83`);
  - `create` with `metadata`, `get_info` for `metadata`, and `Sandbox.list` paging by `metadata`
    and `state`;
  - `commands.run` with its output, exit code, callbacks, `envs=`, `cwd=` and `user=`, also a user
    whose home is missing; a background command with `wait`, `list` and `kill`; streamed stdin;
  - a PTY with input, output and `kill`;
  - `files.write`, `read`, `exists`, `list` and `make_dir`, a file for another user, a 100 MiB file
    up and down, and a directory watcher;
  - `pause`, then `Sandbox.connect(id)`: a file, a process and a watcher of before the pause;
  - `kill`, and `is_running`, `get_info` and a command after it;
  - the file calls in a musl image; the refusal of an image whose `USER` is not root;
  - one command and one file call with `AsyncSandbox`;
  - DNS lookups under the policy of `allow_internet_access=False` and of `network` with one allowed
    hostname, and after `update_network` removes that hostname.
- The unit tests also run the control plane and the class's own envd requests against a fake that
  serves TLS from a test CA, with a server name and a client certificate
  ([`tests/test_tls.py`](./tests/test_tls.py)).
- Not tested: the SDK's data plane on an `https://` endpoint, HTTP/2, a data-plane call on a
  suspended environment, and the same program against E2B's cloud.

## The runtime layer

| Path                                                 | What it is                                                                      |
| ---------------------------------------------------- | ------------------------------------------------------------------------------- |
| [`layer/Dockerfile`](./layer/Dockerfile)             | An image with upstream's static `envd` 0.10.2 release binary and its licence.   |
| [`hack/base-template.sh`](./hack/base-template.sh)   | Prints the base template: a rootfs image, the guest, the layer and the sidecar. |
| [`tests/test_envd_e2e.py`](./tests/test_envd_e2e.py) | Live checks of the layer in an environment, through the port proxy.             |

## Register the base template

No release publishes the layer image: build it and push it to your own registry. The build
downloads upstream's release binary for the platform and checks its sha256. Then register the
template with digest-pinned images:

```bash
docker buildx build --platform <platform of the worker nodes> --push -t <registry>/ate-env-e2b-envd:0.10.2 integrations/e2b/layer
LAYER=<registry>/ate-env-e2b-envd@$(docker buildx imagetools inspect --format '{{.Manifest.Digest}}' <registry>/ate-env-e2b-envd:0.10.2)

integrations/e2b/hack/base-template.sh "$LAYER" \
  --rootfs-image <image>@sha256:<digest> \
  --guest-image  <registry>/ate-env-guest@sha256:<digest> |
  kubectl-ate create actor-template -f -
```

The template is `e2b-base`. The guest starts `/opt/e2b/envd -isnotfc -no-cgroups -port 49983` as a
sidecar and reports ready only after envd's `/health` answers. An environment created with
`rootfs_image` on this base keeps the layer, the sidecar and the capabilities.

## Capabilities

An actor's container has `AUDIT_WRITE`, `KILL` and `NET_BIND_SERVICE` by default. The script adds
five more with `--add-capability`:

| Capability               | Why envd needs it                                                                                                                                    |
| ------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SETUID`, `SETGID`       | envd sets the user, the group and the groups of each process it starts, also for root. Without them each start fails with `operation not permitted`. |
| `CHOWN`                  | envd gives a file it writes to the user of the call.                                                                                                 |
| `DAC_OVERRIDE`, `FOWNER` | Root in the environment reads and re-modes the files of the other users, as root does in an E2B sandbox.                                             |

The guest and each command in the environment hold them too.

## Reach envd

envd listens on port 49983 inside the environment. A caller reaches it through the
[port proxy](../../docs/rootfs-images/RUNTIMES.md#who-can-reach-the-second-runtime) of `ate-env-api`,
with the API's caller token when the API has one.

## What the image needs

- It runs as root: its `USER` is root or not set. Substrate runs the container as the image's
  `USER`, and gives a non-root user no effective capability, thus `--add-capability` does not help
  it. In such an image envd answers `/health`, and the environment is created, but each process start
  fails with `fork/exec /bin/sh: operation not permitted`.
- `/bin/sh`: envd starts each process through it. envd itself is static and starts in a musl image
  (Alpine, for example).
- `/bin/bash`, for the E2B SDK: it runs each command and each PTY in `/bin/bash`. In an image
  without it, envd's file calls work and each command fails.

## Tests

`tests/test_envd_e2e.py` checks the layer on a live cluster, and the Kind E2E job runs it: envd
serves in a glibc image and, through a derived template, in a musl image; envd and a process it
started survive a suspend; a file written for another user belongs to that user, which fails on a
template without `CHOWN`, `DAC_OVERRIDE` or `FOWNER`; a request without the API token gets `401`
from the port proxy. One case records what envd does in an image with a non-root `USER`.

## Layer limits

- An image with a non-root `USER` is not supported (see [What the image needs](#what-the-image-needs)).
- The image holds envd's own licence. It does not hold the notices of the Go modules that the
  static binary contains. Add them to the image you build when your use needs them.
- The pins are the sha256 of upstream's binary for each architecture. Upstream tags no git release
  for this envd version, and its build can replace the bucket object of a version; a change fails
  the build at the checksum.
