# Plan: E2B runtime support

Status: the design after the review of 2026-11-13; statuses checked against `main` at `34fe0a9b`.
The series is merged:
[d68a5b8](https://github.com/gke-labs/env-rl/commit/d68a5b888dfbda8460c26f4868cfb0d9ca2d3655) (the
capability flag),
[51aa968](https://github.com/gke-labs/env-rl/commit/51aa968093db106f9c41d5916695589490d65274) (the
envd layer),
[dc509a6](https://github.com/gke-labs/env-rl/commit/dc509a63cde3362f8568157370fefef5c886873b) (the
classes),
[8da515d](https://github.com/gke-labs/env-rl/commit/8da515d8ed0385d6ce1d193d7448661e12f2786f) (the
wake hold),
[1ffab99](https://github.com/gke-labs/env-rl/commit/1ffab9921cb525e3f3eda6dab233dcde6bdbdc68) (the
drift job) and
[ed8e752](https://github.com/gke-labs/env-rl/commit/ed8e75274880dd9faab1ec4db1983dfbbbcb94ba) (the
example `examples/e2b-envd-layer`). Three follow-ups are open; section 6.1 has their state. Section
6.2 plans the network arguments on egress policies, checked against `main` at
[e69bcfc](https://github.com/gke-labs/env-rl/commit/e69bcfc8512507e7b2ac0e623b7d8ea6013c1b97).
Checked against `e2b` 2.63.0 (PyPI) and envd 0.10.2 (`e2b-dev/runtime`, `packages/envd`). The
criteria are in [acceptance-criteria.md](./acceptance-criteria.md).

## 1. Goal

A program written for the E2B Python SDK runs its sandboxes as ate-env environments. The only change
to the program is the import of the sandbox class:

```python
from ate_env_e2b import Sandbox  # was: from e2b import Sandbox
```

`sandbox.commands`, `sandbox.files` and `sandbox.pty` keep E2B's signatures, return types and
exceptions. The endpoint, the token and the atespace come from `SUBSTRATE_ENV_API`,
`SUBSTRATE_ENV_AUTH_TOKEN` and `SUBSTRATE_ENV_ATESPACE`, as in the other integrations.

Non-goals:

- The E2B JavaScript SDK and the `e2b` CLI. They need a server that speaks E2B's REST API (option B
  in section 3).
- E2B's template build API (`Template.build`), forks, named snapshots, volumes and the MCP gateway.
- E2B's cloud as a backend for `SandboxFleet`.
- The code interpreter (`e2b_code_interpreter`), in this series (D-6).

## 2. Research

### 2.1 E2B

- The SDK has two planes. The control plane is REST with an `X-API-KEY` header. The data plane is
  `envd`, a daemon inside each sandbox on port 49983.
- `envd` serves two Connect-RPC services and HTTP routes (`/files`, `/health`, `/init`). The SDK's
  `Commands`, `Pty` and `Filesystem` classes are built on these and have no transport seam:
  replacing envd means rewriting them.
- `envd` is one static Go binary, Apache-2.0. With `-isnotfc -no-cgroups` it runs as a plain
  container process. `/init` sets its access token, environment variables and default user; E2B's
  orchestrator calls it, the SDK never does.
- With `ConnectionConfig.sandbox_url` set, the SDK reaches envd at that one URL and sends
  `extra_sandbox_headers` on each envd call. The SDK constructor builds a working object without a
  REST call.
- The control plane has no injection point: the instance methods call `SandboxApi._cls_*` by class
  name, and `get_api_client` has no transport hook. The private names change between minor releases.
- The SDK needs Python 3.11 or newer, and marks `sandbox_url` as deprecated for removal in `e2b` 3.

### 2.2 What sandboxenv-rl has

| E2B needs                          | sandboxenv-rl on `main`                                                                                                                                                                                                                                                     |
| ---------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| envd inside any image              | Runtime layers: an image volume plus a guest sidecar with a readiness URL                                                                                                                                                                                                   |
| One URL, header routing to a port  | The port proxy's header form (`X-Env-Id`, `X-Env-Atespace`, `X-Env-Port`), streaming                                                                                                                                                                                        |
| A credential the daemon never sees | `X-Env-Authorization`; the proxy checks and removes it, and forwards `Authorization`                                                                                                                                                                                        |
| create, kill, pause, resume        | `CreateEnvironment`, `DeleteEnvironment`, `SuspendEnvironment`, wake on the next request                                                                                                                                                                                    |
| Template ID to image               | A registered template by name, or `rootfs_image` on a base template (derived template)                                                                                                                                                                                      |
| List, metadata                     | `ListEnvironments` ([469f18a](https://github.com/gke-labs/env-rl/commit/469f18a0697c7e3818961bc84a1b1f33434fc05e)) and `labels` / `label_selector` (#144) are merged; the `ate_env_e2b` class maps `metadata`, `get_info` and `Sandbox.list` on them (section 6.1, group M) |
| Timeout (kill after N seconds)     | `time_to_live` on create, `Environment.expire_time` and `SetEnvironmentTimeToLive` behind `--environment-store=configmaps` (#36, [6183240](https://github.com/gke-labs/env-rl/commit/6183240c51344569c1e34043a098ee3ed845b5e5); #6 covers auto-suspend)                     |
| `get_host(port)` hostname          | The port proxy's hostname form, off unless `--port-proxy-host-suffix` is set (#30, [cec5740](https://github.com/gke-labs/env-rl/commit/cec5740a81b2ea1d252622a78052cd6f06d6431a)); used by `get_host(port)` when `SUBSTRATE_ENV_E2B_HOST_SUFFIX` is set (#76)               |
| Egress rules                       | `CreateEnvironment.egress_policy` and `SetEnvironmentEgressPolicy` (#68, #71): allow-only rules by hostname, no IPs. The class maps its network arguments on them (section 6.2)                                                                                             |

## 3. Options

- **A (chosen).** A subclass of `e2b.Sandbox`, with real envd as a runtime layer. Covers the Python
  SDK, sync and async. Server change: two generic core changes with no E2B dialect, the
  `--add-capability` flag
  ([d68a5b8](https://github.com/gke-labs/env-rl/commit/d68a5b888dfbda8460c26f4868cfb0d9ca2d3655))
  and the wake hold of the port proxy (section 4.2).
- **B.** E2B's REST API on ate-env-api, with the same layer. Covers Python, JS and the CLI with no
  code change. Cost: a second public API, and wildcard DNS and TLS once `sandbox_url` is removed. It
  stays possible later, because the layer of A is its data plane.
- **C (rejected).** A duck-typed class over `ate_env_rl`, without envd. It rewrites `commands`,
  `files` and `pty`, and drifts with each SDK release.

## 4. Design

This section describes planned code: the layer and its template are pull request 1
([51aa968](https://github.com/gke-labs/env-rl/commit/51aa968093db106f9c41d5916695589490d65274)), the
class is pull request 2
([dc509a6](https://github.com/gke-labs/env-rl/commit/dc509a63cde3362f8568157370fefef5c886873b)).

### 4.1 The envd runtime layer

`integrations/e2b/layer` builds an image that holds upstream's released envd binary and its
Apache-2.0 licence. The binary is static, and upstream publishes a sha256 next to it:
`https://storage.googleapis.com/e2b-artifact-binaries/envd/v<version>/envd` for amd64 and
`.../v<version>/arm64/envd` for arm64. The pins are one envd version and two checksums. There is no
source build, thus no builder image and no module proxy at build time; only a patched envd would
need one, and the series carries no patch (D-9). A base template mounts the layer:

```bash
ate-env manifest template --template e2b-base \
  --rootfs-image   <default image>@sha256:<digest> \
  --guest-image    <registry>/ate-env-guest@sha256:<digest> \
  --layer          envd=<registry>/ate-env-e2b-envd@sha256:<digest>=/opt/e2b \
  --sidecar        '/opt/e2b/envd -isnotfc -no-cgroups -port 49983' \
  --sidecar-readyz http://127.0.0.1:49983/health \
  --add-capability SETUID --add-capability SETGID --add-capability CHOWN \
  --add-capability DAC_OVERRIDE --add-capability FOWNER
```

envd sets the user, the group and the groups of each process it starts, also for root. An actor's
container has only `AUDIT_WRITE`, `KILL` and `NET_BIND_SERVICE`, thus without `SETUID` and `SETGID`
no process starts. `CHOWN`, `DAC_OVERRIDE` and `FOWNER` are for the files of other users.

`--add-capability` is pull request 0
([d68a5b8](https://github.com/gke-labs/env-rl/commit/d68a5b888dfbda8460c26f4868cfb0d9ca2d3655)). The
CLI validates each name against Substrate's accepted list, and a repeated name is harmless. The
capabilities are effective only for a container that runs as root (section 5, item 6).

The rootfs image needs `/bin/sh` (envd starts each process through it) and `/bin/bash` (the SDK runs
each command and each PTY in it). Template derivation keeps the layer, thus an environment on any
`rootfs_image` starts envd.

### 4.2 The class

Package `ate-env-e2b` in `integrations/e2b`, import `ate_env_e2b`, depending on `ate-env-rl` and
`e2b>=2.63,<3`. It exports `Sandbox(e2b.Sandbox)` and `AsyncSandbox(e2b.AsyncSandbox)`, and
re-exports E2B's exceptions and result types.

**Public names only.** The class overrides only public names of the SDK: the public `create`, and
`connect`, `kill`, `pause`, `get_info` and the other methods with an instance form and a class form,
through a descriptor of our own. It does not use `_create`, `_cls_*`, `_envd_api`,
`_resolve_api_params` or `class_method_variant`. Three couplings remain: the SDK constructor,
`ConnectionConfig(sandbox_url=..., extra_sandbox_headers=...)` and `ApiParams`. The
`ConnectionConfig` carries an API key and an API URL that cannot reach E2B, thus an SDK path that
the class does not map fails closed.

**One async core.** The control-plane mapping is written once, as coroutines. `Sandbox` calls it
through `LoopRunner`, never `asyncio.run()`, and `AsyncSandbox` awaits it. For an `https://`
endpoint the core passes the `https://` endpoint to `ate_env_rl.Client`, which reads the
`SUBSTRATE_ENV_TLS_*` variables, and its own envd requests take `ate_env_rl.tls_context_from_env`
(group S).

**`create`.** Resolve the template (section 4.4) and call `CreateEnvironment`. Wait for envd's
`/health` through the port proxy. `POST /init` with `envs` only: commands run as `root` in `/root`,
envd's default, and `user=` and `cwd=` on a call change them (D-4). Refuse an image that does not
run as root (D-9). Build the object with the headers `X-Env-Id`, `X-Env-Atespace`,
`X-Env-Port: 49983`, `X-Env-Authorization` and the wake-hold header. A failure after the create
deletes the environment. From there the SDK's own `commands`, `files` and `pty` run unchanged
against real envd.

**No envd access token (D-3).** The class sends no `accessToken` to `/init` and no `X-Access-Token`.
A token adds no protection: each holder of the API token can derive an HMAC token, the port proxy
already requires the API token, and code in the environment runs as root in the same container as
envd. It also adds a race (section 5, item 3).

**A suspended environment (D-8a).** The port proxy answers `503` with `Retry-After: 1` when a wake
takes longer than the router's timeout, and the SDK retries no status on the data plane. The port
proxy therefore gets a generic, opt-in hold: a request with the header `X-Env-Wake-Wait` (working
name) waits while the environment wakes. It is a separate core pull request with no E2B dialect
(section 6). The class sends the header.

**A gone or crashed environment (D-8b).** The control-plane methods read `GetEnvironment` first. On
the data plane the port proxy answers `404` for a deleted environment and `410` for a crashed one,
where E2B's proxy answers `502`. Phase 1 does not translate: a translating transport in the class
needs the SDK's private clients in three objects. A program gets the SDK's stock mapping of the
proxy's answer, and `integrations/e2b/README.md` documents which exception that is.

### 4.3 Method mapping

| E2B                                                         | ate-env                                                                                                                                                                                                                                                             |
| ----------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `create`, `with Sandbox.create()`                           | `CreateEnvironment`, health wait, `/init`                                                                                                                                                                                                                           |
| `kill`                                                      | `DeleteEnvironment`                                                                                                                                                                                                                                                 |
| `pause`, `beta_pause`                                       | `GetEnvironment`, then `SuspendEnvironment`, durable (D-5). With follow-up 1, on a server with the time to live: `SetEnvironmentTimeToLive` with zero after `GetEnvironment` and before `SuspendEnvironment`, and a restore when the suspend fails (E2B-54, E2B-55) |
| `connect` (resumes a paused sandbox)                        | `GetEnvironment`, then the health wait, which wakes it. With follow-up 1, on a server with the time to live: `SetEnvironmentTimeToLive` before the wake, after a second `GetEnvironment`, or both (E2B-56 to E2B-60)                                                |
| `get_info`, `is_running`                                    | `GetEnvironment`; envd `/health` only on a running environment                                                                                                                                                                                                      |
| `commands.*`, `pty.*`, `files.*`, `git.*`                   | Inherited: envd through the port proxy                                                                                                                                                                                                                              |
| `timeout`, `set_timeout`                                    | The environment time to live, on a server with it, and no default deadline (D-2 as revised, group T; step 1 met by #185, E2B-65 open)                                                                                                                               |
| `metadata`, `Sandbox.list`                                  | Environment labels and `ListEnvironments`, with `order`, `started_after` and `template` refused (section 6.1, group M)                                                                                                                                              |
| `get_host`                                                  | Port proxy hostname form via `SUBSTRATE_ENV_E2B_HOST_SUFFIX` (section 6.1, #76)                                                                                                                                                                                     |
| `download_url`, `upload_url`                                | Refused until scoped file-transfer capabilities land (design in section 6.1, #76)                                                                                                                                                                                   |
| `allow_internet_access=False`, `network`, `update_network`  | The environment's egress policy, with the shapes Substrate cannot express still refused (section 6.2)                                                                                                                                                               |
| Forks, snapshots, metrics, volumes, MCP, `iam`, `lifecycle` | Refused: no equivalent                                                                                                                                                                                                                                              |

Refusals are one table bound to the SDK's public signatures, and the default is to refuse: an
argument that is not `None` and not on the allow-list, and a public callable of the SDK base that is
neither mapped nor on the explicit inherited list. A new SDK argument or method is thus refused,
never ignored. Group R of the criteria has the rule.

### 4.4 Templates

E2B's `template` is an opaque string that the server resolves. Here:

1. A name in the `templates` mapping (`SUBSTRATE_ENV_E2B_TEMPLATES`, `name=template` pairs) uses
   that registered template.
2. A digest-pinned image reference (`repo@sha256:...`) runs as `rootfs_image` on the base template
   (`SUBSTRATE_ENV_TEMPLATE`, default `e2b-base`).
3. No template, or E2B's default `base`, uses the base template itself.
4. Anything else raises `TemplateException`.

`e2b.Dockerfile` templates are built and pushed with Docker, then used by digest. E2B's start
command is a second `--sidecar` on a registered template.

## 5. Findings of the checks

From 2026-11-11: Kind, gVisor, Substrate `274605f1`, envd 0.10.2 built from source, `e2b` 2.63.0,
images that run as root. Group V of the criteria has the results that are criteria.

1. envd under gVisor holds, with the five capabilities of section 4.1 (E2B-1, E2B-2).
2. Users: envd's default user is `root`, and `/init` with `defaultUser` changes it. envd refuses a
   command when the home of its user does not exist, thus a default user other than root needs
   `defaultWorkdir` with it. The class sends neither field.
3. `/init` and the token: the first `/init` with a token sets it, and envd then answers `401` to a
   call without it. Before that, a process inside the environment can reach envd on localhost and
   set a token first: a `create` that sends a token then fails. This is one reason for D-3.
4. Transport: the stock SDK works through the port proxy on plaintext HTTP/1.1 and on HTTP/2 through
   a TLS front (E2B-5).
5. `sandbox_url` removal in `e2b` 3: not checked; no `e2b` 3 exists. The fallback is a
   `ConnectionConfig` subclass that overrides `get_sandbox_url` and `get_sandbox_direct_url`.
6. The image's `USER`. At the Substrate pin a container runs as the image's `USER`. Substrate sets
   no ambient capabilities, thus `--add-capability` does not help a non-root process, and the actor
   template has no field for the user. The Kind test of the layer in
   [51aa968](https://github.com/gke-labs/env-rl/commit/51aa968093db106f9c41d5916695589490d65274)
   records the case (E2B-34): envd answers `/health` and starts no process. D-9 has the decision.
7. `/bin/bash`. An image without it (Alpine) serves the file calls and fails each command. The class
   must say so in the error, not pass envd's `nice: can't execute '/bin/bash'` through.
8. TLS trust. The SDK verifies an `https://` endpoint against the system certificate store only, and
   on macOS it ignores `SSL_CERT_FILE`. A private CA must be in the system store of the client. It
   has no server name option and sends no client certificate (E2B-86).

## 6. Phases and pull requests

| Pull request                                                                                         | Content                                                                            | After     |
| ---------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------- | --------- |
| 0 ([d68a5b8](https://github.com/gke-labs/env-rl/commit/d68a5b888dfbda8460c26f4868cfb0d9ca2d3655))    | `ate-env manifest template --add-capability`                                       |           |
| 1 ([51aa968](https://github.com/gke-labs/env-rl/commit/51aa968093db106f9c41d5916695589490d65274))    | The envd layer, its template script, the Kind test of the layer                    | 0         |
| 2 ([dc509a6](https://github.com/gke-labs/env-rl/commit/dc509a63cde3362f8568157370fefef5c886873b))    | `ate_env_e2b.Sandbox`, `AsyncSandbox` if it stays thin, the Kind test of the class | 1         |
| core ([8da515d](https://github.com/gke-labs/env-rl/commit/8da515d8ed0385d6ce1d193d7448661e12f2786f)) | The opt-in wake hold of the port proxy: a separate core pull request               |           |
| follow-up 1                                                                                          | Environment time to live: `timeout` and `set_timeout` (section 6.1)                | 2         |
| follow-up 2 (#162)                                                                                   | Environment labels and the list: `metadata`, `Sandbox.list` (section 6.1)          | 2         |
| follow-up 3                                                                                          | Hostname form on the port proxy: `get_host`, the file URLs (section 6.1)           | 2         |
| network 1                                                                                            | `allow_internet_access` and `network` of `create` on egress policies (section 6.2) | 2         |
| network 2                                                                                            | `update_network` on `SetEnvironmentEgressPolicy` with the wait (section 6.2)       | network 1 |
| [1ffab99](https://github.com/gke-labs/env-rl/commit/1ffab9921cb525e3f3eda6dab233dcde6bdbdc68)        | The scheduled drift job (section 7)                                                | 2         |

The core pull request for the wake hold is
[8da515d](https://github.com/gke-labs/env-rl/commit/8da515d8ed0385d6ce1d193d7448661e12f2786f): the
header is `X-Env-Wake-Wait: <seconds>`, capped by `-port-proxy-wake-wait-cap`.

- The Kind test of the layer proves only our layer: envd starts, the capabilities suffice, the port
  proxy reaches it, `401` without the API token, suspend and resume, and what envd does on an image
  with a non-root `USER` (E2B-34).
- Pull request 2 also has the refusal table, the unit tests against a fake ate-env-api, the CI job,
  the Nix shell and the README. Its Kind test is the conformance proof: the class against real envd
  through the public SDK surface (E2B-27). If `AsyncSandbox` does not stay thin, it is a pull
  request of its own after 2.
- The class sends the wake-hold header from pull request 2 on; the hold works when the core pull
  request merges.
- Each follow-up has its own issue. The three are useful beyond E2B, thus the server part of each
  has its plan and its criteria outside this directory (section 6.1).
- Not in this series: the code interpreter (D-6) and an envd change for non-root images (D-9).

### 6.1 Follow-ups

Three parts of the E2B SDK were refused after phase 1, because ate-env had nothing behind them.
Follow-up 2 is met (#162, group M, E2B-66 to E2B-82); follow-up 1 step 1 is met (#185, group T,
E2B-51 to E2B-64 and E2B-83; E2B-65 open); follow-up 3 implements `get_host(port)` and documents the
signature design for `download_url`/`upload_url` (issue #76), while `download_url` and `upload_url`
stay refused until server-side file-scoped capabilities land. Each follow-up has a server part,
which any client can use, and a class part in `integrations/e2b`. State of follow-ups 1 and 3
against `main` at `34fe0a9b` (with follow-up 1 updated for #185 and follow-up 3 updated for #76):

| Follow-up                      | E2B surface                              | Issue    | Criterion | Server part                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | Class part                                               |
| ------------------------------ | ---------------------------------------- | -------- | --------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------- |
| 1. Time to live                | `timeout`, `set_timeout`                 | #28, #75 | E2B-31    | Merged (#36, [6183240](https://github.com/gke-labs/env-rl/commit/6183240c51344569c1e34043a098ee3ed845b5e5); decisions `EM-D`, `EM-G`, `EM-H`, `EM-I` and criteria `EM-15`, `EM-16` in #34, [ba690c9](https://github.com/gke-labs/env-rl/commit/ba690c92a11304a542b72626570f2eefc785dd1a); store in [0e73c34](https://github.com/gke-labs/env-rl/commit/0e73c34c718634076cd115c96dd0161641744ad3)): `time_to_live` on create, `Environment.expire_time`, `SetEnvironmentTimeToLive`, `GetServerInfo` TTL capability and the deadline sweep ([environment-metadata.md](../ate-env-api/environment-metadata.md)). | Step 1 met (#185, E2B-51 to E2B-64, E2B-83); E2B-65 open |
| 2. Labels and the list         | `metadata`, `Sandbox.list`               | #29      | E2B-32    | Merged: `ListEnvironments` and `Environment.create_time` ([469f18a](https://github.com/gke-labs/env-rl/commit/469f18a0697c7e3818961bc84a1b1f33434fc05e), criteria `AE-6` to `AE-10`), the store ([0e73c34](https://github.com/gke-labs/env-rl/commit/0e73c34c718634076cd115c96dd0161641744ad3)), and `labels` / `label_selector` (#144, pull request 2 of [environment-metadata.md](../ate-env-api/environment-metadata.md), criteria `EM-1`, `EM-3` to `EM-5`, `EM-8`).                                                                                                                                       | Met (#162, group M, E2B-66 to E2B-82)                    |
| 3. Hostnames and the file URLs | `get_host`, `download_url`, `upload_url` | #76      | E2B-33    | The hostname form of the port proxy is merged ([cec5740](https://github.com/gke-labs/env-rl/commit/cec5740a81b2ea1d252622a78052cd6f06d6431a), criteria `PP-4` to `PP-13`): `--port-proxy-host-suffix`, with the caller token as its credential.                                                                                                                                                                                                                                                                                                                                                                | `get_host` and draft URL design (#371); file URLs open   |

What each class part does, and what it waits for:

1. **Time to live.** Designed on #75, criteria group T (E2B-51 to E2B-65, E2B-83). On a server with
   the time to live, `create(timeout=...)` sends it and `set_timeout` moves the deadline. `pause`
   removes the deadline and then suspends, and removes it too from a sandbox that is already paused,
   thus a sandbox has none after a `pause` that returns, until a caller gives it one.
   `connect(timeout=...)` resumes a paused sandbox and then gives it that deadline unless it has a
   later one, and only extends the deadline of a running one. A `connect` never moves the deadline
   that it read to an earlier time on equal clocks. `connect()` without `timeout` on a paused
   sandbox restores the timeout of `create`, at least 300 s, on the object that created the sandbox,
   and from another process with E2B-65 (step 2 of #75). In each other case it extends a deadline to
   at least 300 s. A sandbox that names no `timeout` has no deadline, where E2B gives 300 s
   (decision EM-H of environment-metadata.md as revised, criterion `EM-16`). On a server without the
   time to live, a `timeout` and `set_timeout` emit `TimeoutNotEnforcedWarning`. `get_info` reports
   `end_at` from `expire_time` and `started_at` from `create_time`. E2B-64 lists the cases that
   leave a running sandbox with no deadline, and #158 asks for a server default, and whether a
   `pause` keeps it. The server part is merged (#36).
2. **Labels and the list.** Criteria: group M (`E2B-66` to `E2B-82`). On a server with `labels`,
   `create(metadata=...)` stores metadata as environment labels. On a server without `labels`,
   non-empty `metadata` raises `SandboxException` naming `labels`. Both `metadata=None` and
   `metadata={}` send no label from `metadata` and skip `GetServerInfo` for labels. Values outside
   the limits (31 caller labels out of the server's 32 max with 1 reserved for `ate_env_e2b`, 1 to
   63 byte printable ASCII keys, 256-byte valid UTF-8 values) raise `InvalidArgumentException`
   before any RPC and are never truncated. Group M reserves keys starting with `ate-env.dev/e2b-`
   for internal `ate_env_e2b` labels and decides `ate-env.dev/e2b-timeout` for timeout restore.
   Those keys are refused on input and stripped from `SandboxInfo.metadata`. `get_info` returns
   `metadata` from `EnvironmentInfo.labels` (`started_at` is E2B-61 of #157). `Sandbox.list` and
   `AsyncSandbox.list` return paginator subclasses built on public SDK names only (`E2B-28`). Each
   `next_items()` call makes one `ListEnvironments` RPC, excludes `CRASHED` and `DELETING`
   environments, and returns short or empty pages as-is while `has_next` is `True`. Listing works
   without `labels` when no metadata filter is set, supports
   `SandboxQuery(state=..., metadata=...)`, `limit` and `next_token`, and refuses `order`,
   `started_after` and `template`. The server part is merged (#144).
3. **Hostnames and the file URLs (#76).** `get_host(port)` is a synchronous instance method on both
   `Sandbox` and `AsyncSandbox`. It formats `<port>-<sandbox_id>.<suffix>` for the default atespace
   (`ate-env`) and `<port>-<sandbox_id>.<atespace>.<suffix>` for any other atespace, matching the
   port proxy's hostname form (`PP-4` to `PP-13`):
   - **The suffix (`SUBSTRATE_ENV_E2B_HOST_SUFFIX`).** E2B's SDK derives `api.<domain>` and
     `<port>-<id>.<domain>` from one `domain`, whereas the port proxy reserves every name under
     `--port-proxy-host-suffix` for environment ports, and `GetServerInfo` carries no host-suffix
     field. The class therefore reads `SUBSTRATE_ENV_E2B_HOST_SUFFIX`, validates and normalizes it
     using the same rules as `internal/portproxy.NormalizeHostSuffix` (ASCII-only before
     lowercasing, at most one trailing dot stripped, at least two valid DNS labels, no IPv4/IPv6
     literals, total length at most 253 bytes), and validates `port` (`1..65535`, rejecting `bool`,
     non-integers, and guest port `80` per `PP-6`), first label length (`<= 63` bytes), and total
     hostname length (`<= 253` bytes). When `SUBSTRATE_ENV_E2B_HOST_SUFFIX` is unset, `get_host`
     raises `SandboxException` naming the variable and `integrations/e2b/README.md`.
   - **The credential for `get_host(port)`.** `get_host` formats the hostname locally (no server
     call and no client-side `PP-13` check); reaching it through the port proxy still requires the
     proxy's caller credential (unless `--insecure-no-auth` is set): `X-Env-Authorization` or
     `Authorization` for token/OIDC auth, or an mTLS client certificate (`PP-9`, `CA-14`; with a
     client certificate the proxy refuses `X-Env-Authorization` and forwards `Authorization` except
     the static token (`CA-13`), named tokens (`CA-49`), and matching OIDC provider JWTs (`CA-35`)).
     Existing `v1` and `v2` port capabilities (`MintPortCapability` mints `v2`, `CA-60` to `CA-78`)
     are restricted to WebSocket upgrades per `PP-9`.
   - **Draft signature design for `download_url` and `upload_url`.** E2B's `download_url(path, ...)`
     and `upload_url(path, ...)` return self-authenticating HTTPS URLs targeting envd's `/files`
     endpoint (`port 49983`, `GET` for download and `POST` for upload — multipart in `e2b` 2.67+)
     that a caller without the API bearer token (e.g., `curl`, a browser, or a worker download) can
     use until expiry. Upstream E2B computes a plain `SHA-256` signature
     (`e2b/sandbox/signature.py`) over envd's access token; because envd runs tokenless here
     (`D-3`), there is no envd token, and embedding the caller's bearer token in a URL would leak
     full atespace credentials into logs, referrers, and browser history. Existing `v1` and `v2`
     port capabilities (`MintPortCapability` mints `v2`, `CA-60` to `CA-78`, `PP-9`) are
     WebSocket-upgrade only, so file-transfer URLs require a new file-scoped capability type rather
     than reusing WebSocket capabilities as-is:
     1. **Minting and synchronous SDK constraint.** Both `e2b.Sandbox.download_url` / `upload_url`
        and `e2b.AsyncSandbox.download_url` / `upload_url` are synchronous and return `str`, so an
        implementation on `AsyncSandbox` cannot `await` a mint RPC on the loop-bound gRPC client
        (`_core.py`, `sandbox_async.py`). Because `path`, `method`, and `user` are only known at
        call time, the implementation must issue the mint RPC synchronously via a dedicated sync
        channel or background `LoopRunner` thread without re-entering the caller's event loop (exact
        SDK transport plumbing deferred to the implementation PR).
     2. **Capability payload and framing.** A future RPC (or file-scoped capability extension) mints
        an HMAC-signed token using length-prefixed framing (not `\n`-delimited like `v2`, because
        `path` or `user` may contain `\n`) bound to
        `(scope="file", key_id, token_binding, atespace, env_id, port=49983, path, method in {GET, POST}, user, principal, exp)`
        with a bounded TTL (defining a server-capped default TTL when `use_signature_expiration` is
        `None`).
     3. **URL format.** `download_url` / `upload_url` build
        `https://49983-<sandbox_id>[.<atespace>].<host_suffix>/files?path=<path>&signature=<cap>`
        (including `&username=<user>` only when `user` is not `None`, matching `e2b` for
        `envd >= 0.4.0`).
     4. **Port-proxy verification.** `internal/portproxy` verifies the capability scope (`file`,
        rejecting WebSocket capabilities on HTTP file routes and file capabilities on WebSocket
        routes), HMAC signature under `key_id`, expiry, `token_binding` for `token:static` and
        `token:<name>` (`CA-66`, `CA-78`; token rotation does not revoke `mtls:` or `oidc:`
        capabilities per `CA-78`), that `principal` still authenticates (`CA-70`, `CA-71`) and is
        authorized for `atespace` on each use (`CA-63`), matching `(atespace, env_id, port=49983)`,
        exact request path `/files` (never `/init` or other routes), absence of `Upgrade` headers,
        absence of duplicate `path`, `username`, or `signature` query parameters, HTTP method (`GET`
        for download, `POST` for upload), signed `user`, and normalized `path`; then strips
        `signature` and forwards to envd on port 49983.
     5. **Contract and threat-model updates required before implementation.** Accepting and
        stripping a `signature` query parameter changes `PP-2` (which currently promises
        byte-preserving query forwarding) and `docs/security/threat-model.md` (which states the port
        proxy accepts no query credential), requires `CA-77` log/span redaction for query
        capabilities (noting query strings still reach ingress logs and referrers until expiry), and
        cross-origin browser `POST` uploads still receive `403` under `PP-10` unless
        `--port-proxy-trusted-origins` lists the origin.
     6. **Current state.** EnvD remains tokenless (`D-3`), the caller's API bearer token never
        appears in any URL, and `download_url` and `upload_url` remain refused by default (`E2B-24`,
        `E2B-33`) until the server-side file-scoped capability and proxy checks land.

Order: follow-up 2 is met (#162), follow-up 1 step 1 is met (#185; `E2B-65` open), and follow-up 3
implements `get_host(port)` plus the file-URL design above (issue #76; `download_url`/`upload_url`
implementation remains open pending server-side file-scoped capabilities).

### 6.2 Network arguments on egress policies

The classes refused `allow_internet_access=False`, `network` and `update_network` (E2B-22), and
accepted `allow_internet_access=True`. Network 1 (#113) maps the arguments of `create` and network 2
maps `update_network` on the egress API. Group N of the criteria has the rows (E2B-38 to E2B-50).
Tracking: #44; the Harbor mapping (#47) shares the decisions.

**Finding on `main`.** The classes send no `egress_policy`. Substrate denies all egress to an actor
without a policy (the comment of `CreateEnvironmentRequest.egress_policy` in
`proto/ateenv/v1alpha/env.proto`). A sandbox therefore has no egress today, also with
`allow_internet_access=True`, and `integrations/e2b/README.md` does not say so.

#### The E2B surface

From the `e2b` 2.63.0 wheel (paths under `site-packages/e2b/`):

- `Sandbox.create(allow_internet_access=None, network=None, ...)` (`sandbox_sync/main.py`). `None`
  sends nothing and E2B's server allows the internet. `False` "behaves the same as specifying
  `deny_out=["0.0.0.0/0"]`" (`sandbox/sandbox_api.py`, `SandboxNetworkUpdate`).
- `network` is a `SandboxNetworkOpts` (`sandbox/sandbox_api.py`). The egress keys are `allow_out`
  and `deny_out` (lists of CIDR blocks, IP addresses or hostnames, or a callable that gets a
  `SandboxNetworkSelectorContext` whose `all_traffic` is `ALL_TRAFFIC`, `"0.0.0.0/0"`), `rules`
  (per-host request transforms), `egress_proxy` (a SOCKS5 tunnel) and `dns_servers`. The keys
  `allow_public_traffic`, `mask_request_host` and `https_ports` configure ingress.
- `update_network(network)` takes a `SandboxNetworkUpdate`: `allow_out`, `deny_out`, `rules`,
  `egress_proxy`, `dns_servers` and `allow_internet_access`. It replaces the whole configuration: an
  omitted key is cleared. It has an instance form and a class form, and `AsyncSandbox` has the same.
- E2B's documentation of internet access: an allow entry wins over a deny entry, thus with no deny
  entry everything is allowed. A deny entry is an IP address or a CIDR block only. A hostname in
  `allow_out` is matched on the HTTP `Host` header on port 80 and on the TLS SNI on port 443; other
  ports are filtered by IP only. `*.example.com` and `*` are accepted, and `*` needs
  `deny_out=["0.0.0.0/0"]`.

The egress API (`proto/ateenv/v1alpha/env.proto`, [egress-policy](../egress-policy/README.md)) is
allow-only, by hostname, with no IP addresses or CIDR blocks. A policy with no rules denies all
egress. A rule is `http`, `https` or `tls_passthrough`, with 1 to 256 hostnames (a lowercase DNS
name, `*.<name>` for one leftmost label, or `*`) and ports. Two rules must not tie on a hostname and
a port. `GetServerInfo` lists `egress_policy`. Planned: a server default (#49, feature
`default_egress_policy`) and the wait on `SetEnvironmentEgressPolicy`
([enforcement.md](../egress-policy/enforcement.md), feature `egress_policy_wait`).

#### Phase 1: at create

| E2B arguments of `create`                                                                   | Policy that `CreateEnvironment` gets                                                                                          |
| ------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| Neither argument                                                                            | None on a server that lists `default_egress_policy` (#49); else the allow-all policy if configured; else Substrate's deny all |
| `allow_internet_access=True`, no `network`                                                  | None on a server that lists `default_egress_policy`; else the allow-all policy if configured; else refused                    |
| `allow_internet_access=False`, no `network`                                                 | No rules: deny all                                                                                                            |
| `network` that denies `ALL_TRAFFIC` (or `allow_internet_access=False`) and allows hostnames | One `http` rule (port 80) and one `tls_passthrough` rule (port 443), both with the hostnames                                  |
| Any other `network`                                                                         | Refused                                                                                                                       |

- **Ports 80 and 443.** E2B filters a hostname on those two ports only, thus the rules use the same
  two. `tls_passthrough` forwards TLS without decryption, as E2B does; `https` would need the
  gateway CA in the image (decision `EG-D`).
- **Hostnames.** The class lowercases each entry (DNS names ignore case) and drops repeats. An IP
  address, a CIDR block, or an entry the API refuses (a URL, a port, a trailing dot) is refused.
  More than 256 distinct hostnames are refused. A `*.<name>` in Substrate matches one leftmost
  label. E2B does not document the depth of its match, thus `integrations/e2b/README.md` names the
  difference.
- **Deny entries.** Only all traffic (`ALL_TRAFFIC`, also from the callable) maps. Any other deny
  entry has no allow-only equivalent and is refused. An `allow_out` without the deny of all traffic
  is refused too: on E2B it allows everything, which is likely not what the program meant.
- **Other keys.** `rules`, `egress_proxy`, `dns_servers`, `allow_public_traffic`,
  `mask_request_host` and `https_ports` stay refused when present. `allow_internet_access=True` with
  a `network` is refused, because the two disagree.
  `create(allow_internet_access=False, network={})` is also refused: an empty `network={}` on
  `create` stays refused per E2B-22, even when `allow_internet_access=False` is passed alongside it.
- **E2B's default.** On E2B a program that names neither argument gets the internet. Here it gets
  the deployment's default: the server default, or no egress on a server without one. That is the
  behaviour of `main`, and network 1 documents it. A program that sets `allow_internet_access=True`
  asks for internet. It gets the server default, whatever that allows, or the allow-all policy when
  the operator configures it with `SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all`; else `create` fails
  with an error that names `default_egress_policy` and the setting. This follows decision 1 of #47
  for Harbor's `public`: a silent allow-all opens the network of untrusted code, and a silent
  deny-all fails the program later in a confusing way. A server default with few hosts or no rules
  still applies to such a program, as #47 accepts for `public`; `integrations/e2b/README.md` says
  so.
- **The allow-all policy.** `http` on `*` port 80 and `tls_passthrough` on `*` port 443. Substrate
  forwards only HTTP and TLS by name, and the two rules may not both take all ports. On a server
  without `default_egress_policy`, the setting also applies to a program that names neither
  argument. On a server with a default, the default wins. The policy reaches no other port and no IP
  address, and `integrations/e2b/README.md` names that limit.
- **Differences from Harbor (#47 / #89).** Two intentional differences from Harbor's mapping: on a
  server that lists `default_egress_policy`, `SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all` still
  yields to the server default (whereas Harbor's per-job `public_policy="allow-all"` overrides it),
  and E2B refuses more than 256 distinct hostnames (whereas Harbor splits them across rules).
- **Server features.** The class reads `GetServerInfo` once per process and endpoint, when the
  mapping depends on it. A server restart that drops the default leaves that answer stale until the
  process restarts. A create that needs a policy on a server that does not list `egress_policy`
  fails with an error that names the feature, and creates nothing.

#### Phase 2: `update_network`

`update_network` maps to `SetEnvironmentEgressPolicy` with `wait_for_enforcement`, which is planned
in [enforcement.md](../egress-policy/enforcement.md) (`EG-35` to `EG-46` and `EG-49`, with the
Python SDK's wait). A change without the wait applies within the egress gateway's cache TTL, and a
program that tightens the network before its next step would run that step with the old rules. Phase
1 therefore kept refusing `update_network`.

- The update maps as phase 1 does, as the whole new policy. `allow_internet_access` is a key of the
  update's dict there, with the meaning of the `create` argument.
- Only the explicit allow-all shapes (`{}`, `{"allow_out": []}`, `{"deny_out": []}`,
  `{"allow_out": [], "deny_out": []}`, or `{"allow_internet_access": True}` alone or with empty
  `allow_out`/`deny_out` lists) send the allow-all policy when
  `SUBSTRATE_ENV_E2B_INTERNET_ACCESS=allow-all` and the server lists no `default_egress_policy`.
  Otherwise the update is refused: no RPC restores the server default, and on a server with a
  default the class does not replace it with `*` for these shapes. An explicit `*` in `allow_out`
  (with deny-all) is the program's choice and maps as on `create`, with no setting. Any non-empty
  `allow_out` without deny-all and any non-`ALL_TRAFFIC` `deny_out` entry stay refused even under
  `allow-all`.
- It returns after the server's wait. `network 2` depends on the per-call `timeout=` parameter of
  the Python SDK's `set_egress_policy` (`EG-46`, matching #89). `update_network` forwards
  `request_timeout` (60 s by default) as that gRPC deadline so the server ends its wait 1 s before
  it (at most 60 s), and maps `RpcError(DEADLINE_EXCEEDED)` (which `_mapped()` in `_core.py`
  currently turns into `SandboxException`) to `TimeoutException` carrying the server's message (the
  hostnames that still resolve, or the time condition). The policy is written only when that message
  says so, as the Python SDK documents (#125). A deadline on the client's side carries no such
  message, and the exception then says that the policy may or may not be written. Another error code
  raises `SandboxException` with the server's message. An unknown sandbox raises
  `SandboxNotFoundException`, as the SDK does on E2B's `404`.
- It does not wake a paused sandbox; the next wake runs with the new policy.
- Connections that are open at the change stay open (Substrate, agent-substrate/substrate#3463).
  `integrations/e2b/README.md` says so, and points to a sandbox created with the tight policy from
  the start, as decision 3 of #47 does for Harbor's verifier.
- On a server that does not list `egress_policy_wait`, `update_network` is refused.

#### Pull requests

| Pull request | Content                                                                                                                                                                    | After                                                                    |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| network 1    | The mapping at create, `SUBSTRATE_ENV_E2B_INTERNET_ACCESS`, the fake's `GetServerInfo` and `egress_policy`, `integrations/e2b/README.md`, the Kind test (E2B-38 to E2B-45) | #71 (merged); E2B-40's default leg needs #49                             |
| network 2    | `update_network`, the structural test's move from refused to mapped, the Kind test (E2B-46 to E2B-50)                                                                      | network 1, the wait of enforcement.md, `timeout=` on `set_egress_policy` |

## 7. Drift check for a new `e2b` release

A scheduled CI job (E2B-37, `.github/workflows/e2b-drift.yaml` and `hack/ci/e2b-drift.sh`,
[1ffab99](https://github.com/gke-labs/env-rl/commit/1ffab9921cb525e3f3eda6dab233dcde6bdbdc68)): each
week, against the newest `e2b` below 3, it runs the unit tests of `integrations/e2b`, which hold the
structural tests (public names only; the refuse-by-default guards, E2B-28), and the Kind test of the
class (E2B-27). It is not a required check: a new `e2b` release must not fail an unrelated pull
request.

Manual, because a job cannot do it:

1. When the job fails: download the wheel into a directory of its own, read it without an import,
   and decide for each new name whether it is mapped, inherited or refused. Then move the bounds.
2. An envd bump: one version and two checksums. The SDK's own envd gates (`e2b/envd/versions.py`)
   are far below the pin (the highest gate of `e2b` 2.63.0 is 0.6.4, against envd 0.10.2), thus they
   rarely force a bump.
3. The legs that CI cannot run: the conformance script against E2B's cloud (E2B-25) and the HTTP/2
   check through a TLS front (E2B-5).
4. For `e2b` 3: the `sandbox_url` fallback of section 5, item 5.

## 8. Decisions

All were closed by the owner on 2026-11-13; D-2 was revised on 2026-12-09 (#75).

| ID  | Decision                                                                                                                                                                                                                                                                                                              | Status                 |
| --- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------- |
| D-1 | Option A, with public SDK names only and one async core. B later if the JS SDK or the CLI is needed                                                                                                                                                                                                                   | closed                 |
| D-2 | `timeout`: a `TimeoutNotEnforcedWarning` on each `create` or `connect` call; `set_timeout` refused. Revised on #75: on a server with the time to live, `timeout`, `set_timeout` and `connect` set or extend it, `pause` clears it, there is no default deadline, and the class warns on a server without it (group T) | closed, revised by #75 |
| D-3 | No envd access token in phase 1                                                                                                                                                                                                                                                                                       | closed                 |
| D-4 | Default user: root in `/root`, envd's default                                                                                                                                                                                                                                                                         | closed                 |
| D-5 | `pause` is a durable suspend                                                                                                                                                                                                                                                                                          | closed                 |
| D-6 | The code interpreter is out of this series; it comes back when a user asks                                                                                                                                                                                                                                            | closed                 |
| D-7 | Python floor 3.11 (the SDK's), for this package only                                                                                                                                                                                                                                                                  | closed                 |
| D-8 | (a) A generic wake hold on the port proxy. (b) No translation of a gone environment in phase 1                                                                                                                                                                                                                        | closed                 |
| D-9 | Phase 1 takes images that run as root; no changed envd in the layer                                                                                                                                                                                                                                                   | closed                 |

D-6: the code interpreter needs a second layer and more private overrides.

D-9: `create` refuses an image whose `USER` is not root (E2B-35), and the Kind test of the layer
records what envd does on one (E2B-34). The full answer is a run-as-user field in Substrate
(agent-substrate/substrate#3245). A changed envd in our layer (option 3) is dropped, because it
means carrying a patch to third-party code; this reverses the "3 next" part of the recommendation of
2026-11-12. Ambient and file capabilities (option 4) stay rejected.

## 9. Changes on 2026-11-13

- The class uses public SDK names only; before, it overrode `_create` and `_cls_*`.
- One async core; `AsyncSandbox` (E2B-29) moves into pull request 2.
- Refusals are one refuse-by-default table; E2B-22, E2B-23 and E2B-28 state the rule.
- D-3: no envd token. E2B-21 and the token half of E2B-4 are retired; E2B-9 says "no token".
- D-8: a generic wake hold in core (E2B-16); the "gone" fidelity is not planned (E2B-19).
- D-6: the code interpreter leaves the series (E2B-30).
- D-9: option 3 is dropped, with its phases row, drift step 6 and E2B-36.
- The layer takes upstream's released envd binary, not a source build (E2B-6).
- The Kind test of the class (E2B-27) is in pull request 2, with E2B-35; the former pull request 3
  is gone. The Kind test of the layer is reduced (E2B-2 follows it), and gets E2B-34.
- Criteria that test E2B's SDK or envd are folded into E2B-27: E2B-17, E2B-20, and the working
  halves of E2B-16 and E2B-19. E2B-3 is retired. E2B-14 states the behaviour, not `LoopRunner`.
  E2B-18 keeps only the `envs` of `create`. E2B-5 and E2B-25 each have a manual leg.
- E2B-15 adds that the `ConnectionConfig` holds nothing that reaches E2B.
- The drift check becomes a scheduled CI job (E2B-37, new).
- `--add-capability` validates names in the CLI, and a repeated name is harmless.
- D-1, D-2, D-4, D-5 and D-7 are closed as pull request 2 implements them.
- Removed: the research on AgentENV and agent-sandbox, the pull request history of section 4.2, and
  the prose that repeated the criteria.
