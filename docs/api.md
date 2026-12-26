# API reference

The `ateenv.v1alpha` gRPC API of `ate-env-api`. The HTTP surfaces are in
[port-proxy.md](./port-proxy.md) and [mcp.md](./mcp.md).

The `ate-env-api` service exposes gRPC APIs for environment lifecycle and in-actor operations, as
well as HTTP endpoints for MCP.

## Unknown fields

The gRPC services reject a request that carries a field the server does not know, at any depth,
with `InvalidArgument`: a client built from another version or fork of this API fails instead of
being served as if the field were absent. An `InvalidArgument` whose message says "carries field
numbers" thus means that the client and the server come from different builds, not that the
request is wrong: treat it as a configuration error and do not retry. The guest applies the same
check to the requests that `ate-env-api` forwards to it. Limits:

- The check covers requests only. In the other direction, an older client accepts a newer
  server's response field, or a new value of `Environment.state`, and ignores it. That is proto3's
  normal behavior.
- Build the SWE-bench loader and `ate-env-api` from one commit. A loader flag that sets a request
  field the server does not know fails every create with "carries field numbers".
- A renumbered field is not caught. When both sides know field N with different meanings, nothing
  is unknown.
- A guest baked into a golden snapshot keeps the build it had. Guests from before this check accept
  unknown fields and ignore them, and `ate-env-api` cannot detect an old guest. After an upgrade,
  register the base templates again and delete the `<base>-<12 hex digits>` templates derived from
  them, so that their golden snapshots bake with the current guest.
- In a client stream (`WriteFile`, `WriteProcessInput`), a rejected later message ends the call,
  but what the guest already did with the earlier messages stays: a file can be partly written. A
  rejected first message does not wake a suspended environment.

## EnvironmentService

Manages the lifecycle of isolated execution environments (defined in [`proto/ateenv/v1alpha/env.proto`](../proto/ateenv/v1alpha/env.proto)). Requests are handled by `ate-env-api` and translated into Agent Substrate control plane operations:

| RPC | Description |
| --- | ----------- |
| `CreateEnvironment` | Creates and starts a new environment actor from an ActorTemplate, or from a digest-pinned `rootfs_image` on top of one: the template becomes the base, the image the container, and the guest is mounted in as a read-only image volume. Optional `labels` (immutable key/value pairs, feature `labels`) and `time_to_live` (feature `time_to_live`) are written to the environment store when `--environment-store=configmaps` is enabled. An optional `egress_policy` is written as the actor's Substrate egress policy before `CreateEnvironment` returns, while the actor is suspended: each rule allows `http`, `https` (intercepted, the image must trust the egress gateway CA) or `tls_passthrough` to a list of hostnames on a list of ports, and a policy with no rules denies all egress. Without it, the server writes its default policy when it runs with `--default-egress-policy-file`, and else Substrate denies all egress. Advertised as feature `egress_policy` |
| `GetEnvironment` | Retrieves environment details and status, its crash reason (`crash_reason`) when `CRASHED`, the node it is on, its worker selector, its create time, its labels (`labels`) and, when it has one, its deadline (`expire_time`) |
| `ListEnvironments` | Returns the environments of one atespace (including `crash_reason` when `CRASHED`), one page per call: `page_size` (default 100; the server asks Substrate for at most 1000) and `page_token`, which is Substrate's token without `label_selector`. With `label_selector` (requires `--environment-store=configmaps`, feature `labels`), the server matches labels in the replica's informer in ascending environment ID order, fetches those actors from Substrate, and sets `next_page_token` to the last taken ID. An optional `statuses` filter applies to each page after the read, thus a page can be shorter than `page_size`, or empty, while `next_page_token` is set. `ate-env-api` reads only the atespaces that `--list-environments-atespaces` names (default `ate-env`; `*` means any; an empty value is an error) and answers `PermissionDenied` for another. A request that names no atespace targets `ate-env`, thus list it to serve such requests |
| `GetImageStatus` | Reports the ActorTemplate derived for a digest-pinned `rootfs_image` (whether it exists) and the state of its golden snapshot: `NONE` (no template), `PENDING` (baking; environments boot from the image), `READY` (with the golden tag), `FAILED` (with the reason). Reads only. `ate-env image-status <image>` |
| `EnsureImageTemplate` | Creates the derived ActorTemplate when it is missing, which starts the golden bake, and reports it like `GetImageStatus`; no environment is created, and a template whose bake failed is recreated the way a create would. `ate-env image-status <image> --ensure`. Advertised as feature `image_status` |
| `ListPlacementDomains` | Reports the worker pools a per-environment worker selector can address: the labels all their schedulable workers carry (the selector), their distinct nodes, workers, slots per node, and `node_cache_bytes` (usable unpacked image-cache bytes per node, `0` when unknown on Substrate v1.1.0), read from Substrate's workers; with a `template`, only the pools that template's own worker selector matches (`ate-env placement-domains --template`); needs the global viewer role (`ate-env manifest access-policy --global`) |
| `WarmImage` | Server-streaming: puts one digest-pinned `rootfs_image` on every node of one domain before a run. Creates probe environments with the worker selector, resumes them and holds them until the control plane reports them `RUNNING` (the layers and the golden snapshot are on the node by then), reads their nodes, deletes them, and repeats until every node ran the image or `max_rounds` is spent; streams a probe per environment and ends with the coverage. A probe's create, resume and delete are retried on the transient failures of a control plane under load, within the probe's timeout; the probes a call could not delete are listed in the coverage's `undeleted_probes` for a sweep, and the server caps the probes in flight per node of one selector across calls (`-warm-max-probes-per-node`). `nodes` 0 counts the matching workers' nodes, which takes the same role |
| `CheckImagePull` | Tests whether worker nodes matching `worker_selector` can pull one digest-pinned `rootfs_image` under `atelet`'s credential provider without starting a golden snapshot bake or creating a `<base>-<digest12>` derived template. Acquires one slot from the server's per-selector probe cap (`-warm-max-probes-per-node`), creates an ephemeral `pull-probe-<16 hex>` template with golden snapshots disabled and `golden_egress_policy` cleared plus one no-egress probe actor, resumes it under `probe_timeout` (default 2 min, max 10 min), classifies pull failures into `OK`, `DENIED`, `NOT_FOUND`, or `ERROR` with bounded `detail` (4,096 UTF-8 bytes), and cleans up both actor and template under one detached 60 s budget (reporting any leftover names in `undeleted_actor` and `undeleted_template`). A server that predates the RPC answers `Unimplemented` |
| `MintPortCapability` | Returns a `v2` port capability for one environment port (`id`, `atespace` defaulting to `ate-env`, `port`), bound to the caller's principal and, for a `token:` principal, to the bearer token of the call, with its `expire_time`: the call's time in whole seconds plus `time_to_live` (one hour when unset or zero, else whole seconds from 60 to 604500). The port proxy accepts it on WebSocket upgrades to that port and authorizes each use as that principal (see [port-proxy.md](./port-proxy.md)). The policy check uses the request's atespace. The server makes no control-plane call and does not check that the environment exists. `InvalidArgument` for a bad `time_to_live`, port, id or atespace; `FailedPrecondition` without `-port-capability-key-file`, with an empty key list, for an atespace outside `-port-proxy-atespaces`, with the port proxy off, or for a principal longer than 1024 bytes. Advertised as feature `port_capability_mint` |
| `SuspendEnvironment` | Suspends and checkpoints the environment: to snapshot storage by default, or to its node first with `mode: SUSPEND_MODE_LOCAL` (the upload follows in the background) |
| `DeleteEnvironment` | Deletes the environment permanently |
| `SetEnvironmentTimeToLive` | Gives an environment a new deadline, the time of the call plus `time_to_live`, or removes its deadline with zero, and returns the environment with the new `expire_time`. `CreateEnvironment` takes the same `time_to_live`, counted from the create time. `ate-env-api` deletes an environment after its deadline, in any status, also while it is suspended: each replica sweeps every 30 s and deletes 16 environments at a time, thus a large backlog takes more than one sweep. Needs `--environment-store=configmaps`: without it, a time to live is refused with `FailedPrecondition` and nothing is created or changed. Advertised as feature `time_to_live` |
| `ForkEnvironment` | Copies one environment `count` times (1 to 64): suspends the source locally, tags its snapshot with Substrate's `CreateTag` and creates each copy from the tag under the source's template, so every copy resumes from the source's state. Forked copies do not inherit labels from their source. Each copy gets the rules of the source's egress policy, written while the copy is still suspended unless another caller wakes it first; a source with no policy gives copies with none. All or nothing: a failed copy deletes the others and the tag. The tag of a fork that succeeds stays (its name is in the response), because deleting it makes a copy that has not suspended since unrecoverable. `ate-env fork <id> --count N`. Advertised as feature `fork_environment` |
| `SetEnvironmentEgressPolicy` / `GetEnvironmentEgressPolicy` | Replace an environment's egress policy (or give it one) and read it, with the port defaults applied (80 for `http`, 443 for `https`). A policy with no rules denies all egress. Set does not wake a suspended environment. A running one applies a change within seconds, for new connections once the egress gateway's policy cache expires, and connections already open stay open. Get on an existing environment with no stored policy returns an empty deny-all policy; an unknown environment is `NotFound`. Set retries a few times after a concurrent writer, then answers `Aborted`. Advertised as feature `egress_policy`. With `wait_for_enforcement`, Set returns once each removed hostname without a wildcard answers NXDOMAIN inside the environment, and `max(--egress-policy-cache-ttl + 5s, 7s)` has passed since a write that removes access, or since the old policy's last update when it was updated after its create. The probes do not wake a suspended environment: on an environment that is not running, the wait rests on the time condition alone and confirms no DNS answer. The response's `probed_hostnames` lists the hostnames the server sent to the guest: none when the environment was not running, and each answered NXDOMAIN unless the environment stopped running during the wait. The wait ends with `DeadlineExceeded` at 60 seconds or 1 second before the caller's deadline. When the server probes, a guest that predates `NetworkService` is `FailedPrecondition` at once. In both cases the policy stays written. A retry with the same policy probes nothing and still waits out the time condition of the earlier write, so confirm DNS with `CheckEnvironmentEgress`. The wait probes DNS only. For new connections it relies on `--egress-policy-cache-ttl` matching the egress gateway, and connections opened before the change stay open. Advertised as feature `egress_policy_wait`: an older server refuses the field with `InvalidArgument`. The get also returns `matches_server_default`: true when the policy allows what the server's default egress policy (`--default-egress-policy-file`) allows now, as a set of protocol, hostname and port. It compares rules and does not record where the policy came from |
| `CheckEnvironmentEgress` | Resolves up to 256 hostnames from inside the environment with the guest's `NetworkService.ResolveHosts`, which asks the environment's nameservers without `/etc/hosts` or a cache, and returns one result per hostname: addresses, `nxdomain` (the egress policy blocks the name, or it does not exist), `no_records`, or an error such as a timeout. It checks DNS only. It wakes a suspended environment, but checks the hostnames first: a wildcard, an IP literal or another name that is not a DNS name is `InvalidArgument` without a wake, and an empty list returns an empty response without a wake. A guest that predates `NetworkService`, or whose `/etc/resolv.conf` names no nameserver, is `FailedPrecondition`. A server that predates the RPC answers `Unimplemented` |
| `ProbeEnvironment` | Checks whether an environment is usable and returns its `status`, `crash_reason` (when `CRASHED`), guest reachability (`GUEST_PROBE_NOT_PROBED`, `GUEST_PROBE_REACHABLE`, or `GUEST_PROBE_UNREACHABLE`), actor `uid`, and `guest_boot_id`. Reads actor state first and sends `ProcessService.GetProcess` for the wake probe ID over `routerConn` only when `RUNNING`, retrying `Unavailable` up to `ProbeRunningBudget` (3 s) so suspended and paused environments stay suspended. A server that predates the RPC answers `Unimplemented` |
| `GetServerInfo` | Reports the server implementation (`sandboxenv-rl`), its version, the version of the `go.ate.dev/substrate` module it was built against, and its optional features (`rootfs_image`, `pty`, `suspend_mode`, `image_status`, `placement_domains`, `warm_image`, `egress_policy`, `egress_policy_wait`, `fork_environment`, `port_proxy` when enabled, `time_to_live` and `labels` with `--environment-store=configmaps`, `default_egress_policy` with `--default-egress-policy-file`, and `port_capability_mint` with `--port-capability-key-file`); answered by `ate-env-api` itself. The Substrate version is a build fact, not the version of the control plane the server talks to; Substrate has no RPC that reports that. `ate-env server-info --json` prints the four fields as one JSON object |

When `CreateEnvironment` (with `rootfs_image`), `EnsureImageTemplate`, or `WarmImage` (at entry,
before releasing the template lock for its probe rounds) finds the derived template with
`delete_time` set in Substrate, it waits up to 30 s (within the request deadline) for the template
to disappear or be replaced, then creates or reuses it. If no poll observes it gone or replaced
before the 30 s deadline (no new poll is scheduled once 200 ms or less remains, and no read starts
at or after the deadline), the call returns `Unavailable` naming the template and creates no actor.
This also applies when recreating a failed derived template leaves `delete_time` set. A
`CreateEnvironment` that names a template directly without `rootfs_image` reads no template and
skips this check.

## ProcessService

Manages process execution, I/O streaming, and signals inside the environment container (defined in [`proto/ateenv/v1alpha/guest.proto`](../proto/ateenv/v1alpha/guest.proto)). `ate-env-api` forwards requests through the Substrate router to the `ate-env-guest` daemon in the environment, and wakes a suspended environment first:

| RPC | Description |
| --- | ----------- |
| `StartProcess` | Launches a process (optionally with a stdin pipe, a PTY and a timeout) and returns the `Process` resource |
| `GetProcess` | Retrieves the process state, exit code, `timed_out` flag, and timestamps |
| `StreamProcessOutput` | Streams stdout and stderr chunks of at most 1 MiB each from the requested byte offsets; with `follow`, ends with an `exit` message carrying the final `Process`; without it, stops at the output spooled when the read starts, with the `exit` message once the process has exited |
| `WriteProcessInput` | Streams bytes to the process's stdin; a message with `close` sends EOF |
| `SignalProcess` | Delivers a POSIX signal (`TERM`, `INT`, `KILL`, `USR1`, ...) to the process group |
| `ResizeProcess` | Sets the terminal rows and columns of a process started with a PTY and delivers `SIGWINCH` to its foreground process group |

`exit_code` follows the shell convention: the process's exit code, or 128 + signal number if it was killed by a signal. `timed_out` (`optional bool`) is set once `EXITED`, `true` when the guest killed the process for its timeout (`false` on normal exit or signal kills) and absent from older guests. To wait for a process without receiving its output, follow the output stream with offsets past the end of the spool.

## FileSystemService

Provides chunked streaming file reading and writing within the environment container without unbounded memory usage (defined in [`proto/ateenv/v1alpha/guest.proto`](../proto/ateenv/v1alpha/guest.proto)). `ate-env-api` forwards requests through the Substrate router to the `ate-env-guest` daemon in the environment, and wakes a suspended environment first:

| RPC | Description |
| --- | ----------- |
| `ReadFile` | Streams raw binary or text file contents in chunks |
| `WriteFile` | Streams raw binary or text chunks directly to a target file |
