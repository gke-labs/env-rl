# ate-env-harbor: Harbor environments on ate-env

[Harbor](https://github.com/harbor-framework/harbor) evaluates agents and models
on containerized tasks (Terminal-Bench 2.0, SWE-bench and the rest of its
registry) and selects where the containers run with `--env`. This package is
that provider for ate-env: each Harbor trial gets an ate-env environment, a
Substrate actor that runs the task image unmodified with the guest mounted in.
Commands go through the guest's process API, files through its file API, and
directories through tar over both, the way Harbor's cloud providers stage them.

```bash
pip install -e clients/python -e integrations/harbor
# Over kubectl port-forward -n ate-env svc/ate-env-api 7777:7777; in the cluster,
# https://ate-env-api.ate-env.svc:7777 without the server name.
export SUBSTRATE_ENV_API=https://127.0.0.1:7777
export SUBSTRATE_ENV_TLS_CA_FILE=$PWD/ca.pem      # the servicedns trust bundle (top-level README)
export SUBSTRATE_ENV_TLS_SERVER_NAME=ate-env-api.ate-env.svc
export SUBSTRATE_ENV_AUTH_TOKEN=...               # the caller token, when the API requires one
harbor run -p /path/to/task -a oracle -e ate_env_harbor:AteEnvEnvironment
```

Harbor loads the class from the import path, so no change to Harbor is needed.
Python 3.12 or newer (Harbor's floor); `ate-env-rl` from this checkout.

The provider accepts Harbor 0.25 and 0.26 (`harbor>=0.25,<0.27`), and `pip`
installs the newest of them. CI runs the tests on both: the "Harbor
integration" job on the version in `uv.lock` (0.25), and the `harbor-drift`
workflow on the newest accepted version (0.26), when a pull request changes
this package or the Python client, and each week.

## Settings

Each setting is a constructor kwarg and an `--ek key=value` flag (repeatable).

| Kwarg | Default | Meaning |
|---|---|---|
| `api_url` | `$SUBSTRATE_ENV_API`, else `127.0.0.1:7777` | `ate-env-api` endpoint, the variable the `ate-env` CLI reads |
| `api_token` | `$SUBSTRATE_ENV_AUTH_TOKEN` | Caller token; sent as gRPC metadata and passed to the `ate-env` child of `attach()` in `SUBSTRATE_ENV_AUTH_TOKEN`. Set the variable rather than `--ek api_token=`: Harbor records the kwargs in each trial's `result.json`, and the provider warns when it sees the kwarg |
| `atespace` | `ate-env` | Atespace of the environments |
| `template` | `default-template` | Base template when the task sets no resources, and the fallback under the `auto` policy |
| `template_prefix` | `harbor-` | Resource class templates are named `<prefix>c<cpus>-m<memory_mb>` |
| `registry` | `$SUBSTRATE_ENV_HARBOR_REGISTRY` | Where images built from `environment/Dockerfile` are pushed |
| `build` | `local` | `local` (docker buildx), `cloud-build` (gcloud builds submit) or `none` (prebuilt `docker_image` only) |
| `platform` | `linux/amd64` | Build platform, `build=local` only; the worker nodes' architecture |
| `create_timeout_sec` | `600` | Create plus the first guest answer |
| `exec_timeout_sec` | `86400` | Bound on a command Harbor runs without a timeout, such as the verifier's test command; the guest's own default would be one hour |
| `workdir` | none | Working directory when neither the task nor the Dockerfile sets one |
| `scratch_dir` | `/tmp` | Where tar archives are staged inside the environment |
| `docker_bin`, `gcloud_bin` | `docker`, `gcloud` | The executables used for images |
| `tool_paths` | none | Directories a runtime layer mounts into the environment, `:`-separated, put first on `PATH` for every command; `start` fails when one is missing. See [Tools as a second layer](#tools-as-a-second-layer) |
| `tool_paths_profile` | `/etc/profile.d/zz-harbor-tools.sh` | The drop-in that gives login shells the tool paths; written at `start` when `tool_paths` is set, a warning when the image user cannot write it; empty disables it |
| `worker_selector` | none | Labels the worker pool must carry, `key=value` pairs separated by commas (`pool=a,zone=b`), the syntax of `ate-env create --worker-selector`: a key given twice or an empty item is an error. Substrate ANDs them with the template's own selector, thus they narrow the template's pools and never widen them. The pools and their labels: `ate-env placement-domains`, or `Client.list_placement_domains()` |
| `public_policy` | none | `allow-all` gives a `public` task TLS on port 443 and HTTP on port 80 to every host. Unset, a `public` task gets the server's default policy. Another value is an error, in `preflight` on Harbor 0.26 (before a trial is queued) and when the environment is constructed. See [Network modes](#network-modes) |
| `dynamic_network_policy` | `false` | `true` lets the network policy change between the agent and verifier phases of one environment (Harbor's `dynamic_network_policy`). `start` then needs a server that lists `egress_policy_wait`. A value that is not a boolean is an error. See [Network changes after start](#network-changes-after-start) |
| `network_policy_timeout_sec` | `30` | The bound on one network change: the write and the check of the added hostnames together |

`preflight()` checks the API (the `api_url` kwarg Harbor 0.26 passes, else
`SUBSTRATE_ENV_API`; reachable, token accepted) before any trial is queued; without
either, the default endpoint is tried when the first trial starts.

## Images

ate-env runs an image only by digest, because a changed image invalidates the
snapshots taken from it.

- A prebuilt `[environment] docker_image` is used as is when it carries
  `@sha256:...`. A tag is resolved to its digest with
  `docker buildx imagetools inspect`, once per process.
- `environment/Dockerfile` is built and pushed as `<registry>/<task>:<environment_id>`
  (Harbor's content hash of `environment/`, the scheme its GKE provider uses)
  and skipped when that tag already exists; `--force-build` rebuilds. Builds
  are deduplicated per tag inside the process. `build=local` needs docker with
  buildx and a login to the registry; `build=cloud-build` needs `gcloud` and
  a project. `build=local` builds only `platform`; `build=cloud-build` uses
  Cloud Build's default platform.
- To run a whole dataset without building at trial time, prebuild it once:
  `harbor admin upload-images -t <tasks-dir> -r <repo> --tag <tag> --push
  --update-config` writes `docker_image` tags into the task files; the
  provider resolves them. Then pass `--ek build=none`.

The worker nodes' service account must be able to pull from the registry.

## Warm the nodes before a run

The first trial of an image on a node pulls the image there, and the first
trial of an image on a base template creates the derived template and starts
the golden snapshot that later environments restore from; an environment
created before the snapshot is ready boots from the image. Node caches and
templates outlive the process, thus a step before `harbor run` pays both once:

```bash
python -m ate_env_harbor.warm <tasks-dir> --selector pool=harbor --nodes 4
```

The unit is a (base template, image) pair: each task's `docker_image` with
the class template its resources select (`<template_prefix>c<cpus>-m<memory_mb>`,
else `--template`; a run with `--override-*` or `--cpus ignore` picks other
bases and derives again). A tag is resolved as the provider resolves it. For
every pair the step ensures the derived template (`EnsureImageTemplate`; the
bakes start together), then, `--parallel` pairs at a time (default 4), waits
until the golden snapshot is `READY` (`--golden-timeout`, default 1800 s; a
template without golden snapshots goes on) and puts the image on every node
of the pool (`WarmImage`). One line per pair reports the derived template,
the golden state and the nodes covered.

`--selector` gives the pool's labels; `--domain` names a pool from
`ListPlacementDomains` (`ate-env placement-domains`) and uses its labels;
without either the base templates' own pools are warmed. The server counts
the nodes the labels match (`--nodes 0`, the default), which includes
another pool whose workers carry the same labels, where a run with the
selector lands too; the step says so. Counting the nodes and listing the
domains take the global viewer role (`ate-env manifest access-policy
--global`); without it pass `--nodes` and `--selector`. Pass the same
selector to the run (`--ek worker_selector=...`) so the trials land on the
warmed nodes.

The exit code is 0 when every pair is on every node and every golden is
`READY` (or disabled), 1 otherwise: a `FAILED` golden names its reason and is
still warmed (its environments boot from the image, which the nodes then
have); tasks without a `docker_image` are listed (prebuild them first); probe
environments the server could not delete are listed with the `ate-env delete`
commands. 2 is a usage error: a tag without docker, an unknown domain, a
missing role, or a knob past `WarmImage`'s limits, which are checked before
any template is ensured: `--nodes` at most 256, `--probes-per-node` at most 8,
their product at most 256, `--max-rounds` at most 10 (0, the default of each,
leaves it to the server; with the server's 2 probes per node, more than 128
nodes take `--probes-per-node 1`), `--probe-timeout` from a microsecond up. `--json
<file>` writes the report. `ate-env image-status
--template <base-template> <image>` shows one image's derived template and
golden state on that base (without `--template`, on the server's default).

## Resources: one base template per class

Substrate requires CPU and memory limits on every ActorTemplate, and
`ate-env-api` derives the per-image template from a base, thus a task's
`cpus` and `memory_mb` (with `--override-cpus` and `--override-memory-mb`
applied) select the base:

- `harbor-c1-m2048` for `cpus = 1`, `memory_mb = 2048`; a fractional CPU is
  spelled in millicores, `harbor-c500m-m2048`. A task without resources uses
  `template`.
- Register the classes a dataset needs once. `hack/register-templates.sh`
  prints the commands. It parses each `task.toml` with Harbor's own model, thus
  `memory = "4G"` and `memory_mb = 4096` name the same class, and it runs with
  the Python that has `ate-env-harbor` installed (`PYTHON=.venv/bin/python`):

  ```bash
  integrations/harbor/hack/register-templates.sh <tasks-dir> -- \
    --guest-image <registry>/ate-env-guest@sha256:<digest> | sh
  ```

- `--override-cpus` and `--override-memory-mb` select classes the script does
  not print (the tasks do not ask for them); register those by hand with the
  same command shape.
- Under the default `auto` policy a missing class template falls back to
  `template` with a warning that names the registration command. Under
  `--cpus limit` or `--memory limit` the trial fails instead. `ignore` drops
  that dimension from the class name (`--cpus ignore` alone selects
  `harbor-m<memory_mb>`); `template` applies when both are ignored or the task
  sets neither. `storage_mb` has no counterpart and is ignored; GPU and TPU
  tasks are rejected before start.

## What a trial looks like

1. `start`: resolve the image, create the environment from the class template,
   wait for the guest to answer, probe once for the sandbox identity (`uid` and
   guest boot ID, 10 s deadline outside `create_timeout_sec`; failures are
   ignored), learn the image's user, create the working
   directory when the image lacks it, upload `environment/` for prebuilt-image
   tasks, and write `trial_dir/ate_env.json` (environment id, atespace,
   template, image digest, worker selector, session and context ids; never the token). A verifier that Harbor runs in a separate environment
   (`[verifier] environment_mode = "separate"`) records its own environment in
   `trial_dir/ate_env.verifier.<step>.json`, so the agent's record is kept.
2. `exec`: `bash -c <command>` through the guest when the image has bash, as
   Harbor's Docker and GKE environments run it; `sh -c <command>` when it has
   none (Alpine). `start` checks for bash once. The working directory comes
   from the call, the task, the Dockerfile's `WORKDIR` or the kwarg, in that
   order. At `timeout_sec` (or `exec_timeout_sec` when Harbor passes none) the
   guest kills the process group and the exit code is 137. A `user` that is the
   image's own user runs as is (root on a root image, the common case and what
   the verifier asks for); another user runs through `sudo -n`, or `su` when the
   image runs as root, with the command's environment inlined because sudo
   resets it; otherwise the call fails and says so. When the image has no
   `id`, the user is unknown and every command runs as is.
3. Files: `upload_file` keeps the mode and creates the parent directory;
   `upload_dir` and `download_dir` stage a tar archive under `scratch_dir`,
   which keeps modes, symlinks and empty directories.
4. `stop(delete=True)` deletes the environment. `--no-delete` suspends it
   instead: it costs no worker, keeps its filesystem in the snapshot and wakes
   on the next call; the log names the `ate-env <id> shell '<command>'` form
   to inspect it.

## Interactive attach

Open a live shell in a task environment with Harbor's `start-env` command:

```bash
harbor tasks start-env -p /path/to/task -e ate_env_harbor:AteEnvEnvironment --interactive
```

`harbor tasks start-env` calls `start(force_build=True)` on Harbor 0.25 and 0.26. A task with
`environment/Dockerfile` rebuilds and pushes even when `docker_image` is set. Pass
`--ek registry=<repo>` (or set `SUBSTRATE_ENV_HARBOR_REGISTRY`) with `build=local` or
`cloud-build` for those tasks, because `--ek build=none` fails on them.

`attach()` looks up `ate-env` on `PATH` and runs `ate-env <id> attach --api <url> --atespace <ns>`
as a child process with the parent's stdin, stdout and stderr. It waits for the child and returns
for any exit code, so Harbor's `finally` block still runs `stop(delete=True)`.

- **Requirements.** Put `ate-env` on `PATH` from a release after `v0.3.0` that includes
  `ate-env <id> attach` (unreleased as of `v0.3.0`) at https://github.com/gke-labs/env-rl/releases,
  or build it from this checkout with `go install ./cmd/ate-env` or `make build-cli` (which writes
  `bin/ate-env` to add to `PATH`). Older CLIs (`v0.3.0` and earlier) lack the `attach` subcommand.
  With a working directory, they print `ate-env: unknown flag: --cwd` and exit 1. Without one, they
  print the `ate-env <id>` usage help and exit 0. In both cases, `attach()` returns and Harbor
  deletes the environment. The CLI also requires a terminal on stdin and an `ate-env-api` whose
  `GetServerInfo` lists `pty`. `attach()` requires Unix (Linux or macOS) and the main thread, and
  callers must run only one `attach()` at a time per process because it shares stdio and
  process-wide signal handlers.
- **Working directory and `PATH`.** `attach()` passes `--cwd` with the task's `workdir`, else the
  Dockerfile's `WORKDIR`, else the `workdir` kwarg. It omits `--cwd` when none is set. With
  `tool_paths`, it passes `-- /bin/sh -c` with the `tool_paths` prefix before the CLI's default
  shell script (`bash` when present, else `sh`). Without `tool_paths`, it omits `--` and the CLI's
  default runs.
- **User and timeout.** The shell runs as the guest user and does not switch to `default_user`.
  `attach()` omits `--timeout`, so the guest's default timeout (one hour) applies. The CLI copies
  only `TERM` from the local environment into the guest process.
- **Credentials and TLS.** When the provider holds a token (`api_token` or
  `SUBSTRATE_ENV_AUTH_TOKEN` read at construction), the child gets a copy of the parent environment
  with `SUBSTRATE_ENV_AUTH_TOKEN` set to it and `SUBSTRATE_ENV_AUTH_TOKEN_FILE` removed. Without a
  token, the child gets an unchanged copy of the parent environment, including
  `SUBSTRATE_ENV_AUTH_TOKEN_FILE` and `SUBSTRATE_ENV_TLS_*`. No argument carries the token.
- **Signals and errors.** While the child runs, Harbor ignores `SIGINT` and `SIGHUP`, and restores
  the previous handlers when `attach()` returns or raises (using `SIG_DFL` when a previous handler
  was installed outside Python and returned `None`). Cancelling `attach()` sends `SIGTERM` to a
  running child and waits up to 10 seconds. If the child is still running after 10 seconds or a
  second cancellation arrives, `attach()` sends `SIGKILL` and waits before restoring the handlers
  and re-raising. Before `start` or after `stop`, `attach()` raises `RuntimeError`. Without
  `ate-env` on `PATH`, it raises `NotImplementedError` naming the release download URL, which
  Harbor prints without a traceback. It propagates `ValueError` when called off the main thread and
  `OSError` from `signal.signal`, spawning, or signalling the child.

## Tools as a second layer

Harbor's agents install their tools at the start of every trial (terminus-2:
tmux and asciinema through the image's package manager). A runtime layer, a
second digest-pinned image the template mounts read-only next to the guest
(`ate-env manifest template --layer tools=<image@sha256:...>=/opt/harbor-tools`),
can carry them instead. With `--ek tool_paths=/opt/harbor-tools/bin` the
provider puts that directory first on `PATH` for every command it runs, the
agent's, the verifier's and the user-switched ones alike, so the agents' own
`command -v` checks find the tools and skip the install. Login shells do not
inherit that prefix: `/etc/profile` on Debian, Ubuntu and Alpine images
overwrites `PATH`, and terminus-2 runs its tmux session with `bash --login`,
thus `start` also writes `/etc/profile.d/zz-harbor-tools.sh`
(`tool_paths_profile`), a warning when the image user cannot. At `start` the
provider checks that each path exists and fails with the `--layer` flag to add
when the template lacks the layer. `trial_dir/ate_env.json` records the paths.
An image without `sh` needs the directory on the template's own `PATH` as well
(`ate-env manifest template --env PATH=...`): the guest resolves `sh` before
any command runs.
[`examples/harbor-tools-layer`](../../examples/harbor-tools-layer/README.md)
builds a static tmux and asciinema layer and runs Terminal-Bench with it.

## Network modes

The provider writes the task's `network_mode` as the environment's egress
policy on the create, so the policy holds from the first boot:

| `network_mode` | Egress policy on the create |
|---|---|
| `no-network` | A policy with no rules, which denies all egress |
| `allowlist` | `tls_passthrough` on port 443 and `http` on port 80 over `allowed_hosts`, repeats dropped, at most 256 hostnames per rule; an empty list denies all egress |
| `public` | None, and the server's default policy applies (`--default-egress-policy-file`) |
| `public` with `public_policy=allow-all` | `tls_passthrough` on port 443 and `http` on port 80 over `*` |

Harbor passes the environment's baseline after its static widening: with an
installed agent, it adds the agent's inference host to the baseline, so a
`no-network` task becomes an `allowlist` of that host for the agent and the
verifier alike. An inference endpoint given as an IP address makes Harbor
refuse the task, because the provider leaves the IP flags false.

`no-network`, `allowlist` and `public_policy=allow-all` need an
`ate-env-api` whose `server_info()` lists the feature `egress_policy`.
`public` without `public_policy` needs one that lists
`default_egress_policy`: an operator started it with
`--default-egress-policy-file`. `start` reads the features once per client,
before the image build and the create, and fails with an error that names the
missing feature. For `default_egress_policy` the error also names
`--default-egress-policy-file` and `public_policy="allow-all"`. The provider
never allows all egress unless one of the two says so. Harbor starts a
separate verifier environment after the agent ran, and a `[verifier.environment]`
without `network_mode` is `public`. On a server without a default, that
environment fails at its `start`, after the agent phase, unless the job passes
`public_policy=allow-all`.

The server default allows the hosts its operator named. `public_policy=allow-all`
allows every host on ports 80 and 443, so the code in the environment can send
data to any of them.

`allowed_hosts` takes exact hostnames and `*.<name>`. Harbor refuses IP
address and CIDR entries when it constructs the environment. A hostname that
env-rl refuses (an all-digit last label, a name over 253 characters) fails
`start` before the image build and the create, and the error names it.

Each environment gets the baseline Harbor passes to it. A separate verifier
environment whose own `network_mode` is `no-network` starts with the deny-all
policy, whatever the agent's environment allows.

By default the policy cannot change after start. Harbor refuses a task whose
agent phase, or verifier phase in the agent's environment, needs a policy
other than that environment's baseline when it constructs the trial ("cannot
change network policy after start"), before any environment exists. For a
separate verifier environment, Harbor checks its verifier phase only when it
constructs that environment, after the agent ran, and the trial fails there.
`--ek dynamic_network_policy=true` lifts this (next section).

### Network changes after start

With `--ek dynamic_network_policy=true`, Harbor switches the environment's
policy around each phase that differs from its baseline, and back afterwards.
With an installed agent, Harbor adds the agent's inference host to the agent
phase only, so most restricted tasks switch twice per trial. `start` needs an
`ate-env-api` that lists the feature `egress_policy_wait`, and fails before
the create otherwise. Each switch:

1. writes the phase's policy, mapped as in the table above, with
   `set_egress_policy(..., wait=True)`. The server returns once each removed
   hostname answers `NXDOMAIN` inside the environment and the gateway's cache
   has expired. With Substrate's default 10 second cache TTL, a switch that
   removes a host takes about 15 seconds. So does a switch that comes within
   about 15 seconds of the previous one: it waits until about 15 seconds
   after that earlier change.
2. checks the added exact hostnames with `check_egress`, 256 per call, until
   each resolves (`addresses` or `no_records`). Wildcards are not checked. An
   allowed hostname that does not exist, or has no public DNS record, answers
   `nxdomain` and fails each switch that adds it at the deadline.

Both steps share one deadline, `network_policy_timeout_sec` (default 30). The
server ends its wait 1 second before that deadline, so a value under about
16 seconds fails each switch that waits. At the deadline the switch fails with
the server's message (the removed hostnames that still resolve) or with the
added hostnames that did not resolve and their answers. After the server's
message, and after the check, the new policy stays written. Another error of
the write or the check fails the switch as it is. Harbor keeps the old policy
as the environment's, so a later switch checks the added hostnames again.

Harbor records the error of a failed switch and goes on. After the agent
phase it switches back to the baseline, and the verifier phase in the same
environment is the baseline, so Harbor runs the verifier without another
switch. Thus after any failed switch, `exec`, `upload_file` and `upload_dir`
fail with the switch's error until a later switch succeeds. The verifier then
fails at its first command, and the trial gets no reward. Downloads still
work, so Harbor collects the agent's logs. `attach()` also still runs after a
failed switch.

A switch to `public` writes the rules of the server default that the create
got, read back after the create, or the `*` rules with
`public_policy=allow-all`. An environment whose baseline is `no-network` or
`allowlist` never got the server default, so a `public` phase on it needs
`public_policy=allow-all`, and `start` fails before the create otherwise.

Connections opened before a switch stay open
([agent-substrate/substrate#3463](https://github.com/agent-substrate/substrate/issues/3463)):
a process that the agent left running keeps a connection to a host that the
verifier phase removes. A task whose verifier must see no such connection runs
its verifier in a separate environment whose own `network_mode` is
`no-network`: that environment starts with the deny-all policy and holds no
connection from the agent phase.

Differences from Harbor's Docker provider:

- Only HTTP on port 80 and TLS on port 443 pass. Other ports and protocols
  are blocked.
- `*.example.com` matches exactly one label, so it matches `a.example.com`
  and misses `a.b.example.com`.
- `tls_passthrough` forwards on the TLS SNI and does not decrypt, so the
  task image needs no gateway CA.
- Denied hostnames return `NXDOMAIN` in DNS, including under `no-network`.
  Harbor's Docker provider leaves DNS open to the container's resolver in
  0.25 and 0.26 (fixed upstream in Harbor 0.31.0,
  [harbor-framework/harbor#4979](https://github.com/harbor-framework/harbor/pull/4979)).

## Lost sandboxes and error mapping

The provider maps client and transport failures on `start`, `exec`, `upload_file`,
`upload_dir`, `download_file`, and `download_dir` to concrete `ate_env_rl`
infrastructure error subclasses:

| Error class | `ate_env_rl` `retryable` | When it is raised |
| --- | --- | --- |
| `SandboxStartError` | `true` | The environment crashed (`reason == "crashed"` from `ate-env-start-failure: crashed` or control-plane state `CRASHED`) or failed to start. `exec` sends one call with zero retries on `SandboxStartError(reason="crashed")`. |
| `SandboxUnavailableError` | `true` | The environment or actor is missing (`NOT_FOUND` naming the environment or actor), being deleted (`DELETING`), or unreachable (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INTERNAL`, `ABORTED`; during `start` create, also `UNKNOWN` and `CANCELLED`). |
| `SandboxProtocolError` | `false` | After create (during readiness wait, `exec`, and file operations), the server rejected the request (`InvalidArgumentError`, `PermissionDeniedError`, and non-exit `FailedPreconditionError` except guest filesystem rejections on file operations, or another non-retryable gRPC status such as `UNAUTHENTICATED` or non-guest `RESOURCE_EXHAUSTED`). |
| `CommandStartError` | `false` | A command or file call returned a `NotFoundError` other than `ProcessLostError` that neither names the environment/actor nor matches the guest missing-file format, or a command call returned a guest process-start `INTERNAL` error (`starting process: ...`, such as a missing working directory or executable). |
| `ProcessLostError` | `true` | `exec` followed a command whose process the guest no longer has (`NOT_FOUND` such as `process "<id>" not found`, after a cold boot on resume or after the retention of exited processes ran out). The exit status is unknown. |

Harbor does not read `ate_env_rl`'s `retryable` attribute. Harbor classifies exceptions by class
name alone, and retries all five classes above when `max_retries` is greater than zero unless
overridden.

Other `start` and `stop` infrastructure outcomes:

- A readiness deadline (`create_timeout_sec`) in `start` while the actor control-plane state is
  `RUNNING` keeps raising `TimeoutError`.
- On `client.create` inside `start`, non-retryable API refusals (`FailedPreconditionError`,
  `NotFoundError`, `PermissionDeniedError`, `InvalidArgumentError`, and non-retryable `RpcError`
  such as `UNAUTHENTICATED` and `RESOURCE_EXHAUSTED`) stay raw rather than mapping to
  `SandboxProtocolError`.
- Direct callers of `stop(delete=False)` ignore `FailedPreconditionError` from `suspend` only
  after confirming the environment is `CRASHED`, `DELETING`, or `NotFound`.

Non-infrastructure outcomes stay unchanged:

- In-guest command failures and timeouts (`return_code` 137) still return `ExecResult`.
- Missing-file errors from the guest (`file "<path>" not found`) stay `NotFoundError`, even when
  the path contains `actor` or `environment` (such as `/testbed/factory.py`).
- Guest filesystem `INTERNAL` errors from `ReadFile` and `WriteFile` (such as a read-only filesystem
  or opening a directory) stay `RpcError`, guest filesystem permission errors (path outside the
  sandbox root or permission denied reading or opening a file) stay `PermissionDeniedError`, guest
  filesystem argument rejections (empty path, negative `seek_offset`, empty write stream,
  malformed `expected_sha256`, sandbox root overwrite, or directory target) stay
  `InvalidArgumentError`, and guest filesystem special-file rejections (target path is not a
  regular file or directory) stay `FailedPreconditionError`.
- Guest concurrent-process limit rejections (`RESOURCE_EXHAUSTED` matching
  `maximum concurrent processes limit reached (...)`) on command calls stay `RpcError` instead of
  mapping to `SandboxProtocolError`.
- `ProcessExitedError` stays excluded from lost-sandbox mapping.
- Harbor's built-in error policy table already includes `NotFoundError` and `PermissionDeniedError`
  (for model providers: no grading and invalid reward on 0.25 and 0.26, and no retry on 0.26;
  Harbor 0.25 retries both when `max_retries` is greater than zero). A raw client error with either
  class name inherits that built-in policy if it escapes to the trial runner.

### Trial grading on Harbor 0.25 and 0.26

Harbor 0.25 marks trials that fail with unknown exceptions invalid (`reward_valid=False`)
without any override configuration. `override_error_policy` applies to Harbor 0.26 only.

Harbor 0.26 grades unknown exceptions as normal trials by default, so without an override a
lost-sandbox or other infrastructure error gets graded and receives a reward. Add
`override_error_policy` to your `JobConfig` or `TrialConfig` YAML so Harbor 0.26 skips grading and
marks rewards invalid when a sandbox is lost:

```yaml
override_error_policy:
  SandboxStartError:
    should_grade: false
    has_valid_reward: false
  SandboxUnavailableError:
    should_grade: false
    has_valid_reward: false
```

To also prevent retries and grading on per-call contract or command-start failures on Harbor 0.26,
add `SandboxProtocolError` and `CommandStartError` with `should_retry: false`:

```yaml
override_error_policy:
  SandboxProtocolError:
    should_retry: false
    should_grade: false
    has_valid_reward: false
  CommandStartError:
    should_retry: false
    should_grade: false
    has_valid_reward: false
```

`TimeoutError` (from `start`'s `create_timeout_sec` deadline) and raw create errors (`RpcError`,
`FailedPreconditionError`, `InvalidArgumentError`) are also unknown names in Harbor 0.26. Add them
to `override_error_policy` if you want trials that fail during `start` left ungraded (with
`should_retry: false` on non-retryable create errors). Note that Harbor matches policies by class
name, so overriding `RpcError` or `InvalidArgumentError` also covers raw guest filesystem and
process-limit errors of those types. `NotFoundError` and `PermissionDeniedError` already have
built-in policies as noted above.

### Liveness checks (`lost`)

Harbor has no built-in liveness hook. If a sandbox is deleted and recreated under the same ID or
cold-boots on resume, subsequent commands can still succeed without raising an error.

Call `await env.lost(timeout=10.0)` between steps and before grading to verify that the sandbox is
still the same live instance:

```python
from ate_env_rl import SandboxLostError

lost: SandboxLostError | None = await env.lost()
if lost is not None:
    # Discard the episode instead of grading; lost.crash_reason is set for "crashed".
    print(lost.reason, lost.crash_reason)
```

- `start` runs one best-effort liveness probe right after readiness succeeds (10 s deadline,
  outside `create_timeout_sec`) so the underlying `Env` records the sandbox's `uid` and guest boot
  ID. A failed probe during `start` does not fail `start`. The first later probe on the `Env` (such
  as the first `lost()` call) records the identity instead.
- `lost(timeout=10.0)` calls `lost_sandbox_error` on the underlying `Env` with `timeout` (seconds,
  `timedelta`, or `None`) as the gRPC deadline. It returns a `SandboxLostError` with `reason`
  (`"crashed"`, `"deleted"`, `"unreachable"`, `"replaced"`, or `"restarted"`) and `crash_reason`
  (populated for `"crashed"`, empty otherwise) when the sandbox is lost.
- It returns `None` when the sandbox is alive (including one suspended while started, without
  waking it), on a transient probe failure (`UNAVAILABLE`, `DEADLINE_EXCEEDED`,
  `RESOURCE_EXHAUSTED`, `ABORTED`, `INTERNAL`, or a local `TimeoutError`), or before `start` and
  after `stop` (with no RPC).
- It raises `SandboxProtocolError` on `UNIMPLEMENTED` and any other permanent client error
  (`PermissionDeniedError`, `FailedPreconditionError`, `InvalidArgumentError`, `UNAUTHENTICATED`,
  or another non-transient client error) so liveness checks are never silently disabled. Task
  cancellation (`asyncio.CancelledError`) and invalid `timeout` values (`ValueError` or
  `TypeError`) also propagate.

The provider's raised error classes (`SandboxStartError`, `SandboxUnavailableError`,
`SandboxProtocolError`, `CommandStartError`) and the Harbor 0.26 `override_error_policy` names
above stay unchanged. The provider never raises `SandboxLostError`: `lost()` returns it so
harnesses can inspect `reason` and `crash_reason` directly.

## Limits

- One container per environment: Docker Compose tasks are rejected.
- The network policy changes after start only with
  `dynamic_network_policy=true`. Connections opened before a change stay open
  (agent-substrate/substrate#3463), and a separate `no-network` verifier
  environment starts with none. A change that removes a host, or that follows
  another within about 15 seconds, takes about 15 seconds.
- `public` needs a server default policy or `public_policy=allow-all`, and
  `allow-all` covers ports 80 and 443 only.
- No run-as-user in the guest: see `exec` above.
- No host mounts and no SSH stream mode. Interactive `attach()` needs the
  `ate-env` CLI on `PATH` and runs as the guest user without switching to
  `default_user` (see [Interactive attach](#interactive-attach)).
- No labels on environments: the mapping to Harbor's ids is in `ate_env.json`
  (and `ate_env.verifier.<step>.json` for a separate verifier environment).

## Tests

```bash
pip install -e 'clients/python[dev]' -e 'integrations/harbor[test]'
cd integrations/harbor && python -m pytest
```

The suite runs against an in-process fake `ate-env-api` (`tests/fakes.py`).
Unit tests run commands on this machine under temporary paths. `tests/test_trial.py`
drives `harbor run` itself, as a subprocess, with each environment a container
started from the task's image through the same fake; it needs a docker daemon
and is skipped without one, as is `tests/test_tools_layer_docker.py` (the
tool paths inside a login shell, against a real image). `tests/test_e2e.py`
runs two live oracle trials against `ate-env-api` when `SUBSTRATE_E2E_API_URL`
is set. The first runs the echo task with `public_policy=allow-all`, so the
server needs no default policy. The second runs a single-environment task with
an `allowlist` agent phase and a `no-network` verifier phase under
`dynamic_network_policy=true`. It needs `egress_policy_wait` and DNS
resolution for `HB_E2E_ALLOWED_HOST` (default `example.com`).
