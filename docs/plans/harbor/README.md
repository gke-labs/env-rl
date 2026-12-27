# Plan: Harbor environment provider

Status: living document, last checked 2026-11-15 against Harbor `v0.26.0` (the latest release,
2026-11-13) and Harbor `main` at `ec6aeab7`, with `sandboxenv-rl` `main` at `1cd63f30`. Section 6
(network modes) describes `env-rl` `main` at `e69bcfc` and Harbor `v0.25.0` and `v0.26.0`, checked
2026-12-01. The criteria are in [acceptance-criteria.md](./acceptance-criteria.md).

## 1. Goal

[`integrations/harbor`](../../../integrations/harbor/README.md) is a Harbor environment provider:
`harbor run ... -e ate_env_harbor:AteEnvEnvironment` runs each trial of a Harbor dataset in an
ate-env environment, a Substrate actor in gVisor that runs the task image unmodified with the
ate-env guest mounted in. Any Harbor dataset (Terminal-Bench 2.0 first) must run on Substrate with
the environment flag and its `--ek` settings as the only change.

Harbor releases often and its `main` moves between releases: the pin names the minors the suite
passed on (`harbor>=0.25,<0.27`), and 0.26 already changed one contract the provider implements
(`preflight` takes the job kwargs, #269, and the base hook validates them). `uv.lock`, and thus the
"Harbor integration" CI job, stays on Harbor 0.25: Harbor 0.26 needs `fastmcp>=4.1.6` (`mcp>=2.3`),
which `openhands-sdk` 1.55.0 (`fastmcp<4`) and `nemo-gym` (`mcp<2`) in the same uv workspace refuse
(HB-27). The `harbor-drift` workflow runs the tests on 0.26 outside the workspace (HB-29). This plan
records what the provider promises as criteria with a status and the tests that check them, what it
does not cover and why, and the procedure that finds drift against a new Harbor release.

## 2. What the provider covers today

- The `BaseEnvironment` contract: `start`, `stop`, `exec`, `upload_file`, `upload_dir`,
  `download_file`, `download_dir`, `preflight`, `capabilities`, `resource_capabilities` and the
  definition validation, over the `ate_env_rl` client, plus `attach` through the `ate-env` CLI.
- Images by digest: a prebuilt `docker_image` as is, a tag resolved once per process, a Dockerfile
  built and pushed as `<registry>/<task>:<environment_id>` with buildx (`build=local`) or Cloud
  Build (`build=cloud-build`); `build=none` for prebuilt datasets.
- Resources as class templates: `cpus` and `memory_mb` select `<prefix>c<cpus>-m<memory_mb>`; `auto`
  falls back to `template` with a warning, `limit` refuses; `hack/register-templates.sh` prints the
  registration commands for a dataset.
- Placement: the `worker_selector` kwarg (`--ek worker_selector=pool=a,zone=b`, or a mapping) pins a
  job's environments to the worker pools that carry the labels; Substrate ANDs it with the
  template's own selector, thus it narrows the template's pools and never widens them.
- `exec` with Harbor's cwd precedence, the environment, the timeout (exit 137 at the deadline) and
  `user` (the image's user as is, another through `sudo -n` or `su`).
- Files as tar archives owned by root, keeping modes, symlinks and empty directories.
- `--no-delete` as suspend; a separate verifier environment with its own record file; the caller
  token from `SUBSTRATE_ENV_AUTH_TOKEN`, never recorded.
- Runtime layers: `tool_paths` puts a layer's directories first on `PATH` for every command, with a
  `/etc/profile.d` drop-in for login shells
  ([`examples/harbor-tools-layer`](../../../examples/harbor-tools-layer/README.md)).
- Node pre-warming: `python -m ate_env_harbor.warm <tasks-dir>` (`examples/harbor/run-tb2.sh warm`)
  runs before `harbor run`: per (class template, image) pair it ensures the derived template, waits
  for the golden snapshot and puts the image on each node of the pool (`WarmImage`), and exits
  non-zero when a pair is not on each node or a golden snapshot failed.

## 3. What it does not cover, and why

| Harbor capability                                          | Decision                                                                                                                                                                                                      |
| ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Docker Compose tasks (`docker-compose.yaml`)               | not planned: one environment runs one container; the task is refused before start                                                                                                                             |
| `network_mode` other than `public`, egress control         | partly met: section 6 maps the modes onto env-rl egress policies; HB-31 to HB-46 met (#105, #107, #135), HB-47 planned                                                                                        |
| IP and CIDR allowlist entries, ports other than 80 and 443 | not planned: Substrate rules name hostnames, and Harbor refuses an IP or CIDR entry before start (HB-31). The mapping allows `tls_passthrough` on 443 and `http` on 80 only (section 6)                       |
| Closing open connections on a network change               | not planned: Substrate keeps them (agent-substrate/substrate#3463). A task that needs none runs its verifier in a separate environment (HB-36)                                                                |
| GPU and TPU tasks                                          | not planned now: no accelerator class templates; refused before start                                                                                                                                         |
| Host mounts (`volumes`), SSH stream mode                   | not planned: an actor has no host filesystem. Interactive `attach` runs `ate-env <id> attach` as a child process instead ([interactive-attach](../interactive-attach/README.md), `AT-29` to `AT-32`, `AT-42`) |
| Labels on environments                                     | not planned: server-side labels exist on `ate-env-api`, but Harbor label wiring is out of scope; `ate_env.json` and `ate_env.verifier.<step>.json` carry the mapping to Harbor's ids                          |
| Run-as-user without `sudo` or `su` in the image            | deferred: needs user switching in the guest; today the call fails and says so                                                                                                                                 |
| A warm pool of environments across jobs                    | superseded: a pool lives in one process; node warming (`WarmImage`, the warm step, HB-23) outlives it                                                                                                         |
| The in-tree `ate-env` environment type                     | in progress upstream: harbor-framework/harbor#4137 is a draft until `ate-env-rl` is on PyPI; the import-path form is the supported way until then                                                             |

## 4. Drift check for a new Harbor release or `main`

Run this before each pin bump, and at least once a month while the upstream drafts are open. Put the
clone in a directory of its own; do not run code from it.

1. Pin: `git fetch` in the Harbor clone and note the tag or commit.
2. Contract diff:
   `git diff v0.26.0..<new> -- src/harbor/environments/base.py src/harbor/environments/factory.py src/harbor/environments/options.py src/harbor/environments/capabilities.py src/harbor/environments/definition.py src/harbor/environments/resource_policies.py src/harbor/environments/tar_transfer.py`.
   Look for new abstract methods or changed signatures (`v0.25.0` to `v0.26.0`: `preflight` gained
   `kwargs`, and `options_model` with `parse_options` arrived), new capability fields, the resource
   checks `base.py` runs against `resource_capabilities`, the cwd precedence in `exec`,
   `require_agent_environment_definition`, and the extra mechanics in the factory.
3. Caller diff:
   `git diff v0.26.0..<new> -- src/harbor/trial/trial.py src/harbor/verifier/verifier.py src/harbor/cli/jobs.py src/harbor/cli/tasks.py src/harbor/models/trial/paths.py src/harbor/models/task/config.py src/harbor/models/trial/config.py`.
   Look for the verifier's commands as root (`rm`, `chmod`), the `/logs` download, the session-id
   construction (the `__env` suffix and the truncated verifier ids), the `run_preflight` call sites,
   `--no-delete` handling, and the `EnvironmentConfig` fields and `ResourceMode` values the provider
   reads.
4. Suite: in a scratch venv with the provider installed, `pip install --no-deps harbor==<new>` (the
   pin `harbor>=0.25,<0.27` conflicts with a new minor until the bump), then
   `python -m pytest integrations/harbor/tests -q`, then `integrations/harbor/tests/test_trial.py`
   and `integrations/harbor/tests/test_tools_layer_docker.py` with a docker daemon. One pull request
   then moves the upper bound of the pin. While `uv.lock` holds an older Harbor than the newest
   minor the pin accepts (HB-27), the "Harbor integration" job does not run that minor. The
   `harbor-drift` workflow (`hack/ci/harbor-drift.sh`, HB-29) runs it, in an environment outside the
   uv workspace, on each pull request that changes the provider or the Python client.
5. Update [acceptance-criteria.md](./acceptance-criteria.md): one row per new capability or
   contract, the status of each row, and the "last checked" line above. Open an issue for each
   break.

## 5. Order of the open work

1. HB-24: the warm column of the comparison table in
   [`examples/harbor/README.md`](../../../examples/harbor/README.md): `run-tb2.sh warm`, then the
   run, live, once the cluster runs `ate-env-api` from current `main`.
2. HB-22: `hello-world` and a Terminal-Bench 2.0 subset live, once `public` tasks get egress (HB-37
   with a server default, or HB-39) or a Kind cluster with egress runs the e2e job.
3. HB-27: `uv.lock` and the "Harbor integration" job on Harbor 0.26, once `openhands-sdk` and
   `nemo-gym` accept `mcp>=2.3` in the versions the workspace pins, or the workspace declares the
   conflict (`[tool.uv] conflicts`, with one Nix package set per side). The lower bound of the pin
   then moves to 0.26.
4. HB-28: an `options_model` for the provider's kwargs, after HB-27 (the model needs Harbor 0.26).
5. HB-26: the upstream drafts leaving draft once `ate-env-rl` is on PyPI.
6. HB-31 to HB-47: network modes, in the pull requests of section 6.

## 6. Network modes on egress policies

Issue #47, tracked in #44. Harbor tasks set `network_mode` (`public`, `allowlist` with
`allowed_hosts`, or `no-network`) for the environment and as overrides for the agent and verifier
phases. Harbor asks each provider to enforce the policy or refuse the task. Phase 1 (#105) declares
the create-time capabilities and writes `no-network` and `allowlist` on the create. #107 maps
`public` onto the server default or `public_policy="allow-all"`.

### What Harbor expects

In Harbor `v0.25.0` and `v0.26.0` (the same code in both):

- `EnvironmentCapabilities` (`harbor/environments/capabilities.py`) has `disable_internet`,
  `network_allowlist`, one flag per allowlist entry type (`network_allowlist_hostnames`,
  `network_allowlist_wildcard_hostnames`, `network_allowlist_ipv4_addresses`,
  `network_allowlist_ipv6_addresses`, `network_allowlist_ipv4_cidrs`,
  `network_allowlist_ipv6_cidrs`) and `dynamic_network_policy`.
- `BaseEnvironment.__init__` stores `network_policy` (a `NetworkPolicy` with `network_mode` and
  `allowed_hosts`) and `phase_network_policies`, and calls `validate_network_policy_support` on
  each. That check raises `ValueError` for a mode or an entry type whose flag is false. Without
  `dynamic_network_policy`, `__init__` widens the startup policy to cover every phase, and refuses
  phases that a static policy cannot serve.
- The trial engine calls `set_network_policy(phase)` around a phase whose policy differs from the
  environment's baseline, and again with the baseline afterwards (`trial.py`,
  `_phase_network_policy`). Without `dynamic_network_policy`, Trial construction refuses such a task
  ("cannot change network policy after start"). `set_network_policy` validates, returns on an
  unchanged policy, refuses without the flag, and then calls `_apply_network_policy`, which a
  provider overrides. It records the new policy only after `_apply_network_policy` returns.
- With `dynamic_network_policy`, Harbor adds the agent's inference host to the agent phase only
  (`_network_plan`), and turns a `no-network` agent phase into an `allowlist`. Most restricted tasks
  with an installed agent then switch twice per trial.
- A task with a separate verifier environment gets a second environment. Its baseline comes from the
  verifier environment's own `network_mode`, and the verifier phase can override it.
- `allowed_hosts` entries reach the provider lowercased and without a trailing dot. Repeats stay. A
  wildcard is `*.<name>`. A bare `*` is invalid. Harbor accepts some names that env-rl refuses, such
  as `foo.123` (an all-digit last label) and names over 253 characters.
- The Docker provider enforces an allowlist with a transparent proxy that matches the HTTP host or
  the TLS SNI on any port.

### What env-rl offers

On `main` (#68, #71): `CreateEnvironmentRequest.egress_policy`, written before the first wake, and
`SetEnvironmentEgressPolicy` and `GetEnvironmentEgressPolicy`, with the Python client's
`create(egress_policy=)`, `set_egress_policy` and `get_egress_policy`. `server_info().features`
lists `egress_policy`. A rule is `http` (port 80 by default), `https` (intercepted, and the image
must trust the gateway CA) or `tls_passthrough` (ports required), over hostnames. A hostname is a
lowercase DNS name, `*.<name>` for one leftmost label, or `*`. A policy with no rules denies all
egress, and so does an environment with no policy.

Planned: a server default policy for creates without one (#48, plan #49, flag
`--default-egress-policy-file`, feature `default_egress_policy`). Also planned: a wait until a
change holds, and a check from inside the environment
([enforcement.md](../egress-policy/enforcement.md), EG-31 to EG-50: `wait_for_enforcement`,
`CheckEnvironmentEgress`, feature `egress_policy_wait`). The guest `ResolveHosts` is in draft #85.

### Mapping

| Harbor policy        | Egress policy                                                                                                          |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `no-network`         | a policy with no rules (deny-all)                                                                                      |
| `allowlist`          | `tls_passthrough` on port 443 and `http` on port 80, each over the allowed hostnames                                   |
| `public`             | no `egress_policy` on the create, and the server default applies                                                       |
| `public`, explicit   | with `public_policy="allow-all"`: the `allowlist` shape over `*`                                                       |
| `public`, no default | `start` fails before the create, with an error that names `--default-egress-policy-file` and the `public_policy` kwarg |

- `allowlist` uses `tls_passthrough` because `https` needs the gateway CA in the task image. It adds
  `http` on 80 because package mirrors such as `deb.debian.org` serve over HTTP.
- Differences from Harbor's Docker provider: other ports and protocols other than HTTP and TLS are
  blocked. A wildcard reaches one label only: `*.example.com` matches `a.example.com` and does not
  match `a.b.example.com`. Both fail closed. `allow-all` covers web ports only. Denied hostnames
  return `NXDOMAIN` in DNS, including under `no-network`. Harbor's Docker sidecar leaves DNS open in
  0.25 and 0.26 (fixed upstream in Harbor 0.31.0, harbor-framework/harbor#4979).
- An IP or CIDR entry fails in Harbor's own check, because the provider leaves those flags false. A
  name that env-rl refuses fails in the provider before the create.
- `public` without a server default fails. A silent allow-all would open the network of an untrusted
  sandbox that no operator opened. A silent deny-all fails the task later in a confusing way
  (decision on #47).
- The provider writes the policy on the create, so it holds from the first boot. A separate verifier
  environment gets its own baseline policy the same way. When the verifier environment's own
  `network_mode` is `no-network`, it starts with deny-all and never holds a connection from the
  agent phase.

### Phase 1: policies at create

Needs only the API on `main`. The provider declares `disable_internet`, `network_allowlist`,
`network_allowlist_hostnames` and `network_allowlist_wildcard_hostnames`. `dynamic_network_policy`
stays false, and Harbor keeps refusing a task whose phases need different policies in one
environment (HB-40).

Pull request 3 (#107) changes `public` for every server that does not list `default_egress_policy`:
`public` fails unless the operator sets a server default or passes `public_policy="allow-all"`. It
landed after #49's server code (#102), so that operators can set a default first. The live
`test_oracle_trial_live` test in `test_e2e.py` passes `public_policy="allow-all"`. The fake lists
`default_egress_policy`, so the docker `test_trial.py` trials run on the server default.
`examples/harbor` takes either (`HB_PUBLIC_POLICY`). A separate verifier environment that is
`public` fails at its own `start`, after the agent ran, on a server without a default.

### Phase 2: `set_network_policy`

Opt-in: the kwarg `dynamic_network_policy=true` declares the capability. Without it, phase 1
behavior stays. The opt-in exists because Harbor reads `capabilities` in `__init__`, before the
provider can ask the server for `egress_policy_wait`, and because each switch that removes a host
costs about 15 seconds.

Needs:

- `wait_for_enforcement`, `CheckEnvironmentEgress` and the Python SDK's `wait=True` and
  `check_egress` (enforcement.md pull requests 1, 2, 3 and 5).
- A per-call `timeout=` on the Python `set_egress_policy` and `check_egress` that reaches the server
  as the gRPC deadline (EG-46). Without it, the server bounds the wait at 60 seconds, and the client
  never sees the server's `DEADLINE_EXCEEDED` with the hostnames.
- #49's server code, for a switch back to `public`.

`_apply_network_policy` then:

- writes the mapped policy with `set_egress_policy(..., wait=True)`. The server returns once each
  removed hostname answers `NXDOMAIN` inside the environment and the gateway's cache has expired.
  With Substrate's default 10 second cache TTL that takes about 15 seconds.
- maps `public` to the rules that `get_egress_policy` returned after the create, when the server
  default applied (or to the wildcard `*` rules when `public_policy="allow-all"` is set).
  `SetEnvironmentEgressPolicy` needs explicit rules. If the environment started from a non-`public`
  baseline (`no-network` or `allowlist`) and a phase overrides it with `public` without
  `public_policy="allow-all"`, the server default never applied and `ate-env-api` has no RPC to
  fetch it, so `start` fails before the create (and `_apply_network_policy` raises if reached
  directly) with an error naming `public_policy="allow-all"`.
- checks the added exact hostnames with `check_egress` (in batches of at most 256 hostnames per
  call, matching `EG-34`) until each answers `addresses` or `no_records`.
- bounds both steps sequentially with one deadline, `network_policy_timeout_sec` (default 30
  seconds), forwarded as the gRPC deadline. The server stops its wait 1 second before the caller's
  deadline. A 15 second deadline would leave a 14 second bound, below the 15 second span, and fail
  each removal. If the deadline expires during the write wait (`EG-39`), `set_network_policy` raises
  with the server's `DEADLINE_EXCEEDED` message (naming the removed hostnames still resolving or the
  time condition); if it expires during `check_egress`, it raises naming the added hostnames that
  did not answer `addresses` or `no_records` (`nxdomain`, `error` per `EG-31`, or still pending). In
  both cases the trial fails and the new policy stays written (`EG-39`).

Connections opened before a change stay open (agent-substrate/substrate#3463). The provider README
says so. A task that needs a verifier with no prior connection uses a separate verifier environment
whose own `network_mode` is `no-network`.

### Pull requests

1. This plan and HB-31 to HB-47.
2. Phase 1: HB-31 to HB-36 and HB-40, with `integrations/harbor/README.md` and
   `docs/security/threat-model.md`.
3. Phase 1: HB-37 to HB-39, after #49 and its server code (`default_egress_policy`).
4. Phase 2: HB-41 to HB-46, after enforcement.md pull requests 1, 2, 3 and 5 and the per-call
   timeout.
5. HB-47, live, once a cluster with Substrate's egress gateway runs the phase 2 server.
