<p align="center">
  <img src="./docs/images/env-rl-logo.png" alt="Env-RL logo" width="160">
</p>

<h1 align="center">Env-RL</h1>

> [!WARNING]
> This is an alpha API and is likely to change until v1.0 is released.

## Overview

Env-RL provides remote, stateful sandboxed execution environments for reinforcement
learning (RL) trainers, evaluation harnesses, and agent frameworks on
[Agent Substrate](https://github.com/agent-substrate/substrate). Callers create and drive fleets
of sandboxes over gRPC, HTTP/MCP, or the Python and Go SDKs with no direct Kubernetes management.

Each environment is an isolated gVisor actor running `ate-env-guest`, which executes commands,
streams output, and transfers files, and the port proxy on `ate-env-api` reaches any TCP port
inside the actor through the router. Between steps a caller suspends the environment
(`SuspendEnvironment`) to a checkpoint snapshot, which frees the worker. The next guest call
resumes it, and new environments on a derived template restore its golden snapshot from object
storage (`gs://`) to skip a cold boot.

## Feature tour

- **Fleet SDK** ([clients/python](./clients/python/README.md)): `SandboxFleet` and
  `AsyncSandboxFleet` orchestrate batches across warm pools using `LookaheadWarmer`, step
  strategies (`none`, `naive`, `sliding`, `pipelined`), and per-image worker scheduling via
  `FleetConfig.placement` and `node_selector`.
- **Any task image** ([docs/rootfs-images](./docs/rootfs-images/README.md)): Passing a
  digest-pinned `rootfs_image` causes `ate-env-api` to derive an `ActorTemplate` from the
  request's template (`default-template` by default), mount `ate-env-guest` as an image volume, and
  cache one golden snapshot per derived template while leaving the container image unmodified.
- **Suspend modes and parking** ([docs/architecture.md](./docs/architecture.md)):
  `SuspendEnvironment` supports `SUSPEND_MODE_DURABLE` (waiting for object storage via
  `DURABILITY_MODE_SYNCHRONOUS`) and `SUSPEND_MODE_LOCAL` (`SuspendLocal` in Go, returning once
  checkpointed on the node while uploading in the background) so jobs park sandboxes between
  steps.
- **Daemons inside an environment**
  ([port proxy](./docs/port-proxy.md), [MCP](./docs/mcp.md)): `ate-env-api` exposes an
  HTTP/WebSocket port proxy (by header or URL path) and a streamable HTTP MCP server for reaching
  services and tool servers running inside an actor.
- **Runtime layers and sidecars**
  ([docs/rootfs-images/RUNTIMES.md](./docs/rootfs-images/RUNTIMES.md)): Template authors inject
  secondary toolchains or language runtimes into any base image with `--layer`, or run companion
  daemons inside the same actor with `--sidecar` and `--sidecar-readyz`.
- **Framework integrations** ([integrations](./integrations/README.md)): Drop-in providers integrate
  with [NeMo Gym](./integrations/nemo-gym/README.md),
  [uni-agent](./integrations/uni-agent/README.md),
  [OpenHands](./integrations/openhands/README.md),
  [E2B](./integrations/e2b/README.md), and
  [Harbor](./integrations/harbor/README.md) with no changes to those frameworks.
- **Benchmarking and placement** ([benchmarking/swebench](./benchmarking/swebench/README.md),
  [bench harness](./cmd/benchmarking/bench/README.md)): `swebench-loader` runs SWE-bench Verified
  images in `eval`, `steps`, and `open-loop` modes, `render-plan` renders trajectory mixes,
  `plan-placement` maps task images to placement domains under node cache budgets, `preflight`
  fills node caches for a placement plan, and the `bench` harness measures lifecycle phases.

## Architecture

See [docs/architecture.md](./docs/architecture.md) for the full system design and
[docs/glossary.md](./docs/glossary.md) for terminology.

System overview:

```
╭─────────────────────────╮
│ Trainer / Eval / Agent  │   ╭──────────────────────╮
│ · NeMo Gym · uni-agent  ├──▶│ Clients & Fleet SDK  │
│ · OpenHands · Harbor    │   │  SandboxFleet / Go   │
╰─────────────────────────╯   │  LookaheadWarmer     │   gRPC / MCP
                              │  ate-env CLI         ├────────┐
╭─────────────────────────╮   ╰──────────────────────╯        │
│ Benchmarks              │                                   ▼
│ · swebench-loader &     ├─────────────────────────▶ ╭─────────────────────────╮
│   plan-placement        │                           │ ate-env-api             │
│ · bench harness         │                           │ · lifecycle & guest RPC │
╰─────────────────────────╯                           │ · port proxy & MCP      │
                                                      │ · derived templates     │
╭─────────────────────────╮   ╭──────────────────╮    ╰───────┬─────────┬───────╯
│ Snapshot Store (gs://)  │◀──┤ ateapi           │◀───────────┘         │
│ · golden snapshots      │   │ control plane    │                      │ mTLS
│ · actor checkpoints     │   ╰────────┬─────────╯                      ▼
╰────────────▲────────────╯            │                      ╭──────────────────╮
             │                         ▼                      │ atenet router    │
             │                ╭──────────────────╮            ╰─────────┬────────╯
             └────────────────┤ WorkerPools      │◀─────────────────────┘
                              │  gVisor actors   │
                              │  └ ate-env-guest │
                              ╰──────────────────╯
```

Request-path zoom:

```
 ╭──────────────╮    ╭──────────────╮ lifecycle  ╭────────────╮
 │    Clients   │    │              ├───────────▶│   ateapi   │ Substrate control plane
 │  ate-env CLI ├───▶│ ate-env-api  │            ╰────────────╯
 │  Python SDK  │    │ (API server) │ guest ops  ╭────────────╮     ╭──────────────────────╮
 ╰──────────────╯    │              ├───────────▶│   atenet   ├────▶│ actor                │
                     ╰──────────────╯ (shell/mcp)│   router   │     │  └ ate-env-guest     │
                                      port proxy ╰────────────╯     │  /readyz, /v1alpha/* │
                                                                    ╰──────────────────────╯
```

| Path | What it is |
|---|---|
| [`cmd/ate-env`](./cmd/ate-env) | CLI: create, get, suspend, fork and delete environments, manage named snapshots, run commands, move files, and print the Kubernetes and Substrate manifests. |
| [`cmd/ate-env-api`](./cmd/ate-env-api) | The API service: environment lifecycle, guest calls, MCP and the port proxy. |
| [`cmd/ate-env-guest`](./cmd/ate-env-guest), [`guest/`](./guest) | The daemon inside each environment (a PID 1 init with sidecar supervision) and its services: `guest/process` and `guest/filesystem`. |
| [`cmd/ate-env-reporter`](./cmd/ate-env-reporter) | The fleet inventory reporter: on an interval it writes one cluster's snapshot (atespaces, templates, tags, workers, actors, WorkerPools and `ate-env-api` Deployments, the schema of `internal/inventory`) to a Cloud Storage bucket or a directory. It reads the control plane and the Kubernetes API and writes nothing to the cluster. |
| [`cmd/benchmarking`](./cmd/benchmarking) | The benchmark binaries: `swebench-loader` and the `bench` harness. |
| [`clients/`](./clients/README.md) | The Go client (package `env`) and the Python client `ate_env_rl` with the fleet SDK. |
| [`integrations/`](./integrations/README.md) | Framework integrations: E2B, Harbor, NeMo Gym, OpenHands, uni-agent. |
| [`examples/`](./examples/README.md) | Runnable examples, from a Go MCP client to multi-node agentic GRPO recipes. Not supported. |
| [`benchmarking/`](./benchmarking/README.md) | The SWE-bench loader scripts, the `bench` scenarios, the telemetry report tool and the benchmarking skills. |
| [`internal/`](./internal) | The packages the binaries are built from: `apiservice` (the gRPC server), `ate` (the Substrate client), `inventory` (fleet inventory snapshot schema), `reporter` (the snapshot writer), `mcp`, `portproxy`, `routertls`, `hostcheck`, `sidecarenv`, `telemetry`, `tool`, `unknownfields`, `benchmarking/*`, and the test doubles and helpers in `internaltest` (`fakecontrol`, `fakerouter`, `synctestrapid`, `testcerts`). |
| [`proto/ateenv/v1alpha`](./proto/ateenv/v1alpha) | The `ateenv.v1alpha` API: `env.proto` (`EnvironmentService`) and `guest.proto` (`ProcessService`, `FileSystemService`), with the generated Go stubs. |
| [`proto/testdata/client-parity`](./proto/testdata/client-parity) | Shared Go and Python client conformance vectors (errors, executable names, image refs, metric families, RPC attributes, RPC coverage, semconv, spans). |
| [`docs/`](./docs) | [Architecture](./docs/architecture.md), [glossary](./docs/glossary.md), [observability](./docs/observability.md), the [metrics reference](./docs/metrics.md), [rootfs images and runtime layers](./docs/rootfs-images/README.md), the [threat model](./docs/security/threat-model.md), [support](./docs/support.md), [contributing](./docs/contributing.md), [releases](./docs/release.md), the [deployment guide](./docs/deployment.md), the [CLI](./docs/cli.md), [API](./docs/api.md), [port proxy](./docs/port-proxy.md) and [MCP](./docs/mcp.md) references, the developer guides in [`docs/dev`](./docs/dev), the maintenance chores in [`docs/chores`](./docs/chores), and the plans in [`docs/plans`](./docs/plans). |
| [`hack/`](./hack) | Repository scripts, checks and generators: the CI runners in [`hack/ci`](./hack/ci) (the Kind e2e run, the smoke test, pin and Substrate head checks), release automation in [`hack/release`](./hack/release), license boilerplate, [`hack/verify`](./hack/verify) and `metrics-docs` (renders `docs/metrics.md`). |
| [`nix/`](./nix), [`flake.nix`](./flake.nix), [`uv.lock`](./uv.lock) | The Nix flake: the `devShell`s, the Python environments built from `uv.lock` (`python.nix`), and the CI scripts `ci-go`, `ci-python`, `ci-e2e` and `ci-release` (`ci.nix`). |
| [`tests/telemetry`](./tests/telemetry) | The OpenTelemetry collector configuration of the telemetry acceptance run. |
| [`.github/`](./.github) | CI and release workflows, Dependabot, code owners, the pull request template. |
| [`AGENTS.md`](./AGENTS.md), [`.agents/skills`](./.agents/skills) | Instructions for coding agents and the repository skills. [`CHANGELOG.md`](./CHANGELOG.md) collects user-visible changes. |

Each of `clients/`, `integrations/`, `examples/` and `benchmarking/` has a README that
lists what is inside.

[docs/dev/code-layout.md](./docs/dev/code-layout.md) gives the package-level layout.

## Get started

Start from a clean install of [Agent Substrate](https://github.com/agent-substrate/substrate): a
cluster on which you ran the Substrate setup, with a snapshot location, and nothing else. The
[deployment guide](./docs/deployment.md#prerequisites) lists the Substrate versions that work.

You also need `kubectl` with `kubectl-ate`, Go (`1.27` or later), [ko](https://ko.build), an image
registry that the cluster can pull from, and Python `3.10` or later for the SDK.

**1. Let `ate-env-api` reach the actors.** In the Substrate checkout, put the SPIFFE ID of
`ate-env-api` on the router's ingress allow-list and publish the worker images:

```bash
ATE_INGRESS_ALLOWED_SPIFFE_IDS=spiffe://cluster.local/ns/ate-env/sa/ate-env-api \
  go run ./cmd/ate-setup deploy ate-system
go run ./cmd/ate-setup publish worker-images   # prints <ateworker-gvisor-image>
```

**2. Build the CLI and the images.** [docs/release.md](./docs/release.md) lists what a release
publishes; these steps build from source:

```bash
git clone https://github.com/gke-labs/env-rl && cd env-rl
go install github.com/google/ko@latest
go install ./cmd/ate-env
make images ATE_ENV_IMAGE_REPO=<registry>   # prints --guest-image and --api-image
```

**3. Deploy and register a template.**

```bash
kubectl ate create atespace ate-env
ate-env manifest access-policy | kubectl ate create access-policy -a ate-env -f -
ate-env manifest --api-image <api-image> --worker-image <ateworker-gvisor-image> | kubectl apply -f -
ate-env manifest auth-secret | kubectl create -f -   # the caller token; create it once
ate-env manifest template --guest-image <guest-image> | kubectl-ate create actor-template -f -
```

**4. Try an environment.** `ate-env-api` requires the token from the Secret, and serves TLS with a
certificate for `ate-env-api.ate-env.svc` that the servicedns trust bundle signs:

```bash
kubectl port-forward -n ate-env svc/ate-env-api 7777:7777 &
export SUBSTRATE_ENV_AUTH_TOKEN="$(kubectl -n ate-env get secret ate-env-api-token -o jsonpath='{.data.token}' | base64 -d)"
kubectl get clustertrustbundles -l podcert.ate.dev/canarying=live \
  --field-selector spec.signerName=servicedns.podcert.ate.dev/identity \
  -o jsonpath='{range .items[*]}{.spec.trustBundle}{end}' > ca.pem
export SUBSTRATE_ENV_API=https://127.0.0.1:7777 SUBSTRATE_ENV_TLS_CA_FILE="$PWD/ca.pem" \
  SUBSTRATE_ENV_TLS_SERVER_NAME=ate-env-api.ate-env.svc
ate-env create dev1
ate-env dev1 shell 'echo hello from $(hostname)'
ate-env delete dev1
```

**5. Drive environments from Python** with the fleet SDK (`pip install ./clients/python`, or
`SETUPTOOLS_SCM_PRETEND_VERSION=0.1.0 pip install ./clients/python` in a shallow clone without git
tags). Leaving the `with` block deletes everything the fleet created:

```python
import os

from ate_env_rl import FleetConfig, SandboxFleet, Task

# The SUBSTRATE_ENV_TLS_* variables above set the trust bundle and the name.
config = FleetConfig(endpoint="https://127.0.0.1:7777", auth_token=os.environ["SUBSTRATE_ENV_AUTH_TOKEN"])
with SandboxFleet(config) as fleet:
    handle = fleet.acquire(Task(id="t1", image="docker.io/library/python@sha256:<digest>"))
    print(handle.exec(["python3", "-c", "print(6 * 7)"]).stdout)
    handle.write_file("/tmp/answer.txt", "42\n")
    print(handle.read_file_bytes("/tmp/answer.txt"))
    handle.release()
```

Next: pick an [example](#examples) or an [integration](#integrations), or read the
[deployment guide](./docs/deployment.md) for what each step does and for the optional parts.
To remove everything, follow [Cleanup](./docs/deployment.md#cleanup).

## Deployment

[docs/deployment.md](./docs/deployment.md) is the full guide: prerequisites and supported Substrate
versions, each step with its flags and failure modes, upgrades, and cleanup.

| Step | What it does |
|---|---|
| [1. Deploy the Kubernetes resources](./docs/deployment.md#1-deploy-the-kubernetes-resources) | The atespace and access policy, the router allow-list, the namespace, WorkerPool and `ate-env-api`, the caller token and TLS. |
| [2. Register the ActorTemplate](./docs/deployment.md#2-register-the-actortemplate-in-substrate) | The base template with the guest image, runtime layers and sidecars, and a first environment. |
| [3. Fleet inventory reporter](./docs/deployment.md#3-optional-the-fleet-inventory-reporter) | Optional. `ate-env-reporter` writes one cluster's snapshot to a bucket. |
| [4. Fleet telemetry collector](./docs/deployment.md#4-optional-the-fleet-telemetry-collector) | Optional. The collector that `ate-env manifest collector` renders. |
| [5. Fleet site](./docs/deployment.md#5-optional-the-fleet-site) | Optional. The read-only site over the snapshots. |
| [6. Placement-domain WorkerPools](./docs/deployment.md#6-optional-placement-domain-workerpools) | Optional. One WorkerPool per placement domain. |
| [7. NetworkPolicy](./docs/deployment.md#7-optional-a-networkpolicy-for-ate-env-api) | Optional. A NetworkPolicy for `ate-env-api`. |
| [8. Default egress policy](./docs/deployment.md#8-optional-a-default-egress-policy) | Optional. The egress policy of each environment created without one. |
| [9. Per-caller authorization](./docs/deployment.md#9-optional-a-per-caller-authorization-policy) | Optional. Bindings of callers to atespaces. |
| [10. mTLS, OIDC and named-token callers](./docs/deployment.md#10-optional-mtls-oidc-and-named-token-callers) | Optional. Client certificates, OIDC ID tokens and named tokens as caller credentials. |
| [Upgrading a live deployment](./docs/deployment.md#upgrading-a-live-deployment) | How to apply a new manifest over a running install. |
| [Cleanup](./docs/deployment.md#cleanup) | How to remove the environments, the namespace, the templates and the atespace. |

## CLI

`ate-env` takes the environment ID first, then the operation:

```bash
$ ate-env create dev1
$ ate-env dev1 shell 'uname -a'
$ echo "hello world" | ate-env dev1 write /app/msg.txt
$ ate-env dev1 read /app/msg.txt
$ ate-env suspend dev1
$ ate-env delete dev1
```

`ate-env snapshot` manages named snapshots, and `ate-env manifest` prints the Kubernetes and
Substrate manifests of a deployment. `ate-env --help`
lists the commands; [docs/cli.md](./docs/cli.md) has the reserved names and the full help text.

## API

`ate-env-api` serves the `ateenv.v1alpha` gRPC API, an HTTP port proxy and an MCP endpoint on one
listener. [docs/api.md](./docs/api.md) describes each RPC.

| Service | Definition | RPCs |
|---|---|---|
| `EnvironmentService` | [`env.proto`](./proto/ateenv/v1alpha/env.proto) | Lifecycle: `CreateEnvironment`, `GetEnvironment`, `ListEnvironments`, `ProbeEnvironment`, `SuspendEnvironment`, `DeleteEnvironment`, `ForkEnvironment`, `SetEnvironmentTimeToLive`. Snapshots: `CreateSnapshot`, `GetSnapshot`, `ListSnapshots`, `DeleteSnapshot`, `SetSnapshotTimeToLive`. Images and placement: `GetImageStatus`, `EnsureImageTemplate`, `ListPlacementDomains`, `WarmImage`, `CheckImagePull`. Egress: `SetEnvironmentEgressPolicy`, `GetEnvironmentEgressPolicy`, `CheckEnvironmentEgress`. Server: `GetServerInfo`. Port proxy: `MintPortCapability`. |
| `ProcessService` | [`guest.proto`](./proto/ateenv/v1alpha/guest.proto) | `StartProcess`, `GetProcess`, `StreamProcessOutput`, `WriteProcessInput`, `SignalProcess`, `ResizeProcess`. |
| `FileSystemService` | [`guest.proto`](./proto/ateenv/v1alpha/guest.proto) | `ReadFile`, `WriteFile`. |

`ate-env-api` answers `EnvironmentService` itself and translates it into Substrate control plane
calls. It forwards `ProcessService` and `FileSystemService` through the Substrate router to
`ate-env-guest`, and wakes a suspended environment first.

The gRPC services reject a request that carries a field the server does not know, with
`InvalidArgument`. Build the client and the server from one version;
[docs/api.md](./docs/api.md#unknown-fields) gives the limits.

The HTTP surfaces:

- **Port proxy** ([docs/port-proxy.md](./docs/port-proxy.md)): an HTTP or WebSocket request with
  `X-Env-Id` and `X-Env-Port` reaches a TCP port inside an environment.
- **MCP** ([docs/mcp.md](./docs/mcp.md)): `POST /v1alpha/envs/{id}/mcp` serves the tools
  `read_file`, `write_file` and `shell`.

## Examples

[`examples/README.md`](./examples/README.md) lists each example with what it needs and how to run
it.

| Example | What it shows |
|---|---|
| [`examples/grpo`](./examples/grpo/README.md) | A real RL loop: TRL's GRPOTrainer trains Qwen2.5-0.5B on MBPP, and each completion runs in an environment that computes the reward. Covers the park/wake pattern, with the fleet suspended after each step. CPU only. |
| [`examples/e2b-envd-layer`](./examples/e2b-envd-layer/README.md) | An E2B-compatible sandbox from any image: envd as an added runtime layer, and an E2B SDK program on it. |
| [`examples/env-lifecycle`](./examples/env-lifecycle/README.md) | Go: the `EnvironmentService` lifecycle (create, get, suspend, delete) with the generated gRPC stubs alone. |
| [`examples/python-quickstart`](./examples/python-quickstart/README.md) | Python: the `ate_env_rl` client end to end (create, shell, file read/write, process follow and signal, delete). |
| [`examples/runtime-layers`](./examples/runtime-layers/README.md) | An unmodified rootfs image with a second runtime injected as a layer and supervised as a sidecar. |
| [`examples/harbor`](./examples/harbor/README.md) | Terminal-Bench 2.0 on ate-env through the Harbor provider: prebuilt images, resource class templates, `run-tb2.sh` around `harbor run`, and the comparison with Docker. |
| [`examples/harbor-tools-layer`](./examples/harbor-tools-layer/README.md) | Harbor with tools as a second layer: a static tmux and asciinema layer mounted into every task image, the class templates registered with `--layer`, and `harbor run` with the layer first on `PATH`, thus terminus-2 installs nothing. |
| [`examples/mcp`](./examples/mcp/main.go) | Go: connect to an environment's MCP endpoint, list the tools and call them. |
| [`examples/guest-daemon`](./examples/guest-daemon/README.md) | Go: run the guest gRPC services standalone, without a cluster. |
| [`examples/Qwen3.5-397B-A17B-verl`](./examples/Qwen3.5-397B-A17B-verl/README.md) | The same agentic GRPO loop from 2 to 16 GPU nodes: profiles for Qwen3.5-35B-A3B and Qwen3.5-397B-A17B (Megatron trainer with CPU-offloaded params and optimizer, FP8 vLLM replicas), steps of thousands of trajectories, sandbox sizing and guarded verl patches for 64K responses; the 35B profiles run eight at a time to put one 397B run's load on the same hardware. |
| [`examples/Qwen3.5-35B-A3B-verl`](./examples/Qwen3.5-35B-A3B-verl/README.md) | Agentic GRPO on real SWE tasks: verl `separate_async` with a Megatron trainer and vLLM rollouts on separate nodes, a uni-agent ReAct agent whose tools and hidden-test grading run in environments. Two 8-GPU nodes, one loop on its own. |
| [`examples/openhands`](./examples/openhands/README.md) | OpenHands agents and tools on the agent-server that a runtime layer mounts into any task image, through `integrations/openhands`. |
| [`examples/Qwen3-1.7B-verl`](./examples/Qwen3-1.7B-verl/README.md) | Agentic GRPO on MATH with verl `fully_async_policy`: the model writes Python that runs in an environment through a verl tool. Trainer and rollouts on separate GPU nodes. |
| [`examples/verl_swebench`](./examples/verl_swebench/README.md) | A GRPO-style asynchronous rollout loop on Ray that grades SWE-bench candidate patches in environments with the `ate_env_rl` client and its SWE-bench adapter. |
| [`examples/gpu-rl-eval`](./examples/gpu-rl-eval/README.md) | Two-episode GPU RL evaluation loops on unmodified RSI-bench (`tasks/improve-pdhg`) and MLE-bench images using `ate_env_rl` and `ROOTFS` suspend/resume on a 1-GPU `WorkerPool`. |

## Integrations

[`integrations/README.md`](./integrations/README.md) lists what each package contains and how it is
installed and tested.

| Integration | Framework | What it does |
|---|---|---|
| [`integrations/nemo-gym`](./integrations/nemo-gym/README.md) | [NeMo Gym](https://github.com/NVIDIA-NeMo/Gym) | Sandbox provider `substrate`, registered through the `nemo_gym.sandbox_providers` entry point, with no change to NeMo Gym. `endpoint()` reaches a daemon inside the sandbox through the port proxy, and [`layer/`](./integrations/nemo-gym/layer) is that daemon for NeMo: NeMo Skills' sandbox server and NeMo Gym's exec server injected into any task image. |
| [`integrations/uni-agent`](./integrations/uni-agent/README.md) | [uni-agent](https://github.com/verl-project/uni-agent) | Sandbox provider `ate_env` plus an `r2e_gym` task that hides the tests, lets the agent work, then grades in the same environment; dataset and image tooling for R2E-Gym, SWE-reBench and SWE-bench rows. Used by `examples/Qwen3.5-397B-A17B-verl` and `examples/Qwen3.5-35B-A3B-verl`. |
| [`integrations/openhands`](./integrations/openhands/README.md) | [OpenHands](https://github.com/OpenHands/software-agent-sdk) | `AteEnvWorkspace`, an OpenHands `RemoteWorkspace` that mirrors OpenHands' `AgentSandboxWorkspace` and runs the agent-server in any unmodified task image (glibc 2.31 or newer). |
| [`integrations/e2b`](./integrations/e2b/README.md) | [E2B](https://github.com/e2b-dev/E2B) | `ate_env_e2b.Sandbox` and `AsyncSandbox`, subclasses of the E2B SDK's classes: an E2B program changes its import line and runs its sandboxes as environments, with upstream envd as a runtime layer. |
| [`integrations/harbor`](./integrations/harbor/README.md) | [Harbor](https://github.com/harbor-framework/harbor) | `AteEnvEnvironment`, a Harbor environment provider: `harbor run ... -e ate_env_harbor:AteEnvEnvironment` runs each trial in an ate-env environment from a digest-pinned task image (with optional `worker_selector` pool pinning and `ate_env_harbor.warm` pre-warming), with no change to Harbor. |

## Benchmarks

[`swebench-loader`](./benchmarking/swebench/README.md) drives SWE-bench Verified task images through
the API the way a simulated RL job does: `eval` mode creates, replays, grades and deletes each task,
`steps` mode creates a fleet once and parks it between training steps, and `open-loop` fires Poisson
task arrivals at `-arrival-rate`. `render-plan` renders a trajectory mix, `plan-placement` assigns
task images under node cache budgets, `run -placement` steers each create into its image's domain
(with `-preflight` warming the plan before the run), and `preflight` ensures derived templates and
fills those node caches before a run. Image-delivery workloads compare image pull, image streaming
and other loaders on the same images. The report breaks down what each phase cost.
The [`bench`](./cmd/benchmarking/bench) harness runs the scenarios in
[`benchmarking/scenarios`](./benchmarking/scenarios) (`resolve`, `render`, `prewarm`, `spinup`,
`spindown`, `measure`, `reap`, `report`, `validate`, `upload`, `compare` and `run`), and
[`benchmarking/telemetry_report`](./benchmarking/telemetry_report) renders one run's
report, spans and scrapes as one HTML page.
[`internal/benchmarking/DESIGN.md`](./internal/benchmarking/DESIGN.md) specifies the benchmark
system; [`benchmarking/README.md`](./benchmarking/README.md) lists the scripts and tools.
For the full 1M-scale multi-turn RL cluster setup and run procedure, see
[`benchmarking/swebench/REPRODUCING_1M.md`](./benchmarking/swebench/REPRODUCING_1M.md).

## Development

`make ci` runs the CI checks on your machine, in the toolchain that `flake.lock`, `go.mod` and
`uv.lock` pin. [docs/dev/local-ci.md](./docs/dev/local-ci.md) lists the targets and the runners, and
shows how to develop against a local Substrate checkout. [AGENTS.md](./AGENTS.md) has the pull
request rules.

## Observability

Run reports, Prometheus metrics and OpenTelemetry traces across the Python client, ate-env-api,
the guest and the Go client, all off by default except the run report: see
[docs/observability.md](docs/observability.md) and the metric reference [docs/metrics.md](docs/metrics.md).

## Security

The trust boundaries and their known gaps are in [docs/security/threat-model.md](docs/security/threat-model.md).
To report a vulnerability, follow [SECURITY.md](SECURITY.md).

## Support

[docs/support.md](./docs/support.md) explains what supported means for each path. `examples/` is not
supported. The license and the disclaimer are in [Contributing](#contributing) and
[Disclaimer](#disclaimer).

## Contributing

This project is licensed under the [Apache 2.0 License](./LICENSE).

We welcome contributions! Please see [docs/contributing.md](./docs/contributing.md) for more
information.

We follow [Google's Open Source Community Guidelines](https://opensource.google/conduct/).

## Disclaimer

This is not an officially supported Google product.

This project is not eligible for the
[Google Open Source Software Vulnerability Rewards Program](https://bughunters.google.com/open-source-security).
