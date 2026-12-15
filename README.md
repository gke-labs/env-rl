# sandboxenv-rl

> [!WARNING]
> This is an alpha API and is likely to change until v1.0 is released.

## Overview

`sandboxenv-rl` provides remote, stateful sandboxed execution environments for reinforcement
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
  ([port proxy and MCP](#reaching-a-service-inside-an-environment)): `ate-env-api` exposes an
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
| [`cmd/ate-env`](./cmd/ate-env) | CLI: create, get, suspend and delete environments, run commands, move files, and print the Kubernetes and Substrate manifests. |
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
| [`docs/`](./docs) | [Architecture](./docs/architecture.md), [glossary](./docs/glossary.md), [observability](./docs/observability.md), the [metrics reference](./docs/metrics.md), [rootfs images and runtime layers](./docs/rootfs-images/README.md), the [threat model](./docs/security/threat-model.md), [support](./docs/support.md), [releases](./docs/release.md), the developer guides in [`docs/dev`](./docs/dev), the maintenance chores in [`docs/chores`](./docs/chores), and the plans in [`docs/plans`](./docs/plans). |
| [`hack/`](./hack) | Repository scripts, checks and generators: the CI runners in [`hack/ci`](./hack/ci) (the Kind e2e run, the smoke test, pin and Substrate head checks), release automation in [`hack/release`](./hack/release), license boilerplate, [`hack/verify`](./hack/verify) and `metrics-docs` (renders `docs/metrics.md`). |
| [`nix/`](./nix), [`flake.nix`](./flake.nix), [`uv.lock`](./uv.lock) | The Nix flake: the `devShell`s, the Python environments built from `uv.lock` (`python.nix`), and the CI scripts `ci-go`, `ci-python`, `ci-e2e` and `ci-release` (`ci.nix`). |
| [`tests/telemetry`](./tests/telemetry) | The OpenTelemetry collector configuration of the telemetry acceptance run. |
| [`.github/`](./.github) | CI and release workflows, Dependabot, code owners, the pull request template. |
| [`AGENTS.md`](./AGENTS.md), [`.agents/skills`](./.agents/skills) | Instructions for coding agents and the repository skills. [`CHANGELOG.md`](./CHANGELOG.md) collects user-visible changes. |

Each of `clients/`, `integrations/`, `examples/` and `benchmarking/` has a README that
lists what is inside.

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

## Support

The components, the clients, the integrations and the `ateenv.v1alpha` API are supported;
`examples/` is not. [docs/support.md](./docs/support.md) says what
supported means for each path.

## Get started

You need a cluster with Agent Substrate at or after
[`48f5744c`](https://github.com/agent-substrate/substrate/commit/48f5744c) (2026-10-22; CI tests
[`v1.0.0`](https://github.com/agent-substrate/substrate/releases/tag/v1.0.0), with
`spiffe://cluster.local/ns/ate-env/sa/ate-env-api` in `--ingress-allowed-spiffe-ids`), a snapshots
bucket, `kubectl` with `kubectl-ate`, Go (`1.27` or later), [ko](https://ko.build), and Python
`3.10` or later for the SDK. The latest
release is
[`v0.1.0`](https://github.com/gke-labs/env-rl/releases/tag/v0.1.0) (2026-11-07);
[docs/release.md](./docs/release.md) lists what a release publishes. `main` has changed after it,
thus the steps below build the CLI and images from source:

```bash
git clone https://github.com/gke-labs/env-rl && cd env-rl
go install github.com/google/ko@latest
go install ./cmd/ate-env
make images ATE_ENV_IMAGE_REPO=<registry>   # prints --guest-image and --api-image
```

Deploy, and register a template ([deployment guide](#deployment-guide) explains each step, including
publishing `<ateworker-gvisor-image>` with `go run ./cmd/ate-setup publish worker-images` in the
Substrate checkout and merging `ate-env manifest access-policy --global` for `ListPlacementDomains`
and `WarmImage`):

```bash
kubectl ate create atespace ate-env
ate-env manifest access-policy | kubectl ate create access-policy -a ate-env -f -
ate-env manifest --api-image <api-image> --worker-image <ateworker-gvisor-image> | kubectl apply -f -
ate-env manifest auth-secret | kubectl create -f -   # the caller token; create it once
ate-env manifest template --guest-image <guest-image> | kubectl-ate create actor-template -f -
```

Try an environment. `ate-env-api` requires the token from the Secret, and serves TLS with a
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

Drive environments from Python with the fleet SDK (`pip install ./clients/python`, or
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

Then pick an [example](#examples) or an [integration](#integrations).

## Deployment guide

Prerequisites: a cluster with [Agent Substrate](https://github.com/agent-substrate/substrate)
installed, with its cluster snapshot location (`ate-setup --snapshot-location`). ate-env is built
against and tested in CI on Substrate
[`v1.0.0`](https://github.com/agent-substrate/substrate/releases/tag/v1.0.0)
([`b34fbee7`](https://github.com/agent-substrate/substrate/commit/b34fbee742906494b5eb4f1f36987176bf8770a4),
2026-11-05, Go module `go.ate.dev/substrate`, currently tracking `release-1.0`; we do not promise
to always track stable Substrate versions, so cross-check each sandboxenv-rl release's notes).
Deployed clusters running Substrate at or after
[`48f5744c`](https://github.com/agent-substrate/substrate/commit/48f5744c) (2026-10-22) are
supported: that commit moved the Kubernetes CRDs (`WorkerPool`, `SandboxConfig`) from
`ate.dev/v1alpha1` to `ate.dev/v1` and the control-plane gRPC service from `/ateapi.Control` to
`/substrate.ateapi.v1.Control`. When upgrading a cluster from pre-`274605f1` Substrate to `v1.0.0`,
recreate pre-upgrade gVisor snapshots and register templates without `--snapshots-bucket` unless
`PerTemplateSnapshotLocation` is enabled. With an older Substrate (`v0.6.0`), use ate-env from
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

### 1. Deploy the Kubernetes Resources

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
`--wake-running-budget` (default 20s). Both are flags of the `ate-env-api` binary; `ate-env manifest`
does not set them, thus add them to the Deployment's arguments to change them. Each control-plane
state read inside that wait is cut at `--wake-state-read-cap` (default 5s; a flag of the same binary).
When the control plane answers slower than that, the state stays unknown, the running fail-fast and
control-plane crash reads do not fire (a router error carrying `"(got: ACTOR_STATE_CRASHED,"` still
fails fast with `FailedPrecondition` and `ate-env-start-failure: crashed`), and the call fails with
`Unavailable` at `--wake-budget`. Raise the cap then. `--wake-budget` must
be longer than the image pull plus the template's wakeup-probe timeout (`ate-env manifest template
--wakeup-timeout`), because the control plane reports RUNNING only after the probe passes. The 5m
default covers the 120 s timeout of a `--sidecar-readyz` template plus three minutes for the pull;
raise it if you set a longer `--wakeup-timeout`. Otherwise the first guest call after a slow wake
fails with `Unavailable`, and a retry succeeds once the environment is up. A deleted environment
fails a guest call at once with `NotFound`. To pool router gRPC connections and skip that pre-flight
wake probe on environments cached as awake, set `-router-pool-size` and `-reactive-wake`:
`ate-env manifest --router-pool-size` and `--reactive-wake` render them, and
`ATE_ENV_ROUTER_POOL_SIZE` and `ATE_ENV_REACTIVE_WAKE` in the Deployment environment set them when
the server flags are absent. With `-reactive-wake`, if an environment fails on a
cached fast-path call (`Unavailable`), `ate-env-api` evicts the cache entry and runs a bounded
read-only actor-state check before any wake probe. `CRASHED` fails at once with `FailedPrecondition`
(`ate-env-start-failure: crashed`), and `DELETING` or a deleted actor fails at once with `NotFound`.
Otherwise, idempotent calls and `StartProcess` (to a guest with `start-request-id`) wake and
retry, while `SignalProcess` and `StartProcess` to an older guest return `Unavailable` without
replaying. If the control plane is slow or hangs, that state check can add up to
`--wake-state-read-cap` (default 5s, or `--wake-budget` when smaller) before a fast-path
`Unavailable` proceeds to wake or returns `Unavailable`.

Two start failures also end the wait at once, because waiting cannot fix them, and mark the call's
trailing metadata with `ate-env-start-failure`, so a client can retry the work on a fresh
environment instead of scoring it:

| Failure | Status | `ate-env-start-failure` | When |
|---|---|---|---|
| The environment is `CRASHED` (during wake, fast-path check, or `CheckEnvironmentEgress` with hostnames) | `FailedPrecondition`, with the crash reason or router error | `crashed` | always |
| No worker has room to run the environment | `ResourceExhausted` | `no-capacity` | only with `--wake-no-capacity-grace`, after the router has said so for that long |

`--wake-no-capacity-grace` defaults to 0: a full fleet keeps waiting for the whole `--wake-budget`,
since capacity can come back as nodes scale up or other environments stop. The Python SDK turns
both into a retryable `SandboxStartError` whose `reason` is the trailer's value. Port-proxy requests
wait on the router unless `X-Env-Wake-Wait` asks the proxy to wait instead (see
[Reaching a service inside an environment](#reaching-a-service-inside-an-environment)).

`ate-env-api` can export traces and serve Prometheus metrics; both are off by default:

- `--enable-tracing` exports OpenTelemetry traces over OTLP/gRPC, configured by
  `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_EXPORTER_OTLP_INSECURE`. The server continues the W3C
  `traceparent` / `tracestate` that a caller sends and passes it on to ateapi and the guests as is.
  `ate-env manifest --enable-tracing --otlp-endpoint <url> [--otlp-insecure]` sets these.
- `--metrics-listen-addr` (for example `:9090`) serves the families in
  [docs/metrics.md](docs/metrics.md) at `/metrics` on a listener of its own.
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
SDK, `Client(..., auth_token=...)`, `Client(..., auth_token_file=...)`, `FleetConfig(auth_token=...)`,
`SUBSTRATE_ENV_AUTH_TOKEN` or `SUBSTRATE_ENV_AUTH_TOKEN_FILE` in the Python SDK, or
`Authorization: Bearer <token>` on MCP HTTP requests and port-proxy requests
([Reaching a service inside an environment](#reaching-a-service-inside-an-environment)). Token files
reload automatically when their stat changes; writers must replace the file atomically rather than
truncating in place. Explicit flags and arguments override both environment
variables. Passing a token alongside a token file, or setting both environment variables with no
argument, fails at construction. To rotate the static token, replace the Secret's value;
`ate-env-api` reads it again once the kubelet updates the mounted file, within about a minute. One
token is valid at a time: from that moment, callers that still send the old one get 401, thus update
the clients together with the Secret. `--insecure-no-auth` deploys `ate-env-api` without the token
and passes it `-insecure-no-auth`, in which case anyone who can reach its Service can create
environments and run commands in them.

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
  Plaintext clients (a bare `host:port` or `http://`) need it. Before this release, it was the
  default.

On a `-listen` address that is not loopback, `ate-env-api` exits before it listens unless it has
`-tls-cert-file` and `-tls-key-file`, or `-insecure-plaintext`, and an authenticator
(`-auth-token-file`, `-tls-client-ca-file` or `-oidc-config-file`), or `-insecure-no-auth`. The
error names the flags. A Deployment from the `ate-env manifest` of v0.2.1 has no TLS flag. The v0.2.1
binary does not know the two flags. Thus, in the same edit that changes only its image, add
`-insecure-plaintext` to its `args`, and also `-insecure-no-auth` if it was deployed with
`--insecure-no-auth`. Or apply a fresh `ate-env manifest` instead.

With `podcert` or `secret`, the readiness probe uses HTTPS. The clients dial TLS for an `https://`
endpoint, with the system roots, and plaintext for `http://` or a bare `host:port`. To trust
another CA, expect another server name or present a client certificate, use `--tls-ca-file`,
`--tls-server-name` and `--tls-client-cert` on the CLI (defaults `SUBSTRATE_ENV_TLS_CA_FILE`,
`SUBSTRATE_ENV_TLS_SERVER_NAME` and `SUBSTRATE_ENV_TLS_CLIENT_CERT`), `ClientOptions.TLSConfig` in
the Go SDK, the same three variables in the Python SDK, and `-tls-ca-file` and `-tls-server-name`
on `swebench-loader` and `bench prewarm`. A TLS option with a plaintext endpoint is an error. Explicit transport
credentials (Go `DialOptions`, Python `credentials`) still win.

For the port-forward dev loop with `podcert`, write the servicedns trust bundle to `ca.pem` and name
the Service in the TLS handshake, as the [quickstart](#quickstart) does:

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

#### Server setup for fleet labeling and reaping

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

### 2. Register the ActorTemplate in Substrate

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
[docs/security/threat-model.md](docs/security/threat-model.md). `--sidecar-env` needs a guest image
with its support: the template also carries the guest flag `-sidecar-env-required`, thus an older
guest exits at start instead of running the sidecars without the values.

A runtime that needs a Linux capability, such as a daemon that starts processes as another user
(`SETUID`, `SETGID`), gets it with `--add-capability NAME`. The capabilities are effective only for a
container that runs as root. `ate-env manifest template --help` lists the default set and the
accepted names; [docs/security/threat-model.md](docs/security/threat-model.md) has the limits.

Layers must be self-contained: the `1.37-musl` busybox is static, while the glibc build fails
on images with an older libc. The runnable version is
[`examples/runtime-layers/demo.sh`](examples/runtime-layers/demo.sh).

See [docs/rootfs-images/README.md](docs/rootfs-images/README.md) for the full guide, including
creating environments from an image on demand, [docs/rootfs-images/RUNTIMES.md](docs/rootfs-images/RUNTIMES.md)
for injecting a second runtime as a layer, and [docs/rootfs-images/DESIGN.md](docs/rootfs-images/DESIGN.md)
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

### 3. Optional: the fleet inventory reporter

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

### 4. Optional: the fleet telemetry collector

`ate-env manifest collector` prints one OpenTelemetry collector per cluster, which sends the traces
of `ate-env-api`, the trainers and the reporter to Cloud Trace and as files under `v1/traces/` in a
bucket. `--pod-monitoring` adds a Managed Prometheus `PodMonitoring` that scrapes `ate-env-api`
every 5 s; `ate-env manifest reporter --pod-monitoring` does the same for the reporter.
See [docs/observability.md](docs/observability.md#the-fleet-collector) for the roles the Google
service account needs and the APIs to enable.

```bash
ate-env manifest collector --bucket <bucket> --project <project> \
  --gcp-service-account ate-env-collector@<central-project>.iam.gserviceaccount.com | kubectl apply -f -
ate-env manifest --enable-tracing --otlp-endpoint http://ate-env-collector.ate-env-collector:4317 \
  --otlp-insecure --metrics-port 9090 --pod-monitoring ... | kubectl apply -f -
```

### 5. Optional: the fleet site

`ate-env-fleet-site` is one read-only website for every cluster, on Cloud Run behind
Identity-Aware Proxy. It reads the reporters' snapshots from the bucket and the actor events from
BigQuery; [the plan's quickstart](docs/plans/sandbox-fleet-site/quickstart.md) has the deployment.
To look at the snapshots of a reporter run with `--out-dir` on your machine:

```bash
go run ./cmd/ate-env-fleet-site -dir /tmp/snap -insecure-no-iap -listen 127.0.0.1:8080
```

### 6. Optional: placement-domain WorkerPools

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

### 7. Optional: a NetworkPolicy for ate-env-api

`ate-env manifest --network-policy` adds one NetworkPolicy, `ate-env-api`, that selects the API pods
and admits only the flows that the other flags turn on:

- Ingress: TCP on `--api-port` from any source, and on `--metrics-port` from any source when it is
  set. `--network-policy-ingress-namespaces a,b` narrows the API port to pods in namespaces `a` and
  `b` that do not carry `ate.dev/worker-pool`, so the worker pods of the API's own namespace stay
  out. A Gateway, Ingress or LoadBalancer in front of the API (for example for
  `--port-proxy-host-suffix`) reaches the pod from outside the cluster and needs the default.
  Kubelet probes and `kubectl port-forward` come from the node, which policies do not filter.
- Egress: TCP 443 to `ate-api-server` and the router's named ports `https` and `connect-tls` in
  `ate-system`, and UDP and TCP 53 to any destination for DNS. With `--environment-metadata`, each
  `--network-policy-kube-api` address (required) adds the Kubernetes API endpoints. With
  `--enable-tracing`, the port of `--otlp-endpoint` opens to any destination, so the endpoint must
  name a port, and an endpoint on 443 opens 443 everywhere. A policy matches the pod port after
  Service DNAT, so the collector's Service port must equal its pod port.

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
[quickstart](#quickstart) does), or run that create-and-delete check with the Go or Python client.

The command fails with `--api-router-tls=false`, whose plaintext router ports only the test fakes
serve. The policy takes effect only where the network plugin enforces NetworkPolicy (for example GKE
Dataplane V2, Calico, or kindnet in Kind v0.24 and later); elsewhere the API server accepts it and
it blocks nothing. The command prints a note to stderr that says so. A mesh sidecar or a server flag
that points `-ateapi` or `-atenet` elsewhere needs egress that this policy does not name: add a
second policy, since policies are additive. A change of the Kubernetes API endpoints (a control plane
IP change) breaks the environment store until you render the policy again. Deleting the policy
restores all traffic, and `kubectl apply` of a manifest without `--network-policy` leaves it in
place:

```bash
kubectl -n ate-env delete networkpolicy ate-env-api
```

### 8. Optional: a default egress policy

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
- `WarmImage` probes do not get the default. A `ForkEnvironment` copy gets the rules of its source.
- The code in an environment can send data to each host the default allows. Name the hosts tasks
  install from, and avoid `*`. See [docs/security/threat-model.md](docs/security/threat-model.md).

A deployment made without `ate-env manifest` mounts the file itself and sets
`ate-env-api --default-egress-policy-file`.

### 9. Optional: a per-caller authorization policy

Without an authorization policy, every caller may act in every atespace (within
`--list-environments-atespaces` and `--port-proxy-atespaces`). With
`ate-env manifest --api-authz-policy-file`, `ate-env-api` denies by default and checks each caller's
principal against a YAML or JSON policy file across gRPC, MCP, and the port proxy.

1. Write the policy file. Each binding lists `members` and `atespaces`. A member is `token:static`,
   `anonymous`, `mtls:<SPIFFE ID>`, or `oidc:<provider>:<sub>`. An `mtls:` or `oidc:` member may end
   in `*` after a `:` or `/` to match a prefix. An atespace is a DNS label, or `*` for every
   atespace. Field names are case-sensitive, and the file holds one YAML document:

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
all replicas at once and end open streams.

Upgrading an existing deployment to a policy:

1. Start with a binding that lists `token:static` for the atespaces current callers use (for example
   `ate-env`), so existing token holders keep working once default-deny turns on.
2. For each additional atespace you bind, create it and grant `ate-env-api` the Substrate `editor`
   role on it (`kubectl ate create atespace <name>` and
   `ate-env manifest access-policy | kubectl ate create access-policy -a <name> -f -`).
3. Widen `--list-environments-atespaces` and `--port-proxy-atespaces` to include those atespaces.
   Both flags default to `ate-env` and remain server-wide ceilings that intersect with the policy;
   without widening them, `ListEnvironments` and the port proxy refuse other atespaces.
4. Move callers to mTLS or OIDC principals (section 10), then narrow or remove the `token:static`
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
  See [docs/security/threat-model.md](docs/security/threat-model.md).

A deployment made without `ate-env manifest` mounts the file itself (as a directory without
`subPath` for live reload) and sets `ate-env-api -authz-policy-file`.

### 10. Optional: mTLS and OIDC callers

By default each caller presents the one static token, and the policy sees it as `token:static`.
Two flags give callers principals of their own. Each needs `--api-authz-policy-file` (section 9):
without a policy, each such caller could use every atespace, and the command fails with no output.
Neither works with `--insecure-no-auth`.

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

- `--api-oidc-config-file` fails with `--network-policy`, because the NetworkPolicy of section 7 has
  no egress to the issuers, and every OIDC token would fail.
- `ate-env manifest` mounts only the cleaned discovery paths under `/var/run/secrets/ate-env-oidc`
  above (not the `/run/secrets/ate-env-oidc` symlink alias). A provider that names another
  `certificateAuthorityFile` or `discoveryTokenFile` needs that file mounted by hand, and its
  tokens fail until it exists.
- Turning `--api-oidc-config-file` off later leaves the objects:
  `kubectl -n <namespace> delete configmap ate-env-api-oidc-config` and
  `kubectl delete clusterrolebinding <namespace>:ate-env-api-issuer-discovery`.

A deployment made without `ate-env manifest` mounts the files itself and sets `ate-env-api`
`-tls-client-ca-file` or `-oidc-config-file`.

### Upgrading a live deployment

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

## CLI

File operations and remote command execution take the environment ID first, followed by the operation:

```bash
$ ate-env create dev1
$ ate-env dev1 shell 'uname -a'
$ echo "hello world" | ate-env dev1 write /app/msg.txt
$ ate-env dev1 read /app/msg.txt
$ ate-env suspend dev1
$ ate-env delete dev1
```

Subcommand names (`create`, `get`, `image-status`, `placement-domains`, `warm-image`, `delete`,
`suspend`, `manifest`, `server-info`, `help`, `completion`) are reserved: `ate-env create` rejects them as environment IDs, because `ate-env <id> ...` cannot reach
such an environment.

`ate-env` provides help text:

```bash
$ ate-env --help
Manage environments on Agent Substrate.

Common environment commands:
  ate-env <id> read <path>       Print an environment file to stdout
  ate-env <id> write <path>      Write stdin to an environment file
  ate-env <id> shell <cmdline>   Run a shell command line in the environment

Usage:
  ate-env [command]

Available Commands:
  completion        Generate the autocompletion script for the specified shell
  create            Create and start an environment
  delete            Delete an environment
  get               Show an environment: template, status, node and worker selector
  help              Help about any command
  image-status      Show the template derived for a rootfs image and whether its golden snapshot is ready
  manifest          Generate Kubernetes manifests to deploy the system
  placement-domains List the worker pools a worker selector can address: labels, nodes, slots per node
  server-info       Show the ate-env-api server's version and features
  suspend           Suspend an environment
  warm-image        Put an image's layers and golden snapshot on every node of a worker pool before a run

Flags:
  -h, --help      help for ate-env
  -v, --version   version for ate-env

Use "ate-env [command] --help" for more information about a command.

$ ate-env manifest --help
Manifest generates Kubernetes manifests for everything environments need on
a cluster that already runs the Agent Substrate system: the target
namespace, a WorkerPool of pre-warmed workers (or one WorkerPool per
placement domain with --domains), and the ate-env-api service. It prints
YAML to stdout without touching the cluster; apply it with kubectl.

ate-env-api requires a bearer token from its callers, read from the Secret
--auth-token-secret names (key token). Create that Secret once, in the
namespace this manifest creates, with
"ate-env manifest auth-secret | kubectl create -f -"; ate-env-api starts when
the Secret exists. --insecure-no-auth deploys without the token.

ate-env-api serves TLS on --api-port with a podcert certificate for
ate-env-api.<namespace>.svc (--api-tls=podcert, the default), or with a
kubernetes.io/tls Secret (--api-tls=secret). Clients dial https:// and trust
the servicedns ClusterTrustBundle or the Secret's CA. --api-tls=off serves
plaintext.

To generate the Substrate ActorTemplate manifest (for kubectl-ate), use
the "template" subcommand: ate-env manifest template. To render WorkerPool
manifests alone (for example, additional node pools), use:
ate-env manifest workerpool

Usage:
  ate-env manifest [flags]
  ate-env manifest [command]

Available Commands:
  access-policy Generate the Substrate access policy that lets ate-env-api manage environments
  auth-secret   Generate the Secret with the bearer token ate-env-api requires from callers
  collector     Generate the manifests of the fleet telemetry collector
  reporter      Generate the manifests of ate-env-reporter, the fleet inventory reporter
  template      Generate Substrate ActorTemplate manifest
  workerpool    Generate Substrate WorkerPool manifest(s)

Flags:
      --api-allowed-hosts strings                   extra host names that HTTP clients may use to reach ate-env-api, e.g. an internal load balancer name (a leading *. allows the names below it); the Service's in-cluster names, in the cluster's own DNS domain, IP addresses and localhost are always allowed
      --api-authz-policy-file string                local YAML or JSON file with the per-caller authorization policy of ate-env-api (bindings of members to atespaces). The manifest checks it as ate-env-api does at start, carries it in the ConfigMap ate-env-api-authz-policy, mounts it read-only as a directory without subPath, and passes -authz-policy-file. It adds no pod annotation: ate-env-api reloads the file when the kubelet updates the ConfigMap. A file that ate-env-api would refuse, or one larger than a ConfigMap holds (1 MiB), is an error. A file larger than about 256 KiB needs 'kubectl apply --server-side', because client-side apply copies the ConfigMap into an annotation limited to 256 KiB. When binding other atespaces, also widen --list-environments-atespaces and --port-proxy-atespaces. Turning it off later leaves the object: kubectl -n <namespace> delete configmap ate-env-api-authz-policy. Limits: docs/security/threat-model.md
      --api-client-ca string                        trust bundle for the client certificates of ate-env-api's callers: podidentity projects the podidentity.podcert.ate.dev/identity ClusterTrustBundle and passes it to -tls-client-ca-file, so a caller pod that presents its pod identity certificate authenticates as mtls:<its SPIFFE ID>. Needs --api-tls podcert or secret and --api-authz-policy-file. Omit it (the default) to leave mTLS off
      --api-image string                            digest-pinned ate-env-api image for the API service; it must run as a numeric non-root uid, or the pod fails at container create (runAsNonRoot) (required: this ate-env was built from source; release binaries default to the image published with the release, see docs/release.md)
      --api-oidc-config-file string                 local YAML file of OIDC providers for ate-env-api (jwtProviders: name, issuer, audiences, certificateAuthorityFile, discoveryTokenFile). The manifest checks it as ate-env-api does at start, fetches no discovery document, carries it in the ConfigMap ate-env-api-oidc-config, mounts it read-only, passes -oidc-config-file, and puts its SHA-256 in the pod annotation ate-env.dev/oidc-config-sha256, because ate-env-api reads the file once at start: a changed file restarts the pods. A provider whose discoveryTokenFile is /var/run/secrets/ate-env-oidc/token also gets a projected ServiceAccount token there, the namespace's kube-root-ca.crt at /var/run/secrets/ate-env-oidc/ca.crt, and a ClusterRoleBinding of system:service-account-issuer-discovery to the ate-env-api ServiceAccount, for an issuer that the cluster's API server serves; such a provider must name both files. Needs --api-authz-policy-file, and refuses --insecure-no-auth and --network-policy. Turning it off later leaves the objects: kubectl -n <namespace> delete configmap ate-env-api-oidc-config, and kubectl delete clusterrolebinding <namespace>:ate-env-api-issuer-discovery
      --api-port int32                              port the ate-env-api service listens on (default 7777)
      --api-replicas int32                          number of API service replicas (default 1)
      --api-router-tls                              mount the pod identity certificate and the servicedns trust bundle into ate-env-api and dial the atenet router's TLS listeners, the only ones Substrate serves since v0.6.0; the API's SPIFFE ID must then be in the router's --ingress-allowed-spiffe-ids. It also passes -ateapi-ca-file with that bundle, so ate-env-api verifies the control plane's certificate. Off, the API dials the plaintext addresses, which only the test fakes serve, and does not verify the control plane's certificate (default true)
      --api-tls string                              where ate-env-api's serving certificate comes from: podcert (the default) projects a servicedns.podcert.ate.dev/identity certificate for <service>.<namespace>.svc (needs --api-router-tls), secret mounts the kubernetes.io/tls Secret of --api-tls-secret (cert-manager writes one), and off serves plaintext and passes -insecure-plaintext. With podcert or secret, clients must dial TLS and the readiness probe uses HTTPS (default "podcert")
      --api-tls-secret string                       kubernetes.io/tls Secret in --namespace whose tls.crt and tls.key ate-env-api serves with --api-tls=secret; ate-env-api reloads them when the kubelet updates the mounted files
      --ateom-image string                          alias for --worker-image, kept from before Substrate renamed ateom to ateworker
      --auth-token-secret string                    Kubernetes Secret (key 'token') mounted into ate-env-api; its value is the bearer token ate-env-api requires from callers. Create it with 'ate-env manifest auth-secret' (default "ate-env-api-token")
      --default-egress-policy-file string           local file with the default egress policy of ate-env-api, as the protobuf JSON of an EgressPolicy: the policy of each environment created without egress_policy. The manifest carries the file in a ConfigMap, mounts it into ate-env-api and passes it as --default-egress-policy-file; a changed file restarts the Deployment when the manifest is applied. A file that ate-env-api would refuse, or one larger than a ConfigMap holds (1 MiB), is an error. A file larger than about 256 KiB needs 'kubectl apply --server-side', because client-side apply copies the ConfigMap into an annotation limited to 256 KiB. The policy applies to every such environment in every atespace, and the code in an environment can send data to each host the policy allows: name the hosts tasks install from, and avoid *. Limits: docs/security/threat-model.md
      --domains int                                 number of placement-domain WorkerPools to render instead of one shared pool (ate-env/domain=d0..d<n-1>, each with --replicas workers and matching spec.template.nodeSelector)
      --egress-policy-cache-ttl duration            render ate-env-api's --egress-policy-cache-ttl: the TTL of the egress gateway's policy cache (Substrate's --egress-policy-cache-ttl), which the wait of SetEnvironmentEgressPolicy uses. Unset leaves the server's default, 10s, Substrate's default
      --enable-tracing                              run ate-env-api with --enable-tracing, exporting OpenTelemetry traces over OTLP/gRPC
      --environment-metadata                        let ate-env-api keep the labels and the deadline of an environment, which Substrate has no field for, in one ConfigMap for each such environment in its namespace (--environment-store=configmaps). This gives ate-env-api what it does not have by default: the Kubernetes API token in its pod, and a Role to list, watch, create, update and delete the ConfigMaps of the namespace. Limits: docs/security/threat-model.md
  -h, --help                                        help for manifest
      --insecure-no-auth                            deploy ate-env-api without a caller token, and pass it -insecure-no-auth: anyone who can reach its Service can create environments, run commands in them and reach their ports
      --list-environments-atespaces string          comma-separated atespaces whose environments ate-env-api's ListEnvironments returns, or * for any (defaults to ate-env)
      --metrics-port int32                          port ate-env-api serves Prometheus metrics on (--metrics-listen-addr), exposed on the container and the Service as "metrics" with prometheus.io scrape annotations; 0 leaves metrics off. The metrics listener has no authentication and no Host check
      --namespace string                            Kubernetes namespace to deploy into (default "ate-env")
      --network-policy                              add a NetworkPolicy, ate-env-api, that admits only what the other flags turn on: TCP to the API port from any source (see --network-policy-ingress-namespaces) and to --metrics-port from any source, and egress to ate-api-server's 443 and the atenet router's https and connect-tls ports in ate-system, DNS on port 53 to any destination, the Kubernetes API (--network-policy-kube-api) with --environment-metadata, and the --otlp-endpoint port to any destination with --enable-tracing; an endpoint on 443 thus opens 443 to every destination. A policy matches the pod port after Service DNAT, so the collector's Service port must equal its pod port. It needs --api-router-tls, and an --otlp-endpoint that names a port and that net/url.Parse accepts. It takes effect only where the network plugin enforces NetworkPolicy. Turning it off later leaves the object: kubectl -n <namespace> delete networkpolicy ate-env-api
      --network-policy-ingress-namespaces strings   with --network-policy, admit the API port only from pods in these namespaces (comma-separated or repeated) that are not worker pods (label ate.dev/worker-pool); this blocks a Gateway, Ingress or LoadBalancer in front of the API, which reaches the pod from outside the cluster
      --network-policy-kube-api strings             with --network-policy and --environment-metadata, required: an address of the Kubernetes API endpoints (kubectl get endpointslice kubernetes -n default) as IP:port, CIDR:port, [IPv6]:port or [IPv6 CIDR]:port, e.g. 10.0.0.2:443 on GKE or 172.18.0.2:6443 on Kind (comma-separated or repeated). Render the policy again when the endpoints change
      --node-selector strings                       node label a worker pod's node must carry (spec.template.nodeSelector), key=value; repeat the flag or separate with commas
      --otlp-endpoint string                        OTLP/gRPC collector endpoint for ate-env-api's traces, set as OTEL_EXPORTER_OTLP_ENDPOINT, e.g. http://otel-collector.observability:4317
      --otlp-insecure                               set OTEL_EXPORTER_OTLP_INSECURE=true: talk to the collector in plaintext
      --pod-monitoring                              add a PodMonitoring (monitoring.googleapis.com/v1) that has Google Cloud Managed Service for Prometheus scrape the metrics port every 5s; needs --metrics-port and Managed Prometheus on the cluster. The pod keeps its prometheus.io annotations, so a cluster that also runs an annotation-based scraper scrapes the port twice
      --port-proxy-atespaces string                 comma-separated atespaces whose environments ate-env-api's port proxy forwards to, or * for any (defaults to ate-env)
      --port-proxy-host-suffix string               domain of two labels or more that turns on the hostname form of ate-env-api's port proxy: <port>-<id>.<domain> and <port>-<id>.<atespace>.<domain> reach an environment port; the manifest renders no Ingress, DNS record or certificate for it (off when empty)
      --reactive-wake                               render ate-env-api's -reactive-wake: skip the wake probe before most guest calls to an environment that ate-env-api has cached as awake. After a suspend outside that ate-env-api replica, the first SignalProcess, or StartProcess to an older guest, returns Unavailable. Unset leaves the choice to the server: ATE_ENV_REACTIVE_WAKE when set, else false. Limits: docs/security/threat-model.md
      --replicas int32                              number of pre-warmed worker pods (per domain pool when --domains is set) (default 5)
      --router-pool-size int                        render ate-env-api's -router-pool-size: the number of gRPC connections it keeps to the atenet router and shares between guest calls; 0 opens one connection per guest call. Unset leaves the choice to the server: ATE_ENV_ROUTER_POOL_SIZE when set, else 0
      --template string                             ActorTemplate name (default "default-template")
      --worker-image string                         digest-pinned worker image for the worker pool, e.g. ateworker-gvisor built from the Substrate repo
      --workerpool string                           WorkerPool name (defaults to <template>-workerpool)

Use "ate-env manifest [command] --help" for more information about a command.
```

## API

The `ate-env-api` service exposes gRPC APIs for environment lifecycle and in-actor operations, as
well as HTTP endpoints for MCP.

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

### EnvironmentService

Manages the lifecycle of isolated execution environments (defined in [`proto/ateenv/v1alpha/env.proto`](proto/ateenv/v1alpha/env.proto)). Requests are handled by `ate-env-api` and translated into Agent Substrate control plane operations:

| RPC | Description |
| --- | ----------- |
| `CreateEnvironment` | Creates and starts a new environment actor from an ActorTemplate, or from a digest-pinned `rootfs_image` on top of one: the template becomes the base, the image the container, and the guest is mounted in as a read-only image volume. Optional `labels` (immutable key/value pairs, feature `labels`) and `time_to_live` (feature `time_to_live`) are written to the environment store when `--environment-store=configmaps` is enabled. An optional `egress_policy` is written as the actor's Substrate egress policy before `CreateEnvironment` returns, while the actor is suspended: each rule allows `http`, `https` (intercepted, the image must trust the egress gateway CA) or `tls_passthrough` to a list of hostnames on a list of ports, and a policy with no rules denies all egress. Without it, the server writes its default policy when it runs with `--default-egress-policy-file`, and else Substrate denies all egress. Advertised as feature `egress_policy` |
| `GetEnvironment` | Retrieves environment details and status, its crash reason (`crash_reason`) when `CRASHED`, the node it is on, its worker selector, its create time, its labels (`labels`) and, when it has one, its deadline (`expire_time`) |
| `ListEnvironments` | Returns the environments of one atespace (including `crash_reason` when `CRASHED`), one page per call: `page_size` (default 100; the server asks Substrate for at most 1000) and `page_token`, which is Substrate's token without `label_selector`. With `label_selector` (requires `--environment-store=configmaps`, feature `labels`), the server matches labels in the replica's informer in ascending environment ID order, fetches those actors from Substrate, and sets `next_page_token` to the last taken ID. An optional `statuses` filter applies to each page after the read, thus a page can be shorter than `page_size`, or empty, while `next_page_token` is set. `ate-env-api` reads only the atespaces that `--list-environments-atespaces` names (default `ate-env`; `*` means any; an empty value is an error) and answers `PermissionDenied` for another. A request that names no atespace targets `ate-env`, thus list it to serve such requests |
| `GetImageStatus` | Reports the ActorTemplate derived for a digest-pinned `rootfs_image` (whether it exists) and the state of its golden snapshot: `NONE` (no template), `PENDING` (baking; environments boot from the image), `READY` (with the golden tag), `FAILED` (with the reason). Reads only. `ate-env image-status <image>` |
| `EnsureImageTemplate` | Creates the derived ActorTemplate when it is missing, which starts the golden bake, and reports it like `GetImageStatus`; no environment is created, and a template whose bake failed is recreated the way a create would. `ate-env image-status <image> --ensure`. Advertised as feature `image_status` |
| `ListPlacementDomains` | Reports the worker pools a per-environment worker selector can address: the labels all their schedulable workers carry (the selector), their distinct nodes, workers and slots per node, read from Substrate's workers; with a `template`, only the pools that template's own worker selector matches (`ate-env placement-domains --template`); needs the global viewer role (`ate-env manifest access-policy --global`) |
| `WarmImage` | Server-streaming: puts one digest-pinned `rootfs_image` on every node of one domain before a run. Creates probe environments with the worker selector, resumes them and holds them until the control plane reports them `RUNNING` (the layers and the golden snapshot are on the node by then), reads their nodes, deletes them, and repeats until every node ran the image or `max_rounds` is spent; streams a probe per environment and ends with the coverage. A probe's create, resume and delete are retried on the transient failures of a control plane under load, within the probe's timeout; the probes a call could not delete are listed in the coverage's `undeleted_probes` for a sweep, and the server caps the probes in flight per node of one selector across calls (`-warm-max-probes-per-node`). `nodes` 0 counts the matching workers' nodes, which takes the same role |
| `SuspendEnvironment` | Suspends and checkpoints the environment: to snapshot storage by default, or to its node first with `mode: SUSPEND_MODE_LOCAL` (the upload follows in the background) |
| `DeleteEnvironment` | Deletes the environment permanently |
| `SetEnvironmentTimeToLive` | Gives an environment a new deadline, the time of the call plus `time_to_live`, or removes its deadline with zero, and returns the environment with the new `expire_time`. `CreateEnvironment` takes the same `time_to_live`, counted from the create time. `ate-env-api` deletes an environment after its deadline, in any status, also while it is suspended: each replica sweeps every 30 s and deletes 16 environments at a time, thus a large backlog takes more than one sweep. Needs `--environment-store=configmaps`: without it, a time to live is refused with `FailedPrecondition` and nothing is created or changed. Advertised as feature `time_to_live` |
| `ForkEnvironment` | Copies one environment `count` times (1 to 64): suspends the source locally, tags its snapshot with Substrate's `CreateTag` and creates each copy from the tag under the source's template, so every copy resumes from the source's state. Forked copies do not inherit labels from their source. Each copy gets the rules of the source's egress policy, written while the copy is still suspended unless another caller wakes it first; a source with no policy gives copies with none. All or nothing: a failed copy deletes the others and the tag. The tag of a fork that succeeds stays (its name is in the response), because deleting it makes a copy that has not suspended since unrecoverable. `ate-env fork <id> --count N`. Advertised as feature `fork_environment` |
| `SetEnvironmentEgressPolicy` / `GetEnvironmentEgressPolicy` | Replace an environment's egress policy (or give it one) and read it, with the port defaults applied (80 for `http`, 443 for `https`). A policy with no rules denies all egress. Set does not wake a suspended environment. A running one applies a change within seconds, for new connections once the egress gateway's policy cache expires, and connections already open stay open. Get on an environment with no policy is `NotFound`. Set retries a few times after a concurrent writer, then answers `Aborted`. Advertised as feature `egress_policy`. With `wait_for_enforcement`, Set returns once each removed hostname without a wildcard answers NXDOMAIN inside the environment, and `max(--egress-policy-cache-ttl + 5s, 7s)` has passed since a write that removes access, or since the old policy's last update when it was updated after its create. The probes do not wake a suspended environment: on an environment that is not running, the wait rests on the time condition alone and confirms no DNS answer. The response's `probed_hostnames` lists the hostnames the server sent to the guest: none when the environment was not running, and each answered NXDOMAIN unless the environment stopped running during the wait. The wait ends with `DeadlineExceeded` at 60 seconds or 1 second before the caller's deadline. When the server probes, a guest that predates `NetworkService` is `FailedPrecondition` at once. In both cases the policy stays written. A retry with the same policy probes nothing and still waits out the time condition of the earlier write, so confirm DNS with `CheckEnvironmentEgress`. The wait probes DNS only. For new connections it relies on `--egress-policy-cache-ttl` matching the egress gateway, and connections opened before the change stay open. Advertised as feature `egress_policy_wait`: an older server refuses the field with `InvalidArgument`. The get also returns `matches_server_default`: true when the policy allows what the server's default egress policy (`--default-egress-policy-file`) allows now, as a set of protocol, hostname and port. It compares rules and does not record where the policy came from |
| `CheckEnvironmentEgress` | Resolves up to 256 hostnames from inside the environment with the guest's `NetworkService.ResolveHosts`, which asks the environment's nameservers without `/etc/hosts` or a cache, and returns one result per hostname: addresses, `nxdomain` (the egress policy blocks the name, or it does not exist), `no_records`, or an error such as a timeout. It checks DNS only. It wakes a suspended environment, but checks the hostnames first: a wildcard, an IP literal or another name that is not a DNS name is `InvalidArgument` without a wake, and an empty list returns an empty response without a wake. A guest that predates `NetworkService`, or whose `/etc/resolv.conf` names no nameserver, is `FailedPrecondition`. A server that predates the RPC answers `Unimplemented` |
| `GetServerInfo` | Reports the server implementation (`sandboxenv-rl`), its version, the version of the `go.ate.dev/substrate` module it was built against, and its optional features (`rootfs_image`, `pty`, `suspend_mode`, `image_status`, `placement_domains`, `warm_image`, `egress_policy`, `egress_policy_wait`, `fork_environment`, `port_proxy` when enabled, `time_to_live` and `labels` with `--environment-store=configmaps`, and `default_egress_policy` with `--default-egress-policy-file`); answered by `ate-env-api` itself. The Substrate version is a build fact, not the version of the control plane the server talks to; Substrate has no RPC that reports that. `ate-env server-info --json` prints the four fields as one JSON object |

### ProcessService

Manages process execution, I/O streaming, and signals inside the environment container (defined in [`proto/ateenv/v1alpha/guest.proto`](proto/ateenv/v1alpha/guest.proto)). `ate-env-api` forwards requests through the Substrate router to the `ate-env-guest` daemon in the environment, and wakes a suspended environment first:

| RPC | Description |
| --- | ----------- |
| `StartProcess` | Launches a process (optionally with a stdin pipe, a PTY and a timeout) and returns the `Process` resource |
| `GetProcess` | Retrieves the process state, exit code, `timed_out` flag, and timestamps |
| `StreamProcessOutput` | Streams stdout and stderr chunks of at most 1 MiB each from the requested byte offsets; with `follow`, ends with an `exit` message carrying the final `Process`; without it, stops at the output spooled when the read starts, with the `exit` message once the process has exited |
| `WriteProcessInput` | Streams bytes to the process's stdin; a message with `close` sends EOF |
| `SignalProcess` | Delivers a POSIX signal (`TERM`, `INT`, `KILL`, `USR1`, ...) to the process group |
| `ResizeProcess` | Sets the terminal rows and columns of a process started with a PTY and delivers `SIGWINCH` to its foreground process group |

`exit_code` follows the shell convention: the process's exit code, or 128 + signal number if it was killed by a signal. `timed_out` (`optional bool`) is set once `EXITED`, `true` when the guest killed the process for its timeout (`false` on normal exit or signal kills) and absent from older guests. To wait for a process without receiving its output, follow the output stream with offsets past the end of the spool.

### FileSystemService

Provides chunked streaming file reading and writing within the environment container without unbounded memory usage (defined in [`proto/ateenv/v1alpha/guest.proto`](proto/ateenv/v1alpha/guest.proto)). `ate-env-api` forwards requests through the Substrate router to the `ate-env-guest` daemon in the environment, and wakes a suspended environment first:

| RPC | Description |
| --- | ----------- |
| `ReadFile` | Streams raw binary or text file contents in chunks |
| `WriteFile` | Streams raw binary or text chunks directly to a target file |


## Reaching a service inside an environment

A daemon that listens on a port inside an environment, such as one a runtime layer starts next to
the guest ([docs/rootfs-images/RUNTIMES.md](docs/rootfs-images/RUNTIMES.md)), is reachable through
the API's listener. A plain HTTP request that carries `X-Env-Id` and `X-Env-Port` (and
`X-Env-Atespace` outside `ate-env`) is forwarded through the Substrate router to that port, whatever
its path; the API strips the three headers. The router accepts the tunnel and resumes a suspended
environment for the request, which it holds while the environment wakes, up to about 10 s in
Substrate v0.6.0 (its `--parked-request-budget`, 5 s by default, plus 5 s). A longer wake, usually
only the first wake of an environment on a new image (15 to 31 s measured; a resume after a suspend
takes 1 to 2 s), gets 503 with `Retry-After: 1` and `X-Env-State: RESUMING` or `SUSPENDED`, and the
wake goes on: the client must retry, or wait for a health check before other requests.
`--wake-budget` bounds guest gRPC calls, and the port proxy only when the router refuses the tunnel
itself, for example when it is overloaded. For the router's errors, the proxy reads the
environment's state: a crashed environment gets 410 Gone with `X-Env-State: CRASHED`, after the
router's 5 s hold; one that is being deleted gets 404 with `X-Env-State: DELETING`; one that is
deleted gets 404. A client stops on 410, because only a new environment helps. The daemon's own
answers, its 503, 404 and 504 included, pass unchanged.

A caller that cannot retry the 503 asks the proxy to wait instead, with `X-Env-Wake-Wait: <seconds>`
on the request (each form): a whole number of seconds in decimal, such as `30`; `0` asks for no
wait, and any other syntax, or a repeated header, gets 400. The proxy then wakes the environment
before it forwards anything, with the wait that guest gRPC calls use, and forwards the request once
when the guest answers, so the daemon never gets a request or a body twice. The wait lasts at most
the header's value or `--port-proxy-wake-wait-cap` (default 1m), whichever is less; a larger value
is cut to the cap. A wake that takes longer gets the same 503 with `Retry-After: 1`, thus a client
that also retries still works. A crashed or deleting environment ends the wait at once with the 410
or 404 above. The proxy strips the header. A request with it costs one guest round trip also when
the environment runs, so send it only where a wake is possible. Over HTTP/1.x the proxy notices a
caller that leaves during the wait only when the request has no body or a body of a known length up
to 64 KiB, which it reads into memory first; behind a longer or chunked body the wait runs to its
end. HTTP/2 has no such limit.

```bash
curl --cacert ca.pem --resolve ate-env-api.ate-env.svc:7777:127.0.0.1 \
     -H 'X-Env-Id: dev1' -H 'X-Env-Port: 6000' \
     -H "X-Env-Authorization: Bearer $SUBSTRATE_ENV_AUTH_TOKEN" https://ate-env-api.ate-env.svc:7777/health
```

Clients that cannot set headers, such as WebSocket clients and browsers, put the target in the path
instead: `/v1alpha/envs/{id}/ports/{port}/...`, or `/v1alpha/atespaces/{atespace}/envs/{id}/ports/{port}/...`
outside `ate-env`. The API strips that prefix and forwards the rest, so a client given
`https://ate-env-api.ate-env.svc:7777/v1alpha/envs/dev1/ports/6000` as its base URL works unchanged. WebSocket upgrades pass
through each form; gRPC to the daemon is not supported yet.

```bash
curl --cacert ca.pem --resolve ate-env-api.ate-env.svc:7777:127.0.0.1 \
     -H "Authorization: Bearer $SUBSTRATE_ENV_AUTH_TOKEN" https://ate-env-api.ate-env.svc:7777/v1alpha/envs/dev1/ports/6000/health
```

The path form reaches the daemon exactly as sent: a path without the trailing slash is the daemon's
root, and `//` or `..` after the prefix are not cleaned or redirected.

**Hostname form.** A client that needs a plain URL for a port, with no header and no path prefix,
uses a name of the port instead. The form is off by default. With `--port-proxy-host-suffix <domain>`
(`ate-env manifest --port-proxy-host-suffix`), a request whose `Host` is `<port>-<id>.<domain>`
goes to that port of that environment in `ate-env`, and `<port>-<id>.<atespace>.<domain>` to the
environment in another atespace. The API forwards the whole path and the query as sent. The port
is the part before the first `-`, thus an id can hold `-`. The `Host` is read without its port and
without regard to case. This is the shape of E2B's sandbox hosts.

With `--api-tls=off` (or a TLS proxy in front), over the port-forward:

```bash
curl -H "Authorization: Bearer $SUBSTRATE_ENV_AUTH_TOKEN" -H 'Host: 6000-dev1.ports.example' localhost:7777/health
```

The caller checks are those of the path form: the token or, on a WebSocket handshake, a port
capability; the atespaces of `--port-proxy-atespaces`; and the browser check below. The form adds
no public URL: with `--auth-token-file`, a request without a credential gets 401. With
`--insecure-no-auth` a name is as open as the listener is, like the other forms.

The operator provides the rest, in front of `ate-env-api`; `ate-env manifest` renders no Ingress,
DNS record or certificate:

- Wildcard DNS for `*.<domain>`, and for `*.<atespace>.<domain>` for each atespace that a name
  carries, and TLS certificates for the same wildcards, in the front or in `--tls-cert-file`. A
  wildcard covers one label.
- A front that passes `Host` unchanged. The API reads `Host` only, never `X-Forwarded-Host`.
- A domain that serves nothing else. The domain and each name below it answer for environment
  ports only: another name there gets 400, also a name of the API and also a gRPC call. Reach the
  API by a name outside the domain. `ate-env-api` does not start when the suffix covers
  `localhost`, a name of its Service or a name in `--allowed-hosts`; it cannot see a name that
  only a front proxy or a gRPC client uses.

A request under the domain takes this form only. One that also carries `X-Env-Id`,
`X-Env-Atespace` or `X-Env-Port` gets 400, and its path is the daemon's, also a path of the path
form's shape. The first label of the name is a DNS label of at most 63 bytes, thus an id of more
than 57 characters cannot be named with a port of five figures; the other forms reach it.

**Who can use it.** The forwarding reaches environments only in the atespaces
`--port-proxy-atespaces` names (default `ate-env`); a request for another atespace gets 403. With
`--authz-policy-file`, the caller's principal must also be bound to the target's atespace, checked
after caller authentication and before `--port-proxy-atespaces` and any wake or dial (with
`anonymous` when no authenticator is set). Substrate actors carry no label that marks the ones
ate-env created, thus inside those atespaces it reaches any TCP port of any actor, and a dedicated
atespace for ate-env is the boundary. Without an authenticator (`ate-env manifest
--insecure-no-auth`), whoever can reach the API's listener can reach those ports. With
`--authz-policy-file`, such a caller is `anonymous` and needs a binding. The guest API already
reaches each actor that runs the guest; the forwarding extends that reach to every port. Keep the
listener inside the cluster (the manifest's Service is `ClusterIP`), restrict it with a
NetworkPolicy where other workloads share the cluster, and make each daemon check its own
credential.

With `--auth-token-file`, each forwarded request, in each form, must carry the API's token, in
`X-Env-Authorization: Bearer <token>` or in `Authorization: Bearer <token>`; the API answers 401
otherwise. The token does not reach the daemon: the API strips `X-Env-Authorization`, and strips
`Authorization` when it carried the token. A request whose forwarded `Authorization` is the token, as
`Bearer <token>` or bare, next to `X-Env-Authorization` or a client certificate, gets 401. With `--oidc-config-file`, so does a
forwarded `Authorization` with a JWT whose `iss` and `aud` match a provider, read without a signature check, so an
environment never receives an `ate-env-api` ID token. Send the token in `X-Env-Authorization` when the daemon
needs its own `Authorization`, such as an OpenAI-compatible server. A browser cannot add either
header to a page load or a WebSocket handshake, thus with the token on, the path form and the
hostname form serve scripted clients only.

A WebSocket client that cannot set headers sends a port capability instead of the token:
`ate-env-capability:<capability>@` in the user info of the URL, which the client sends as
`Authorization: Basic`. The capability is `v1.<expiry>.<mac>`, where
`mac` is the hex HMAC-SHA256, keyed with the API's token, of
`"ate-env port capability v1\n<atespace>\n<id>\n<port>\n<expiry>"` and `expiry` is in Unix
seconds, at most seven days ahead. It opens only WebSocket handshakes (a `GET` with
`Connection: Upgrade` and exactly one `Upgrade` field whose whole value is `websocket`), only to
that environment port, until it expires; a
URL that lands in a log never shows the token. The capability must be the request's only
`Authorization` credential: a second `Authorization` field or a comma-separated value next to it
gets 400. The API never forwards a capability, also when it does not check it. Capabilities signed
with a token stop working when the token rotates. With `--authz-policy-file`, each capability use is
authorized as `token:static` against the target's atespace, so removing `token:static` from that
atespace's bindings also revokes capabilities for that atespace on new handshakes (already-open
WebSockets stay open until they end). Without a policy, a token rotation is the only way to revoke a
leaked capability before it expires. The capability names an atespace, an id and a port, not one
environment instance: when the caller deletes the environment and creates a new one with the same
id, the capability opens the new environment too, until it expires. Give a capability the shortest
expiry the client needs, and do not reuse an environment id while a capability for it can still be
valid.

**Browsers.** The path form refuses a state-changing request or a WebSocket handshake that a browser
sends from a page of another origin, so a web page cannot drive a daemon through a `kubectl
port-forward`. A page served by the forwarded daemon itself is same-origin and passes. All daemons
behind one listener share that origin, thus a page from one daemon can call another.
`--port-proxy-trusted-origins` adds origins, such as a UI on its own host. The header form needs no
check: a browser sends custom headers to another origin only after a CORS preflight, which the API
never approves.

In the hostname form each environment port is an origin of its own, and the same check applies:
a page of one environment port cannot send a state-changing request or open a WebSocket to the
name of another port, and no page there is same-origin with the API. The API accepts no cookie,
thus a browser holds no credential that it sends by itself, except a port capability that it
keeps from a URL, which opens only a WebSocket handshake from the port's own origin or a trusted
one. The ports under one domain are still the same site. A daemon or a page in one environment can
set a cookie for the whole domain (`Domain=<domain>`), and the browser then sends it to each other
environment port and to each other host under the same registrable domain. The API does not stop
that. Give the suffix a registrable domain of its own, apart from the sites of the operator, and
do not let a daemon trust a cookie alone.

**DNS rebinding.** A page on an attacker's name can make that name resolve to the listener, for
example to a `kubectl port-forward` on 127.0.0.1, and then read the answers as its own origin. The
listener refuses that: a request whose `Host` is not an IP address, `localhost`, a name under
`.localhost`, a name of the API Service or a name in `--allowed-hosts` gets 403. The check covers
each HTTP route, the MCP endpoint and each form of the port proxy, over HTTP/1.x and HTTP/2 alike,
thus also behind a front proxy that speaks h2c to the listener. Only gRPC is not checked: HTTP/2
requests with an `application/grpc` content type, which gRPC clients send to many different
authorities. The check is a browser defense, not authentication: a client that sets its own `Host`
passes, and the bearer token is the control for such callers, gRPC included.

With `--port-proxy-host-suffix`, a name under the suffix passes the check only when it names an
environment port, and only on the port proxy: `/healthz`, MCP and gRPC do not answer for it. The
defense then rests on the same condition as a name in `--allowed-hosts`: the operator controls
the domain, thus a page cannot make a name under it resolve to the listener. Do not set a suffix
under a domain that another party controls. A suffix of one label, such as `com`, is refused at
start: each `<port>-<id>.com` name would pass the check. No list of public suffixes is read, thus
`co.uk` is not refused.

The API Service's names are `ate-env-api`, `ate-env-api.<namespace>`, `ate-env-api.<namespace>.svc`
and `ate-env-api.<namespace>.svc.<cluster domain>`. `ate-env-api` derives them itself from
`--service-name`, with the namespace and the cluster's own DNS domain from the pod's
`/etc/resolv.conf` (else the namespace from `POD_NAMESPACE`), thus an upgrade that changes only the
image keeps them. Add other names, such as an internal load balancer, with `--api-allowed-hosts` on
`ate-env manifest`.

| Flag | Default | Effect |
|---|---|---|
| `--tls-cert-file` | none | PEM certificate chain that the `--listen` listener presents. With `--tls-key-file`, gRPC, MCP, the port proxy and `/healthz` are served over TLS 1.2 or later, with ALPN `h2` and `http/1.1`, and a plaintext request fails. One of the two flags alone, or files that are missing, do not parse or do not match, end the process before it listens. Each handshake checks both files and parses them again after a change, so a rotation needs no restart. A change that does not load keeps the last good certificate and is logged. An expired or not yet valid certificate loads with a warning in the log, and a served certificate that expires while the server runs logs the warning once. A client has 10 s to finish the TLS handshake and the headers of each HTTP/1.1 request, with TLS and in plaintext. One certificate, without SNI selection. Empty serves plaintext, only on a loopback `--listen` address unless `--insecure-plaintext` is set: elsewhere the process ends before it listens. `ate-env manifest --api-tls` sets it. |
| `--tls-key-file` | none | PEM private key of `--tls-cert-file`. It can be the same file when that file holds both, as a podcert credential bundle does. |
| `--insecure-plaintext` | `false` | Serve plaintext on a non-loopback address on purpose. Without this flag and without `--tls-cert-file`, such an address ends the process before it listens, with an error that names both flags. An error with `--tls-cert-file`. |
| `--tls-client-ca-file` | none | PEM trust bundle for client certificates. It turns on the mTLS authenticator and needs `--tls-cert-file`. The listener requests a client certificate. A client may send none and go on to the token, and a certificate that does not chain to the bundle, is expired, or lacks the `clientAuth` EKU fails the handshake. A certificate with exactly one URI SAN, a valid SPIFFE ID (`spiffe://`, a trust domain of 1 to 255 bytes using `a-z`, `0-9`, `.`, `-` and `_` with no port or user info, a non-empty path whose segments use ASCII letters, digits, `.`, `-` and `_` and are neither `.` nor `..`, no query or fragment, and at most 2,048 bytes), authenticates gRPC, MCP and the port proxy as `mtls:<that URI>`. Another certificate gets `Unauthenticated` or 401, and the server logs why with the peer address, at most once per second per reason. A request with a certificate must carry no other API credential (`Authorization` on gRPC and MCP, `X-Env-Authorization` or a port capability on the port proxy), and on the port proxy its `Authorization` belongs to the daemon. Each CA in the bundle can sign each SPIFFE ID: use one bundle per trust domain. Each handshake (including resumed sessions) checks the file and parses it again after a change. A change that does not parse completely (including an incomplete, corrupt or non-certificate PEM block) or a removed file keeps the last good bundle and is logged. Verification runs only at a TLS handshake, with no revocation check (no CRL, no OCSP). Replacing the file revokes a CA for new handshakes only: an open connection, including a port-proxy WebSocket, keeps its principal until it closes, even after its certificate expires or the bundle drops its CA. It needs `--authz-policy-file`: the server does not start without it. |
| `--oidc-config-file` | none | YAML file of OIDC providers under `jwtProviders`, with the keys of Substrate's `ateapi` config: `name`, `issuer`, `audiences`, and optional `certificateAuthorityFile` and `discoveryTokenFile`. It turns on the OIDC authenticator. A bearer token that is not the `--auth-token-file` token is verified as a JWT: its `iss` is a provider's issuer, its RS256 or ES256 signature verifies with a key from the issuer's discovery `jwks_uri`, its `aud` holds one of the provider's audiences, `exp` is in the future and `nbf` and `iat` are not, with 60 s of skew, and `sub` is not empty. It authenticates as `oidc:<name>:<sub>`. Other tokens get `Unauthenticated` or 401, and the server logs why. The discovery document's `issuer` must equal the provider's and its `jwks_uri` must be `https`. Each discovery and JWKS request has 10 s, follows no redirect, reads `discoveryTokenFile` (sent as a bearer) and `certificateAuthorityFile` (the only trust bundle when set) again. Keys refresh on the first token after an hour, and on an unknown `kid` at most once per minute per provider. A request waits for a refresh, at most 10 s, only when the current keys cannot verify its token. A JWKS key of a type the verifier does not know is skipped. A refresh that fails keeps the last keys for 24 hours. An issuer that is down does not stop the server. The file is read once at start, and a file with an unknown field, more than one YAML document, a duplicate name or issuer, a name outside letters, digits, `.`, `-` and `_`, a non-`https` issuer, no audiences, or `discoveryTokenFile` without `certificateAuthorityFile` ends the process. For an issuer other than the cluster's own, give `discoveryTokenFile` a dedicated audience: the server sends it to the `jwks_uri` host that the discovery document selects, on any `https` host `certificateAuthorityFile` trusts. Use an audience only `ate-env-api` accepts. The port proxy answers 401 when an `Authorization` it would forward is a JWT whose `iss` and `aud` match a provider. It needs `--authz-policy-file`: the server does not start without it. |
| `--authz-policy-file` | none | YAML or JSON file that binds principals to atespaces: `bindings`, each with `members` and `atespaces`. A member is `token:static`, `anonymous`, `mtls:<SPIFFE ID>` or `oidc:<provider>:<sub>`, and an `mtls:` or `oidc:` member may end in `*` after a `:` or `/` to match a prefix (`oidc:cluster:system:serviceaccount:team-a:*`). Field names are case-sensitive, and the file holds one YAML document. An atespace is a DNS label, or `*` for every atespace. With the file, each gRPC call, MCP request and port-proxy request (header, path and hostname forms, with port capabilities authorized as `token:static` on each use) needs a binding of its principal and the atespace it acts in: the request's `atespace` (`ate-env` when empty), the template's atespace for `CreateEnvironment`, `GetImageStatus`, `EnsureImageTemplate`, `WarmImage` and `ListPlacementDomains`, `x-env-atespace` for guest calls, the `atespace` query parameter (`ate-env` when empty) for MCP, and the target's atespace for the port proxy. Otherwise it gets `PermissionDenied` or 403 with the principal and the atespace, before `--list-environments-atespaces`, `--port-proxy-atespaces`, any control-plane call, wake or router dial. `GetServerInfo`, and `ListPlacementDomains` without a template or atespace, need a binding of the principal in any atespace. An atespace, a guest `x-env-id`, or an MCP `id` or `atespace` (also after `%2F` unescaping) that is not a DNS label gets `InvalidArgument` or 400 before the policy lookup. `GET /healthz` needs no credential. The server checks the file on each request and parses it again after a change: a valid change applies to the next request, and open gRPC streams and port-proxy WebSockets keep running. A change that fails to read or validate keeps the last valid policy and is logged once. A file that is not valid at start ends the process. `--list-environments-atespaces` and `--port-proxy-atespaces` still apply as server-wide ceilings. Without the file, each caller may use every atespace. |
| `--insecure-no-auth` | `false` | Serve callers without authentication, as the principal `anonymous`, on a non-loopback address on purpose. Without this flag and without an authenticator (`--auth-token-file`, `--tls-client-ca-file` or `--oidc-config-file`), such an address ends the process before it listens, with an error that names the flags. A loopback address serves callers as `anonymous` without the flag. An error with any of the three authenticator flags. |
| `--allowed-hosts` | none | Comma-separated host names that HTTP callers may send in `Host`, next to IP addresses, `localhost`, names under `.localhost` and the names of `--service-name`, which are always allowed. A leading `*.` allows the names below it. Needed for a name such as an internal load balancer: `ate-env manifest --api-allowed-hosts` renders it. |
| `--service-name` | `ate-env-api` | The Kubernetes Service in front of `ate-env-api`; its in-cluster names are allowed hosts. Empty allows none of them. |
| `--atenet-connect` | `atenet-router.ate-system.svc.cluster.local:8081`, or `:8444` with `--atenet-client-cert` | The router's CONNECT listener. An empty value turns the forwarding off. |
| `--environment-store` | none | Where `ate-env-api` keeps the labels and the deadline of an environment, which Substrate has no field for. Empty keeps none, and `ate-env-api` then makes no call to Kubernetes. `configmaps` keeps one ConfigMap for each such environment in the namespace of `ate-env-api` and needs the Role that `ate-env manifest --environment-metadata` prints. The store turns on environment labels (`CreateEnvironmentRequest.labels`, `Environment.labels`, `ListEnvironmentsRequest.label_selector`, feature `labels`; up to 32 immutable labels with 1–63 byte printable ASCII keys and <= 256 byte valid UTF-8 values) and the time to live (`CreateEnvironmentRequest.time_to_live`, `SetEnvironmentTimeToLive`, feature `time_to_live`): each replica then deletes the environments whose deadline is past, every 30 s. An environment that has neither labels nor a time to live has no ConfigMap and costs no call to Kubernetes. With the store turned off again, no deadline is enforced, label queries are refused, and the ConfigMaps stay. |
| `--environment-store-qps` | `50` | With `--environment-store=configmaps`, the most requests per second this process sends to the Kubernetes API over time. A negative value sets no limit in the client and leaves the limit to the API server (API Priority and Fairness). The default of client-go, 5, is for a command-line tool. |
| `--environment-store-burst` | `100` | With `--environment-store=configmaps`, how many requests to the Kubernetes API this process can send at once before `--environment-store-qps` applies. |
| `--default-egress-policy-file` | none | File with the egress policy, as the protobuf JSON of an `EgressPolicy`, that `CreateEnvironment` writes for a request without `egress_policy`, before the environment's first wake (feature `default_egress_policy`). The server reads it once at start, and a file that is missing or not valid ends the process. A policy with no rules is valid and denies all egress. Empty writes none, and Substrate denies all egress of such an environment. A request's `egress_policy` replaces the default, and an environment keeps the policy of its create when the file changes. The default applies to every such environment in every atespace: name the hosts tasks install from, and avoid `*`. `WarmImage` probes do not get it. A `ForkEnvironment` copy gets the rules of its source, thus the default's when its source got them. |
| `--egress-policy-cache-ttl` | `10s` | The TTL of the egress gateway's policy cache, Substrate's `--egress-policy-cache-ttl`: set it to the value of your egress gateway. `SetEnvironmentEgressPolicy` with `wait_for_enforcement` waits `max(TTL + 5s, 7s)` after a write that removes access. 0 is valid, and a negative value ends the process. `ate-env manifest --egress-policy-cache-ttl` renders it. |
| `--port-proxy-atespaces` | `ate-env` | Comma-separated atespaces whose environments the forwarding reaches; `*` means any atespace the router serves. An empty value is an error. A request that names no atespace targets `ate-env`, thus list it to serve such requests. |
| `--atenet-client-cert` | none | PEM credential bundle presented to the router's TLS listeners: the pod identity bundle the kubelet projects. With it, `--atenet` and `--atenet-connect` default to the TLS ports (443 and 8444), which are the only ones Substrate v0.6.0 serves. Re-read at every handshake. |
| `--atenet-ca-file` | none | PEM trust bundle that signs the router's serving certificate, the servicedns bundle. Required with `--atenet-client-cert`; re-read at every handshake. |
| `--atenet-server-name` | `atenet-router.ate-system.svc` | Name the router's serving certificate must carry. |
| `--ateapi-ca-file` | none | PEM trust bundle that signs the control plane's serving certificate (the servicedns bundle). With it, the server verifies that certificate for `--ateapi-server-name`. Without it, `--skip-verify` (default `true`) decides, and the server logs a warning when it skips verification. `--skip-verify=true` next to it fails at startup. The file is read again when its size or modification time changes. `ate-env manifest` sets it with router TLS on. |
| `--ateapi-server-name` | `api.ate-system.svc` | Name the control plane's serving certificate must carry, whatever address `--ateapi` dials (for example a port-forward). |
| `--port-proxy-trusted-origins` | none | Comma-separated browser origins allowed to use the path form and the hostname form. |
| `--port-proxy-host-suffix` | none | Domain name of two labels or more that turns on the hostname form: `<port>-<id>.<domain>` and `<port>-<id>.<atespace>.<domain>` reach an environment port. The domain and each name below it serve environment ports only. Empty leaves the form off. With an empty `--atenet-connect` the port proxy is off, and `ate-env-api` does not start with a suffix. `ate-env manifest --port-proxy-host-suffix` renders it. |
| `--port-proxy-response-header-timeout` | `0`, no limit | Bound on the wait for a daemon's response headers. Without it, the caller's deadline ends the wait. |
| `--port-proxy-wake-wait-cap` | `1m` | The longest wait that a request gets with `X-Env-Wake-Wait` while its environment wakes; a larger value in the header is cut to it. `0` or less turns the wait off: the header is still validated and stripped. |

## Built-in MCP Server

The API exposes a stateless streamable MCP endpoint at `POST /v1alpha/envs/{id}/mcp` serving
built-in tools. Outside the `ate-env` atespace, add `?atespace=<name>` to the URL. Each request
carries the caller credential (`Authorization: Bearer <token>`, an OIDC ID token, or a client
certificate); the examples read the static token from `SUBSTRATE_ENV_AUTH_TOKEN`. With
`--authz-policy-file`, the caller's principal must be bound to the `atespace` query parameter
(default `ate-env`), and a non-DNS-label `id` or `atespace` gets 400 before the policy lookup. Leave
the header out for an `ate-env-api` deployed with `--insecure-no-auth`.

### Available Tools

| Tool | Category | Description |
| ---- | -------- | ----------- |
| `read_file` | Filesystem | Read a file |
| `write_file` | Filesystem | Create or overwrite a file |
| `shell` | Shell | Run a shell command line inside the environment |

### JSON-RPC Over HTTP

Clients communicate with the MCP server at `/v1alpha/envs/{id}/mcp` using JSON-RPC 2.0:

#### Initialize

```bash
curl --cacert ca.pem --resolve ate-env-api.ate-env.svc:7777:127.0.0.1 \
     -X POST https://ate-env-api.ate-env.svc:7777/v1alpha/envs/dev1/mcp \
     -H "Authorization: Bearer $SUBSTRATE_ENV_AUTH_TOKEN" \
     -H "Content-Type: application/json" \
     -H "Accept: application/json, text/event-stream" \
     -d '{
       "jsonrpc": "2.0",
       "id": 1,
       "method": "initialize",
       "params": {
         "protocolVersion": "2025-11-25",
         "capabilities": {},
         "clientInfo": {"name": "curl", "version": "1.0.0"}
       }
     }'
```

#### List Tools (`tools/list`)

```bash
curl --cacert ca.pem --resolve ate-env-api.ate-env.svc:7777:127.0.0.1 \
     -X POST https://ate-env-api.ate-env.svc:7777/v1alpha/envs/dev1/mcp \
     -H "Authorization: Bearer $SUBSTRATE_ENV_AUTH_TOKEN" \
     -H "Content-Type: application/json" \
     -H "Accept: application/json, text/event-stream" \
     -d '{
       "jsonrpc": "2.0",
       "id": 2,
       "method": "tools/list"
     }'
```

#### Call Tool (`tools/call`)

```bash
curl --cacert ca.pem --resolve ate-env-api.ate-env.svc:7777:127.0.0.1 \
     -X POST https://ate-env-api.ate-env.svc:7777/v1alpha/envs/dev1/mcp \
     -H "Authorization: Bearer $SUBSTRATE_ENV_AUTH_TOKEN" \
     -H "Content-Type: application/json" \
     -H "Accept: application/json, text/event-stream" \
     -d '{
       "jsonrpc": "2.0",
       "id": 3,
       "method": "tools/call",
       "params": {
         "name": "shell",
         "arguments": {"command": "echo hello from mcp"}
       }
     }'
```
## Local CI

Maintainers run the CI checks locally using `make`, in a reproducible toolchain: tool versions come from `flake.lock`, `go.mod` (including the protobuf generators, via `tool` directives) and `uv.lock` (every Python package, for all the Python projects: one uv workspace at the repository root), so a given commit gets the same toolchain on every host. The runs aren't hermetic: Kind E2E pulls `kindest/node`, Substrate images and `python:3.13-slim` by pinned digest at run time and clones Substrate at the `go.mod` pin.

Supported hosts: CI runs on `x86_64-linux` (GitHub's `ubuntu-24.04`) with Go from `go.mod` and Python 3.13 (the previous workflow used 3.12); the uni-agent integration runs on Python 3.12, because upstream uni-agent doesn't support 3.13 yet. The flake also provides `aarch64-linux` and `aarch64-darwin` devShells. CI checks that the `aarch64-darwin` (Apple Silicon macOS) devShell builds and runs the basic tools, but runs the test suites only on Linux, so treat both as best effort. Intel macOS isn't supported, because current nixpkgs dropped `x86_64-darwin`. The E2E suite needs Docker on any host.

Execution is managed by `hack/ci-compat.sh`, which automatically selects [Nix](https://nixos.org) (running impurely, inheriting your environment) and falls back to Docker (`Dockerfile.ci`) if Nix is not installed:

```bash
# Run all local CI checks (Go and Python suites)
make ci

# Run individual suites
make ci-go
make ci-python
make ci-openhands
make ci-harbor
make ci-e2b
make ci-dafny
make ci-e2e

# Run Go and Python test suites with coverage and generate reports (see docs/chores/coverage.md)
make coverage

# Preserve the Kind cluster after ci-e2e completes
KEEP_CLUSTER=1 make ci-e2e

# Also run RS-32: lower the router's --route-timeout to 30s for the resume tests, then restore it
RS32_ROUTE_TIMEOUT=1 make ci-e2e

# Fast iteration: reuse an existing cluster without re-creating or deleting it
REUSE_CLUSTER=sbx-e2e-abc123 make ci-e2e

# Verify compatibility against substrate@release-1.0 (or custom git ref / local path)
make check-substrate-head
make check-substrate-head ARGS=main
make check-substrate-head ARGS=../substrate

# Verify and update dependency pins
make check-pins
make update-pins

# Before pushing: lint GitHub Actions workflows locally (offline zizmor security audit + actionlint)
make lint-actions-locally

# Enter the interactive development shell
make dev-shell

# Enter the integrations' development shells (their Python envs, from uv.lock)
nix develop .#openhands
nix develop .#uni-agent
nix develop .#harbor
nix develop .#e2b

# Without Nix: the same locked Python packages in .venv
uv sync --all-packages --all-extras

# Override the runner (auto [default: nix -> docker], nix, docker, or host)
CI_RUNNER=docker make ci
```

### Runners and Environment

- **`auto` (default):** Runs via Nix (`nix develop -c <cmd>`) if `nix` is installed, else via Docker if `docker` is available.
- **`nix`:** Runs impurely using `nix develop -c` without whitelisting or clearing the environment. Every Python env is built by Nix from `uv.lock` ([`nix/python.nix`](nix/python.nix), with uv2nix), with this repository's projects installed editable; besides the default devShell, `nix develop .#openhands` (Python 3.13) and `nix develop .#uni-agent` (Python 3.12) carry the integrations' envs, and `ci-python` builds the base and uni-agent envs it needs (`nix build .#python-env-base .#python-env-uni-agent`) on first use, so other commands don't pay for them. After editing a `pyproject.toml`, run `uv lock` in the devShell and commit `uv.lock` (see [check-pins.md](docs/chores/check-pins.md)).
- **`docker`:** Automatically builds `sandboxenv-rl-ci:local` from a copy of the tree and runs the command in a container. The Nix store and the Go and other caches live in named volumes (`sandboxenv-rl-nix`, `sandboxenv-rl-cache`), so like on a Nix host, the first run builds the devShell and later runs add only what changed. `docker volume rm sandboxenv-rl-nix` reclaims the space. Commands that write files (`make protos`, `make update-pins`) return a `git diff` that is applied on the host as you, so file ownership stays yours. Note that passing `--docker-socket` (used only by `make ci-e2e` in the Docker runner) mounts `/var/run/docker.sock`, which grants the container root-equivalent access to the host; `make smoke` uses `--host-network` instead. Both share the host network and mount the host kubeconfig read-only (a single file; a colon-separated `KUBECONFIG` isn't mounted), so `REUSE_CLUSTER` works under Docker too.
- **`host`:** Executes the command directly on the host, with whatever is on `PATH`. Targets that only need Go and Python work without Nix or Docker: `make protos` needs Go (`GOTOOLCHAIN` fetches the version `go.mod` asks for) and `grpcio-tools` (`uv sync --package ate-env-rl --extra dev`, or `pip install -e 'clients/python[dev]'`); buf and the protoc plugins come from `go.mod` through `go tool`. The `ci-*`, `smoke`, `check-pins`, `update-pins`, `check-substrate-head` and `lint-actions-locally` commands are scripts the devShell provides, so with `host` they only work inside `nix develop`.

> [!NOTE]
> Online GitHub Actions security audits (such as ref-version-mismatch and impostor-commit) are covered by the organization's required GitHub Actions scan on pull requests. `make lint-actions-locally` runs zizmor in `--offline` mode alongside actionlint.

### Developing against a local Substrate checkout

When making cross-repository changes across [Agent Substrate](https://github.com/agent-substrate/substrate) and `sandboxenv-rl`, use Go workspaces (`go.work`) to link the checkouts:

```bash
# Initialize a Go workspace linking sandboxenv-rl and your local Substrate clone
go work init . ../substrate

# Or add Substrate to an existing workspace
go work use ../substrate
```

Both `go.work` and `go.work.sum` are gitignored and never committed, ensuring CI always builds against the strictly pinned module version.

To revert to the pinned `go.mod` dependency:
```bash
# Remove the workspace file
rm go.work go.work.sum

# Or temporarily bypass workspace mode for a command
GOWORK=off make ci-go
```

**What uses the local checkout:**
The Go module graph decides where Substrate comes from. When a workspace is active (or a `replace` directive is present in `go.mod`), the following tools automatically build against and run with your local Substrate checkout instead of the `go.mod` pin:
- **Go compilation and test suites (`make ci-go` / `go build ./...` / `go test ./...`):** The Go compiler natively loads Substrate packages from the workspace directory.
- **Substrate locator (`ensure-substrate`):** Discovers the local override from the module graph, prints the local directory, and skips commit hash checks (strict hash verification only applies when there is no override).
- **Kind E2E integration pipeline (`make ci-e2e` / `hack/ci/e2e.py`):** Relies on `ensure-substrate` to build `kubectl-ate` from your local Substrate tree, compile the `ateworker-gvisor` container image from your local source, and execute cluster setup scripts (`hack/create-kind-cluster.sh` and `go run ./cmd/ate-setup --kind deploy ate-system`) directly from the local Substrate directory.

Other tools do not consult the Go module graph: `check-pins` validates Nix and container digests against repository manifests, `nix devShell` manages CLI toolchain binaries, and `check-substrate-head` manages its own isolated target ref or temporary workspace.

> [!NOTE]
> **Parent-directory pitfall:** Go searches upward for `go.work` files. A `go.work` file placed in a parent directory (such as `~/Projects/rl-substrate/go.work`) will be discovered and applied to all child worktrees automatically. Run `go env GOWORK` to verify which `go.work` file is currently active.

For maintenance chores and troubleshooting, see [Dependency pins and how to update them](docs/chores/check-pins.md), [Bumping the Substrate dependency](docs/chores/check-substrate-head.md), and the [Troubleshooting guide](docs/chores/troubleshooting.md).

## Observability

Run reports, Prometheus metrics and OpenTelemetry traces across the Python client, ate-env-api,
the guest and the Go client, all off by default except the run report: see
[docs/observability.md](docs/observability.md) and the metric reference [docs/metrics.md](docs/metrics.md).

## Security

The trust boundaries and their known gaps are in [docs/security/threat-model.md](docs/security/threat-model.md).
To report a vulnerability, follow [SECURITY.md](SECURITY.md).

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

## Origin

This repository started in October 2026 from
[agent-substrate/env](https://github.com/agent-substrate/env) with its git history, its pull
requests (recreated here with an `[env#N]` title prefix) and its open issues. The components keep
the `ate-env`, `ate-env-api`, and `ate-env-guest` names, the `ate_env_rl` Python package, the
`ateenv.v1alpha` API, and the `github.com/agent-substrate/env` Go module path.
