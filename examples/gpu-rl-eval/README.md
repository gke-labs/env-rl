# GPU RL evaluation loops

This directory runs unmodified GPU benchmark images through `ate_env_rl` on a single-GPU Agent
Substrate `WorkerPool`. `ate-env-guest` mounts read-only at `/ate` and runs each environment
without modifying the upstream Dockerfile.

| File | Purpose |
| --- | --- |
| [`workerpool.yaml`](./workerpool.yaml) | Single-replica `gvisor` `WorkerPool` requesting one `nvidia.com/gpu` |
| [`register-templates.sh`](./register-templates.sh) | Renders and registers `ROOTFS` `ActorTemplate` manifests |
| [`rsi_bench_pdhg.py`](./rsi_bench_pdhg.py) | Two-episode RSI-bench `tasks/improve-pdhg` CUDA evaluation loop |
| [`mle_bench_eval.py`](./mle_bench_eval.py) | Two-episode MLE-bench framework check, training, and grading loop |
| [`_gpu_rl_common.py`](./_gpu_rl_common.py) | Shared CLI flags, readiness polling, `bash` runner, and `snapshotConfig` / GPU selector patcher |
| [`tests/test_gpu_rl_eval.py`](./tests/test_gpu_rl_eval.py) | Offline unit tests (no GPU or cluster required) |

## Prerequisites

1. A cluster running [Agent Substrate](https://github.com/agent-substrate/substrate) and
   `ate-env-api` ([deployment guide](../../docs/deployment.md)).
2. A Substrate build that includes the `ActorGPUs` preview gate. That gate is not yet in mainline
   Substrate `v1.1.0` (the release pinned in [`go.mod`](../../go.mod)). It is available in
   [`gke-labs/substrate-rl`](https://github.com/gke-labs/substrate-rl/releases/tag/substrate-rl-1.1-2026-12-16)
   starting with checkpoint release `substrate-rl-1.1-2026-12-16` (the same RL frontier stream
   referenced by [`REPRODUCING_1M.md`](../../benchmarking/swebench/REPRODUCING_1M.md)). Start
   `atecontroller` with `--preview=ActorGPUs`, install a `WorkerPool` CRD that allows
   `nvidia.com/gpu` on `gvisor` pools, and update `atelet` to tolerate `nvidia.com/gpu:NoSchedule`.
   Because `atecontroller` forwards `--preview=ActorGPUs` to every `WorkerPool` and workers exit on
   unknown gates, upgrade every pool's worker image to a build that recognizes `ActorGPUs` before
   turning the gate on.
3. At least one GPU node that fits [`workerpool.yaml`](./workerpool.yaml) (6 CPU, 24 GiB memory,
   1 `nvidia.com/gpu` limit). The node needs an NVIDIA driver listed by
   `runsc nvproxy list-supported-drivers` and mounted into the worker pod by the device plugin
   (default root `/usr/local/nvidia`, overridable via `--worker-nvidia-driver-root` or
   `ATE_NVIDIA_DRIVER_ROOT`).
4. `ate-env`, `kubectl-ate`, and `envsubst` on `PATH`.
5. Python 3.10 or newer with `ate-env-rl` installed:

```bash
pip install ./clients/python
```

Each GPU `WorkerPool` pod hosts one active actor at a time. `SNAPSHOT_FIDELITY_MEMORY` fails to
checkpoint an actor that holds an open CUDA context.
[`register-templates.sh`](./register-templates.sh) therefore sets
`snapshotConfig.preferredFidelity` to `SNAPSHOT_FIDELITY_ROOTFS` and sets
`snapshotConfig.goldenSnapshotConfig.mode` to `GOLDEN_SNAPSHOT_MODE_DISABLED`.

## Build and pin the benchmark images

Build either or both upstream images for your GPU node architecture, push them to a registry your
cluster can pull from, and record their `repo@sha256:...` digests (see
[docs/rootfs-images/README.md](../../docs/rootfs-images/README.md)). The reference run below used
`scaleapi/rsi-benchmark` at commit `a7c98366fae813151ea5bf70065f978d68447daa` and `openai/mle-bench`
at commit `3f3a50b15ed3a7362562dd3153bae373dde8f4d5`. The scripts depend on exact upstream paths
(`/workspace/validation/val.sh`, `/private/grading_server.py`) and on exact source lines in
`solver.py` that `SOLVER_PATCHES` in [`rsi_bench_pdhg.py`](./rsi_bench_pdhg.py) matches, so check out
these commits, or confirm that the patch still applies before you move to a newer revision.

RSI-bench (`tasks/improve-pdhg`):

```bash
git clone https://github.com/scaleapi/rsi-benchmark.git
git -C rsi-benchmark checkout a7c98366fae813151ea5bf70065f978d68447daa
docker buildx build --platform linux/amd64 --push \
  -t "${IMAGE_REPO}/rsi-improve-pdhg:latest" \
  rsi-benchmark/tasks/improve-pdhg/environment
```

MLE-bench (`environment/Dockerfile`):

```bash
git clone https://github.com/openai/mle-bench.git
git -C mle-bench checkout 3f3a50b15ed3a7362562dd3153bae373dde8f4d5
docker buildx build --platform linux/amd64 --push \
  -f mle-bench/environment/Dockerfile \
  -t "${IMAGE_REPO}/mlebench-env:latest" \
  mle-bench
```

[`mle_bench_eval.py`](./mle_bench_eval.py) calls `validate_submission` and `comp.grader` directly
instead of `mlebench.grade.grade_csv`. If you switch to `grade_csv`, pull Git LFS objects in the
`mle-bench` checkout first so `leaderboard.csv` contains real scores instead of a pointer file.

## Create the GPU WorkerPool

Render [`workerpool.yaml`](./workerpool.yaml) with `envsubst` and apply it:

```bash
export WORKERPOOL=gpu-rl-eval
export NAMESPACE=ate-env
export WORKER_IMAGE="<registry>/ateworker-gvisor@sha256:<digest>"

envsubst '$WORKERPOOL $NAMESPACE $WORKER_IMAGE' \
  < examples/gpu-rl-eval/workerpool.yaml | kubectl apply -f -
```

Uncomment `spec.template.nodeSelector` in [`workerpool.yaml`](./workerpool.yaml) to pin worker pods
to a specific GPU node label.

Keep the GPU pool's `ate-env/workerpool` label disjoint from non-GPU pools, and keep a
`workerSelector` on other templates. Substrate builds with GPU placement opt-in
([gke-labs/substrate-rl#61](https://github.com/gke-labs/substrate-rl/pull/61), after
`substrate-rl-1.1-2026-12-16`) give a GPU worker only to actors whose template names the reserved
key `rl.ate.dev/nvidia-gpu` in its worker selector, and give a GPU pool without the
`rl.ate.dev/nvidia-gpu: "true"` label no actors at all. [`workerpool.yaml`](./workerpool.yaml)
carries that label and [`register-templates.sh`](./register-templates.sh) adds the key to each
template; earlier builds ignore both. On those earlier builds placement does not filter on GPU
usage, so a template without a selector can land on the GPU pool. An actor placed on a GPU worker
also receives every GPU on
that pod, and `runsc --nvproxy` forwards ioctls to the host NVIDIA driver, which widens the host
attack surface compared to CPU-only gVisor. Review
[docs/security/threat-model.md](../../docs/security/threat-model.md) before sharing GPU pools across
untrusted workloads.

## Register the ActorTemplates

[`ate-env manifest template`](../../cmd/ate-env/manifest.go) currently emits
`preferredFidelity: SNAPSHOT_FIDELITY_MEMORY` and omits `goldenSnapshotConfig`
([issue #216](https://github.com/gke-labs/env-rl/issues/216)).
[`register-templates.sh`](./register-templates.sh) calls `ate-env manifest template`, patches
`snapshotConfig` and adds `rl.ate.dev/nvidia-gpu: "true"` to `workerSelector.matchLabels` through
[`_gpu_rl_common.py`](./_gpu_rl_common.py), and registers each template with `kubectl-ate`.
`apiservice.DeriveImageTemplate` clones the base template with `proto.Clone`, so derived templates
created with `rootfs_image` keep the patched `snapshotConfig` and worker selector.

```bash
RSI_IMAGE="${IMAGE_REPO}/rsi-improve-pdhg@sha256:<digest>" \
MLE_IMAGE="${IMAGE_REPO}/mlebench-env@sha256:<digest>" \
GUEST_IMAGE="<registry>/ate-env-guest@sha256:<digest>" \
  ./examples/gpu-rl-eval/register-templates.sh
```

Set only `RSI_IMAGE` or only `MLE_IMAGE` to register one template. Omit `GUEST_IMAGE` when using a
release `ate-env` binary that already bakes in a default guest image. Set `SNAPSHOTS_BUCKET` to an
object-storage URI such as `gs://bucket/prefix/` when Substrate enables
`PerTemplateSnapshotLocation`. When `SNAPSHOTS_BUCKET` is non-empty,
[`register-templates.sh`](./register-templates.sh) passes `--preview` to `kubectl-ate`. Pass
`--dry-run` to inspect the YAML without calling `kubectl-ate`.

For `RSI_IMAGE`, [`register-templates.sh`](./register-templates.sh) passes `--add-capability` for
`SETUID`, `SETGID`, `CHOWN`, `DAC_OVERRIDE`, and `FOWNER`. The unmodified evaluator in
`improve-pdhg` calls `os.chown` on staged temporary directories and drops privileges via
`setpriv --no-new-privs` to `pdhg-solver` (uid `10001`).

## Connect and run the evaluation loops

Port-forward `ate-env-api` from the `ate-env` namespace:

```bash
kubectl port-forward -n ate-env svc/ate-env-api 7777:7777
```

Both scripts default `--endpoint` to `SUBSTRATE_ENV_API` or `127.0.0.1:7777`. `ate-env manifest`
enables TLS (`--api-tls=podcert`) and a required bearer token by default (see
[`examples/python-quickstart/README.md`](../python-quickstart/README.md)). Against a default
deployment, pass `https://127.0.0.1:7777` and export the servicedns trust bundle, server name, and
bearer token, as the [quickstart](../../README.md#get-started) does:

```bash
kubectl get clustertrustbundles -l podcert.ate.dev/canarying=live \
  --field-selector spec.signerName=servicedns.podcert.ate.dev/identity \
  -o jsonpath='{range .items[*]}{.spec.trustBundle}{end}' > /tmp/ate-servicedns-ca.pem
export SUBSTRATE_ENV_TLS_CA_FILE=/tmp/ate-servicedns-ca.pem
export SUBSTRATE_ENV_TLS_SERVER_NAME=ate-env-api.ate-env.svc
export SUBSTRATE_ENV_AUTH_TOKEN="$(kubectl -n ate-env get secret ate-env-api-token \
  -o jsonpath='{.data.token}' | base64 -d)"
```

Run the RSI-bench loop:

```bash
python3 examples/gpu-rl-eval/rsi_bench_pdhg.py --endpoint https://127.0.0.1:7777
```

Add `--run-nvcc` to also compile and run a custom `float64` CUDA extension with `nvcc` and
`torch.utils.cpp_extension.load_inline`. Add `--check-concurrency` on a single-replica, 1-GPU pool
to confirm a second environment blocks while the first holds the worker. By default `ate-env-api`
sets `-wake-no-capacity-grace` to `0` and retries across `apiservice.DefaultWakeBudget` (5 minutes)
when no GPU worker has room ([issue #217](https://github.com/gke-labs/env-rl/issues/217)).
`--check-concurrency` bounds that probe on the client with `--concurrency-timeout` (default 15 s).
The check records `conclusive: true, blocked: true` only when the server reports no capacity
(`START_FAILURE_NO_CAPACITY`, `RESOURCE_EXHAUSTED`, or the router's "no worker has room for the
actor"). A client timeout or `DEADLINE_EXCEEDED` cannot tell a full pool from a slow cold pull on
another worker, so it records `conclusive: false, blocked: null` and prints a warning. To get a
conclusive result, deploy with `ate-env manifest --wake-no-capacity-grace` set below
`--concurrency-timeout` (for example `5s`), so `ate-env-api` reports no capacity before the client
gives up.

Run the MLE-bench loop:

```bash
python3 examples/gpu-rl-eval/mle_bench_eval.py --endpoint https://127.0.0.1:7777
```

Episode 1 exercises PyTorch ResNet-18 AMP, XGBoost `hist`, and TensorFlow Keras Conv2D on the GPU,
generates 1024 train and 256 test synthetic `aerial-cactus-identification` images, validates the
sample submission through `/private/grading_server.py` and `/home/validate_submission.sh`, and
scores it with `validate_submission` and `comp.grader`. Episode 2 trains a ResNet-18 model on CUDA,
suspends the environment with `SuspendMode.DURABLE`, resumes it, checks that
`/proc/sys/kernel/random/boot_id` changed while `/home/resnet18_cactus.pt` stayed intact, runs GPU
inference, and grades the result.

Pass `--output path/to/results.json` to either script to save timings and outputs. The scripts
write the file atomically, and also when a run fails, with the finished and partial episodes and an
`error` field.

## Reference run

We ran the packaged scripts end to end on 2026-12-18 against a `gke-labs/substrate-rl`
`substrate-rl-1.1-2026-12-16` build with `ActorGPUs` on and `ate-env-rl==0.3.0`, on a single NVIDIA
L4 GPU (`23034 MiB` VRAM, driver `580.178.04`, one 8 vCPU / 32 GiB node, `WorkerPool`
`replicas: 1`, `nvidia.com/gpu: 1`), with `rsi_bench_pdhg.py --run-nvcc --check-concurrency` and
`mle_bench_eval.py`. The images were already cached on the node, so the warm wake, suspend, and
score columns come from that run. The cold pull column comes from the earlier prototype run on the
same hardware, which is the only run that measured it. Timings vary with GPU model, driver version,
and image registry bandwidth, and the RSI-bench rewards vary from run to run because the solver
races a per-case wall-clock limit.

| Workload | Cold pull and wake (prototype) | Warm wake | `ROOTFS` suspend / wake | Observed score |
| --- | --- | --- | --- | --- |
| RSI-bench `improve-pdhg` (8.84 GiB compressed) | 148 s | 0.28 to 0.34 s | 0.97 s / 0.30 s | 0.2846 baseline, 0.2638 candidate (6/6 cases, 12 s/case) |
| MLE-bench `aerial-cactus-identification` (12.49 GiB compressed, synthetic) | 243 s | 0.25 s | 1.01 s / 0.27 s | 0.50 baseline, 1.00 trained (`auc-roc`) |

In the same run, the optional `nvcc` kernel compiled in 76.7 s and ran 50 iterations over 16M
`float64` elements in 0.124 s. The MLE-bench framework check measured 1300 img/s on PyTorch
ResNet-18 AMP (batch 64, 224x224), 1.10 s on XGBoost `hist` (50k x 64, 100 trees), and 5.43 s on
TensorFlow Keras Conv2D (2048 samples, 5 epochs). `--check-concurrency` recorded
`conclusive: false` (client timeout after 15 s), because that deployment kept
`-wake-no-capacity-grace` at `0`.

## Cleanup

Both scripts delete the environments they create in `finally` blocks, including an environment
whose `CreateEnvironment` call timed out on the client. Remove the `ActorTemplate` objects and the
`WorkerPool` when finished:

```bash
kubectl-ate delete actor-template gpu-rsi-pdhg -a ate-env
kubectl-ate delete actor-template gpu-mle-bench -a ate-env
kubectl -n ate-env delete workerpool gpu-rl-eval
```

The example is provided as is ([docs/support.md](../../docs/support.md)).
